"""MongoDB Reader Component.

Read documents from a MongoDB collection, returning them as a DataFrame.
Supports filtering, projection, sorting, and limiting results.
"""

import os
from typing import Annotated, Any, Dict, List, Literal, Optional, Union
import pandas as pd
from dagster import (
    AssetExecutionContext,
    AssetKey,
    BackfillPolicy,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import Field


# BEGIN offset-value coercion (inlined per component; keep copies identical — see
# tests/test_incremental_offset.py). Stored/initial offsets round-trip through Dagster
# metadata as text (MetadataValue.text), but MongoDB's $gt comparison is BSON-type-
# sensitive -- comparing a numeric field against a string filter value does not behave
# like a numeric comparison. Coerce int/float-looking strings back to their native type
# before building the filter; anything else (ObjectId hex, ISO date strings, etc.) is
# passed through unchanged, since auto-detecting those reliably isn't possible from a
# plain string alone -- documented as a known limitation in this field's description.
def _coerce_offset_value(value):
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        pass
    try:
        return float(value)
    except (TypeError, ValueError):
        pass
    return value
# END offset-value coercion


def _offset_text_as_written(context, value):
    """initial_offset exactly as written in YAML. Dagster renders string fields as Jinja
    native templates, which parse literals: "5e0123450000000000000000" (an ObjectId hex)
    would become float inf, "1e3" would become 1000.0. Only a value that contains a
    {{ }} template is rendered; numbers from unquoted YAML become their text."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str) and "{{" in value:
        value = context.resolve_value(value)
        return None if value is None else str(value)
    return value


def _offset_text_resolver():
    from dagster.components import Resolver
    return Resolver(_offset_text_as_written, model_field_type=Optional[Union[str, int, float]],
                    inject_before_resolve=False)


_OFFSET_TEXT_RESOLVER = _offset_text_resolver()


def _typed_offset(value, offset_type):
    """The offset as the BSON type offset_field holds, so $gt compares like with like."""
    if value is None or value == "":
        return None
    if offset_type == "auto":
        v = _coerce_offset_value(value)
        # "5e0123450000000000000000" (an ObjectId hex) parses as float inf: keep such text as text.
        if isinstance(v, float) and (v != v or v in (float("inf"), float("-inf"))):
            return value
        return v
    if offset_type == "number":
        v = _coerce_offset_value(str(value).strip())
        if isinstance(v, str):
            raise ValueError(f"offset {value!r} is not a number (offset_type: number)")
        return v
    if offset_type == "string":
        return str(value)
    if offset_type == "objectid":
        import datetime as _dt
        import re as _re
        from bson import ObjectId
        if isinstance(value, ObjectId):
            return value
        if isinstance(value, _dt.datetime):
            return ObjectId.from_datetime(value)
        text = str(value).strip()
        if not _re.fullmatch(r"[0-9a-fA-F]{24}", text):
            # An ISO date: the smallest ObjectId created at that time (ObjectId.from_datetime),
            # so `_id > it` reads documents inserted after the date.
            try:
                when = _dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
            except ValueError:
                raise ValueError(f"offset {value!r} is neither 24 hex characters nor an ISO date (offset_type: objectid)")
            if when.tzinfo is None:
                when = when.replace(tzinfo=_dt.timezone.utc)
            return ObjectId.from_datetime(when)
        return ObjectId(text)
    if offset_type == "date":
        import datetime as _dt
        if isinstance(value, _dt.datetime):
            return value
        return _dt.datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    raise ValueError(f"unknown offset_type {offset_type!r}")


def _offset_text(value):
    """How the high-water-mark is stored in metadata: ISO 8601 for dates, the hex string for ObjectIds."""
    if value is None:
        return ""
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def _flatten_scalar(value):
    """BSON scalar types without a pandas equivalent (ObjectId, Decimal128, ...) become text."""
    if type(value).__name__ in ("ObjectId", "Decimal128", "Int64", "Regex", "Code", "DBRef"):
        return str(value)
    return value


def _flatten_document(doc, max_depth=None):
    """Dotted-path field names: nested documents become dotted names and array
    elements 0-based positions, lists of documents included
    (``Revisions.0.Applications.0.FileName``). With max_depth, values nested deeper than
    max_depth levels are kept whole (dict/list) under their prefix."""
    out = {}

    def _walk(prefix, value, depth):
        if isinstance(value, (dict, list)) and value and (max_depth is None or depth < max_depth):
            items = value.items() if isinstance(value, dict) else enumerate(value)
            for k, v in items:
                _walk(f"{prefix}.{k}" if prefix else str(k), v, depth + 1)
        else:
            out[prefix] = _flatten_scalar(value)

    for key, value in doc.items():
        _walk(str(key), value, 0)
    return out


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value



def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    # Both shapes set: ambiguous. Pick one.
    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")



# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization



# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper


class MongodbReaderComponent(Component, Model, Resolvable):
    """Component for reading documents from a MongoDB collection.

    Connects to MongoDB, executes a find query with optional filtering,
    projection, sorting, and limiting, and returns results as a DataFrame.

    Example:
        ```yaml
        type: dagster_community_components.MongodbReaderComponent
        attributes:
          asset_name: mongo_users
          database: mydb
          collection: users
          query:
            active: true
          limit: 500
          group_name: sources
        ```
    """

    asset_name: str = Field(description="Name of the asset to create")
    connection_string: Optional[str] = Field(
        default=None,
        description="MongoDB connection string (literal). Set this OR connection_string_env_var.",
    )
    connection_string_env_var: Optional[str] = Field(
        default="MONGODB_URI",
        description="Env var with the MongoDB connection string. Set this OR connection_string.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered MongoDBResourceComponent (resources/mongodb_resource). When set, connection "
            "credentials are read from that resource at run time instead of the inline "
            "connection_string/connection_string_env_var -- lets one credential serve this source and other "
            "components without configuring it twice. Leave unset to use the inline fields "
            "(existing behavior, unchanged)."
        ),
    )
    database: str = Field(description="MongoDB database name")
    collection: str = Field(description="MongoDB collection name")
    query: Optional[dict] = Field(
        default=None,
        description="MongoDB filter query (None = all documents)",
    )
    projection: Optional[dict] = Field(
        default=None,
        description="Fields to include/exclude in results",
    )
    limit: int = Field(
        default=0,
        description="Maximum number of documents to return (0 = no limit)",
    )
    sort_field: Optional[str] = Field(
        default=None,
        description="Field name to sort results by",
    )
    sort_direction: int = Field(
        default=1,
        description="Sort direction: 1 for ascending, -1 for descending",
    )
    offset_field: Optional[str] = Field(
        default=None,
        description=(
            "Field to track as an incremental offset/high-water-mark for resumable, "
            "repeat-until-empty incremental reads (the StreamSets-origin pattern: read "
            "everything new since last run, across as many pages as it takes). When set, "
            "this asset reads every document where offset_field > the last stored offset, "
            "paginating in batches of page_size (keyset pagination via sort+$gt, not "
            "skip/limit) until a page comes back with fewer than page_size documents, "
            "then stores the new high-water-mark for next run as this materialization's "
            "own output metadata (key 'dagster_community_components/last_offset') -- no "
            "separate state file, safe under ephemeral/serverless execution. Leave unset "
            "for the original single-query behavior (query + limit + sort_field, "
            "unchanged). Mutually exclusive with partition_type -- this version has no "
            "way to scope the stored high-water-mark to one partition, so combining the "
            "two would silently share one offset across every partition."
        ),
    )
    initial_offset: Annotated[Optional[str], _OFFSET_TEXT_RESOLVER] = Field(
        default=None,
        description=(
            "Starting value for offset_field on the FIRST run (or a manual backfill) "
            "when no prior materialization has recorded a high-water-mark yet. Ignored "
            "once a prior run has stored one. Only used when offset_field is set. The "
            "stored high-water-mark round-trips through Dagster metadata as text, so "
            "int/float-looking values (this field included) are coerced back to their "
            "native type before being compared against offset_field with $gt -- "
            "MongoDB's comparison is BSON-type-sensitive, so a numeric field compared "
            "against a string filter value will not behave like a numeric comparison. "
            "Works for numeric/epoch-timestamp offset fields as is; for an ObjectId, BSON "
            "date or text field set offset_type. A plain YAML number (0) is accepted."
        ),
    )
    offset_type: Literal["auto", "number", "string", "objectid", "date"] = Field(
        default="auto",
        description=(
            "BSON type of offset_field, so the stored offset is compared like with like: "
            "auto (numbers if they look numeric, otherwise text), number, string, objectid "
            "(e.g. _id; initial_offset as 24 hex characters, or an ISO date such as "
            "2026-01-01T00:00:00Z, read as ObjectId.from_datetime -- documents inserted after "
            "that time; a date without timezone is UTC) or date (a BSON date; "
            "initial_offset as ISO 8601, e.g. 2026-01-01T00:00:00Z)."
        ),
    )
    page_size: int = Field(
        default=1000,
        description=(
            "Documents fetched per page when offset_field is set. Ignored when "
            "offset_field is unset."
        ),
    )
    flatten: bool = Field(
        default=False,
        description=(
            "Flatten nested documents into dotted-path field names: a nested "
            "document becomes dotted names (Address.City) and array elements take 0-based "
            "positions, lists of documents included (Revisions.0.Applications.0.FileName). "
            "ObjectId / Decimal128 values inside documents become text. Columns appear in "
            "first-seen order across documents; a document missing a path gets null. "
            "Default false: nested documents stay dicts and arrays stay lists."
        ),
    )
    flatten_max_depth: Optional[int] = Field(
        default=None,
        description=(
            "With flatten, the number of nesting levels to expand (1 = only top-level "
            "documents/arrays are expanded one level). Deeper values stay whole (dict/list) "
            "under their dotted prefix. Unset = expand every level."
        ),
    )
    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream asset keys for lineage",
    )
    group_name: Optional[str] = Field(
        default=None,
        description="Asset group for organization",
    )
    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', or None for unpartitioned",
    )

    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream DataFrame to the current date partition key.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )

    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )

    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b,customer_c'.",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Dimension name for the static axis in multi-partitioning, e.g. 'customer' or 'region'.",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream DataFrame to the current static partition dimension (e.g. 'customer_id').",
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "fires ONE query/call covering the whole backfill range (partition "
            "tokens reflect the full range, comma-joined for partition_key) "
            "rather than one call per partition. 'multi_run' launches one run "
            "per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when no "
            "partitioning is configured."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com']",
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'}",
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the Dagster catalog, e.g. ['snowflake', 'python']. Auto-inferred from component name if not set.",
    )
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am).",
    )
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage mapping: output column name → list of upstream column names it was derived from, e.g. {'revenue': ['price', 'quantity']}",
    )

    include_preview_metadata: bool = Field(
        default=False,
        description=(
            "Include a preview of the output data in metadata (first 5 rows "
            "as a markdown table). Used by builder UIs to render asset shape "
            "without warehouse access."
        ),
    )

    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows to include in the preview metadata when "
            "`include_preview_metadata` is True. For long DataFrames "
            "(>10x preview_rows), a random sample is used so the preview "
            "reflects the data distribution; otherwise head() is used."
        ),
    )

    retry_policy_max_retries: Optional[int] = Field(

        default=None,

        description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",

    )

    retry_policy_delay_seconds: Optional[int] = Field(

        default=None,

        description="Seconds between retries (default 1).",

    )

    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )



    description: Optional[str] = Field(
        default=None,
        description="Asset description shown in the Dagster catalog.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _numeric_initial_offset(cls, data):
        # YAML reads `initial_offset: 0` as a number; keep it as the text the field stores.
        if isinstance(data, dict) and isinstance(data.get("initial_offset"), (int, float)) and not isinstance(data.get("initial_offset"), bool):
            data = {**data, "initial_offset": str(data["initial_offset"])}
        return data

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Mongodb Reader', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        connection_string_literal = self.connection_string
        connection_string_env_var = self.connection_string_env_var
        resource_key = self.resource_key
        database = self.database
        collection = self.collection
        query = self.query
        projection = self.projection
        limit = self.limit
        sort_field = self.sort_field
        sort_direction = self.sort_direction
        offset_field = self.offset_field
        initial_offset = self.initial_offset
        offset_type = self.offset_type
        page_size = self.page_size
        flatten = self.flatten
        flatten_max_depth = self.flatten_max_depth
        deps = self.deps
        group_name = self.group_name

        if offset_field and self.partition_type:
            raise ValueError(
                "offset_field and partition_type are mutually exclusive on "
                "MongodbReaderComponent: get_latest_materialization_event() has no "
                "partition scoping in this Dagster version, so the stored high-water-mark "
                "would be shared across every partition instead of tracked per-partition."
            )

        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        partition_type = self.partition_type
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

        # Infer kinds from component name if not explicitly set
        _comp_name = "mongodb_reader"  # component directory name
        _kind_map = {
            "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
            "postgres": "postgres", "postgresql": "postgres", "mysql": "mysql",
            "s3": "s3", "adls": "azure", "azure": "azure", "gcs": "gcp",
            "google": "gcp", "databricks": "databricks", "dbt": "dbt",
            "kafka": "kafka", "mongodb": "mongodb", "redis": "redis",
            "neo4j": "neo4j", "elasticsearch": "elasticsearch", "pinecone": "pinecone",
            "chromadb": "chromadb", "pgvector": "postgres",
        }
        _inferred_kinds = self.kinds or []
        if not _inferred_kinds:
            _comp_lower = asset_name.lower()
            for keyword, kind in _kind_map.items():
                if keyword in _comp_lower:
                    _inferred_kinds.append(kind)
            if not _inferred_kinds:
                _inferred_kinds = ["python"]

        # Build combined tags: user tags + kind tags
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        # Build freshness policy
        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        owners = self.owners or []
        column_lineage = self.column_lineage if hasattr(self, 'column_lineage') else None


        # Build retry policy (auto-generated; opt-in via retry_policy_max_retries).


        _retry_policy = None


        if self.retry_policy_max_retries is not None:


            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]


            _retry_policy = RetryPolicy(


                max_retries=self.retry_policy_max_retries,


                delay=self.retry_policy_delay_seconds or 1,


                backoff=_backoff,


            )



        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        _query_template = query  # unsubstituted value; the asset body rebinds query per partition
        @asset(retry_policy=_retry_policy, backfill_policy=_backfill_policy_obj, required_resource_keys=({resource_key} if resource_key else None),
            key=AssetKey.from_user_string(asset_name),
            description=self.description or (f"MongoDB reader for {database}.{collection}"),
            partitions_def=partitions_def,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            deps=[AssetKey.from_user_string(d) for d in (deps or [])],
        )
        def mongodb_reader_asset(context: AssetExecutionContext) -> pd.DataFrame:
            nonlocal query
            tokens = _partition_vars(context)
            if tokens:
                context.log.info(f"Running for partition: {tokens['partition_key']}")
            query = _substitute_partition(_query_template, tokens)  # from the template, every call
            """Read documents from MongoDB collection and return as DataFrame."""
            if resource_key:
                client = getattr(context.resources, resource_key).get_client()
            else:
                try:
                    from pymongo import MongoClient
                except ImportError:
                    raise ImportError("pymongo required: pip install pymongo")

                if connection_string_literal:
                    conn = connection_string_literal
                elif connection_string_env_var and connection_string_env_var in os.environ:
                    conn = _require_env(connection_string_env_var)
                else:
                    raise EnvironmentError(f"Set either 'connection_string' or env var '{connection_string_env_var}'")
                client = MongoClient(conn)
            db = client[database]
            coll = db[collection]

            new_offset = None
            if offset_field:
                event = context.instance.get_latest_materialization_event(
                    AssetKey.from_user_string(asset_name)
                )
                prev_offset = None
                if event is not None and event.asset_materialization is not None:
                    md = event.asset_materialization.metadata.get(
                        "dagster_community_components/last_offset"
                    )
                    prev_offset = getattr(md, "value", None) if md is not None else None
                current_offset = _typed_offset(
                    prev_offset if prev_offset is not None else initial_offset, offset_type
                )

                context.log.info(
                    f"Incremental read on {database}.{collection} where "
                    f"{offset_field} > {current_offset!r} (page_size={page_size})"
                )

                docs: List[dict] = []
                while True:
                    page_filter = dict(query or {})
                    if current_offset is not None:
                        page_filter[offset_field] = {"$gt": current_offset}
                    page_cursor = (
                        coll.find(page_filter, projection or None)
                        .sort(offset_field, 1)
                        .limit(page_size)
                    )
                    page_docs = list(page_cursor)
                    if not page_docs:
                        break
                    docs.extend(page_docs)
                    current_offset = page_docs[-1][offset_field]
                    if len(page_docs) < page_size:
                        break
                new_offset = current_offset
                context.log.info(
                    f"Incremental read complete: {len(docs)} new document(s), "
                    f"new offset={new_offset!r}"
                )
            else:
                context.log.info(
                    f"Querying MongoDB {database}.{collection} with filter: {query}"
                )

                cursor = coll.find(query or {}, projection or None)
                if sort_field:
                    cursor = cursor.sort(sort_field, sort_direction)
                if limit:
                    cursor = cursor.limit(limit)

                docs = list(cursor)

            for doc in docs:
                doc["_id"] = str(doc.get("_id", ""))

            if flatten:
                docs = [_flatten_document(d, flatten_max_depth) for d in docs]
            df = pd.DataFrame(docs)
            context.log.info(f"Retrieved {len(df)} documents from {database}.{collection}")

            # Build column schema metadata
            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
            _col_schema = TableSchema(columns=[
                TableColumn(name=str(col), type=str(df.dtypes[col]))
                for col in df.columns
            ])
            _metadata = {
                "dagster/row_count": MetadataValue.int(len(df)),
                "dagster/column_schema": MetadataValue.table_schema(_col_schema),
            }
            if offset_field:
                _metadata["dagster_community_components/last_offset"] = MetadataValue.text(
                    _offset_text(new_offset)
                )
            # Use explicit lineage, or auto-infer passthrough columns at runtime
            _effective_lineage = column_lineage
            if not _effective_lineage:
                    _effective_lineage = {col.name: [col.name] for col in _col_schema.columns}
            if _effective_lineage:
                _upstream_key = None  # source component: no upstream asset (undefined `upstream_asset_key` here was a NameError on every run)
                if _upstream_key:
                    _lineage_deps = {}
                    for out_col, in_cols in _effective_lineage.items():
                        _lineage_deps[str(out_col)] = [
                            TableColumnDep(asset_key=_upstream_key, column_name=str(ic))
                            for ic in in_cols
                        ]
                    _metadata["dagster/column_lineage"] = MetadataValue.column_lineage(
                        TableColumnLineage(_lineage_deps)
                    )
            if include_preview and len(df) > 0:
                try:
                    _prev = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)
                    _metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
            context.add_output_metadata(_metadata)
            return df

        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[mongodb_reader_asset])


        return Definitions(assets=[mongodb_reader_asset], asset_checks=list(_schema_checks))


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat

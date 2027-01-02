"""Elasticsearch Reader Component.

Search and query an Elasticsearch index, returning matching documents as a
DataFrame. Supports query DSL, multi-match text search, and field filtering.
"""

import os
from dataclasses import dataclass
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
# metadata as text (MetadataValue.text), but a "range" query's gt comparison against a
# numeric field needs a real number, not its string form. Coerce int/float-looking
# strings back to their native type before building the filter; anything else (an ISO
# date string, etc.) is passed through unchanged, since auto-detecting those reliably
# isn't possible from a plain string alone -- documented as a known limitation.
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


def _es_typed_offset(value, offset_type):
    """The offset as offset_field's type: auto = number-looking text becomes a number."""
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
    return str(value)  # string / date: text (ISO 8601, epoch text, date math) passed as is


def _substitute_offset(query, offset):
    """query_mode='substitute': replace ${OFFSET} in the query's JSON text with the offset."""
    import json as _json

    text = _json.dumps(query)
    text = text.replace('"${OFFSET}"', _json.dumps(offset))
    text = text.replace("${OFFSET}", _json.dumps(str(offset))[1:-1])
    return _json.loads(text)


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


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class ElasticsearchReaderComponent(Component, Model, Resolvable):
    """Component for searching and querying an Elasticsearch index.

    Executes queries against an Elasticsearch index using either query DSL
    or simple text search, returning results as a DataFrame.

    Example:
        ```yaml
        type: dagster_community_components.ElasticsearchReaderComponent
        attributes:
          asset_name: es_search_results
          index_name: products
          search_text: "wireless headphones"
          search_fields: ["title", "description"]
          n_results: 50
          group_name: sources
        ```
    """

    asset_name: str = Field(description="Name of the asset to create")

    index_name: str = Field(description="Elasticsearch index to query")

    host: Optional[str] = Field(
        default=None,
        description="Elasticsearch URL (e.g., http://localhost:9200). Set this OR host_env_var.",
    )
    host_env_var: Optional[str] = Field(
        default="ELASTICSEARCH_URL",
        description="Env var with Elasticsearch URL. Defaults to ELASTICSEARCH_URL. Set this OR host.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Elasticsearch connection in this project (a elasticsearch_resource component). It fills in whichever of these are left empty: api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: Optional[str] = Field(
        default=None,
        description="Environment variable containing Elasticsearch API key (optional)",
        json_schema_extra={"ui:widget": "env_var"},
    )

    username_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the username for HTTP basic auth (set with password_env_var).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    password_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the password for HTTP basic auth (set with username_env_var).",
        json_schema_extra={"ui:widget": "env_var"},
    )

    query: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Elasticsearch query DSL (None = match_all)"
    )

    search_text: Optional[str] = Field(
        default=None,
        description="Simple text search string (uses multi_match query)"
    )

    search_fields: Optional[List[str]] = Field(
        default=None,
        description="Fields to search in for text search (None = all fields)"
    )

    n_results: int = Field(
        default=100,
        description="Maximum number of documents to return"
    )

    source_fields: Optional[List[str]] = Field(
        default=None,
        description="Fields to return in results (None = all fields)"
    )

    offset_field: Optional[str] = Field(
        default=None,
        description=(
            "Field to track as an incremental offset/high-water-mark for resumable, "
            "repeat-until-empty incremental reads (the StreamSets-origin pattern: read "
            "everything new since last run, across as many pages as it takes). When set, "
            "this asset reads every document where offset_field > the last stored offset, "
            "paginating via Elasticsearch's search_after (keyset pagination, sorted "
            "ascending by offset_field with _id as a tiebreaker -- not from/size, which "
            "is capped at a 10,000-result window) in batches of page_size until a page "
            "comes back with fewer than page_size hits, then stores the new "
            "high-water-mark for next run as this materialization's own output metadata "
            "(key 'dagster_community_components/last_offset') -- no separate state file, "
            "safe under ephemeral/serverless execution. Leave unset for the original "
            "single-query behavior (query/search_text + n_results, unchanged). Mutually "
            "exclusive with partition_type -- this version has no way to scope the "
            "stored high-water-mark to one partition, so combining the two would "
            "silently share one offset across every partition."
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
            "native type before being compared against offset_field with a range/gt "
            "query. Works correctly for numeric/epoch-timestamp offset fields; for a "
            "date-typed field set offset_type: date (the offset stays text, e.g. ISO 8601)."
        ),
    )
    query_mode: Literal["filter", "substitute"] = Field(
        default="filter",
        description=(
            "How offset_field narrows the query. 'filter' (default): a range filter "
            "offset_field > offset is added around query. 'substitute' (StreamSets Elasticsearch "
            "origin style): no filter is added; the text ${OFFSET} in query is replaced with the "
            "offset ('\"${OFFSET}\"' as a whole JSON value becomes the typed value, ${OFFSET} inside a "
            "longer string becomes its text). Needs query and initial_offset. Results are still "
            "sorted by offset_field and paged with search_after."
        ),
    )
    offset_type: Literal["auto", "number", "string", "date"] = Field(
        default="auto",
        description=(
            "Type of offset_field: auto (numbers if they look numeric, otherwise text -- unchanged), "
            "number, string, or date (the offset is kept as text, e.g. ISO 8601 or date math like "
            "now-1d, and never coerced to a number; see offset_date_format)."
        ),
    )
    offset_date_format: Optional[str] = Field(
        default=None,
        description=(
            "Date format passed as the range filter's 'format' when offset_type is date "
            "(e.g. strict_date_optional_time or epoch_millis). Unset = the field's mapping format."
        ),
    )
    page_size: int = Field(
        default=1000,
        description=(
            "Documents fetched per page when offset_field is set. Ignored when "
            "offset_field is unset (n_results is the cap for the original single-query "
            "behavior)."
        ),
    )

    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream asset keys for lineage"
    )

    group_name: Optional[str] = Field(
        default=None,
        description="Asset group for organization"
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
        return ComponentFormConfig(label='Elasticsearch Reader', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"api_key_env_var": "api_key_env_var"})
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        index_name = self.index_name
        host = self.host
        host_env_var = self.host_env_var
        api_key_env_var = self.api_key_env_var
        username_env_var = self.username_env_var
        password_env_var = self.password_env_var
        query_mode = self.query_mode
        offset_type = self.offset_type
        offset_date_format = self.offset_date_format
        query = self.query
        search_text = self.search_text
        search_fields = self.search_fields
        n_results = self.n_results
        source_fields = self.source_fields
        offset_field = self.offset_field
        initial_offset = self.initial_offset
        page_size = self.page_size
        deps = self.deps
        group_name = self.group_name

        if query_mode == "substitute" and offset_field and (not query or self.initial_offset is None):
            raise ValueError(
                "ElasticsearchReaderComponent: query_mode='substitute' needs query (containing ${OFFSET}) "
                "and initial_offset."
            )
        if bool(username_env_var) != bool(password_env_var):
            raise ValueError("ElasticsearchReaderComponent: set username_env_var and password_env_var together.")
        if offset_field and self.partition_type:
            raise ValueError(
                "offset_field and partition_type are mutually exclusive on "
                "ElasticsearchReaderComponent: get_latest_materialization_event() has no "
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
        _comp_name = "elasticsearch_reader"  # component directory name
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

        @asset(retry_policy=_retry_policy, backfill_policy=_backfill_policy_obj, 
            key=AssetKey.from_user_string(asset_name),
            description=self.description or (f"Elasticsearch query on index {index_name}"),
            partitions_def=partitions_def,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            deps=[AssetKey.from_user_string(d) for d in (deps or [])],
        )
        def elasticsearch_reader_asset(context: AssetExecutionContext) -> pd.DataFrame:
            nonlocal search_text
            tokens = _partition_vars(context)
            if tokens:
                context.log.info(f"Running for partition: {tokens['partition_key']}")
            search_text = _substitute_partition(search_text, tokens)
            """Query Elasticsearch index and return results as DataFrame."""
            try:
                from elasticsearch import Elasticsearch
            except ImportError:
                raise ImportError("elasticsearch is required: pip install elasticsearch")

            if host:
                resolved_host = host
            elif host_env_var and host_env_var in os.environ:
                resolved_host = _require_env(host_env_var)
            else:
                raise EnvironmentError(f"Set either 'host' or env var '{host_env_var}'")
            es_kwargs: Dict[str, Any] = {"hosts": [resolved_host]}
            if api_key_env_var:
                es_kwargs["api_key"] = _require_env(api_key_env_var)
            if username_env_var and password_env_var:
                es_kwargs["basic_auth"] = (_require_env(username_env_var), _require_env(password_env_var))

            es = Elasticsearch(**es_kwargs)

            def _base_query() -> Dict[str, Any]:
                if search_text:
                    return {
                        "multi_match": {
                            "query": search_text,
                            "fields": search_fields or ["*"],
                        }
                    }
                return (query or {"match_all": {}}).get("query", query or {"match_all": {}})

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
                current_offset = _es_typed_offset(
                    prev_offset if prev_offset is not None and prev_offset != "" else initial_offset, offset_type
                )

                context.log.info(
                    f"Incremental read on index '{index_name}' where {offset_field} > "
                    f"{current_offset!r} (page_size={page_size})"
                )

                base_q = _base_query()
                if query_mode == "substitute":
                    base_q = _substitute_offset(base_q, current_offset)
                rows: List[Dict[str, Any]] = []
                search_after = None
                while True:
                    if query_mode == "substitute":
                        page_query: Dict[str, Any] = base_q
                    else:
                        bool_q: Dict[str, Any] = {"must": [base_q]} if base_q else {"must": [{"match_all": {}}]}
                        if current_offset is not None:
                            _bounds: Dict[str, Any] = {"gt": current_offset}
                            if offset_type == "date" and offset_date_format:
                                _bounds["format"] = offset_date_format
                            bool_q["filter"] = [{"range": {offset_field: _bounds}}]
                        page_query = {"bool": bool_q}
                    page_kwargs: Dict[str, Any] = {
                        "index": index_name,
                        "body": {
                            "query": page_query,
                            "sort": [{offset_field: "asc"}, {"_id": "asc"}],
                        },
                        "size": page_size,
                    }
                    if source_fields:
                        page_kwargs["source"] = source_fields
                    if search_after is not None:
                        page_kwargs["body"]["search_after"] = search_after
                    resp = es.search(**page_kwargs)
                    hits = resp["hits"]["hits"]
                    if not hits:
                        break
                    rows.extend(
                        {"_id": hit["_id"], "_score": hit.get("_score"), **hit["_source"]}
                        for hit in hits
                    )
                    search_after = hits[-1]["sort"]
                    current_offset = hits[-1]["_source"].get(offset_field, current_offset)
                    if len(hits) < page_size:
                        break
                new_offset = current_offset
                df = pd.DataFrame(rows)
                context.log.info(
                    f"Incremental read complete: {len(df)} new document(s), "
                    f"new offset={new_offset!r}"
                )
            else:
                if search_text:
                    q: Dict[str, Any] = {"query": _base_query()}
                else:
                    q = query or {"query": {"match_all": {}}}

                context.log.info(f"Querying Elasticsearch index '{index_name}' for up to {n_results} results")

                search_kwargs: Dict[str, Any] = {
                    "index": index_name,
                    "body": q,
                    "size": n_results,
                }
                if source_fields:
                    search_kwargs["source"] = source_fields
                resp = es.search(**search_kwargs)

                rows = [
                    {"_id": hit["_id"], "_score": hit.get("_score"), **hit["_source"]}
                    for hit in resp["hits"]["hits"]
                ]
                df = pd.DataFrame(rows)

                total_hits = resp["hits"]["total"]["value"] if isinstance(resp["hits"]["total"], dict) else resp["hits"]["total"]
                context.log.info(f"Retrieved {len(df)} documents (total matches: {total_hits})")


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
                    str(new_offset) if new_offset is not None else ""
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


        _schema_checks = build_column_schema_change_checks(assets=[elasticsearch_reader_asset])


        return Definitions(assets=[elasticsearch_reader_asset], asset_checks=list(_schema_checks))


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

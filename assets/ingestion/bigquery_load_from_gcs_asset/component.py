"""BigQueryLoadFromGcsAssetComponent — load GCS files into a BigQuery table.

Wraps BigQuery's load-job API for the lake → warehouse step at the
start of an ELT pipeline. Supports parquet, CSV, JSONL, AVRO, ORC.

Auto-detects schema by default (BQ does it natively for parquet/avro/orc;
detects column types from headers for CSV/JSON). Provide an explicit
schema for production use to lock down types and ordering.

Returns a small DataFrame with the destination table's resulting size,
row count, and bytes-loaded for downstream lineage / cost reporting.
"""

import json
import os
from typing import Any, Dict, List, Literal, Optional

import pandas as pd

from dagster import (
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    Failure,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field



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


# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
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
# END partitions-def builder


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


# BEGIN google sign-in (inlined per component; keep copies identical, see tests/test_google_sign_in.py)
def _google_key(component):
    """The key's own settings when they are at hand, otherwise {}: a project opens without the key, and the run signs in."""
    import json
    import os

    if component.credentials:
        return dict(component.credentials)
    try:
        with open(component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS") or "", encoding="utf-8") as f:
            found = json.load(f)
    except (OSError, ValueError):
        return {}
    return found if isinstance(found, dict) else {}


def _google_credentials(component, key, scopes=None):
    """Sign in to Google when the step runs: with the key, or the way this computer is signed in (a service account
    attached to the machine or pod, workload identity, `gcloud auth application-default login`)."""
    import os

    asked = {"scopes": scopes} if scopes else {}
    path = component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not key and path:
        raise ValueError(f"The Google key file {path!r} isn't there, or isn't a key.")
    if key and key.get("type", "service_account") == "service_account":
        from google.oauth2 import service_account

        signed_in, project = service_account.Credentials.from_service_account_info(key, **asked), key.get("project_id")
    elif key:  # what gcloud and workload identity write
        import google.auth

        signed_in, project = google.auth.load_credentials_from_dict(key, **asked)
    else:
        import google.auth
        from google.auth.exceptions import DefaultCredentialsError

        try:
            signed_in, project = google.auth.default(**asked)
        except DefaultCredentialsError as e:
            raise ValueError(
                "Not signed in to Google: set credentials or credentials_path, pick a connection whose key variable is set, "
                "set GOOGLE_APPLICATION_CREDENTIALS, or run where Google already knows the computer."
            ) from e
    if "project_id" in type(component).model_fields and not component.project_id and not (key or {}).get("project_id"):
        raise ValueError(f"Set project_id{f' (this sign-in belongs to {project!r})' if project else ''}: the key doesn't say which Google Cloud project to use.")
    return signed_in
# END google sign-in


def _make_external_table(component, bigquery, client, table_id, source_uris, source_format, columns, hive):
    """(Re)make the external table. An ordinary table of that name holds rows of its own, so it is never replaced."""
    from google.api_core.exceptions import NotFound

    ext = bigquery.ExternalConfig(source_format)
    ext.source_uris = source_uris
    ext.autodetect = columns is None
    ext.ignore_unknown_values = component.ignore_unknown_values
    if component.max_bad_records:
        ext.max_bad_records = component.max_bad_records
    if component.format == "geojson":
        ext._properties["jsonExtension"] = "GEOJSON"  # the client has no property for it on external tables
    if component.format == "csv":
        csv = ext.csv_options
        for name, value in (
            ("skip_leading_rows", component.skip_leading_rows), ("field_delimiter", component.csv_field_delimiter), ("quote_character", component.csv_quote),
            ("allow_quoted_newlines", component.csv_allow_quoted_newlines or None), ("allow_jagged_rows", component.csv_allow_jagged_rows or None),
            ("null_markers", [component.csv_null_marker] if component.csv_null_marker is not None else None), ("encoding", component.csv_encoding),
        ):
            if value is not None:
                setattr(csv, name, value)
    if hive is not None:
        hive.require_partition_filter = component.require_partition_filter
        ext.hive_partitioning = hive
    try:
        there = client.get_table(table_id)
    except NotFound:
        there = None
    if there is not None:
        if there.table_type != "EXTERNAL":
            raise Failure(description=f"{table_id} is already there as a {str(there.table_type).lower()}, with rows of its own. It is left alone: give the external table another name, or remove that one yourself.")
        client.delete_table(table_id, not_found_ok=True)
    table = bigquery.Table(table_id, schema=columns)
    table.external_data_configuration = ext
    return client.create_table(table)


class BigQueryLoadFromGcsAssetComponent(Component, Model, Resolvable):
    """Load one or more GCS objects into a BigQuery table — the lake → warehouse step."""

    asset_name: str = Field(description="Output asset name.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a BigQuery connection in this project (a bigquery_resource component). It fills in whichever of these are left empty: credentials, location.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    credentials: Optional[Dict[str, Any]] = Field(default=None)
    credentials_path: Optional[str] = Field(default=None, description="Left empty: GOOGLE_APPLICATION_CREDENTIALS, then however this computer is signed in to Google.")

    project_id: Optional[str] = Field(default=None, description="Billing project. Defaults to the SA's project.")
    location: Optional[str] = Field(default=None, description="BQ location. Default: auto-detect.")

    source_uris: List[str] = Field(
        description="One or more GCS URIs (glob/wildcard supported), e.g. ['gs://bucket/landing/*.parquet'].",
    )
    destination_table_id: str = Field(
        description="Fully-qualified destination, e.g. `my-project.raw.events`.",
    )
    format: Literal["parquet", "csv", "json", "newline_delimited_json", "geojson", "avro", "orc"] = Field(
        default="parquet",
    )
    write_disposition: Literal["WRITE_TRUNCATE", "WRITE_APPEND", "WRITE_EMPTY"] = Field(
        default="WRITE_TRUNCATE",
        description="WRITE_TRUNCATE replaces table contents; WRITE_APPEND adds rows; WRITE_EMPTY fails if table has rows.",
    )
    create_disposition: Literal["CREATE_IF_NEEDED", "CREATE_NEVER"] = Field(
        default="CREATE_IF_NEEDED",
    )

    autodetect: bool = Field(
        default=True,
        description="Let BQ auto-detect the schema. Turn off and give `table_schema` to set them yourself.",
    )
    table_schema: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="The table's columns, as a list of {name, type, mode, description, fields}. Only name and type are needed; `fields` holds the columns inside a RECORD. Used when autodetect is off.",
    )

    # CSV-only options
    skip_leading_rows: Optional[int] = Field(default=None, description="CSV-only: skip N header rows.")
    csv_field_delimiter: Optional[str] = Field(default=None, description="CSV-only: field delimiter.")
    csv_quote: Optional[str] = Field(default=None, description="CSV-only: quote char.")
    csv_allow_quoted_newlines: bool = Field(default=False, description="CSV-only: a quoted value may run over several lines.")
    csv_allow_jagged_rows: bool = Field(default=False, description="CSV-only: rows may leave out their last columns.")
    csv_null_marker: Optional[str] = Field(default=None, description="CSV-only: the text that stands for an empty value, e.g. 'NULL'.")
    csv_encoding: Optional[str] = Field(default=None, description="CSV-only: how the file's letters are written, e.g. 'ISO-8859-1' (default UTF-8).")
    ignore_unknown_values: bool = Field(default=False, description="Skip values that have no column in the table, instead of failing.")
    max_bad_records: int = Field(default=0, description="How many rows may be unreadable before the load fails.")
    schema_update_options: Optional[List[Literal["ALLOW_FIELD_ADDITION", "ALLOW_FIELD_RELAXATION"]]] = Field(
        default=None, description="Changes a load may make to the table's columns: add new ones, or make required ones optional.",
    )

    external_table: bool = Field(
        default=False,
        description="Leave the files where they are: the run makes a BigQuery external table that reads them from Cloud Storage at each query. A rerun replaces that table, never an ordinary one. Loading settings (write_disposition, create_disposition, schema_update_options, clustering) don't apply.",
    )
    hive_partition_prefix: Optional[str] = Field(
        default=None,
        description="When folders hold values, such as day=2026-01-05: the part of the address before them, e.g. 'gs://bucket/orders/'. Each becomes a column. Give the types too with {day:DATE}, e.g. 'gs://bucket/orders/{day:DATE}/' (hive_partition_mode CUSTOM).",
    )
    hive_partition_mode: Literal["AUTO", "STRINGS", "CUSTOM"] = Field(
        default="AUTO", description="How the folder values get their type: AUTO guesses, STRINGS keeps text, CUSTOM takes the types written in hive_partition_prefix.",
    )
    require_partition_filter: bool = Field(
        default=False, description="External tables with hive_partition_prefix: refuse queries that don't filter on a folder value, so nobody reads every file by accident.",
    )
    create_dataset: bool = Field(default=False, description="Make the destination's dataset when it doesn't exist yet, in `location`.")
    post_sql: Optional[str] = Field(
        default=None, description="A SQL statement to run in BigQuery afterwards, e.g. SELECT * FROM my_dataset.orders LIMIT 1 to prove an external table can read its files.",
    )

    # Partitioning + clustering on the destination TABLE (BigQuery time partitioning; not Dagster partitions)
    table_partition_field: Optional[str] = Field(
        default=None,
        description="BigQuery table partitioning: the date/timestamp column to partition the destination TABLE by. Unrelated to Dagster partitions.",
    )
    table_partition_type: Optional[Literal["DAY", "HOUR", "MONTH", "YEAR"]] = Field(
        default=None,
        description="BigQuery table partitioning: the granularity (DAY, HOUR, MONTH, YEAR) for table_partition_field.",
    )
    cluster_fields: Optional[List[str]] = Field(default=None, description="Columns to cluster on (max 4).")

    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in the source files and the destination table (e.g. gs://bucket/{partition_key}/*.csv, or my_dataset.events${partition_id} to replace only that period of a partitioned table).",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")

    deps: Optional[List[str]] = Field(default=None)
    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Useful for transient errors like network glitches or rate limits.",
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

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _renamed_table_partition_fields(cls, data):
        """`partition_field` / `partition_type` were renamed `table_partition_*`: they configure the BigQuery TABLE's own
        partitioning, not a Dagster partition. The old names still work, with a DeprecationWarning."""
        if not isinstance(data, dict):
            return data
        data = dict(data)
        for old, new in (("partition_field", "table_partition_field"), ("partition_type", "table_partition_type")):
            if old not in data or (old == "partition_type" and data[old] not in ("DAY", "HOUR", "MONTH", "YEAR")):
                continue  # 'daily', 'monthly' ...: Dagster partitions
            if new in data:
                raise ValueError(f"set {new}, not both {old} and {new} ({old} is its old name)")
            import warnings

            warnings.warn(
                f"`{old}` was renamed `{new}`: it configures the BigQuery table's own partitioning, not a Dagster "
                "partition. The old name still works for now.",
                DeprecationWarning,
                stacklevel=2,
            )
            data[new] = data.pop(old)
        return data

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners'), csv=('partition_values',), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Big Query Load From Gcs Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"credentials": "$gcp_credentials_env_var", "location": "location"})
        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
                # calculate_delay(): backoff=None returns the constant base_delay on every
                # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
                # Backoff[...] raised a real KeyError before this fix).
                backoff=(None if (self.retry_policy_backoff or "fixed").lower() == "fixed" else Backoff[(self.retry_policy_backoff or "fixed").upper()]),
            )

        creds_dict = _google_key(self)

        asset_name = self.asset_name
        project_id = self.project_id or creds_dict.get("project_id")
        location = self.location
        uris, table = list(self.source_uris), self.destination_table_id
        in_format = self.format
        write_disposition = self.write_disposition
        create_disposition = self.create_disposition
        autodetect = self.autodetect
        schema_def = self.table_schema
        skip_leading_rows = self.skip_leading_rows
        csv_field_delimiter = self.csv_field_delimiter
        csv_quote = self.csv_quote
        csv_allow_quoted_newlines = self.csv_allow_quoted_newlines
        table_partition_field = self.table_partition_field
        table_partition_type = self.table_partition_type
        cluster_fields = self.cluster_fields
        more = {
            "ignore_unknown_values": self.ignore_unknown_values or None,
            "max_bad_records": self.max_bad_records or None,
            "schema_update_options": self.schema_update_options or None,
        }
        if in_format == "csv":
            more.update(allow_jagged_rows=self.csv_allow_jagged_rows or None, null_marker=self.csv_null_marker, encoding=self.csv_encoding)

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"GCS → BQ load: {table}",
            group_name=self.group_name,
            kinds={"bigquery", "gcs", "load"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
        )
        def _asset(context: AssetExecutionContext):
            try:
                from google.cloud import bigquery
            except ImportError:
                raise ImportError("pip install google-cloud-bigquery google-auth")

            sa_creds = _google_credentials(self, creds_dict)
            bq = bigquery.Client(credentials=sa_creds, project=project_id, location=location)

            parts = _partition_vars(context)
            if "partition_start" in parts:  # the name BigQuery gives that period in a partitioned table
                digits = {"HOUR": 10, "MONTH": 6, "YEAR": 4}.get(table_partition_type, 8)
                parts["partition_id"] = "".join(ch for ch in parts["partition_start"] if ch.isdigit())[:digits]
            source_uris, destination_table_id = _substitute_partition(uris, parts), _substitute_partition(table, parts)

            if self.create_dataset:
                target = bigquery.TableReference.from_string(destination_table_id, default_project=bq.project)
                dataset = bigquery.Dataset(f"{target.project}.{target.dataset_id}")
                if location:
                    dataset.location = location
                bq.create_dataset(dataset, exists_ok=True)

            hive = None
            if self.hive_partition_prefix:
                hive = bigquery.HivePartitioningOptions()
                hive.mode = self.hive_partition_mode
                hive.source_uri_prefix = self.hive_partition_prefix if self.hive_partition_mode == "CUSTOM" else _substitute_partition(self.hive_partition_prefix, parts)

            bq_format_map = {
                "geojson":                 bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
                "parquet":                 bigquery.SourceFormat.PARQUET,
                "csv":                     bigquery.SourceFormat.CSV,
                "json":                    bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
                "newline_delimited_json":  bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
                "avro":                    bigquery.SourceFormat.AVRO,
                "orc":                     bigquery.SourceFormat.ORC,
            }
            columns = None
            if schema_def is not None and not autodetect:
                columns = [bigquery.SchemaField.from_api_repr({"mode": "NULLABLE", **column}) for column in schema_def]

            if self.external_table:
                made = _make_external_table(self, bigquery, bq, destination_table_id, source_uris, bq_format_map[in_format], columns, hive)
                context.log.info(f"External table {destination_table_id} reads {source_uris} ({in_format})")
                if self.post_sql:
                    bq.query(_substitute_partition(self.post_sql, parts)).result()
                names = [field.name for field in made.schema or []]
                return Output(
                    value=pd.DataFrame([{"destination_table_id": destination_table_id, "source_uris": source_uris, "format": in_format, "columns": names}]),
                    metadata={
                        "destination_table_id": MetadataValue.text(destination_table_id),
                        "source_uris": MetadataValue.json(source_uris),
                        "columns": MetadataValue.json(names),
                    },
                )

            cfg = bigquery.LoadJobConfig(
                source_format=bq_format_map[in_format],
                write_disposition=write_disposition,
                create_disposition=create_disposition,
                autodetect=autodetect,
            )
            if columns is not None:
                cfg.schema = columns
            if hive is not None:
                cfg.hive_partitioning = hive
            if in_format == "geojson":
                cfg.json_extension = "GEOJSON"
            if in_format == "csv":
                if skip_leading_rows is not None:
                    cfg.skip_leading_rows = skip_leading_rows
                if csv_field_delimiter:
                    cfg.field_delimiter = csv_field_delimiter
                if csv_quote is not None:
                    cfg.quote_character = csv_quote
                if csv_allow_quoted_newlines:
                    cfg.allow_quoted_newlines = True
            if table_partition_field and table_partition_type:
                cfg.time_partitioning = bigquery.TimePartitioning(
                    type_=table_partition_type,
                    field=table_partition_field,
                )
            if cluster_fields:
                cfg.clustering_fields = cluster_fields

            for name, value in more.items():
                if value is not None:
                    setattr(cfg, name, value)

            if parts and destination_table_id == table and write_disposition == "WRITE_TRUNCATE":
                context.log.warning(
                    f"Each partition's run replaces all of {table}. To replace only its own period, write to "
                    f"{table}${{partition_id}} (with table_partition_field and table_partition_type set)."
                )
            context.log.info(f"BQ load {source_uris} → {destination_table_id} ({in_format})")
            try:
                job = bq.load_table_from_uri(
                    source_uris=source_uris,
                    destination=destination_table_id,
                    job_config=cfg,
                )
                job.result()
            except Exception as e:
                err_str = str(e)
                if "403" in err_str and "does not have" in err_str.lower():
                    sa = creds_dict.get("client_email", "<sa>")
                    context.log.error(
                        f"Load failed: SA {sa!r} needs roles/bigquery.dataEditor on the "
                        f"destination dataset + roles/bigquery.jobUser on the project + "
                        f"roles/storage.objectViewer on the source bucket."
                    )
                raise

            if self.post_sql:
                bq.query(_substitute_partition(self.post_sql, parts)).result()

            # Inspect resulting table.
            t = bq.get_table(destination_table_id.split("$")[0])
            row = {
                "destination_table_id": destination_table_id,
                "source_uris":          source_uris,
                "format":               in_format,
                "rows_loaded":          int(job.output_rows or 0),
                "table_row_count":      int(t.num_rows or 0),
                "table_size_bytes":     int(t.num_bytes or 0),
                "input_files":          int(job.input_files or 0),
                "bytes_loaded":         int(job.input_file_bytes or 0),
            }
            df = pd.DataFrame([row])
            md = {
                "destination_table_id": MetadataValue.text(destination_table_id),
                "source_uris":          MetadataValue.json(source_uris),
                "rows_loaded":          MetadataValue.int(row["rows_loaded"]),
                "table_row_count":      MetadataValue.int(row["table_row_count"]),
                "table_size_bytes":     MetadataValue.int(row["table_size_bytes"]),
                "input_files":          MetadataValue.int(row["input_files"]),
                "bytes_loaded":         MetadataValue.int(row["bytes_loaded"]),
                "preview":              MetadataValue.md(df.to_markdown(index=False) or ""),
            }
            return Output(value=df, metadata=md)

        return Definitions(assets=[_asset])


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

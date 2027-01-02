"""DataframeFromCsv Component.

Read a CSV file and output a DataFrame. Supports environment variable substitution
in the file path for flexible deployment configuration.
"""
import os
from typing import Any, Dict, List, Literal, Optional, Union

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


# BEGIN bucket login (inlined per component; keep copies identical, see tests/test_bucket_connections.py)
import contextvars  # noqa: E402

_BUCKET_LOGIN = contextvars.ContextVar("bucket_login", default=None)


def _bucket_login(connection) -> dict:
    """How to open the buckets of a connection: {"protocols": the URLs it is for, "options": what fsspec's driver takes}."""
    import json
    import os

    def get(name):
        """A setting of the connection, or the variable its `<name>_env_var` names."""
        value = getattr(connection, name, None)
        variable = None if value else getattr(connection, f"{name}_env_var", None)
        if variable:
            value = os.environ.get(variable)
            if not value:
                raise ValueError(f"The bucket connection reads {name} from {variable!r}, which is not set.")
        return value or None

    def filled(**options):
        return {k: v for k, v in options.items() if v not in (None, "", {})}

    has = lambda *names: any(hasattr(connection, n) for n in names)  # noqa: E731
    if has("storage_options"):  # a connection of one's own
        own = connection.storage_options
        return {"protocols": None, "options": dict((own() if callable(own) else own) or {})}
    # The address of a store goes into client_kwargs: s3fs before 2023.9 takes it nowhere else.
    if has("access_key") and has("endpoint"):  # MinIO
        address = connection.endpoint if "://" in connection.endpoint else f"{'https' if connection.secure else 'http'}://{connection.endpoint}"
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("access_key"), secret=get("secret_key"), client_kwargs={"endpoint_url": address}, config_kwargs={"s3": {"addressing_style": "path"}})}
    if has("aws_access_key_id", "aws_access_key_id_env_var"):
        style = getattr(connection, "addressing_style", None)
        client = filled(endpoint_url=get("endpoint_url"), region_name=get("region_name"), verify=getattr(connection, "verify", None))
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("aws_access_key_id"), secret=get("aws_secret_access_key"), token=get("aws_session_token"), profile=get("profile_name"),
            client_kwargs=client, anon=getattr(connection, "use_unsigned_session", None) or None,
            use_ssl=False if getattr(connection, "use_ssl", True) is False else None,
            config_kwargs={"s3": {"addressing_style": style}} if style and style != "auto" else None)}
    if has("storage_account_name", "storage_account"):  # Azure: the first way that is filled in, as the connection itself does
        account = get("storage_account_name") or getattr(connection, "storage_account", None)
        if get("connection_string"):
            options = {"connection_string": get("connection_string")}
        elif get("account_key"):
            options = {"account_name": account, "account_key": get("account_key")}
        elif get("sas_token"):
            options = {"account_name": account, "sas_token": get("sas_token")}
        elif get("tenant_id") and get("client_id") and get("client_secret"):
            options = {"account_name": account, "tenant_id": get("tenant_id"), "client_id": get("client_id"), "client_secret": get("client_secret")}
        else:
            options = {"account_name": account, "anon": False}  # this machine's own sign-in
        return {"protocols": ("abfs", "abfss", "az", "adl"), "options": options}
    if has("gcp_credentials", "credentials_env_var", "project"):  # a key's JSON, or the path of its file
        key = getattr(connection, "gcp_credentials", None) or get("credentials")
        return {"protocols": ("gs", "gcs"), "options": filled(
            project=get("project"), token=json.loads(key) if key and key.lstrip().startswith("{") else key)}
    raise TypeError(f"bucket_resource_key: {type(connection).__name__} is not a connection to a bucket. Choose one for S3, MinIO, Google Cloud "
                    "Storage or Azure, or give yours a storage_options() that returns what fsspec's driver takes.")


def _sign_in_to_buckets(context, resource_key) -> None:
    """Whatever opens a bucket starts with this, so it never keeps the sign-in of another component."""
    login = None
    if resource_key:
        # An op gets the client of some connections (dagster-aws, dagster-gcp) in their place: the connection itself is kept beside it.
        kept = getattr(context.resources, "original_resource_dict", None) or {}
        login = _bucket_login(kept.get(resource_key) or getattr(context.resources, resource_key))
    _BUCKET_LOGIN.set(login)


def _bucket_options(url: str) -> dict:
    login = _BUCKET_LOGIN.get()
    return login["options"] if login and (login["protocols"] is None or url.split("://", 1)[0] in login["protocols"]) else {}


def _open_bucket(url: str):
    """fsspec's (filesystem, path) of a bucket URL. Drivers remember listings, and other machines write here too."""
    import fsspec

    fs, path = fsspec.core.url_to_fs(url, **_bucket_options(url))
    fs.invalidate_cache()
    return fs, path
# END bucket login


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


# BEGIN file-name-field helper (inlined per file reader; keep copies identical)
def _file_name_value(path, fmt):
    """The source file's name as Alteryx 'Output File Name as Field' gives it: full_path (absolute
    for a local file), name (with extension) or stem (without extension)."""
    import os as _os

    path = _os.fspath(path) if not isinstance(path, str) else path
    if fmt == "full_path":
        return path if "://" in path else _os.path.abspath(path)
    name = path[max(path.rfind("/"), path.rfind("\\")) + 1:]
    if fmt == "name":
        return name
    if fmt == "stem":
        return _os.path.splitext(name)[0]
    raise ValueError(f"file_name_format must be full_path, name or stem (got {fmt!r}).")
# END file-name-field helper


class DataframeFromCsvComponent(Component, Model, Resolvable):
    """Read a CSV file and output a DataFrame."""

    asset_name: str = Field(description="Output Dagster asset name")
    file_path: str = Field(
        description=(
            "Path to CSV file, on this machine or in cloud storage (s3://, gs://, az://). A wildcard reads every file it matches, e.g. "
            "s3://my-bucket/orders/*.csv. Supports env var substitution, e.g. ${DATA_DIR}/file.csv"
        )
    )
    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. file_path is in a bucket of that kind. Default: the machine's own sign-in.")
    delimiter: str = Field(
        default="auto",
        description=(
            "Column delimiter character. Default `auto` uses csv.Sniffer on the "
            "first 4 KB to detect , ; | tab. Pass an explicit char to skip the sniff."
        ),
    )
    encoding: str = Field(
        default="auto",
        description=(
            "File encoding. Default `auto` sniffs the first 4 KB with "
            "charset-normalizer and picks the most likely encoding (handles "
            "UTF-8-with-BOM, Windows-1252, ISO-8859-1, UTF-16, etc.). Pass an "
            "explicit name like 'utf-8' / 'cp1252' / 'latin-1' to skip the sniff."
        ),
    )
    parse_dates: Optional[List[str]] = Field(
        default=None, description="Columns to parse as dates"
    )
    dtype: Optional[Dict[str, str]] = Field(
        default=None, description="Column dtype overrides, e.g. {id: str, amount: float}"
    )
    skiprows: Optional[int] = Field(
        default=None, description="Number of rows to skip at the start of the file"
    )
    nrows: Optional[int] = Field(default=None, description="Maximum number of rows to read")
    add_filename_column: bool = Field(
        default=False,
        description=(
            "If True, add a column to the output containing the source file's "
            "basename. Useful when reading a glob pattern that matches multiple "
            "files and downstream needs to identify which file each row came from."
        ),
    )
    filename_column_name: Union[str, int] = Field(
        default="FileName",
        description="Name of the auto-added filename column (only used when add_filename_column=True).",
    )
    filename_strip_extension: bool = Field(
        default=False,
        description=(
            "If True, the auto-added filename column contains the basename "
            "WITHOUT extension (e.g. `bodies_karts` instead of `bodies_karts.csv`). "
            "Matches Alteryx's Input Data 'Output File Name as Field' semantics. "
            "Only meaningful when add_filename_column=True."
        ),
    )
    file_name_field: Optional[str] = Field(
        default=None,
        description=(
            "Add a column with this name holding the source file's name (Alteryx 'Output File Name "
            "as Field'); file_name_format sets its form. Default unset: no column."
        ),
    )
    file_name_format: Literal["full_path", "name", "stem"] = Field(
        default="name",
        description=(
            "With file_name_field: full_path (absolute path), name (default, file name with "
            "extension) or stem (file name without extension)."
        ),
    )
    has_header: bool = Field(
        default=True,
        description=(
            "true (default): the first line holds the column names. false: every line is data and "
            "the columns are named Field_1..Field_n (Alteryx 'First Row Contains Field Names' "
            "unchecked); dtype / parse_dates may then name Field_<n> columns."
        ),
    )
    read_mode: Literal["delimited", "lines"] = Field(
        default="delimited",
        description=(
            "delimited (default): parse columns. lines: one row per line in a single text column, "
            "each line kept as is (no splitting, quoting or trimming), as Alteryx reads a file with "
            "delimiter \\0. With has_header the first line is the column name."
        ),
    )
    line_column_name: Optional[str] = Field(
        default=None,
        description=(
            "read_mode lines: name of the text column. Default: the first line when has_header is "
            "true, else Field_1."
        ),
    )
    sinks: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Optional list of sinks that write the loaded DataFrame to a warehouse "
            "table via an existing Dagster resource, in addition to returning the "
            "DataFrame -- skips needing a separate downstream writer asset. Each: "
            "{kind: table, resource_key: <name>, table: <name>, schema: <optional>, "
            "if_exists: append|replace, mode: upsert_on_match, match: [col, col]}. "
            "mode:upsert_on_match gives partition-rewrite idempotency (DELETE-then-"
            "INSERT keyed by match, in a transaction). Auto-detects DuckDB "
            ".register() fast path; falls back to SQLAlchemy for postgres/"
            "snowflake/bigquery/mysql/mssql. The resource named by resource_key "
            "must already be configured elsewhere in the project (e.g. a "
            "snowflake_resource or postgres_resource component instance)."
        ),
    )
    on_missing_file: Literal["empty", "fail"] = Field(
        default="empty",
        description=(
            "When no file matches file_path: 'empty' (default) returns an empty DataFrame and "
            "logs a warning; 'fail' fails the run (Alteryx Input Data errors on a missing file)."
        ),
    )
    keep_default_na: bool = Field(
        default=True,
        description=(
            "true (default): pandas' default null markers ('', 'NA', 'NULL', 'NaN', ...) become "
            "null. false: cells are kept as written, so an empty cell stays an empty string "
            "(Alteryx keeps empty strings)."
        ),
    )
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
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


    description: Optional[str] = Field(
        default=None,
        description="Asset description shown in the Dagster catalog.",
    )

    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys (no data passed at runtime).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @classmethod
    def get_description(cls) -> str:
        return "Read a CSV file and output a DataFrame."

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


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dataframe From Csv', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        file_path = self.file_path
        delimiter = self.delimiter
        encoding = self.encoding
        parse_dates = self.parse_dates
        dtype = self.dtype
        skiprows = self.skiprows
        nrows = self.nrows
        on_missing_file = self.on_missing_file
        keep_default_na = self.keep_default_na
        # file_name_field / file_name_format (all readers) win over the older add_filename_column trio.
        if self.file_name_field:
            add_filename_column, filename_column_name, _fn_format = True, self.file_name_field, self.file_name_format
        else:
            add_filename_column = self.add_filename_column
            filename_column_name = self.filename_column_name
            _fn_format = "stem" if self.filename_strip_extension else "name"
        has_header = self.has_header
        read_mode = self.read_mode
        line_column_name = self.line_column_name

        def _field_n(key):
            """Field_<n> -> the 0-based position pandas uses for a header-less file."""
            import re as _re

            m = _re.fullmatch(r"Field_(\d+)", str(key))
            return int(m.group(1)) - 1 if m else key
        group_name = self.group_name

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
        _comp_name = "dataframe_from_csv"  # component directory name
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

        sinks = self.sinks or []
        # Compute required_resource_keys from sinks -- Dagster wires only what
        # we declare, so this must reflect every `resource_key` we call into.
        required_resource_keys: set = {self.bucket_resource_key} if self.bucket_resource_key else set()
        for _sink in sinks:
            _rk = _sink.get("resource_key")
            if _rk:
                required_resource_keys.add(_rk)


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
            partitions_def=partitions_def,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
group_name=group_name,
            description=self.description or (DataframeFromCsvComponent.get_description()),
            required_resource_keys=required_resource_keys or None,
        )
        def _asset(context: AssetExecutionContext) -> pd.DataFrame:
            nonlocal file_path
            tokens = _partition_vars(context)
            if tokens:
                context.log.info(f"Running for partition: {tokens['partition_key']}")
            file_path = _substitute_partition(file_path, tokens)
            resolved_path = os.path.expandvars(file_path)
            context.log.info(f"Reading CSV from {resolved_path}")

            # Expand glob patterns: file_path may be a wildcard like
            # `\dir\*.csv`. Concatenate matching files;
            # if zero matches, fall back to empty frame so downstream chain
            # still resolves. Try the literal path first (test stubs sometimes
            # have `*` in the filename).
            import glob as _glob
            _addresses: dict = {}  # where each one brought from a bucket came from
            if "://" in resolved_path:
                import tempfile as _tempfile

                _sign_in_to_buckets(context, self.bucket_resource_key)
                _fs, _there = _open_bucket(resolved_path)
                if any(_c in _there for _c in ("*", "?", "[")) and not _fs.isfile(_there):
                    _found = sorted(p for p in _fs.glob(_there) if not _fs.isdir(p))
                else:
                    _found = [_there] if _fs.isfile(_there) else []
                _brought = _tempfile.TemporaryDirectory(prefix="dataframe_from_csv_", ignore_cleanup_errors=True)  # gone with the run
                for _n, _p in enumerate(_found):
                    _to = os.path.join(_brought.name, f"{_n}.csv")
                    _fs.get_file(_p, _to)
                    _addresses[_to] = f"{resolved_path.split('://', 1)[0]}://{_p.lstrip('/')}"
                _candidates = list(_addresses)
            elif os.path.exists(resolved_path):
                _candidates = [resolved_path]
            elif any(_c in resolved_path for _c in ("*", "?", "[")):
                _candidates = _glob.glob(resolved_path)
            else:
                _candidates = [resolved_path]
            # Encoding resolution: `auto` (default) sniffs the file's first
            # 4 KB with charset-normalizer and uses the best match. An
            # explicit encoding string skips sniffing. Either way, fall
            # back through utf-8-sig (strips BOM) → cp1252 → latin-1 so a
            # wrong sniff or surprise encoding still reads.
            def _sniff_encoding(path: str) -> Optional[str]:
                try:
                    from charset_normalizer import from_path
                    _results = from_path(path)
                    best = _results.best()
                    if best is not None:
                        enc = best.encoding
                        # Normalize charset-normalizer's names to pandas-known.
                        if enc and enc.lower() == "utf_8":
                            return "utf-8-sig"
                        return enc
                except Exception:
                    return None
                return None

            def _sniff_delimiter(path: str, enc: str) -> Optional[str]:
                try:
                    import csv as _csv
                    with open(path, "r", encoding=enc, errors="replace") as _fh:
                        sample = _fh.read(4096)
                    if not sample:
                        return None
                    return _csv.Sniffer().sniff(sample, delimiters=",;\t|").delimiter
                except Exception:
                    return None

            def _read_one(path: str):
                _user_enc = (encoding or "auto").strip()
                if _user_enc.lower() == "auto":
                    _detected = _sniff_encoding(path)
                    _user_enc = _detected or "utf-8-sig"
                    context.log.info(
                        f"dataframe_from_csv: sniffed encoding={_user_enc!r} for {path}"
                    )
                _user_delim = (delimiter or "auto").strip() if isinstance(delimiter, str) else delimiter
                if isinstance(_user_delim, str) and _user_delim.lower() == "auto":
                    _detected_delim = _sniff_delimiter(path, _user_enc)
                    if _detected_delim:
                        _user_delim = _detected_delim
                        context.log.info(
                            f"dataframe_from_csv: sniffed delimiter={_user_delim!r} for {path}"
                        )
                    else:
                        _user_delim = ","
                # Prefer `utf-8-sig` over plain `utf-8` to handle BOM.
                if _user_enc.lower() in ("utf-8", "utf8"):
                    _encodings = ["utf-8-sig", "utf-8"]
                else:
                    _encodings = [_user_enc, "utf-8-sig"]
                for _fallback in ("cp1252", "latin-1"):
                    if _fallback not in _encodings:
                        _encodings.append(_fallback)
                _last_err = None
                for _enc in _encodings:
                    if read_mode == "lines":
                        try:
                            with open(path, "r", encoding=_enc, newline="") as _fh:
                                _text = _fh.read()
                        except UnicodeDecodeError as _e:
                            _last_err = _e
                            continue
                        import re as _re

                        if _text.startswith("\ufeff"):
                            _text = _text[1:]
                        _lines = _re.split(r"\r\n|\n|\r", _text)
                        if _lines and _lines[-1] == "":
                            _lines.pop()  # the file's final line break
                        _lines = _lines[skiprows or 0:]
                        _name = "Field_1"
                        if has_header and _lines:
                            _name = _lines.pop(0)
                        if line_column_name:
                            _name = line_column_name
                        if nrows is not None:
                            _lines = _lines[:nrows]
                        return pd.DataFrame({_name: pd.Series(_lines, dtype=object)})
                    try:
                        _df = pd.read_csv(
                            path,
                            delimiter=_user_delim,
                            encoding=_enc,
                            header="infer" if has_header else None,
                            parse_dates=(parse_dates if has_header else [_field_n(c) for c in parse_dates]) if parse_dates else False,
                            dtype=dtype if (has_header or not isinstance(dtype, dict)) else {_field_n(k): v for k, v in dtype.items()},
                            skiprows=skiprows,
                            nrows=nrows,
                            keep_default_na=keep_default_na,
                        )
                        if not has_header:
                            _df.columns = [f"Field_{i + 1}" for i in range(len(_df.columns))]
                        # Belt-and-suspenders: strip any literal BOM that
                        # snuck into a column name (happens when the user
                        # configures `encoding=latin-1` on a file that's
                        # actually UTF-8-BOM — bytes EF BB BF decode to
                        # `ï»¿` in latin-1 and stay on col[0]).
                        def _strip_bom(c):
                            if not isinstance(c, str):
                                return c
                            # UTF-8 BOM as single ﻿ char
                            if c.startswith("﻿"):
                                c = c[1:]
                            # UTF-8 BOM bytes mis-decoded as latin-1 (3 chars)
                            if c.startswith("ï»¿"):
                                c = c[3:]
                            return c
                        _new_cols = [_strip_bom(c) for c in _df.columns]
                        if _new_cols != list(_df.columns):
                            _df.columns = _new_cols
                        return _df
                    except UnicodeDecodeError as _e:
                        _last_err = _e
                        continue
                if _last_err is not None:
                    raise _last_err
                raise RuntimeError("read failed but no exception captured")

            def _fn_value(p):
                return _file_name_value(_addresses.get(p, p), _fn_format)

            if not _candidates or all(not os.path.exists(p) for p in _candidates):
                if on_missing_file == "fail":
                    raise FileNotFoundError(f"dataframe_from_csv: no files matched {resolved_path!r}.")
                context.log.warning(
                    f"dataframe_from_csv: no files matched {resolved_path!r}. "
                    "Returning empty DataFrame so downstream chain resolves."
                )
                df = pd.DataFrame()
            elif len(_candidates) == 1:
                df = _read_one(_candidates[0])
                if add_filename_column:
                    df[filename_column_name] = _fn_value(_candidates[0])
            else:
                # Glob match — tag each chunk with its own filename so
                # downstream group_by:[FileName] keeps each file's rows separable.
                _chunks = []
                for _p in _candidates:
                    if not os.path.exists(_p):
                        continue
                    _chunk = _read_one(_p)
                    if add_filename_column:
                        _chunk[filename_column_name] = _fn_value(_p)
                    _chunks.append(_chunk)
                df = pd.concat(_chunks, ignore_index=True) if _chunks else pd.DataFrame()

            context.log.info(f"Loaded {len(df)} rows and {len(df.columns)} columns from CSV")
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
            # Use explicit lineage, or auto-infer passthrough columns at runtime.
            # This is a source -- there's no upstream DataFrame to compare
            # against, every column here originates in this CSV -- except a
            # synthetic one this component adds itself (filename_column_name),
            # which has no real "source" column to point lineage at.
            _effective_lineage = column_lineage
            if not _effective_lineage:
                _derived_cols = {filename_column_name} if add_filename_column else set()
                _effective_lineage = {
                    col.name: [col.name] for col in _col_schema.columns
                    if col.name not in _derived_cols
                }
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

            # ── Sinks: write the DataFrame to configured warehouse tables ────
            # Auto-detects DuckDB `.register()` fast path; falls back to
            # SQLAlchemy `to_sql`. Supports `mode: upsert_on_match` for
            # partition-rewrite idempotency (DELETE + INSERT in a tx). The
            # asset still returns `df` either way, so this is additive --
            # a downstream asset can keep chaining off this one as a
            # DataFrame source even when a sink is also configured.
            if sinks:
                from contextlib import nullcontext
                sink_df = df.copy()  # avoid mutating the asset's return value
                for sink in sinks:
                    kind = (sink.get("kind") or "table").lower()
                    if kind != "table":
                        raise ValueError(
                            f"dataframe_from_csv sinks: only kind=table is supported "
                            f"(got {kind!r})"
                        )
                    sink_resource_key = sink.get("resource_key")
                    if not sink_resource_key:
                        raise ValueError("sink kind=table requires 'resource_key'")
                    sink_table = sink.get("table")
                    if not sink_table:
                        raise ValueError("sink kind=table requires 'table'")
                    sink_schema = sink.get("schema")
                    sink_if_exists = sink.get("if_exists", "append")
                    sink_mode = (sink.get("mode") or "").lower() or None
                    sink_match: List[str] = list(sink.get("match") or [])
                    if sink_mode == "upsert_on_match" and not sink_match:
                        raise ValueError(
                            "sink mode=upsert_on_match requires 'match: [col, ...]'"
                        )

                    resource = getattr(context.resources, sink_resource_key)

                    def _acquire():
                        if hasattr(resource, "get_connection"):
                            gc = resource.get_connection()
                            return gc if hasattr(gc, "__enter__") else nullcontext(gc)
                        if hasattr(resource, "get_engine"):
                            eng = resource.get_engine()
                            return eng if hasattr(eng, "__enter__") else nullcontext(eng)
                        raise ValueError(
                            f"sink resource {sink_resource_key!r} must expose "
                            f".get_connection() or .get_engine()"
                        )

                    qualified = f"{sink_schema}.{sink_table}" if sink_schema else sink_table
                    with _acquire() as conn:
                        # Fast path: DuckDB .register() / .execute() / .unregister().
                        if (
                            hasattr(conn, "register")
                            and hasattr(conn, "execute")
                            and hasattr(conn, "unregister")
                        ):
                            conn.register("_csv_sink_batch", sink_df)
                            try:
                                if sink_mode == "upsert_on_match":
                                    conn.execute(
                                        f"CREATE TABLE IF NOT EXISTS {qualified} AS "
                                        f"SELECT * FROM _csv_sink_batch WHERE 1=0"
                                    )
                                    match_tuple = ", ".join(sink_match)
                                    conn.execute("BEGIN TRANSACTION")
                                    try:
                                        conn.execute(
                                            f"DELETE FROM {qualified} WHERE ({match_tuple}) IN "
                                            f"(SELECT DISTINCT {match_tuple} FROM _csv_sink_batch)"
                                        )
                                        conn.execute(
                                            f"INSERT INTO {qualified} "
                                            f"SELECT * FROM _csv_sink_batch"
                                        )
                                        conn.execute("COMMIT")
                                    except Exception:
                                        conn.execute("ROLLBACK")
                                        raise
                                elif sink_if_exists == "replace":
                                    conn.execute(
                                        f"CREATE OR REPLACE TABLE {qualified} AS "
                                        f"SELECT * FROM _csv_sink_batch"
                                    )
                                else:
                                    conn.execute(
                                        f"CREATE TABLE IF NOT EXISTS {qualified} AS "
                                        f"SELECT * FROM _csv_sink_batch WHERE 1=0"
                                    )
                                    conn.execute("BEGIN TRANSACTION")
                                    try:
                                        conn.execute(
                                            f"INSERT INTO {qualified} "
                                            f"SELECT * FROM _csv_sink_batch"
                                        )
                                        conn.execute("COMMIT")
                                    except Exception:
                                        conn.execute("ROLLBACK")
                                        raise
                                _metadata[f"sink/{qualified}/fast_path"] = "duckdb-register"
                            finally:
                                try:
                                    conn.unregister("_csv_sink_batch")
                                except Exception:  # noqa: BLE001
                                    pass
                        else:
                            # SQLAlchemy fallback path.
                            if sink_mode == "upsert_on_match":
                                from sqlalchemy import text as _sa_text
                                distinct = sink_df[sink_match].drop_duplicates()
                                match_tuple = ", ".join(sink_match)
                                if len(distinct) > 0:
                                    placeholders = ", ".join(
                                        "(" + ", ".join(f":v{i}_{j}" for j in range(len(sink_match))) + ")"
                                        for i in range(len(distinct))
                                    )
                                    params_sql = {}
                                    for i, row in enumerate(distinct.itertuples(index=False)):
                                        for j, v in enumerate(row):
                                            params_sql[f"v{i}_{j}"] = v
                                    tx = conn.begin() if hasattr(conn, "begin") else None
                                    if tx is not None:
                                        with tx as _c:
                                            _c.execute(
                                                _sa_text(
                                                    f"DELETE FROM {qualified} "
                                                    f"WHERE ({match_tuple}) IN ({placeholders})"
                                                ),
                                                params_sql,
                                            )
                                            sink_df.to_sql(
                                                sink_table, _c, schema=sink_schema,
                                                if_exists="append", index=False,
                                            )
                                    else:
                                        sink_df.to_sql(
                                            sink_table, conn, schema=sink_schema,
                                            if_exists="append", index=False,
                                        )
                                else:
                                    sink_df.to_sql(
                                        sink_table, conn, schema=sink_schema,
                                        if_exists="append", index=False,
                                    )
                            else:
                                sink_df.to_sql(
                                    sink_table, conn, schema=sink_schema,
                                    if_exists=sink_if_exists, index=False,
                                )
                            _metadata[f"sink/{qualified}/fast_path"] = "sqlalchemy-to_sql"

                    _metadata[f"sink/{qualified}/rows"] = len(sink_df)
                    _metadata[f"sink/{qualified}/mode"] = (
                        f"upsert_on_match({','.join(sink_match)})"
                        if sink_mode == "upsert_on_match"
                        else sink_if_exists
                    )
                    context.log.info(
                        f"sink → {qualified} (via {sink_resource_key}, "
                        f"{_metadata[f'sink/{qualified}/mode']}, "
                        f"{len(sink_df)} rows)"
                    )

            context.add_output_metadata(_metadata)
            return df

        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[_asset])


        return Definitions(assets=[_asset], asset_checks=list(_schema_checks))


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

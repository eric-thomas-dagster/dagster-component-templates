"""SFTP to Database Asset Component.

Downloads a file from an SFTP server and writes it to a database table
via SQLAlchemy. Designed to be triggered by sftp_monitor.

Mirrors s3_to_database_asset — same format support, same destination config.
"""
from typing import Any, Dict, List, Literal, Optional, Union
import dagster as dg
from dagster import AssetExecutionContext, Config
from pydantic import Field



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



# BEGIN nested cells (inlined per component; keep copies identical, see tests/test_table_write_options.py)
def _cells_as_text(df):
    """Nested values as JSON text: a table cell cannot hold an object or a list."""
    import json

    for i in range(len(df.columns)):
        if df.iloc[:, i].map(lambda v: isinstance(v, (dict, list))).any():
            df.isetitem(i, df.iloc[:, i].map(lambda v: json.dumps(v, ensure_ascii=False, default=str) if isinstance(v, (dict, list)) else v))
    return df
# END nested cells


# BEGIN table-write options (inlined per component; keep copies identical, see tests/test_table_write_options.py)
def _table_write_options(engine, df, rows=1000):
    """How DataFrame.to_sql should write `df` to this database.

    Every value of a multi-row INSERT is a parameter, and databases take a limited number (SQL Server 2,100, and 1,000
    rows; SQLite and Postgres 32,766). On SQL Server pandas makes VARCHAR columns, which turn letters the server's code
    page lacks into '?', so text goes into NVARCHAR columns. ClickHouse makes no table without a table engine, and its
    columns take no empty values unless told to: a table that isn't there yet becomes a MergeTree of nullable columns."""
    mssql = engine.dialect.name == "mssql"
    if engine.dialect.name.startswith("clickhouse"):
        from sqlalchemy import DDL, event

        kinds = {"big_integer": "Int64", "integer": "Int32", "small_integer": "Int16", "float": "Float64", "boolean": "Bool",
                 "date": "Date32", "datetime": "DateTime64(6)", "TIMESTAMP": "DateTime64(6)"}

        def _clickhouse_table(conn, clause, many, one, *_):
            if getattr(clause, "__visit_name__", "") == "create_table" and getattr(clause.element, "engine", None) is None:
                names = conn.dialect.identifier_preparer
                columns = ", ".join(f"{names.quote_identifier(c.name)} Nullable({kinds.get(c.type.__visit_name__, 'String')})" for c in clause.element.columns)
                clause = DDL(f"CREATE TABLE {names.format_table(clause.element)} ({columns}) ENGINE = MergeTree ORDER BY tuple()".replace("%", "%%"))
            return clause, many, one

        event.listen(engine, "before_execute", _clickhouse_table, retval=True)
    rows = min(rows or 1000, 1000) if mssql else rows or 1000
    options = {"method": "multi", "chunksize": max(1, min(rows, (2000 if mssql else 30000) // max(1, len(df.columns))))}
    if mssql:
        from urllib.parse import unquote

        from sqlalchemy import NVARCHAR, VARCHAR
        from sqlalchemy.dialects.mssql import DATETIME2

        server = unquote(str(getattr(getattr(engine, "engine", engine), "url", ""))).lower()
        fabric = "datawarehouse.fabric.microsoft.com" in server or "datawarehouse.pbidedicated.windows.net" in server
        synapse = "sql.azuresynapse.net" in server
        text = [c for i, c in enumerate(df.columns) if df.iloc[:, i].map(lambda v: isinstance(v, str)).any()]
        # A Fabric warehouse has no NVARCHAR and no DATETIME; its VARCHAR holds every letter.
        options["dtype"] = {c: VARCHAR(None) if fabric else NVARCHAR(4000 if synapse else None) for c in text}
        if fabric:
            options["dtype"].update({c: DATETIME2(6) for i, c in enumerate(df.columns) if str(df.dtypes.iloc[i]).startswith("datetime64")})
        if synapse:  # takes one row per INSERT
            options["method"] = None
    return options
# END table-write options


def _resolve_db_url(context, resource_key, database_url, database_url_env_var):
    """Resolve a SQLAlchemy-compatible database URL.

    Precedence: a registered resource (WHERE to connect, e.g. postgres_resource)
    if resource_key is set and the resource exposes a 'connection_string'
    property, otherwise a literal database_url, otherwise database_url_env_var.
    The write mechanics (HOW) are unchanged either way -- this only resolves
    the URL that sqlalchemy.create_engine() then connects with.
    """
    import os

    if resource_key:
        resource = getattr(context.resources, resource_key, None)
        if resource is None:
            raise ValueError(f"Resource {resource_key!r} is not registered in this project's Definitions.")
        url = getattr(resource, "connection_string", None)
        if not url:
            raise ValueError(
                f"Resource {resource_key!r} ({type(resource).__name__}) does not expose a "
                "'connection_string' property, so it can't be used to determine the database "
                "URL automatically. Use database_url / database_url_env_var instead."
            )
        return url
    if database_url:
        return database_url
    if database_url_env_var:
        if database_url_env_var not in os.environ:
            raise KeyError(f"Env var '{database_url_env_var}' is not set")
        return _require_env(database_url_env_var)
    raise ValueError("Set 'resource_key', 'database_url', or 'database_url_env_var'.")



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


class SFTPToDatabaseAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Deprecated: use object_store_copy_asset (see the README's Deprecated section).

    Download a file from SFTP and write it to a database table.

    Triggered by sftp_monitor passing remote_path/filename via run_config.

    Example:
        ```yaml
        type: dagster_community_components.SFTPToDatabaseAssetComponent
        attributes:
          asset_name: sftp_orders_ingest
          host_env_var: SFTP_HOST
          username_env_var: SFTP_USERNAME
          password_env_var: SFTP_PASSWORD
          database_url_env_var: DATABASE_URL
          table_name: raw_orders
          file_format: csv
        ```
    """

    asset_name: str = Field(description="Dagster asset name")
    host_env_var: Optional[str] = Field(default=None, description="Env var with SFTP host. Required unless sftp_resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    username_env_var: Optional[str] = Field(default=None, description="Env var with SFTP username. Required unless sftp_resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with SFTP password", json_schema_extra={"ui:widget": "env_var"})
    private_key_env_var: Optional[str] = Field(default=None, description="Env var with path to SSH private key file", json_schema_extra={"ui:widget": "env_var"})
    port: int = Field(default=22, description="SFTP port")
    database_url: Optional[str] = Field(default=None, description="SQLAlchemy database URL. Set this OR database_url_env_var OR resource_key.")
    database_url_env_var: Optional[str] = Field(default=None, description="Env var with SQLAlchemy database URL. Set this OR database_url OR resource_key.", json_schema_extra={"ui:widget": "env_var"})
    resource_key: Optional[str] = Field(
        default=None,
        description="Key of a registered SQL resource (e.g. postgres_resource) to use for the destination connection instead of database_url/database_url_env_var. The resource must expose a connection_string property (e.g. PostgresResource, MongoDBResource); not all resource types do.",
    )
    sftp_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Key of a registered SFTPResourceComponent to use for the SFTP connection "
            "instead of host_env_var/username_env_var/password_env_var/private_key_env_var "
            "below -- lets one saved SFTP connection serve both this asset and a "
            "sftp_monitor sensor pointed at the same server. Named separately from "
            "`resource_key` above since that one is reserved for the SQL destination."
        ),
    )
    known_hosts_path: Optional[str] = Field(
        default=None,
        description=(
            "Path to a known_hosts file for strict host-key verification (ignored when "
            "sftp_resource_key is set -- the resource owns its own host-key policy). If "
            "unset, the system known_hosts (~/.ssh/known_hosts) is loaded."
        ),
    )
    auto_accept_unknown_host_key: bool = Field(
        default=False,
        description=(
            "If True, automatically accept unknown host keys (insecure -- enables MITM). "
            "Default False rejects unknown hosts. Ignored when sftp_resource_key is set."
        ),
    )
    table_name: str = Field(description="Destination table name")
    schema_name: Optional[str] = Field(default=None, description="Destination schema name")
    if_exists: str = Field(default="append", description="fail, replace, or append")
    file_format: str = Field(default="auto", description="csv, json, parquet, or auto")
    csv_delimiter: str = Field(default=",", description="CSV delimiter")
    header_row: Optional[int] = Field(
        default=0,
        description="CSV only: row number to use as column names (0-indexed, None for no header -- columns come "
                    "out named 0, 1, 2, ...). Same field name/semantics as file_ingestion's header_row.",
    )
    csv_quotechar: Optional[str] = Field(default=None, description="CSV only: quote character (pandas default '\"' when unset).")
    csv_escapechar: Optional[str] = Field(default=None, description="CSV only: escape character for quote/delimiter characters inside a field.")
    dtype_mapping: Optional[str] = Field(
        default=None,
        description='Typed columns: JSON string of {column: pandas dtype}, e.g. \'{"id": "int64", "amount": "float64"}\'. '
                    "Applies to CSV and JSON reads (passed as pandas' own dtype= kwarg); has no effect on parquet, "
                    "which already carries its own column types. Same field name/shape as file_ingestion's and "
                    "s3_to_database_asset's dtype_mapping.",
    )
    pre_copy_script: Optional[str] = Field(
        default=None,
        description="SQL executed against the destination database immediately before the FIRST write to each "
                    "distinct destination table this asset run touches (e.g. 'TRUNCATE TABLE orders') -- matches "
                    "Azure Data Factory Copy activity's Sink 'Pre-copy script', which likewise assumes an "
                    "already-provisioned sink table. Runs once per distinct table, not once per matched file -- "
                    "a single_run backfill where several partition keys share one table_name fires it exactly once "
                    "for the whole asset run; a table_name templated by partition_key into several distinct tables "
                    "gets its own one-time run per table. Skipped entirely when dry_run is true.",
    )
    dry_run: bool = Field(
        default=False,
        description="If true, download and parse each matched file (so logs show real row/column counts) but "
                    "skip BOTH pre_copy_script and the actual write to the destination table -- nothing reaches "
                    "the database. Use to validate a new column_mapping/dtype_mapping config before trusting it "
                    "with real writes.",
    )
    column_mapping: Optional[dict] = Field(default=None, description="Rename columns: {old: new}")
    group_name: Optional[str] = Field(default="ingestion", description="Asset group name")
    description: Optional[str] = Field(default=None)
    partition_type: str = Field(default="none", description="none, daily, weekly, monthly, hourly, static, multi, or dynamic")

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
    partition_start_date: Optional[str] = Field(default=None, description="Partition start date YYYY-MM-DD (required if partition_type != none)")
    deps: Optional[list[str]] = Field(default=None, description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])")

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



    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners — team names ('team:analytics') or email addresses.",
    )

    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags applied to the asset in the Dagster catalog.",
    )

    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the catalog (e.g. ['snowflake', 'python']). Auto-inferred from component name when unset.",
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale. Builds a FreshnessPolicy when set.",
    )

    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays 9am).",
    )

    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format (e.g. '2024-01-01'). Required for time-based partition types.",
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (downloads and "
            "writes each partition's own file/table independently over one "
            "reused SSH connection -- remote_path and table_name can both vary "
            "per partition key). 'multi_run' launches one run per partition "
            "(optionally capped via backfill_policy_max_partitions_per_run). "
            "Leave unset for Dagster's default (one run per partition, "
            "uncapped). Ignored when partition_type is not set. Unlike "
            "dlt-based ingestion connectors, this asset writes directly to SQL "
            "and returns no IO-managed value, so 'single_run' works with any "
            "IO manager."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the upstream DataFrame to the current date partition key.",
    )

    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'.",
    )

    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Dimension name for the static axis in multi-partitioning, e.g. 'customer'.",
    )

    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the upstream DataFrame to the current static partition value.",
    )

    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )

    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )

    include_preview_metadata: bool = Field(
        default=False,
        description="Include a markdown preview of the written rows in the materialization metadata.",
    )

    preview_rows: int = Field(
        default=25,
        description="Max rows to include in the preview when include_preview_metadata is True.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="after")
    def _check_sftp_credentials(self):
        if not self.sftp_resource_key and not (self.host_env_var and self.username_env_var):
            raise ValueError(
                "SFTPToDatabaseAssetComponent: supply sftp_resource_key (a registered "
                "SFTPResourceComponent) OR both host_env_var and username_env_var."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='SFTP To Database Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        import warnings

        warnings.warn(
            "sftp_to_database_asset is deprecated: use object_store_copy_asset (source_url: sftp://host/path, dest_table + table_* fields, SFTP credentials in source_storage_options_env_vars, sftp_known_hosts: system; see its README's Deprecated section).",
            DeprecationWarning,
            stacklevel=2,
        )
        # freshness_max_lag_minutes / freshness_cron -> FreshnessPolicy (applied to the asset(s) below)
        _column_lineage_md = _column_lineage_metadata(self)
        _freshness_policy_obj = (
            _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
            if self.freshness_max_lag_minutes is not None else None
        )
        _self = self

        partitions_def = _build_partitions_def(
            _self.partition_type if _self.partition_type != "none" else None,
            _self.partition_start or _self.partition_start_date,
            _self.partition_values,
            _self.dynamic_partition_name,
            _self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        backfill_policy = None
        if partitions_def is not None and _self.backfill_policy == "single_run":
            backfill_policy = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and _self.backfill_policy == "multi_run":
            backfill_policy = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=_self.backfill_policy_max_partitions_per_run or 1
            )

        class SFTPFileConfig(Config):
            remote_path: str      # full remote file path
            filename: str
            file_size: Optional[int] = None
            modified_time: Optional[int] = None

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


        @dg.asset(freshness_policy=_freshness_policy_obj, retry_policy=_retry_policy, 
            key=dg.AssetKey.from_user_string(_self.asset_name),
            description=_self.description or f"SFTP → {_self.table_name}",
            group_name=_self.group_name,
            kinds={"sftp", "sql"},
            deps=[dg.AssetKey.from_user_string(k) for k in (_self.deps or [])],
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            required_resource_keys=(
                ({_self.resource_key} if _self.resource_key else set())
                | ({_self.sftp_resource_key} if _self.sftp_resource_key else set())
            ),
        )
        def sftp_to_database_asset(context: AssetExecutionContext, config: SFTPFileConfig):
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            import os
            from io import BytesIO
            import paramiko
            import pandas as pd
            from sqlalchemy import create_engine

            db_url = _resolve_db_url(context, _self.resource_key, _self.database_url, _self.database_url_env_var)

            # Partition key(s) this call must process: a normal tick gives
            # exactly one; a single_run backfill gives the whole range.
            # remote_path AND table_name can BOTH vary per partition key
            # here, so each key is processed and written independently --
            # nothing is concatenated. One SSH connection is reused across
            # the whole range rather than reconnecting per file.
            partition_keys = [None]
            if context.has_partition_key or context.has_partition_key_range:
                partition_keys = list(context.partition_keys)

            ssh = None
            if _self.sftp_resource_key:
                host = f"resource:{_self.sftp_resource_key}"
                _sftp_res = getattr(context.resources, _self.sftp_resource_key, None)
                if _sftp_res is None:
                    raise ValueError(f"Resource {_self.sftp_resource_key!r} is not registered in this project's Definitions.")
                sftp = _sftp_res.get_client()
            else:
                host = _require_env(_self.host_env_var)
                username = _require_env(_self.username_env_var)

                ssh = paramiko.SSHClient()
                if _self.known_hosts_path:
                    ssh.load_host_keys(_self.known_hosts_path)
                else:
                    ssh.load_system_host_keys()
                if _self.auto_accept_unknown_host_key:
                    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                else:
                    ssh.set_missing_host_key_policy(paramiko.RejectPolicy())

                connect_kwargs: dict = {"username": username, "port": _self.port}
                if _self.private_key_env_var:
                    connect_kwargs["key_filename"] = _require_env(_self.private_key_env_var)
                elif _self.password_env_var:
                    connect_kwargs["password"] = _require_env(_self.password_env_var)

                ssh.connect(host, **connect_kwargs)
                sftp = ssh.open_sftp()
            engine = create_engine(db_url)

            dtype_mapping = None
            if _self.dtype_mapping:
                import json
                try:
                    dtype_mapping = json.loads(_self.dtype_mapping)
                except json.JSONDecodeError as e:
                    raise ValueError(f"SFTPToDatabaseAssetComponent: dtype_mapping is not valid JSON: {e}") from e

            # pre_copy_script runs ONCE per distinct destination table this asset run writes to -- not once
            # per partition key. Matters when several partition keys share one table_name (a non-templated
            # table_name in a single_run backfill): running a TRUNCATE-shaped script before EVERY partition's
            # write would wipe out an earlier partition's just-written rows within the same run. Matches Azure
            # Data Factory Copy activity's own "once per sink" semantics, generalized to the (table_name can
            # vary per partition key) case this component already supports.
            _pre_copy_done = set()

            def _process_one(partition_key):
                remote_path = config.remote_path
                if partition_key is not None:
                    remote_path = remote_path.replace("{partition_key}", partition_key)

                context.log.info(f"Downloading {remote_path} from {host}")
                buf = BytesIO()
                sftp.getfo(remote_path, buf)
                content = buf.getvalue()

                fmt = _self.file_format
                if fmt == "auto":
                    name = config.filename.lower()
                    fmt = "parquet" if name.endswith(".parquet") else "json" if name.endswith(".json") else "csv"

                if fmt == "parquet":
                    df = pd.read_parquet(BytesIO(content))
                elif fmt == "json":
                    df = pd.read_json(BytesIO(content), orient="records", dtype=dtype_mapping)
                else:
                    csv_kwargs = {"delimiter": _self.csv_delimiter, "header": _self.header_row, "dtype": dtype_mapping}
                    if _self.csv_quotechar is not None:
                        csv_kwargs["quotechar"] = _self.csv_quotechar
                    if _self.csv_escapechar is not None:
                        csv_kwargs["escapechar"] = _self.csv_escapechar
                    df = pd.read_csv(BytesIO(content), **csv_kwargs)

                context.log.info(f"Loaded {len(df)} rows, {len(df.columns)} columns")

                if _self.column_mapping:
                    df = df.rename(columns=_self.column_mapping)

                table_name = _self.table_name
                if partition_key is not None:
                    table_name = table_name.replace("{partition_key}", partition_key)

                dest = f"{_self.schema_name + '.' if _self.schema_name else ''}{table_name}"
                if _self.dry_run:
                    context.log.info(f"dry_run: would write {len(df)} rows to {dest} (pre_copy_script skipped, nothing written)")
                else:
                    pre_copy_key = (_self.schema_name, table_name)
                    if _self.pre_copy_script and pre_copy_key not in _pre_copy_done:
                        from sqlalchemy import text
                        with engine.begin() as conn:
                            conn.execute(text(_self.pre_copy_script))
                        _pre_copy_done.add(pre_copy_key)
                        context.log.info(f"Ran pre_copy_script against {dest}")

                    _cells_as_text(df).to_sql(table_name, con=engine, schema=_self.schema_name,
                              if_exists=_self.if_exists, index=False, **_table_write_options(engine, df))
                    context.log.info(f"Wrote {len(df)} rows to {dest}")
                return {"df": df, "remote_path": remote_path, "table_name": table_name, "fmt": fmt}

            try:
                results = [_process_one(pk) for pk in partition_keys]
            finally:
                # Only close a connection we opened ourselves -- a resource-owned
                # client manages its own lifecycle (and may be reused elsewhere).
                if ssh is not None:
                    try:
                        sftp.close()
                        ssh.close()
                    except Exception:
                        pass

            _preview_metadata = {}
            if _self.include_preview_metadata:
                _prev_source = results[-1]["df"]
                _prev_df = _prev_source.sample(min(_self.preview_rows, len(_prev_source))) if len(_prev_source) > _self.preview_rows * 10 else _prev_source.head(_self.preview_rows)
                _cols = list(_prev_df.columns)
                _preview_metadata["preview"] = dg.MetadataValue.md(
                    "| " + " | ".join(_cols) + " |\n"
                    "| " + " | ".join(["---"] * len(_cols)) + " |\n" +
                    "\n".join("| " + " | ".join(str(v) for v in row) + " |" for row in _prev_df.itertuples(index=False))
                )

            total_rows = sum(len(r["df"]) for r in results)
            tables = sorted({f"{_self.schema_name + '.' if _self.schema_name else ''}{r['table_name']}" for r in results})
            return dg.MaterializeResult(metadata={**_preview_metadata,
                "dagster/row_count": total_rows,
                "num_rows": total_rows,
                "num_columns": results[-1]["df"].shape[1],
                "columns": list(results[-1]["df"].columns),
                "remote_path": results[-1]["remote_path"] if len(results) == 1 else [r["remote_path"] for r in results],
                "table": tables[0] if len(tables) == 1 else tables,
                "file_format": results[-1]["fmt"],
            })

        return dg.Definitions(assets=[sftp_to_database_asset])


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

# BEGIN column-lineage helper (inlined per component; keep copies identical, see tests/test_column_lineage.py)
def _column_lineage_metadata(component):
    """`dagster/column_lineage` metadata from the component's `column_lineage` mapping ({output column: [upstream columns]}).

    The upstream asset is `upstream_asset_key`, or the only entry of `deps`. With several upstream assets, name each
    column as "<asset_key>:<column>". Returns {} when the mapping is unset, or (with a warning) when no upstream asset
    can be resolved, since lineage needs an upstream asset to point at."""
    import warnings

    import dagster as _dg

    mapping = getattr(component, "column_lineage", None)
    if not mapping:
        return {}
    ups = getattr(component, "upstream_asset_key", None) or getattr(component, "deps", None) or []
    ups = [ups] if isinstance(ups, (str, _dg.AssetKey)) else list(ups)
    ups = [u.to_user_string() if isinstance(u, _dg.AssetKey) else str(u) for u in ups]
    deps = {}
    for out_col, in_cols in mapping.items():
        refs = []
        for ic in [in_cols] if isinstance(in_cols, str) else in_cols:
            key, _, col = str(ic).rpartition(":")
            if key in ups and col:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(key), column_name=col))
            elif len(ups) == 1:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(ups[0]), column_name=str(ic)))
            else:
                warnings.warn(
                    f"column_lineage ignored: cannot tell which upstream asset {ic!r} belongs to "
                    f"(upstream assets: {ups or 'none'}; use '<asset_key>:<column>' with several upstream assets)"
                )
                return {}
        deps[str(out_col)] = refs
    return {"dagster/column_lineage": _dg.MetadataValue.column_lineage(_dg.TableColumnLineage(deps))}
# END column-lineage helper

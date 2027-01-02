"""Database Query Asset Component.

Execute SQL queries against databases and materialize results as Dagster assets.
"""

import re
import contextlib
from typing import Any, Dict, List, Literal, Optional, Union
from datetime import datetime

import pandas as pd
from sqlalchemy import create_engine, text
from dagster import (
    Component,
    ComponentLoadContext,
    Definitions,
    AssetExecutionContext,
    AssetKey,
    BackfillPolicy,
    asset,
    Resolvable,
    Model,
    Output,
    MetadataValue,
)
from pydantic import Field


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


_OFFSET_TOKEN = "${OFFSET}"
_OFFSET_PARAM = "dcc_offset"
_OFFSET_METADATA_KEY = "dagster_community_components/last_offset"


def _typed_offset(value: Optional[str]):
    """Stored/initial offsets round-trip through metadata as text: numbers come back as numbers."""
    if value is None:
        return None
    text_value = str(value).strip()
    try:
        return int(text_value)
    except ValueError:
        pass
    try:
        return float(text_value)
    except ValueError:
        return text_value


def _offset_text(value) -> str:
    if hasattr(value, "item") and type(value).__module__ == "numpy":
        value = value.item()
    return str(value)


def _resolve_database_url(url: Optional[str], env_var: Optional[str]) -> str:
    """The connection URL at run time: from env_var, or url with ${VAR}/$VAR expanded. Postgres URLs from
    Neon/Heroku-style providers (postgres://) are normalized for SQLAlchemy, and use psycopg 3 when psycopg2 is absent."""
    import os
    if env_var:
        resolved = os.environ.get(env_var)
        if not resolved:
            raise ValueError(f"env var {env_var} is not set")
    else:
        resolved = os.path.expandvars(url or "")
        if "$" in resolved:
            raise ValueError(f"database_url references an env var that is not set: {url}")
    if resolved.startswith("postgres://"):
        resolved = "postgresql://" + resolved[len("postgres://"):]
    if resolved.startswith("postgresql://"):
        resolved = _postgres_driver() + resolved[len("postgresql"):]
    return resolved


def _postgres_driver() -> str:
    """SQLAlchemy's plain postgresql:// means psycopg2. When only psycopg 3 is installed (common now), say so in the
    URL, or create_engine fails with "No module named 'psycopg2'". A URL that names its driver is left alone."""
    import importlib.util
    if importlib.util.find_spec("psycopg2") is None and importlib.util.find_spec("psycopg") is not None:
        return "postgresql+psycopg"
    return "postgresql"


# BEGIN duckdb open and close (inlined per component; keep copies identical, see tests/test_sql_connections.py)
import contextlib  # noqa: E402,F811
import threading  # noqa: E402,F811


class _ConnectionDoor:
    """Closing the last connection to a DuckDB file shuts that database down, and DuckDB 1.5 can't open the file again in
    another thread until that is done ("Unique file handle conflict"). So a DuckDB connection closes only while none is
    being opened, and none opens meanwhile. Queries, and opening connections, still run side by side."""

    def __init__(self):
        self._changed, self._opening = threading.Condition(), 0

    @contextlib.contextmanager
    def opening(self):
        with self._changed:
            self._opening += 1
        try:
            yield
        finally:
            with self._changed:
                self._opening -= 1
                self._changed.notify_all()

    @contextlib.contextmanager
    def closing(self, connection):
        if "duckdb" not in type(connection).__module__:
            yield
            return
        with self._changed:
            self._changed.wait_for(lambda: not self._opening)
            yield


_CONNECTION_DOOR = _ConnectionDoor()
# END duckdb open and close


# BEGIN sql engine helper (inlined per component; keep copies identical, see tests/test_sql_connections.py)
_SQL_PARAM = re.compile(r"(?<!:):([A-Za-z_]\w*)")


class _PlainRow(tuple):
    """A row that also knows its column names, like SQLAlchemy's."""

    columns = ()

    @property
    def _mapping(self):
        return dict(zip(self.columns, self))


class _PlainResult:
    def __init__(self, cursor):
        self._columns = [c[0] for c in cursor.description or []]
        named = type("_Row", (_PlainRow,), {"columns": self._columns})
        self._rows = [named(row) for row in cursor.fetchall()] if cursor.description else []

    def keys(self):
        return self._columns

    def fetchall(self):
        return self._rows

    def fetchmany(self, size):
        return self._rows[:size]

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def scalar(self):
        return self._rows[0][0] if self._rows else None

    def __iter__(self):
        return iter(self._rows)


class _PlainConnection:
    def __init__(self, connection):
        self._cursor = connection.cursor()

    def exec_driver_sql(self, statement):
        self._cursor.execute(statement)
        return _PlainResult(self._cursor)

    def execute(self, statement, params=None):
        def literal(match):
            if match.group(1) not in (params or {}):
                return match.group(0)
            value = params[match.group(1)]
            if value is None:
                return "NULL"
            if isinstance(value, (int, float)):
                return str(value)
            if "\\" in str(value):  # some databases read a backslash as an escape
                raise ValueError(f"Can't use {value!r} in a query: it contains a backslash.")
            return "'" + str(value).replace("'", "''") + "'"

        return self.exec_driver_sql(_SQL_PARAM.sub(literal, getattr(statement, "text", statement)))


class _PlainEngine:
    """The part of a SQLAlchemy engine this component uses, over a connection that only has get_connection(): Snowflake, DuckDB,
    MySQL, Redshift, Databricks, Trino and so on."""

    def __init__(self, resource, autocommit=False):
        self._resource, self._autocommit = resource, autocommit

    @contextlib.contextmanager
    def _open(self):
        with contextlib.ExitStack() as door, contextlib.ExitStack() as stack:
            with _CONNECTION_DOOR.opening():
                opened = self._resource.get_connection()
                if hasattr(opened, "cursor"):
                    stack.callback(opened.close)
                else:  # get_connection() is a context manager
                    opened = stack.enter_context(opened)
            stack.callback(lambda: door.enter_context(_CONNECTION_DOOR.closing(opened)))  # runs first, then the close
            yield opened

    @contextlib.contextmanager
    def connect(self):
        with self._open() as opened:
            if self._autocommit and callable(getattr(opened, "autocommit", None)):
                opened.autocommit(True)
            elif self._autocommit and hasattr(opened, "autocommit"):
                opened.autocommit = True
            yield _PlainConnection(opened)

    @contextlib.contextmanager
    def begin(self):
        with self._open() as opened:
            connection = _PlainConnection(opened)
            commit, rollback = getattr(opened, "commit", None), getattr(opened, "rollback", None)
            if "duckdb" in type(opened).__module__:  # its cursors have transactions of their own, and none is open yet
                connection.exec_driver_sql("BEGIN")
                commit, rollback = (lambda end=end: connection.exec_driver_sql(end) for end in ("COMMIT", "ROLLBACK"))
            try:
                yield connection
            except BaseException:
                with contextlib.suppress(Exception):
                    rollback()
                raise
            if commit:
                commit()

    def dispose(self):
        pass


def _sql_engine(context, resource_key, autocommit=False):
    """What runs SQL with the database connection chosen in resource_key."""
    resource = getattr(context.resources, resource_key)
    if hasattr(resource, "get_engine"):
        engine = resource.get_engine()
    elif isinstance(getattr(resource, "connection_string", None), str):
        from sqlalchemy import create_engine

        engine = create_engine(resource.connection_string)
    elif hasattr(resource, "get_connection"):
        return _PlainEngine(resource, autocommit)
    else:
        raise TypeError(f"{resource_key!r} ({type(resource).__name__}) isn't a database connection.")
    return engine.execution_options(isolation_level="AUTOCOMMIT") if autocommit else engine


def _read_sql(statement, source, params=None, parse_dates=None):
    """pandas.read_sql, which also reads from the connections above."""
    import pandas

    if isinstance(source, _PlainEngine):
        with source.connect() as connection:
            return _read_sql(statement, connection, params, parse_dates)
    if not isinstance(source, _PlainConnection):
        return pandas.read_sql(statement, source, params=params, parse_dates=parse_dates)
    result = source.execute(statement, params)
    frame = pandas.DataFrame([tuple(row) for row in result], columns=result.keys())
    for column in parse_dates or []:
        frame[column] = pandas.to_datetime(frame[column])
    return frame
# END sql engine helper


class DatabaseQueryComponent(Component, Model, Resolvable):
    """Component for executing SQL queries and materializing results.

    Execute SQL queries against any SQLAlchemy-compatible database and
    materialize the results as Dagster assets.

    Example:
        ```yaml
        type: dagster_community_components.DatabaseQueryComponent
        attributes:
          asset_name: daily_sales
          database_url_env_var: DATABASE_URL
          query: "SELECT * FROM sales WHERE date = CURRENT_DATE"
        ```
    """

    asset_name: str = Field(
        description="Name of the asset"
    )

    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the database connection to use, set up once in this project. Its login is used instead of database_url and database_url_env_var.")
    database_url: Optional[str] = Field(
        default=None,
        description="SQLAlchemy connection URL. ${VAR} references are expanded from the environment at run time.",
    )

    database_url_env_var: Optional[str] = Field(
        default=None,
        description="Name of an env var holding the connection URL, read at run time (keeps the secret out of YAML). Use this or database_url.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    query: str = Field(
        description="SQL query to execute. On a partitioned run, :partition_key binds the partition key (any kind, as a "
                    "string) and :partition_date binds a YYYY-MM-DD key as a date."
    )

    offset_column: Optional[str] = Field(
        default=None,
        description=(
            "Incremental high-water mark: a result column (e.g. id, updated_at). When set, every "
            "${OFFSET} in query is replaced by the last stored offset (bound as a query parameter, "
            "never pasted into the SQL text), e.g. 'SELECT * FROM t WHERE id > ${OFFSET} ORDER BY "
            "id'. After a run, max(offset_column) of the returned rows is stored as this "
            "materialization's own metadata (key 'dagster_community_components/last_offset') and "
            "read back next run -- no state file. A run that returns no rows keeps the previous "
            "offset. Requires initial_offset; mutually exclusive with partitioning (the stored "
            "offset isn't scoped per partition). Unset (default): query runs unchanged."
        ),
    )

    initial_offset: Optional[str] = Field(
        default=None,
        description=(
            "Offset used for ${OFFSET} on the first run (no stored offset yet). Integer- or "
            "decimal-looking values (and stored offsets) are bound as numbers, anything else as "
            "text (e.g. '1970-01-01 00:00:00'). A plain YAML number (0) is accepted. Only used "
            "with offset_column."
        ),
    )

    cache_to_parquet: bool = Field(
        default=False,
        description="Whether to cache results to parquet file"
    )

    cache_path: Optional[str] = Field(
        default=None,
        description="Path to parquet cache file (required if cache_to_parquet is True)"
    )

    description: Optional[str] = Field(
        default=None,
        description="Asset description"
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

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (one query per "
            "partition in the range, each with its own :partition_date, "
            "concatenated together). 'multi_run' launches one run per partition "
            "(optionally capped via backfill_policy_max_partitions_per_run). "
            "Leave unset for Dagster's default (one run per partition, "
            "uncapped). Ignored when no partitioning is configured. "
            "'single_run' requires a partition-range-aware IO manager (e.g. a "
            "DB-table IO manager with partition_expr set) -- a generic "
            "filesystem/default IO manager cannot persist a single_run output "
            "spanning multiple partitions and will raise a clear error at "
            "materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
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

    deps: Optional[list[str]] = Field(default=None, description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])")

    sinks: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Optional list of sinks that write the queried DataFrame to a warehouse "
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

    include_preview_metadata: bool = Field(
        default=False,
        description="Include a preview of the output data in metadata (first 5 rows as markdown table). Used by builder UIs to render asset shape without warehouse access."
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _numeric_initial_offset(cls, data):
        # YAML reads `initial_offset: 0` as a number; keep it as the text the field stores.
        if isinstance(data, dict) and isinstance(data.get("initial_offset"), (int, float)) and not isinstance(data.get("initial_offset"), bool):
            data = {**data, "initial_offset": str(data["initial_offset"])}
        return data

    @model_validator(mode="after")
    def _validate_offset(self):
        if self.offset_column:
            if _OFFSET_TOKEN not in self.query:
                raise ValueError("offset_column is set but query has no ${OFFSET} placeholder to substitute.")
            if self.initial_offset is None:
                raise ValueError("offset_column requires initial_offset (the ${OFFSET} value for the first run).")
            if self.partition_type or self.partition_dimensions:
                raise ValueError(
                    "offset_column and partitioning are mutually exclusive: the stored high-water mark "
                    "would be shared across every partition instead of tracked per partition."
                )
        return self


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Database Query', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        database_url = self.database_url
        database_url_env_var = self.database_url_env_var
        resource_key = self.resource_key
        if not (resource_key or database_url or database_url_env_var):
            raise ValueError("set resource_key, database_url or database_url_env_var")
        query = self.query
        offset_column = self.offset_column
        initial_offset = self.initial_offset
        cache_to_parquet = self.cache_to_parquet
        cache_path = self.cache_path
        description = self.description or f"Query: {query[:50]}..."
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows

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
        _comp_name = "database_query"  # component directory name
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
        required_resource_keys: set = {resource_key} if resource_key else set()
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
            description=description,
            partitions_def=partitions_def,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            required_resource_keys=required_resource_keys or None,
        )
        def database_query_asset(context: AssetExecutionContext):
            """Asset that executes SQL query and returns results."""

            # Partition key(s) this call must process: a normal tick gives
            # exactly one; a single_run backfill gives the whole range.
            param_sets: List[Dict[str, Any]] = []
            if context.has_partition_key or context.has_partition_key_range:
                for _pk in context.partition_keys:
                    _params: Dict[str, Any] = {}
                    # :partition_key binds any partition key (dynamic, static, multi "a|b") as a string.
                    if ":partition_key" in query:
                        _params["partition_key"] = str(_pk)
                    # Parse partition key as date (format: YYYY-MM-DD)
                    try:
                        _params["partition_date"] = datetime.strptime(str(_pk), "%Y-%m-%d")
                        context.log.info(f"Running partitioned query for date: {_pk}")
                    except ValueError:
                        if ":partition_key" not in query:
                            context.log.warning(
                                f"Could not parse partition key '{_pk}' as date; use :partition_key in the SQL "
                                "to filter on a non-date key (the query runs unfiltered otherwise)"
                            )
                    param_sets.append(_params)
            else:
                context.log.info("Running non-partitioned query")
                param_sets.append({})

            run_query = query
            prev_offset_text = None
            if offset_column:
                event = context.instance.get_latest_materialization_event(AssetKey.from_user_string(asset_name))
                if event is not None and event.asset_materialization is not None:
                    md = event.asset_materialization.metadata.get(_OFFSET_METADATA_KEY)
                    prev_offset_text = getattr(md, "value", None) if md is not None else None
                if prev_offset_text is None:
                    prev_offset_text = initial_offset
                run_query = query.replace(_OFFSET_TOKEN, f":{_OFFSET_PARAM}")
                for _p in param_sets:
                    _p[_OFFSET_PARAM] = _typed_offset(prev_offset_text)
                context.log.info(f"Incremental query: {offset_column} offset = {prev_offset_text!r}")

            context.log.info(f"Connecting to database...")
            engine = _sql_engine(context, resource_key) if resource_key else create_engine(
                _resolve_database_url(database_url, database_url_env_var))

            context.log.info(f"Executing query: {query[:100]}...")

            try:
                # Execute query and load results into DataFrame
                # Query params are available as :partition_date in SQL
                _frames = [_read_sql(text(run_query), engine, params=_p) for _p in param_sets]
                df = pd.concat(_frames, ignore_index=True) if len(_frames) > 1 else _frames[0]

                context.log.info(f"Query returned {len(df)} rows")

                # Cache to parquet if requested
                if cache_to_parquet and cache_path:
                    context.log.info(f"Caching results to {cache_path}")
                    df.to_parquet(cache_path, index=False)

                # Add metadata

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
                if offset_column:
                    if len(df) > 0:
                        if offset_column not in df.columns:
                            raise ValueError(
                                f"offset_column {offset_column!r} is not a column of the query result "
                                f"(columns: {list(df.columns)})"
                            )
                        _non_null = df[offset_column].dropna()
                        new_offset_text = _offset_text(_non_null.max()) if len(_non_null) else prev_offset_text
                    else:
                        new_offset_text = prev_offset_text
                    _metadata[_OFFSET_METADATA_KEY] = MetadataValue.text(str(new_offset_text))
                    context.log.info(f"New {offset_column} offset: {new_offset_text!r}")
                # Use explicit lineage, or auto-infer passthrough columns at
                # runtime. This is a source -- there's no upstream DataFrame
                # to compare against, and _col_schema was built directly
                # from df.columns above, so every schema column is trivially
                # a self-map (the old code's "if col in set(df.columns)"
                # filter here was always true).
                _effective_lineage = column_lineage
                if not _effective_lineage:
                    _effective_lineage = {col.name: [col.name] for col in _col_schema.columns}
                if _effective_lineage:
                    _upstream_key = None  # source component: no upstream asset to map lineage to (was a NameError on undefined upstream_asset_key)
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

                # ── Sinks: write the DataFrame to configured warehouse tables ────
                # Auto-detects DuckDB `.register()` fast path; falls back to
                # SQLAlchemy `to_sql`. Supports `mode: upsert_on_match` for
                # partition-rewrite idempotency (DELETE + INSERT in a tx). The
                # asset still returns `df` either way, so this is additive --
                # a downstream asset can keep chaining off this one as a
                # DataFrame source even when a sink is also configured. Any
                # error here is caught by this function's own except/finally
                # (query-failure logging + engine.dispose()) same as a query error.
                if sinks:
                    from contextlib import nullcontext
                    sink_df = df.copy()  # avoid mutating the asset's return value
                    for sink in sinks:
                        kind = (sink.get("kind") or "table").lower()
                        if kind != "table":
                            raise ValueError(
                                f"database_query sinks: only kind=table is supported "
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

                        sink_resource = getattr(context.resources, sink_resource_key)

                        def _acquire():
                            if hasattr(sink_resource, "get_connection"):
                                gc = sink_resource.get_connection()
                                return gc if hasattr(gc, "__enter__") else nullcontext(gc)
                            if hasattr(sink_resource, "get_engine"):
                                eng = sink_resource.get_engine()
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
                                conn.register("_dbq_sink_batch", sink_df)
                                try:
                                    if sink_mode == "upsert_on_match":
                                        conn.execute(
                                            f"CREATE TABLE IF NOT EXISTS {qualified} AS "
                                            f"SELECT * FROM _dbq_sink_batch WHERE 1=0"
                                        )
                                        match_tuple = ", ".join(sink_match)
                                        conn.execute("BEGIN TRANSACTION")
                                        try:
                                            conn.execute(
                                                f"DELETE FROM {qualified} WHERE ({match_tuple}) IN "
                                                f"(SELECT DISTINCT {match_tuple} FROM _dbq_sink_batch)"
                                            )
                                            conn.execute(
                                                f"INSERT INTO {qualified} "
                                                f"SELECT * FROM _dbq_sink_batch"
                                            )
                                            conn.execute("COMMIT")
                                        except Exception:
                                            conn.execute("ROLLBACK")
                                            raise
                                    elif sink_if_exists == "replace":
                                        conn.execute(
                                            f"CREATE OR REPLACE TABLE {qualified} AS "
                                            f"SELECT * FROM _dbq_sink_batch"
                                        )
                                    else:
                                        conn.execute(
                                            f"CREATE TABLE IF NOT EXISTS {qualified} AS "
                                            f"SELECT * FROM _dbq_sink_batch WHERE 1=0"
                                        )
                                        conn.execute("BEGIN TRANSACTION")
                                        try:
                                            conn.execute(
                                                f"INSERT INTO {qualified} "
                                                f"SELECT * FROM _dbq_sink_batch"
                                            )
                                            conn.execute("COMMIT")
                                        except Exception:
                                            conn.execute("ROLLBACK")
                                            raise
                                    _metadata[f"sink/{qualified}/fast_path"] = "duckdb-register"
                                finally:
                                    try:
                                        conn.unregister("_dbq_sink_batch")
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

                if include_preview and len(df) > 0:
                    # Return with sample metadata
                    return Output(
                        value=df,
                        metadata={
                            "row_count": len(df),
                            "columns": df.columns.tolist(),
                            "preview": MetadataValue.md(df.head().to_markdown())
                        }
                    )
                else:
                    return df

            except Exception as e:
                context.log.error(f"Query failed: {e}")
                raise

            finally:
                engine.dispose()

        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[database_query_asset])


        return Definitions(assets=[database_query_asset], asset_checks=list(_schema_checks))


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

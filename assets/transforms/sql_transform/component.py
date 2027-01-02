"""SQL Transform Asset Component.

Warehouse-pushdown SQL transform: takes a SELECT statement plus a destination
table name, runs `CREATE TABLE <dest> AS <SELECT>` directly on the warehouse,
no data round-tripped through Python. Intended for teams who live in
Snowflake / BigQuery / Redshift and want a lightweight pushdown asset
without spinning up a full dbt project.

Connection is via a SQLAlchemy URL env var, so any warehouse with a
SQLAlchemy dialect works:
- Snowflake: `snowflake://user:pwd@account/db/schema?warehouse=...`
- BigQuery:  `bigquery://project-id/dataset` (requires sqlalchemy-bigquery)
- Redshift:  `redshift+psycopg2://user:pwd@host:5439/dbname`
- Postgres:  `postgresql://user:pwd@host:5432/dbname`

For multi-step warehouse transforms, prefer `dagster-dbt`. This component
is for the simple "one CTAS asset" case.
"""
import re
import contextlib
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field



# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization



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


class SqlTransformComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a SQL SELECT on the warehouse and materialize the result as a table.

    Example:
        ```yaml
        type: dagster_community_components.SqlTransformComponent
        attributes:
          asset_name: orders_dedup
          connection_url_env_var: SNOWFLAKE_URL
          destination_table: ANALYTICS.PUBLIC.ORDERS_DEDUP
          sql: |
            SELECT *
            FROM {{ upstream }}
            QUALIFY ROW_NUMBER() OVER (
              PARTITION BY order_id ORDER BY updated_at DESC
            ) = 1
          template_vars:
            upstream: ANALYTICS.PUBLIC.ORDERS_RAW
          if_exists: replace
          upstream_asset_keys:
            - orders_raw
          group_name: warehouse_transforms
        ```

    The SQL field is a SELECT body. The component wraps it as either:
    - replace: DROP TABLE IF EXISTS <dest>; CREATE TABLE <dest> AS <sql>
    - append:  INSERT INTO <dest> <sql>

    `template_vars` does simple `{{ name }}` substitution before execution.
    No Jinja, no dbt — just str.replace. Keeps the dependency surface
    minimal and the substitution behavior obvious.
    """

    asset_name: Optional[str] = Field(
        default=None,
        description="Dagster asset name. Required unless `transforms:` is set (mutually exclusive with it).",
    )
    transforms: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "One component instance, N transform assets: a list of per-transform overrides, "
            "each applied on top of this instance's own field values (connection_url_env_var, "
            "group_name, kinds, etc. are shared defaults unless an entry overrides them). Each "
            "entry requires at least `asset_name` and `sql`; any other field on this component "
            "(destination_table, template_vars, deps, partition_type, ...) can be set per-entry "
            "too. Mutually exclusive with the top-level `asset_name`/`sql` (single-transform mode)."
        ),
    )
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the database connection to use, set up once in this project. Its login is used instead of connection_url_env_var.")
    connection_url_env_var: str = Field(
        default="DATABASE_URL",
        description=(
            "Env var holding a SQLAlchemy URL. Examples: SNOWFLAKE_URL, "
            "BIGQUERY_URL, REDSHIFT_URL, POSTGRES_URL, or DATABASE_URL (default) "
            "pointed at a local file for a zero-setup demo, e.g. 'duckdb:///demo.db'."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    destination_table: Optional[str] = Field(
        default=None,
        description=(
            "Fully-qualified destination table. Format depends on the "
            "warehouse: 'DB.SCHEMA.TABLE' for Snowflake, 'project.dataset.table' "
            "(or backticked) for BigQuery, 'schema.table' for Redshift. "
            "Required when return_dataframe=false."
        ),
    )
    sql: Optional[str] = Field(
        default=None,
        description=(
            "The SELECT body. Required unless `transforms:` is set. Will be wrapped in `CREATE TABLE <dest> AS <sql>` "
            "or `INSERT INTO <dest> <sql>` based on if_exists. This string is "
            "resolved by dg's own component-YAML Jinja templating BEFORE this "
            "component ever sees it, same as every other field. A `{{ partition_key }}` "
            "(or `partition_keys`/`partition_key_range_start`/etc.) reference -- which "
            "this component's OWN, separate Jinja render fills in at materialization "
            "time -- must be wrapped in `{% raw %}...{% endraw %}` in the YAML so dg's "
            "pass leaves it untouched: e.g. `WHERE dt = '{% raw %}{{ partition_key }}{% endraw %}'`. "
            "Without it, dg tries to resolve `partition_key` itself at load time (before "
            "a run/partition exists) and fails."
        ),
    )
    template_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Variables to interpolate into the SQL template. Rendered via Jinja2 "
            "when installed (so `{% if ... %}` / `{% for ... %}` work), otherwise "
            "a simple `{{ name }}` str.replace fallback."
        ),
    )
    return_dataframe: bool = Field(
        default=False,
        description=(
            "When true, execute the SQL as a SELECT and return its result as "
            "a DataFrame asset (no CTAS / INSERT). Useful for inline reads "
            "downstream of pandas transforms. When false (default), the SQL "
            "is wrapped in CREATE TABLE / INSERT INTO `destination_table`."
        ),
    )
    if_exists: Literal["replace", "append", "overwrite_partition"] = Field(
        default="replace",
        description=(
            "'replace' issues DROP TABLE IF EXISTS + CREATE TABLE AS -- wipes every OTHER "
            "partition too, not just the one this run materializes. 'append' issues INSERT INTO "
            "-- rerunning the same partition duplicates its rows. 'overwrite_partition' issues "
            "DELETE WHERE <partition_columns-derived condition> then INSERT INTO -- idempotent "
            "per partition, safe for backfills/reruns; requires partition_columns and a single "
            "partition_key per run (not a backfill range). Ignored when return_dataframe=true."
        ),
    )
    partition_columns: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Required when if_exists='overwrite_partition'. Maps each partition dimension name to "
            "the destination table's own column holding that dimension's value, e.g. "
            "{date: capture_date, site: site_id}. For a single-axis (non-multi) partitions_def, "
            "supply exactly one entry (any key name) -- its column is matched against the plain "
            "partition_key. Values are always bound as real SQL parameters, never string-"
            "interpolated."
        ),
    )
    checks: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Optional blocking/non-blocking checks run after the transform writes. Each entry: "
            "name (required), sql (required -- a query whose first row's first column is a "
            "violation count; 0 passes, any other value fails), blocking (bool, default false). "
            "sql is rendered with the same template_vars/auto-injected partition context as the "
            "main `sql` field."
        ),
    )
    upstream_asset_keys: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "Upstream Dagster asset keys this transform depends on. Typically "
            "external_snowflake_table / external_bigquery_table assets that "
            "represent the source warehouse tables."
        ),
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description=(
            "Asset kinds for the catalog. Auto-inferred from the connection URL "
            "scheme if unset (e.g. 'snowflake', 'bigquery', 'redshift')."
        ),
    )
    group_name: Optional[str] = Field(
        default="warehouse_transforms",
        description="Dagster asset group name.",
    )
    description: Optional[str] = Field(
        default=None,
        description="Asset description shown in the catalog.",
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Key-value tags for the catalog.",
    )
    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners — team names or email addresses.",
    )
    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on failure. Defines a RetryPolicy.",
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

    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys (no data passed at runtime).",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'cron', or None for unpartitioned.",
    )

    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format (e.g. '2024-01-01'). Required for time-based partition types.",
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

    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} "
            "dicts (same shape as the ExternalXAsset components). Overrides partition_type/"
            "partition_values/partition_static_dim when set -- use this instead of "
            "partition_type='multi' for full control over axis names (partition_type='multi' always "
            "names its two axes 'date' and 'static_dim'/partition_static_dim)."
        ),
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run: the SQL template is "
            "rendered ONCE with partition_key_range_start/partition_key_range_end "
            "and partition_time_window_start/partition_time_window_end spanning the "
            "whole range (write the SQL against the window, not {{ partition_key }}, "
            "which is deliberately left undefined for a multi-partition run so a "
            "template that depends on it fails loudly instead of silently using one "
            "partition). 'multi_run' launches one run per partition (optionally "
            "capped via backfill_policy_max_partitions_per_run). Leave unset for "
            "Dagster's default (one run per partition, uncapped). Ignored when "
            "partition_type is not set. With return_dataframe=true, 'single_run' "
            "requires a partition-range-aware IO manager -- the default filesystem "
            "IO manager cannot persist one output spanning multiple partitions and "
            "will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="multi", optional=True)

    @classmethod
    def get_description(cls) -> str:
        return "Run a SELECT on the warehouse and materialize the result as a table (CTAS pushdown)."

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Sql Transform', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Dispatch to single-transform or collection mode -- mutually exclusive,
        same convention as external_sftp_path's asset_key/remote_path vs paths:."""
        has_single = bool(self.asset_name or self.sql)
        has_collection = bool(self.transforms)
        if has_single and has_collection:
            raise ValueError("Set either asset_name/sql (single transform) or transforms: (several transforms), not both.")
        if not has_single and not has_collection:
            raise ValueError("Set either asset_name/sql (single transform) or transforms: (several transforms).")

        if not has_collection:
            if not self.asset_name or not self.sql:
                raise ValueError("Both asset_name and sql are required in single-transform mode.")
            return self._build_single_defs(context)

        defs_list = []
        for i, entry in enumerate(self.transforms):
            if not isinstance(entry, dict):
                raise ValueError(f"transforms[{i}] must be a mapping, got {type(entry).__name__}")
            merged = {**self.model_dump(), **entry, "transforms": None}
            try:
                instance = type(self)(**merged)
            except Exception as e:
                raise ValueError(f"transforms[{i}] ({entry.get('asset_name', '<no asset_name>')!r}): {e}") from e
            if not instance.asset_name or not instance.sql:
                raise ValueError(f"transforms[{i}] is missing required field 'asset_name' or 'sql'")
            defs_list.append(instance._build_single_defs(context))
        return dg.Definitions.merge(*defs_list)

    def _build_single_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        # freshness_max_lag_minutes / freshness_cron -> FreshnessPolicy (applied to the asset(s) below)
        _column_lineage_md = _column_lineage_metadata(self)
        _freshness_policy_obj = (
            _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
            if self.freshness_max_lag_minutes is not None else None
        )
        import os

        # Capture for closure
        asset_name = self.asset_name
        url_env_var = self.connection_url_env_var
        resource_key = self.resource_key
        destination_table = self.destination_table
        sql_template = self.sql
        template_vars = self.template_vars or {}
        return_dataframe = self.return_dataframe
        if_exists = self.if_exists
        partition_columns = self.partition_columns
        upstream_keys = [
            dg.AssetKey.from_user_string(k) for k in (self.upstream_asset_keys or [])
        ]

        # Infer kinds from the env var name as a hint (best-effort).
        kinds = set(self.kinds or [])
        if not kinds:
            ev = (resource_key or url_env_var).lower()
            for hint in ("snowflake", "bigquery", "redshift", "postgres", "mysql", "trino", "duckdb"):
                if hint in ev:
                    kinds.add(hint)
                    break
            kinds.add("sql")

        tags = dict(self.asset_tags or {})
        for k in kinds:
            tags[f"dagster/kind/{k}"] = ""

        # Retry policy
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

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            None, self.partition_dimensions,
            static_dim_name=self.partition_static_dim,
            cron_schedule=self.partition_cron_schedule,
            cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )
        if partitions_def is not None and if_exists == "replace" and not return_dataframe:
            raise ValueError(
                f"{asset_name}: if_exists='replace' on a partitioned asset would DROP + recreate "
                "the WHOLE table using only the materializing partition's SELECT result, wiping "
                "every OTHER partition's data on every run. Set if_exists='overwrite_partition' "
                "(idempotent per partition; needs partition_columns) or 'append' instead."
            )
        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @dg.asset(freshness_policy=_freshness_policy_obj,
            required_resource_keys={resource_key} if resource_key else None,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            key=dg.AssetKey.from_user_string(asset_name),
            group_name=self.group_name or "warehouse_transforms",
            description=self.description or f"SQL pushdown → {destination_table}",
            tags=tags,
            deps=upstream_keys,
            owners=self.owners or [],
            retry_policy=_retry_policy,
        )
        def _sql_transform_asset(context: dg.AssetExecutionContext):
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            try:
                import sqlalchemy
            except ImportError as e:
                raise ImportError(
                    "sqlalchemy is required for sql_transform. Install with `pip install sqlalchemy` "
                    "(plus a warehouse-specific driver: snowflake-sqlalchemy, "
                    "sqlalchemy-bigquery, sqlalchemy-redshift, etc.)."
                ) from e

            url = None if resource_key else os.environ.get(url_env_var)
            if not (resource_key or url):
                raise ValueError(
                    f"Env var {url_env_var} is not set. Expected a SQLAlchemy "
                    "connection URL. Or choose a connection in resource_key."
                )

            # Auto-inject Dagster context vars into the template environment.
            # Mirrors the Snowflake TemplatedSQLComponent convention so the
            # same partition_key / asset_key bindings work across backends.
            merged_vars = {**_build_auto_vars(context), **template_vars}
            rendered_sql = _render_sql_template(sql_template, merged_vars)

            engine = _sql_engine(context, resource_key) if resource_key else sqlalchemy.create_engine(url)
            try:
                # Mode 1: return DataFrame (no CTAS / INSERT). Useful for
                # inline reads downstream of pandas transforms.
                if return_dataframe:
                    import pandas as pd
                    context.log.info(
                        f"Executing SELECT (return_dataframe=true):\n{rendered_sql}\n"
                    )
                    with engine.begin() as conn:
                        df = _read_sql(sqlalchemy.text(rendered_sql), conn)
                    context.log.info(
                        f"SQL transform complete — returned DataFrame with "
                        f"{len(df)} rows × {len(df.columns)} columns"
                    )
                    context.add_output_metadata({
                        "dagster/row_count": dg.MetadataValue.int(len(df)),
                        "sql": dg.MetadataValue.md(f"```sql\n{rendered_sql}\n```"),
                        "mode": dg.MetadataValue.text("return_dataframe"),
                    })
                    return df

                # Mode 2: CTAS / INSERT INTO <destination_table>
                if not destination_table:
                    raise ValueError(
                        "destination_table is required unless return_dataframe=true."
                    )
                overwrite_params: Optional[Dict[str, Any]] = None
                if if_exists == "replace":
                    drop_dml = f"DROP TABLE IF EXISTS {destination_table}"
                    ctas_dml = f"CREATE TABLE {destination_table} AS\n{rendered_sql}"
                    statements = [drop_dml, ctas_dml]
                    op = "CREATE TABLE AS (replace)"
                elif if_exists == "overwrite_partition":
                    if not partition_columns:
                        raise ValueError("if_exists='overwrite_partition' requires partition_columns.")
                    overwrite_params = _build_partition_overwrite_params(context, partition_columns)
                    table_exists = _has_table(engine, destination_table)
                    if not table_exists:
                        # First run: nothing to delete yet -- an initial CTAS, same as
                        # if_exists='replace' would do on an empty table.
                        statements = [f"CREATE TABLE {destination_table} AS\n{rendered_sql}"]
                        overwrite_params = None
                        op = "CREATE TABLE AS (overwrite_partition, first run)"
                    else:
                        where_clause = " AND ".join(f"{col} = :{col}" for col in overwrite_params)
                        statements = [
                            f"DELETE FROM {destination_table} WHERE {where_clause}",
                            f"INSERT INTO {destination_table}\n{rendered_sql}",
                        ]
                        op = "DELETE+INSERT (overwrite_partition)"
                else:
                    statements = [f"INSERT INTO {destination_table}\n{rendered_sql}"]
                    op = "INSERT INTO (append)"

                with engine.begin() as conn:
                    for i, stmt in enumerate(statements):
                        context.log.info(f"Executing:\n{stmt}\n")
                        # Only the DELETE (statement 0, when overwrite_partition) binds
                        # params -- partition values are never string-interpolated into SQL.
                        if overwrite_params is not None and i == 0:
                            conn.execute(sqlalchemy.text(stmt), overwrite_params)
                        else:
                            conn.execute(sqlalchemy.text(stmt))
                    try:
                        result = conn.execute(
                            sqlalchemy.text(f"SELECT COUNT(*) FROM {destination_table}")
                        )
                        rows_written = int(result.scalar() or 0)
                    except Exception:
                        rows_written = -1
            finally:
                engine.dispose()

            context.log.info(
                f"SQL transform complete — {op} on {destination_table} "
                f"({rows_written if rows_written >= 0 else '?'} rows)"
            )

            metadata: Dict[str, Any] = {
                "destination_table": dg.MetadataValue.text(destination_table),
                "operation": dg.MetadataValue.text(op),
                "sql": dg.MetadataValue.md(f"```sql\n{rendered_sql}\n```"),
            }
            if rows_written >= 0:
                metadata["dagster/row_count"] = dg.MetadataValue.int(rows_written)
            return dg.MaterializeResult(metadata=metadata)

        check_defs = self._build_checks(dg.AssetKey.from_user_string(asset_name), url_env_var)

        return dg.Definitions(assets=[_sql_transform_asset], asset_checks=check_defs or None)

    def _build_checks(self, asset_key: "dg.AssetKey", url_env_var: str) -> List[Any]:
        """One @dg.asset_check per `checks:` entry: `sql`'s first row's first
        column is a violation count (0 passes, any other value fails), run
        against the same connection/template-rendering as the main
        transform. Rendered with the same auto-injected partition context,
        so a check can reference {{ partition_key }}/etc. too."""
        if not self.checks:
            return []
        import os

        defs: List[Any] = []
        for i, check_cfg in enumerate(self.checks):
            if not isinstance(check_cfg, dict) or not check_cfg.get("name") or not check_cfg.get("sql"):
                raise ValueError(f"checks[{i}] must be a mapping with at least 'name' and 'sql'.")
            defs.append(_make_sql_transform_check(
                asset_key=asset_key,
                check_name=check_cfg["name"],
                check_sql_template=check_cfg["sql"],
                blocking=bool(check_cfg.get("blocking", False)),
                url_env_var=url_env_var,
                resource_key=self.resource_key,
                template_vars=self.template_vars or {},
            ))
        return defs


def _has_table(engine, table: str) -> bool:
    if not isinstance(engine, _PlainEngine):
        import sqlalchemy
        return sqlalchemy.inspect(engine).has_table(table)
    try:
        with engine.connect() as conn:
            conn.exec_driver_sql(f"SELECT * FROM {table} WHERE 1 = 0")
        return True
    except Exception as exc:  # noqa: BLE001 -- every driver has its own error for this
        if re.search(r"not exist|not found|doesn't exist|no such table|unknown table|not_found", str(exc), re.I):
            return False
        raise


def _make_sql_transform_check(asset_key, check_name, check_sql_template, blocking, url_env_var, template_vars, resource_key=None):
    """Factory function, not a default-argument trick inside the `checks:` loop
    -- a plain closure over loop variables would have every check share the
    LAST entry's sql/name (the same late-binding bug this registry's other
    per-item factory functions already guard against)."""
    import os

    @dg.asset_check(asset=asset_key, name=check_name, blocking=blocking,
                    required_resource_keys={resource_key} if resource_key else None)
    def _check(context: dg.AssetCheckExecutionContext):
        import sqlalchemy

        url = None if resource_key else os.environ.get(url_env_var)
        if not (resource_key or url):
            raise ValueError(f"Env var {url_env_var} is not set. Expected a SQLAlchemy connection URL.")
        merged_vars = {**_build_auto_vars(context), **template_vars}
        rendered = _render_sql_template(check_sql_template, merged_vars)
        engine = _sql_engine(context, resource_key) if resource_key else sqlalchemy.create_engine(url)
        try:
            with engine.begin() as conn:
                result = conn.execute(sqlalchemy.text(rendered))
                row = result.fetchone()
                count = row[0] if row else 0
        finally:
            engine.dispose()
        return dg.AssetCheckResult(passed=(count in (0, None)), metadata={"violation_count": count})

    return _check


def _build_auto_vars(context) -> Dict[str, Any]:
    """Dagster context vars auto-injected into the template environment --
    same bindings (partition_key/partition_keys/run_id/asset_key/etc.) for
    both the main transform's SQL and each `checks:` entry's SQL.
    AssetCheckExecutionContext has no `.asset_key`/`.run_id` the way
    AssetExecutionContext does (confirmed via `dir()`) -- `.check_specs[0]
    .asset_key` and `.run.run_id` work for both context types."""
    auto_vars: Dict[str, Any] = {"run_id": context.run.run_id}
    try:
        auto_vars["asset_key"] = "/".join(context.asset_key.path)
    except AttributeError:
        try:
            auto_vars["asset_key"] = "/".join(context.check_specs[0].asset_key.path)
        except Exception:
            pass
    if context.has_partition_key:
        pk = context.partition_key
        auto_vars["partition_key"] = pk
        auto_vars["partition_keys"] = [pk]
    elif context.has_partition_key_range:
        auto_vars["partition_keys"] = list(context.partition_keys)
    if context.has_partition_key or context.has_partition_key_range:
        try:
            pk_range = context.partition_key_range
            auto_vars["partition_key_range_start"] = pk_range.start
            auto_vars["partition_key_range_end"] = pk_range.end
        except Exception:
            pass
        try:
            tw = context.partition_time_window
            auto_vars["partition_time_window_start"] = tw.start.isoformat()
            auto_vars["partition_time_window_end"] = tw.end.isoformat()
        except Exception:
            pass
    return auto_vars


def _render_sql_template(sql_template: str, merged_vars: Dict[str, Any]) -> str:
    """Prefer Jinja2 (supports `{% if %}` / `{% for %}` / filters). Fall back
    to plain str.replace if Jinja2 isn't installed -- backward compatible
    with the simple `{{ name }}` shape."""
    try:
        import jinja2
        return jinja2.Template(sql_template, undefined=jinja2.StrictUndefined).render(**merged_vars)
    except ImportError:
        rendered_sql = sql_template
        for k, v in merged_vars.items():
            rendered_sql = rendered_sql.replace("{{ " + k + " }}", str(v))
            rendered_sql = rendered_sql.replace("{{" + k + "}}", str(v))
        return rendered_sql


def _build_partition_overwrite_params(context, partition_columns: Dict[str, str]) -> Dict[str, Any]:
    """Return {destination_column: value} for the current run's partition, to
    bind via SQLAlchemy's named-parameter syntax (:column) in the DELETE
    WHERE clause -- never string-interpolated. Single-axis partitions_def:
    partition_columns must have exactly one entry; its column is matched
    against the plain partition_key. Multi-axis (MultiPartitionsDefinition):
    each entry's column is matched against that dimension's value."""
    if not context.has_partition_key:
        raise ValueError(
            "if_exists='overwrite_partition' requires a single partition_key per run (not a "
            "backfill range) -- set backfill_policy='multi_run' or leave it unset."
        )
    pk = context.partition_key
    keys_by_dimension = getattr(pk, "keys_by_dimension", None)
    if keys_by_dimension:
        params = {}
        for dim, column in partition_columns.items():
            if dim not in keys_by_dimension:
                raise ValueError(
                    f"if_exists='overwrite_partition': partition_columns key {dim!r} is not a real "
                    f"partition dimension (have: {sorted(keys_by_dimension)})."
                )
            params[column] = keys_by_dimension[dim]
        return params
    if len(partition_columns) != 1:
        raise ValueError(
            "if_exists='overwrite_partition': partition_columns must have exactly one entry for a "
            "single-axis partitions_def."
        )
    column = next(iter(partition_columns.values()))
    return {column: str(pk)}


def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    static_dim_name=None,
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
        DynamicPartitionsDefinition, TimeWindowPartitionsDefinition,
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
            if not spec.get("start"):
                raise ValueError("partition dimension type='cron' requires 'start' (ISO date)")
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
            (static_dim_name or "static_dim"): StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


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

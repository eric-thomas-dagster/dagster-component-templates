"""SqlServerChangeTrackingAssetComponent.

Reads changed rows from a SQL Server table with Change Tracking enabled
(`ALTER TABLE ... ENABLE CHANGE_TRACKING`), using SQL Server's own
`CHANGETABLE(CHANGES ...)` function -- not a generic polling diff, the real
native CDC-lite mechanism SQL Server has shipped since 2008.

How the cursor (last synced version) is tracked: this asset reads its OWN
previous materialization's metadata (`instance.get_asset_records([self_key])`
-> `.asset_entry.last_materialization_record` -> output metadata `ct_version`)
rather than external state storage -- the same pattern this registry already
uses for `openlineage_export_job`'s column-lineage lookups. No prior
materialization means a first run: do a full table load instead of
`CHANGETABLE`, with the current `CHANGE_TRACKING_CURRENT_VERSION()` as the
new baseline.

A real correctness nuance handled explicitly: SQL Server only retains change
history back to `CHANGE_TRACKING_MIN_VALID_VERSION(table)` (bounded by the
table's `CHANGE_RETENTION` setting). If the stored cursor is older than that
-- the server cleaned up history since the last run -- `CHANGETABLE` would
either error or silently miss changes. This checks that explicitly and falls
back to a full reload with a warning log, rather than returning wrong data.

Real, verified T-SQL (CHANGE_TRACKING_CURRENT_VERSION, CHANGE_TRACKING_
MIN_VALID_VERSION, CHANGETABLE(CHANGES ...), SYS_CHANGE_OPERATION/
SYS_CHANGE_VERSION) -- a stable, long-documented SQL Server feature, not
from a web API that could drift. `columns` lists every base-table column to
track besides the primary key, since `CHANGETABLE`'s own columns (change
metadata + the primary key only -- it does not carry other column values)
must be joined back to the base table, which needs explicit column names
rather than `SELECT *`.
"""
import re
import contextlib
from typing import Any, Dict, List, Optional, Union

import pandas as pd
import dagster as dg
from pydantic import Field


def _quote_ident(name: str) -> str:
    return f"[{name}]"


def _qualified_table(schema: str, table: str) -> str:
    return f"{_quote_ident(schema)}.{_quote_ident(table)}"


def _build_current_version_sql() -> str:
    return "SELECT CHANGE_TRACKING_CURRENT_VERSION() AS current_version"


def _build_min_valid_version_sql(schema: str, table: str) -> str:
    return f"SELECT CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('{schema}.{table}')) AS min_valid_version"


def _build_full_load_sql(schema: str, table: str, pk_columns: List[str], columns: List[str]) -> str:
    all_cols = list(pk_columns) + [c for c in columns if c not in pk_columns]
    cols_sql = ", ".join(_quote_ident(c) for c in all_cols)
    return f"SELECT {cols_sql} FROM {_qualified_table(schema, table)}"


def _build_incremental_sql(schema: str, table: str, pk_columns: List[str], columns: List[str]) -> str:
    qtable = _qualified_table(schema, table)
    pk_select = ", ".join(f"CT.{_quote_ident(c)}" for c in pk_columns)
    other_cols = [c for c in columns if c not in pk_columns]
    other_select = ", ".join(f"T.{_quote_ident(c)}" for c in other_cols)
    select_cols = pk_select + (f", {other_select}" if other_select else "")
    join_on = " AND ".join(f"CT.{_quote_ident(c)} = T.{_quote_ident(c)}" for c in pk_columns)
    return (
        f"SELECT CT.SYS_CHANGE_OPERATION AS sys_change_operation, CT.SYS_CHANGE_VERSION AS sys_change_version, {select_cols} "
        f"FROM CHANGETABLE(CHANGES {qtable}, :since_version) AS CT "
        f"LEFT JOIN {qtable} AS T ON {join_on} "
        "ORDER BY CT.SYS_CHANGE_VERSION"
    )


def _fetchall_as_df(result) -> pd.DataFrame:
    rows = result.fetchall()
    cols = list(result.keys())
    return pd.DataFrame(rows, columns=cols)


def _read_changes(conn, schema: str, table: str, pk_columns: List[str], columns: List[str],
                   last_version: Optional[int], log) -> "tuple[pd.DataFrame, int]":
    """conn: a SQLAlchemy Connection (or any object whose .execute(sa.text(...), params) returns a
    result with .fetchall()/.keys()). Returns (changes_df, new_version_to_persist)."""
    import sqlalchemy as sa

    current_version = int(conn.execute(sa.text(_build_current_version_sql())).fetchone()[0])

    if last_version is None:
        log.info(f"sql_server_change_tracking_asset: no prior ct_version found for {schema}.{table} -- full initial load.")
        df = _fetchall_as_df(conn.execute(sa.text(_build_full_load_sql(schema, table, pk_columns, columns))))
        df["sys_change_operation"] = "I"
        df["sys_change_version"] = current_version
        return df, current_version

    min_valid_row = conn.execute(sa.text(_build_min_valid_version_sql(schema, table))).fetchone()
    min_valid_version = int(min_valid_row[0]) if min_valid_row and min_valid_row[0] is not None else None

    if min_valid_version is not None and last_version < min_valid_version:
        log.warning(
            f"sql_server_change_tracking_asset: stored ct_version={last_version} is older than "
            f"CHANGE_TRACKING_MIN_VALID_VERSION={min_valid_version} for {schema}.{table} -- change "
            "history has been cleaned up since the last run. Falling back to a full reload instead of "
            "risking missed changes."
        )
        df = _fetchall_as_df(conn.execute(sa.text(_build_full_load_sql(schema, table, pk_columns, columns))))
        df["sys_change_operation"] = "I"
        df["sys_change_version"] = current_version
        return df, current_version

    df = _fetchall_as_df(conn.execute(sa.text(_build_incremental_sql(schema, table, pk_columns, columns)), {"since_version": last_version}))
    return df, current_version


def _make_engine(url: str):
    import sqlalchemy as sa
    return sa.create_engine(url, poolclass=sa.pool.NullPool)


def _get_last_ct_version(instance, asset_key) -> Optional[int]:
    """Read this asset's own previous materialization's ct_version metadata -- the cursor for the
    next incremental read. None means "no prior run / first materialization"."""
    try:
        records = instance.get_asset_records([asset_key])
    except Exception:
        return None
    if not records:
        return None
    last_mat = records[0].asset_entry.last_materialization_record
    if last_mat is None:
        return None
    try:
        metadata = last_mat.event_log_entry.dagster_event.event_specific_data.materialization.metadata
    except Exception:
        return None
    value = metadata.get("ct_version") if metadata else None
    return int(value.value) if value is not None else None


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


class SqlServerChangeTrackingAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Read changed rows from a SQL Server Change-Tracking-enabled table.

    Requires `ALTER TABLE <schema>.<table> ENABLE CHANGE_TRACKING` (and
    `ALTER DATABASE ... SET CHANGE_TRACKING = ON`) already set up on the
    SQL Server side -- this component only reads, it never enables tracking
    itself.
    """

    asset_name: str = Field(description="Dagster asset key.")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the SQL Server connection to use, set up once in this project. Its login is used instead of connection_url_env_var.")
    connection_url_env_var: Optional[str] = Field(default=None, description="Env var holding a SQLAlchemy connection URL, e.g. 'mssql+pyodbc://user:pass@dsn'.", json_schema_extra={"ui:widget": "env_var"})
    schema_name: str = Field(description="SQL Server schema the table lives in, e.g. 'dbo'.")
    table_name: str = Field(description="Table name (without schema).")
    primary_key_columns: List[str] = Field(description="The table's primary key column(s), in order. Required -- CHANGETABLE only carries these plus change metadata; other columns are joined back from the base table.")
    columns: List[str] = Field(description="Every column to read, including primary_key_columns. Required -- CHANGETABLE can't be queried with SELECT *.")

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Defaults to ['mssql', 'cdc'].")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys.")

    freshness_max_lag_minutes: Optional[int] = Field(default=None)
    freshness_cron: Optional[str] = Field(default=None)

    retry_policy_max_retries: Optional[int] = Field(default=None)
    retry_policy_delay_seconds: Optional[int] = Field(default=None)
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
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Sql Server Change Tracking Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if not self.primary_key_columns:
            raise ValueError("primary_key_columns must be non-empty.")
        missing_pk = [c for c in self.primary_key_columns if c not in self.columns]
        if missing_pk:
            raise ValueError(f"primary_key_columns {missing_pk} must also be listed in columns.")

        _self = self
        _inferred_kinds = list(self.kinds or ["mssql", "cdc"])
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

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

        @dg.asset(
            name=self.asset_name,
            required_resource_keys={self.resource_key} if self.resource_key else None,
            group_name=self.group_name,
            description=self.description or f"SQL Server Change Tracking: {self.schema_name}.{self.table_name}",
            owners=self.owners or [],
            tags=_all_tags,
            kinds=set(_inferred_kinds),
            deps=[dg.AssetKey.from_user_string(d) for d in (self.deps or [])],
            freshness_policy=_freshness_policy,
            retry_policy=_retry_policy,
        )
        def _sql_server_change_tracking_asset(context: dg.AssetExecutionContext) -> pd.DataFrame:
            self = _self
            import os

            url = None if self.resource_key else os.environ.get(self.connection_url_env_var or "")
            if not (self.resource_key or url):
                raise RuntimeError(f"Env var {self.connection_url_env_var!r} is not set. Expected a SQLAlchemy connection URL, or a connection in resource_key.")

            last_version = _get_last_ct_version(context.instance, context.asset_key)
            engine = _sql_engine(context, self.resource_key) if self.resource_key else _make_engine(url)
            try:
                with engine.connect() as conn:
                    df, new_version = _read_changes(
                        conn, self.schema_name, self.table_name, self.primary_key_columns, self.columns,
                        last_version, context.log,
                    )
            finally:
                engine.dispose()

            op_counts = df["sys_change_operation"].value_counts().to_dict() if "sys_change_operation" in df.columns and len(df) else {}
            context.log.info(
                f"sql_server_change_tracking_asset: {len(df)} changed row(s) for "
                f"{self.schema_name}.{self.table_name} (ct_version {last_version} -> {new_version}), ops={op_counts}"
            )

            context.add_output_metadata({
                "ct_version": dg.MetadataValue.int(new_version),
                "previous_ct_version": dg.MetadataValue.int(last_version) if last_version is not None else dg.MetadataValue.text("none (first run)"),
                "dagster/row_count": dg.MetadataValue.int(len(df)),
                "row_count": dg.MetadataValue.int(len(df)),
                "operation_counts": dg.MetadataValue.json({str(k): int(v) for k, v in op_counts.items()}),
            })
            return df

        return dg.Definitions(assets=[_sql_server_change_tracking_asset])

"""IcebergMaintenanceJobComponent.

Recurring maintenance for Apache Iceberg tables: OPTIMIZE (compaction),
expire old snapshots, remove orphan files, rewrite manifests. Configurable
per-engine — works against Spark, Trino, Athena via SQL.

Each maintenance op runs sequentially within one Dagster job; a schedule
(optional) drives recurring execution. Op-level retry policy is honored.
"""

import re
import contextlib
import importlib
import os
from typing import Optional

import dagster as dg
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



def _resolve_engine_sql(engine: str, op: str, table: str, params: dict) -> str:
    """Return the engine-specific SQL for a maintenance op."""
    if engine == "spark":
        if op == "optimize":
            target_size = params.get("target_file_size_bytes", 134217728)  # 128 MiB
            return (
                f"CALL system.rewrite_data_files("
                f"table => '{table}', "
                f"options => map('target-file-size-bytes', '{target_size}'))"
            )
        if op == "expire_snapshots":
            older_than_days = params.get("older_than_days", 7)
            retain_last = params.get("retain_last", 5)
            return (
                f"CALL system.expire_snapshots("
                f"table => '{table}', "
                f"older_than => TIMESTAMP '{params.get('older_than_iso', '')}', "
                f"retain_last => {retain_last})"
            ) if params.get("older_than_iso") else (
                f"CALL system.expire_snapshots("
                f"table => '{table}', "
                f"retain_last => {retain_last})"
            )
        if op == "remove_orphan_files":
            return f"CALL system.remove_orphan_files(table => '{table}')"
        if op == "rewrite_manifests":
            return f"CALL system.rewrite_manifests(table => '{table}')"
    if engine == "trino":
        if op == "optimize":
            return f"ALTER TABLE {table} EXECUTE optimize"
        if op == "expire_snapshots":
            retention = params.get("retention", "7d")
            return f"ALTER TABLE {table} EXECUTE expire_snapshots(retention_threshold => '{retention}')"
        if op == "remove_orphan_files":
            retention = params.get("retention", "7d")
            return f"ALTER TABLE {table} EXECUTE remove_orphan_files(retention_threshold => '{retention}')"
        if op == "rewrite_manifests":
            return f"ALTER TABLE {table} EXECUTE rewrite_manifests"
    if engine == "athena":
        # Athena Iceberg supports OPTIMIZE + VACUUM
        if op == "optimize":
            return f"OPTIMIZE {table} REWRITE DATA USING BIN_PACK"
        if op == "expire_snapshots" or op == "remove_orphan_files":
            return f"VACUUM {table}"
    raise ValueError(f"unsupported engine={engine!r} or op={op!r}")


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


class IcebergMaintenanceJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Cron-driven Iceberg maintenance: optimize / expire snapshots / remove orphans / rewrite manifests."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule)")
    default_status: str = Field(default="STOPPED")

    engine: str = Field(description="spark | trino | athena")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the database connection to use, set up once in this project. Its login is used instead of connection_string_env.")
    connection_string_env: str = Field(
        default="ICEBERG_DB_URL",
        description="Env var with SQLAlchemy URL for the engine (e.g. 'trino://user@host:443/iceberg')",
    )

    tables: list = Field(description="List of fully-qualified table names (e.g. ['catalog.db.orders'])")
    operations: list = Field(
        default_factory=lambda: ["optimize", "expire_snapshots", "remove_orphan_files"],
        description="Subset of: optimize | expire_snapshots | remove_orphan_files | rewrite_manifests",
    )
    operation_params: Optional[dict] = Field(
        default=None,
        description="Per-op params: {optimize: {target_file_size_bytes: ...}, expire_snapshots: {older_than_days: 7, retain_last: 5}}",
    )

    fail_fast: bool = Field(default=True, description="Stop on first error (False = collect errors and continue)")
    retry_max_retries: Optional[int] = Field(default=None)
    retry_delay_seconds: Optional[int] = Field(default=None)
    job_tags: Optional[dict] = Field(default=None)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Iceberg Maintenance Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        retry = None
        if self.retry_max_retries:
            retry = dg.RetryPolicy(
                max_retries=self.retry_max_retries,
                delay=self.retry_delay_seconds or 1,
                backoff=dg.Backoff.EXPONENTIAL,
            )

        @dg.op(name=f"{self.job_name}_op", required_resource_keys={self.resource_key} if self.resource_key else None, retry_policy=retry)
        def _maintenance(context):
            from sqlalchemy import create_engine, text
            resource_key = _self.resource_key
            if resource_key:
                engine = _sql_engine(context, resource_key, autocommit=True)
            else:
                engine = create_engine(_require_env(_self.connection_string_env), isolation_level="AUTOCOMMIT")
            errors = []
            results = []
            params = _self.operation_params or {}
            with engine.connect() as conn:
                for table in _self.tables:
                    for op_name in _self.operations:
                        op_params = params.get(op_name, {})
                        try:
                            sql = _resolve_engine_sql(_self.engine, op_name, table, op_params)
                            context.log.info(f"[{table}] {op_name}: {sql[:200]}")
                            conn.execute(text(sql))
                            results.append({"table": table, "op": op_name, "ok": True})
                        except Exception as exc:
                            msg = f"[{table}] {op_name} failed: {exc}"
                            context.log.error(msg)
                            errors.append(msg)
                            results.append({"table": table, "op": op_name, "ok": False, "error": str(exc)})
                            if _self.fail_fast:
                                raise
            if errors and not _self.fail_fast:
                raise Exception(f"{len(errors)}/{len(results)} ops failed")
            context.log.info(f"completed {sum(1 for r in results if r['ok'])}/{len(results)} ops")
            return {"results": results}

        @dg.job(name=self.job_name, tags=self.job_tags or None)
        def _the_job():
            _maintenance()

        defs_kwargs = {"jobs": [_the_job]}
        if self.schedule:
            sched = dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule, job=_the_job,
                default_status=dg.DefaultScheduleStatus.STOPPED if self.default_status.upper() == "STOPPED" else dg.DefaultScheduleStatus.RUNNING,
            )
            defs_kwargs["schedules"] = [sched]
        return dg.Definitions(**defs_kwargs)

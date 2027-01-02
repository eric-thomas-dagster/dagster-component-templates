"""SqlCommandJobComponent.

Execute a SQL maintenance command (VACUUM, ANALYZE, REFRESH MATERIALIZED VIEW, etc.) — no asset.
"""

import re
import contextlib
import os
from typing import Optional

import dagster as dg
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


class SqlCommandJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Execute a SQL maintenance command (VACUUM, ANALYZE, REFRESH MATERIALIZED VIEW, etc.) — no asset."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule)")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the database connection to use, set up once in this project. Its login is used instead of connection_string_env.")
    connection_string_env: str = Field(default="DATABASE_URL", description="Env var with SQLAlchemy URL")
    sql: str = Field(description="SQL statement to execute (one or many, separated by semicolons)")
    autocommit: bool = Field(default=True, description="Required for VACUUM, certain DDL on Postgres")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Sql Command Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self

        @dg.op(name=f"{self.job_name}_op", required_resource_keys={self.resource_key} if self.resource_key else None)
        def _the_op(context: dg.OpExecutionContext):
            self = _self  # so body can use `self.<field>`
            from sqlalchemy import create_engine, text
            import os
            resource_key = self.resource_key
            if resource_key:
                engine = _sql_engine(context, resource_key, autocommit=self.autocommit)
            else:
                engine = create_engine(_require_env(self.connection_string_env), isolation_level="AUTOCOMMIT" if self.autocommit else None)
            with engine.connect() as conn:
                for stmt in [s.strip() for s in self.sql.split(";") if s.strip()]:
                    context.log.info(f"executing: {stmt[:120]}...")
                    conn.execute(text(stmt))
            context.log.info("sql complete")

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _the_op()

        defs_kwargs = {"jobs": [_the_job]}
        if self.schedule:
            sched = dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule, job=_the_job,
                default_status=dg.DefaultScheduleStatus.STOPPED if self.default_status.upper() == "STOPPED" else dg.DefaultScheduleStatus.RUNNING,
            )
            defs_kwargs["schedules"] = [sched]
        return dg.Definitions(**defs_kwargs)

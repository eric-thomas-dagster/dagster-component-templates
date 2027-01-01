"""SqlCheckComponent.

Runs a SQL query and fails the check if the first returned row has any falsy value:
the query's first row is evaluated with Python `bool()` casting on each value; if ANY value is falsy (`False`, `0`, `""`,
`[]`, `{}`, `None`), the check fails. Zero rows returned is also a failure ("the
following query returned zero rows"), not a pass-by-default or a skip.

This is a distinct, narrower contract than `enhanced_data_quality_checks`'s
`custom_sql_check`, which requires an explicit `expected_result`/`comparison` pair
rather than evaluating first-row truthiness natively — `SELECT COUNT(*) = 0 FROM
errors` just works here with no extra config.

There is no tolerance/threshold parameter: compare against a threshold in the SQL itself
(`SELECT COUNT(*) < 10 FROM errors`), or use `custom_sql_check` with `expected_result` /
`comparison`.
"""
import re
import contextlib
from typing import Any, Dict, Optional

import dagster as dg
from dagster import AssetCheckResult, AssetCheckSeverity, AssetKey, asset_check
from pydantic import Field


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


# BEGIN sql connection helper (inlined per component; keep copies identical, see tests/test_sensor_connections.py)
class _PlainSqlEngine:
    """The part of a SQLAlchemy engine this component uses (connect / execute / dispose), over a connection that only has
    get_connection(): Snowflake, DuckDB, MySQL, Redshift, Databricks, Trino and so on."""

    def __init__(self, resource):
        self._resource = resource

    @contextlib.contextmanager
    def connect(self):
        with contextlib.ExitStack() as stack:
            opened = self._resource.get_connection()
            if hasattr(opened, "cursor"):
                stack.callback(opened.close)
            else:  # get_connection() is a context manager
                opened = stack.enter_context(opened)
            yield _PlainSqlConnection(opened)

    def dispose(self):
        pass


class _PlainSqlConnection:
    def __init__(self, connection):
        self._connection = connection

    def execute(self, statement, params=None):
        def literal(match):
            value = (params or {}).get(match.group(1))
            if match.group(1) not in (params or {}):
                return match.group(0)
            if isinstance(value, (int, float)):
                return str(value)
            value = str(value)
            if "\\" in value:  # some databases read a backslash as an escape
                raise ValueError(f"Can't use {value!r} in a query: it contains a backslash.")
            return "'" + value.replace("'", "''") + "'"

        cursor = self._connection.cursor()
        cursor.execute(re.sub(r"(?<!:):([A-Za-z_]\w*)", literal, getattr(statement, "text", statement)))
        return _PlainSqlResult([c[0] for c in cursor.description or []], cursor.fetchall() if cursor.description else [])


class _PlainSqlResult:
    def __init__(self, columns, rows):
        self._columns, self._rows = columns, [tuple(row) for row in rows]

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def scalar(self):
        return self._rows[0][0] if self._rows else None

    def mappings(self):
        return _PlainSqlResult(self._columns, [])._with(dict(zip(self._columns, row)) for row in self._rows)

    def _with(self, rows):
        self._rows = list(rows)
        return self

    def all(self):
        return self._rows


def _sql_engine(resource):
    """Something to run SQL with, from a connection set up in this project (or a SQLAlchemy engine)."""
    if hasattr(resource, "connect"):
        return resource
    if hasattr(resource, "get_engine"):
        return resource.get_engine()
    if isinstance(getattr(resource, "connection_string", None), str):
        from sqlalchemy import create_engine

        return create_engine(resource.connection_string)
    if hasattr(resource, "get_connection"):
        return _PlainSqlEngine(resource)
    raise TypeError(f"{type(resource).__name__} isn't a database connection.")
# END sql connection helper


class SqlCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a SQL query; fail if the first row's values aren't all truthy.

    `SELECT COUNT(*) FROM foo` fails only if the count is 0. `SELECT a, b FROM foo LIMIT 1`
    fails if either `a` or `b` is falsy (0, '', NULL, false). Zero rows returned is always
    a failure, not a pass.

    Example:
        ```yaml
        type: dagster_community_components.SqlCheckComponent
        attributes:
          asset_key: warehouse/orders
          connection_string_env_var: DATABASE_URL
          sql: "SELECT COUNT(*) = 0 FROM orders WHERE status = 'error' AND dt = '{partition_date}'"
        ```
    """

    asset_key: str = Field(description="Asset key to attach this check to (slash- or dot-separated path).")
    sql: str = Field(
        description="SQL to execute. The check fails if the first returned row has any falsy value "
                    "(Python bool() casting: False, 0, '', [], {}, NULL/None), or if zero rows are "
                    "returned. {partition_key}/{partition_date}/{partition_start}/{partition_end} tokens "
                    "are substituted on a partitioned run."
    )
    connection_string_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing the SQLAlchemy connection string "
                    "(e.g., 'postgresql://user:pass@host:5432/db'). Set this OR resource_key, not both.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a database connection in this project. Its login is used instead of the "
            "connection settings here. Set this or connection_string_env_var, not both. A SQLAlchemy engine "
            "registered as a resource also works."
        ),
    )
    severity_override: Optional[str] = Field(
        default=None,
        description="Optional — 'WARN' or 'ERROR'. Defaults to ERROR.",
    )

    blocking: bool = Field(
        default=False,
        description="Stop the run when this check doesn't pass: the steps after the asset don't run and the run fails, like a failed Airflow check task. Off: the result is recorded and the run goes on.",
    )
    check_name: Optional[str] = Field(
        default=None,
        description="Name of the asset check (default 'sql_check'). Set it to put two of these checks on one asset.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='SQL Check', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if bool(self.connection_string_env_var) == bool(self.resource_key):
            raise ValueError(
                "SqlCheckComponent: set exactly one of connection_string_env_var or resource_key, "
                "not both and not neither."
            )
        _self = self
        asset_key = AssetKey(self.asset_key.replace(".", "/").split("/"))
        severity = (
            AssetCheckSeverity.WARN
            if self.severity_override and self.severity_override.upper() == "WARN"
            else AssetCheckSeverity.ERROR
        )
        required_resource_keys = {self.resource_key} if self.resource_key else set()

        @asset_check(
            name=self.check_name or "sql_check",
            asset=asset_key,
            description=f"Run SQL and fail if the first row isn't all-truthy: {self.sql}",
            required_resource_keys=required_resource_keys,
            blocking=self.blocking,
        )
        def sql_check(context) -> AssetCheckResult:
            import os

            from sqlalchemy import text

            tokens = _partition_vars(context)
            sql = _substitute_partition(_self.sql, tokens)

            if _self.connection_string_env_var:
                from sqlalchemy import create_engine

                conn_str = os.environ.get(_self.connection_string_env_var)
                if not conn_str:
                    return AssetCheckResult(
                        passed=False, severity=severity,
                        metadata={"error": f"Environment variable {_self.connection_string_env_var} is not set"},
                    )
                engine = create_engine(conn_str)
                with engine.connect() as conn:
                    row = conn.execute(text(sql)).fetchone()
            else:
                resource = getattr(context.resources, _self.resource_key, None)
                if resource is None:
                    return AssetCheckResult(
                        passed=False, severity=severity,
                        metadata={"error": f"resource '{_self.resource_key}' not found on context"},
                    )
                with _sql_engine(resource).connect() as conn:
                    row = conn.execute(text(sql)).fetchone()

            if row is None:
                return AssetCheckResult(
                    passed=False, severity=severity,
                    description=f"The following query returned zero rows: {sql}",
                    metadata={"sql": sql, "rows_returned": 0},
                )

            records = list(row)
            passed = all(records)
            return AssetCheckResult(
                passed=passed,
                severity=severity,
                description=(
                    "All values in the first returned row evaluated to true" if passed
                    else f"Test failed.\nQuery:\n{sql}\nResults:\n{records!s}"
                ),
                metadata={"sql": sql, "first_row": str(records)},
            )

        return dg.Definitions(asset_checks=[sql_check])

"""Databricks SQL Resource component.

This is NOT the same thing as `databricks_resource` (which wraps
`dagster_databricks.DatabricksClientResource` -- job/cluster submission and
management, with no SQL query capability at all). This component is for
querying a Databricks SQL Warehouse directly: it wraps the official
`databricks-sql-connector` package, whose connection object is DB-API
2.0 / PEP 249 compliant (confirmed against Databricks' own docs) -- so it
plugs directly into `get_connection()`-based dispatch (the same contract
`_ingest_warehouse_query` already uses for Postgres/Snowflake/DuckDB/MySQL),
no new dispatch logic required.

Use this as the `resource_key` in any component's `source: {kind:
warehouse_query, resource_key: databricks_sql_resource, sql: ...}` field.
"""
import datetime as _dt
import decimal as _decimal
import json as _json
import re as _re
from typing import Any, Dict, List, Optional, Sequence

import dagster as dg
from pydantic import Field

# Identifiers that need no quoting are left unquoted; anything else is `back-quoted`.
_PLAIN_IDENT_RE = _re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# Databricks SQL caps named parameter markers per statement; a multi-row INSERT is chunked under it.
_MAX_PARAMS_PER_STATEMENT = 256


def _quote_ident(name: str) -> str:
    if _PLAIN_IDENT_RE.match(name):
        return name
    return "`" + name.replace("`", "``") + "`"


def _column_type(value: Any) -> str:
    """Databricks SQL column type for a Python value (create_table=True infers types from the rows)."""
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int):
        return "BIGINT"
    if isinstance(value, float):
        return "DOUBLE"
    if isinstance(value, _decimal.Decimal):
        return "DECIMAL(38, 9)"
    if isinstance(value, _dt.datetime):
        return "TIMESTAMP"
    if isinstance(value, _dt.date):
        return "DATE"
    if isinstance(value, (bytes, bytearray)):
        return "BINARY"
    return "STRING"


def _bind_value(value: Any) -> Any:
    """Objects and arrays are bound as JSON text; everything else as-is."""
    return _json.dumps(value, default=str) if isinstance(value, (dict, list)) else value


def _row_dicts(rows: Any) -> List[Dict[str, Any]]:
    """Accept a list of dicts or a pandas DataFrame."""
    if hasattr(rows, "to_dict") and hasattr(rows, "columns"):
        rows = rows.to_dict(orient="records")
    return [dict(r) for r in rows]


def _columns_of(rows: Sequence[Dict[str, Any]]) -> List[str]:
    """Every key, in first-seen order (a key missing from a row is bound as NULL)."""
    cols: List[str] = []
    for r in rows:
        for k in r:
            if k not in cols:
                cols.append(k)
    return cols


def _first_value(rows: Sequence[Dict[str, Any]], col: str) -> Any:
    """The first row's value, or the first non-null value further down when the first row has NULL."""
    for r in rows:
        if r.get(col) is not None:
            return r[col]
    return None


class DatabricksSqlResource(dg.ConfigurableResource):
    """Provides a databricks-sql-connector connection to a SQL Warehouse."""

    server_hostname: str
    http_path: str
    access_token: str
    catalog: Optional[str] = None
    schema_name: Optional[str] = None

    @staticmethod
    def normalize_hostname(value: str) -> str:
        """`https://dbc-x.cloud.databricks.com/` -> `dbc-x.cloud.databricks.com`: databricks-sql-connector wants a bare hostname, while a
        workspace URL (what Airflow connections and DATABRICKS_HOST usually hold) carries a scheme and sometimes a trailing slash or path."""
        v = (value or "").strip()
        for prefix in ("https://", "http://"):
            if v.lower().startswith(prefix):
                v = v[len(prefix):]
        return v.split("/", 1)[0]

    def get_connection(self):
        from databricks import sql
        kwargs = {
            "server_hostname": self.normalize_hostname(self.server_hostname),
            "http_path": self.http_path,
            "access_token": self.access_token,
        }
        if self.catalog:
            kwargs["catalog"] = self.catalog
        if self.schema_name:
            kwargs["schema"] = self.schema_name
        return sql.connect(**kwargs)

    def execute(self, statements, return_last: bool = True, params: Optional[Any] = None, fetch_dicts: bool = False,
                none_if_no_result_set: bool = False):
        """Run one statement or a list of statements in order on one cursor (one SQL statement each: the warehouse
        runs a single statement per call). Returns the last statement's rows as a list of tuples (None when it returns no
        rows), or with return_last=False one such entry per statement -- the shape Airflow's DatabricksSqlOperator pushed
        to XCom with its default handler.

        `params` (a dict for `:name` markers) is bound to every statement. `fetch_dicts=True` returns each row as a
        {column: value} dict and `[]` (not None) for a statement that returns no rows -- the shape
        `execute(sql, fetch_dicts=True)` has on the Postgres, Snowflake and SQL URL resources. Default False: tuples /
        None, unchanged.

        `none_if_no_result_set=True` makes a statement with no result set (`cursor.description` empty: DDL, DML) come
        back as `None` even with `fetch_dicts=True`, while a query that matched zero rows stays `[]` -- the same flag and
        meaning as on the Postgres, Snowflake and SQL URL resources. Default False, unchanged."""
        stmts = [statements] if isinstance(statements, str) else list(statements)
        results = []
        with self.get_connection() as conn, conn.cursor() as cur:
            for stmt in stmts:
                if params is not None:
                    cur.execute(stmt, params)
                else:
                    cur.execute(stmt)
                if not cur.description:
                    results.append([] if fetch_dicts and not none_if_no_result_set else None)
                elif fetch_dicts:
                    columns = [d[0] for d in cur.description]
                    results.append([dict(zip(columns, r)) for r in cur.fetchall()])
                else:
                    results.append([tuple(r) for r in cur.fetchall()])
        return results[-1] if return_last and results else results

    def insert_rows(self, schema: Optional[str], table: str, rows: Any, create_table: bool = False) -> int:
        """Insert `rows` (a list of dicts, or a DataFrame) into `schema.table` with bound named parameters (multi-row
        INSERTs, chunked to stay under the warehouse's parameter cap). Columns are the rows' keys in first-seen order; a
        key missing from a row is NULL; dicts and lists are bound as JSON text. `create_table=True` runs
        `CREATE TABLE IF NOT EXISTS` first, with column types inferred from the first row's values (a NULL looks further
        down). Returns the number of rows inserted (0 for no rows: nothing runs)."""
        records = _row_dicts(rows)
        if not records:
            return 0
        cols = _columns_of(records)
        target = (_quote_ident(schema) + "." if schema else "") + _quote_ident(table)
        col_list = ", ".join(_quote_ident(c) for c in cols)
        per_chunk = max(1, _MAX_PARAMS_PER_STATEMENT // len(cols))
        with self.get_connection() as conn, conn.cursor() as cur:
            if create_table:
                col_defs = ", ".join(f"{_quote_ident(c)} {_column_type(_first_value(records, c))}" for c in cols)
                cur.execute(f"CREATE TABLE IF NOT EXISTS {target} ({col_defs})")
            for start in range(0, len(records), per_chunk):
                chunk = records[start:start + per_chunk]
                params: Dict[str, Any] = {}
                tuples = []
                for i, r in enumerate(chunk):
                    names = []
                    for j, c in enumerate(cols):
                        params[f"r{i}_c{j}"] = _bind_value(r.get(c))
                        names.append(f":r{i}_c{j}")
                    tuples.append("(" + ", ".join(names) + ")")
                cur.execute(f"INSERT INTO {target} ({col_list}) VALUES {', '.join(tuples)}", params)
        return len(records)


class DatabricksSqlResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Databricks SQL Warehouse connection for use by other components.

    Example:

        ```yaml
        type: dagster_community_components.DatabricksSqlResourceComponent
        attributes:
          resource_key: databricks_sql_resource
          server_hostname: dbc-a1b2345c-d6e7.cloud.databricks.com
          http_path: /sql/1.0/warehouses/a1b234c567d8e9fa
          access_token_env_var: DATABRICKS_SQL_TOKEN
        ```
    """

    resource_key: str = Field(
        default="databricks_sql_resource",
        description="Key used to register this resource. Other components reference it via resource_key.",
    )
    server_hostname: str = Field(
        description="Databricks workspace hostname, e.g. 'dbc-a1b2345c-d6e7.cloud.databricks.com'. A workspace URL ('https://.../') is accepted: the scheme and path are stripped."
    )
    http_path: str = Field(
        description="SQL Warehouse HTTP path, e.g. '/sql/1.0/warehouses/a1b234c567d8e9fa' (from the warehouse's Connection Details tab)."
    )
    access_token_env_var: str = Field(
        description="Env var holding a Databricks personal access token (or an OAuth token). Token-based auth only -- see the component docstring for scope.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    catalog: Optional[str] = Field(default=None, description="Default Unity Catalog catalog for the connection.")
    schema_name: Optional[str] = Field(default=None, description="Default schema for the connection.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Databricks Sql Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        import os
        resource = DatabricksSqlResource(
            server_hostname=self.server_hostname,
            http_path=self.http_path,
            access_token=os.environ.get(self.access_token_env_var, ""),
            catalog=self.catalog,
            schema_name=self.schema_name,
        )
        return dg.Definitions(resources={self.resource_key: resource})

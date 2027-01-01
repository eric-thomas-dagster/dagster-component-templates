"""PostgreSQL Resource component."""
import datetime as _dt
import decimal as _decimal
import json as _json
import re as _re
from typing import Any, Dict, List, Optional, Sequence
import dagster as dg
from pydantic import Field

# Identifiers that need no quoting: left unquoted so Postgres folds them like any unquoted SQL does.
_PLAIN_IDENT_RE = _re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def _quote_ident(name: str, force: bool = False) -> str:
    """`orders` -> orders; `Order Lines` -> "Order Lines" (embedded quotes doubled)."""
    if not force and _PLAIN_IDENT_RE.match(name):
        return name
    return '"' + name.replace('"', '""') + '"'


def _column_type(value: Any) -> str:
    """Postgres column type for a Python value (create_table=True infers types from the rows)."""
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int):
        return "BIGINT"
    if isinstance(value, float):
        return "DOUBLE PRECISION"
    if isinstance(value, _decimal.Decimal):
        return "NUMERIC"
    if isinstance(value, _dt.datetime):
        return "TIMESTAMP"
    if isinstance(value, _dt.date):
        return "DATE"
    if isinstance(value, (bytes, bytearray)):
        return "BYTEA"
    if isinstance(value, (dict, list)):
        return "JSONB"
    return "TEXT"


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


def _cursor_rows(cursor, fetch_dicts: bool) -> list:
    """Rows of the last statement: dicts (or tuples), `[]` when the statement returns no rows."""
    if cursor.description is None:
        return []
    columns = [d[0] for d in cursor.description]
    rows = cursor.fetchall()
    if fetch_dicts:
        return [dict(zip(columns, r)) for r in rows]
    return [tuple(r) for r in rows]



class PostgresResource(dg.ConfigurableResource):
    """Provides a PostgreSQL connection string and a psycopg2 connection factory."""

    host: str
    port: int = 5432
    database: str
    username: str
    password: str
    sslmode: str = "prefer"

    @property
    def connection_string(self) -> str:
        from urllib.parse import quote

        login = f"{quote(self.username, safe='')}:{quote(self.password, safe='')}"
        return f"postgresql://{login}@{self.host}:{self.port}/{self.database}?sslmode={self.sslmode}"

    def get_connection(self):
        import psycopg2
        return psycopg2.connect(self.connection_string)

    def get_engine(self):
        """A SQLAlchemy engine on psycopg2, which this resource installs. SQLAlchemy 2.1 takes psycopg 3 for a bare `postgresql://`."""
        from sqlalchemy import create_engine
        return create_engine(self.connection_string.replace("postgresql://", "postgresql+psycopg2://", 1))

    def execute(self, sql: str, params: Optional[Any] = None, fetch_dicts: bool = True,
                none_if_no_result_set: bool = False) -> Optional[list]:
        """Run one statement with driver binding (`%s` / `%(name)s` placeholders) and commit.
        Returns the rows as a list of {column: value} dicts (`fetch_dicts=False`: tuples), and `[]`
        when the statement returns no rows (DDL, or DML with no RETURNING).
        `none_if_no_result_set=True` returns `None` for a statement that produced no result set
        (`cursor.description is None`: DDL, or DML with no RETURNING) and keeps `[]` for a query that
        matched zero rows, so the two can be told apart. Default False, unchanged."""
        conn = self.get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = None if (none_if_no_result_set and cur.description is None) else _cursor_rows(cur, fetch_dicts)
            conn.commit()
        finally:
            conn.close()
        return rows

    def insert_rows(self, schema: Optional[str], table: str, rows: Any, create_table: bool = False,
                    quote_identifiers: bool = False) -> int:
        """Insert `rows` (a list of dicts, or a DataFrame) into `schema.table` with driver binding
        (`executemany`, one transaction). Columns are the rows' keys in first-seen order; a key missing
        from a row is NULL; dicts and lists are bound as JSON text. `create_table=True` runs
        `CREATE TABLE IF NOT EXISTS` first, with column types inferred from the first row's values
        (a NULL looks further down). Returns the number of rows inserted (0 for no rows: nothing runs).

        Plain names (`orders`, `CustomerId`) are left unquoted, so Postgres folds them to lower case;
        other names are double-quoted. `quote_identifiers=True` double-quotes every schema, table and
        column name (embedded `"` doubled), in the INSERT and the `create_table` DDL, so a mixed-case
        name such as `CustomerId` keeps its case. Default False, unchanged."""
        records = _row_dicts(rows)
        if not records:
            return 0
        cols = _columns_of(records)
        q = quote_identifiers
        target = (_quote_ident(schema, q) + "." if schema else "") + _quote_ident(table, q)
        col_list = ", ".join(_quote_ident(c, q) for c in cols)
        insert_sql = f"INSERT INTO {target} ({col_list}) VALUES ({', '.join(['%s'] * len(cols))})"
        values = [tuple(_bind_value(r.get(c)) for c in cols) for r in records]
        conn = self.get_connection()
        try:
            with conn.cursor() as cur:
                if create_table:
                    col_defs = ", ".join(f"{_quote_ident(c, q)} {_column_type(_first_value(records, c))}" for c in cols)
                    cur.execute(f"CREATE TABLE IF NOT EXISTS {target} ({col_defs})")
                cur.executemany(insert_sql, values)
            conn.commit()
        finally:
            conn.close()
        return len(records)


class PostgresResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a PostgreSQL resource for use by other components."""

    resource_key: str = Field(default="postgres_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    host: str = Field(description="PostgreSQL host")
    port: int = Field(default=5432, description="PostgreSQL port")
    database: str = Field(description="Database name")
    username: str = Field(description="Database username")
    password_env_var: str = Field(description="Environment variable holding the database password", json_schema_extra={"ui:widget": "env_var"})
    sslmode: Optional[str] = Field(default="prefer", description="SSL mode: disable, allow, prefer, require, verify-ca, verify-full")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Postgres Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = PostgresResource(
            host=self.host,
            port=self.port,
            database=self.database,
            username=self.username,
            password=dg.EnvVar(self.password_env_var),
            sslmode=self.sslmode or "prefer",
        )
        return dg.Definitions(resources={self.resource_key: resource})

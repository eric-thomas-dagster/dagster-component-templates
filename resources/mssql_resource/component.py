"""Microsoft SQL Server / Azure SQL Database Resource component.

Mirrors postgres_resource and mysql_resource — provides a connection string
and a connection factory other components can share via the Dagster resource
system. Works against on-prem SQL Server and Azure SQL Database (serverless
or provisioned). Uses pymssql by default for pure-Python install simplicity;
can be swapped to pyodbc by setting `driver: pyodbc`.
"""
import datetime as _dt
import decimal as _decimal
import json as _json
import urllib.parse
from typing import Any, Dict, List, Optional, Sequence

import dagster as dg
from pydantic import Field


def _raise_late_errors(engine):
    """SQL Server drivers report an error in a later statement of a procedure or batch only when the cursor is read past
    the results before it; otherwise a procedure that failed half-way looks like a success. Reads each call's cursor up to
    its first result set, so those errors raise. Does nothing on other databases."""
    if getattr(getattr(engine, "dialect", None), "name", "") == "mssql":
        from sqlalchemy import event

        @event.listens_for(engine, "after_cursor_execute")
        def _read_on(conn, cursor, statement, parameters, context, executemany):
            if executemany or cursor.description is not None or not hasattr(cursor, "nextset"):
                return
            if context is not None and getattr(context, "_rowcount", 0) is None:
                context._rowcount = cursor.rowcount        # keep the first statement's count
            while cursor.description is None and cursor.nextset():
                pass
    return engine


def _quote_ident(name: str) -> str:
    """A bracketed name, with embedded `]` doubled. Brackets do not change how SQL Server compares names."""
    return "[" + name.replace("]", "]]") + "]"


def _column_type(value: Any) -> str:
    """SQL Server column type for a Python value (create_table=True infers types from the rows)."""
    if isinstance(value, bool):
        return "BIT"
    if isinstance(value, int):
        return "BIGINT"
    if isinstance(value, float):
        return "FLOAT"
    if isinstance(value, _decimal.Decimal):
        return "DECIMAL(38, 10)"
    if isinstance(value, _dt.datetime):
        return "DATETIMEOFFSET" if value.tzinfo else "DATETIME2"
    if isinstance(value, _dt.date):
        return "DATE"
    if isinstance(value, (bytes, bytearray)):
        return "VARBINARY(MAX)"
    return "NVARCHAR(MAX)"


def _bind_value(value: Any) -> Any:
    """Objects and arrays as JSON text; everything else as-is."""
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


class MssqlResource(dg.ConfigurableResource):
    """Provides a SQL Server / Azure SQL connection string and connection factory."""

    host: str
    port: int = 1433
    database: str
    username: str
    password: str
    driver: str = "pymssql"
    encrypt: bool = True
    trust_server_certificate: bool = False

    @property
    def connection_string(self) -> str:
        """SQLAlchemy URL — works against both on-prem SQL Server and Azure SQL."""
        pw = urllib.parse.quote_plus(self.password)
        if self.driver == "pyodbc":
            params = (
                "driver=ODBC+Driver+18+for+SQL+Server"
                f"&encrypt={'yes' if self.encrypt else 'no'}"
                f"&TrustServerCertificate={'yes' if self.trust_server_certificate else 'no'}"
            )
            return (
                f"mssql+pyodbc://{self.username}:{pw}@{self.host}:{self.port}/"
                f"{self.database}?{params}"
            )
        # pymssql (default — pure Python, no ODBC driver required)
        return (
            f"mssql+pymssql://{self.username}:{pw}@{self.host}:{self.port}/"
            f"{self.database}"
        )

    def get_engine(self):
        """Return a SQLAlchemy engine using the configured connection string."""
        from sqlalchemy import create_engine
        return _raise_late_errors(create_engine(self.connection_string))

    def get_connection(self):
        """Return a raw DB-API connection (pymssql or pyodbc, by driver)."""
        if self.driver == "pyodbc":
            import pyodbc
            return pyodbc.connect(
                f"DRIVER={{ODBC Driver 18 for SQL Server}};"
                f"SERVER={self.host},{self.port};DATABASE={self.database};"
                f"UID={self.username};PWD={self.password};"
                f"Encrypt={'yes' if self.encrypt else 'no'};"
                f"TrustServerCertificate={'yes' if self.trust_server_certificate else 'no'}"
            )
        import pymssql
        return pymssql.connect(
            server=self.host, port=self.port,
            database=self.database, user=self.username, password=self.password,
        )

    def execute(self, sql: str, params: Optional[Any] = None, fetch_dicts: bool = True,
                none_if_no_result_set: bool = False) -> Optional[list]:
        """Run one statement, batch or procedure call with driver binding and commit. Markers are the driver's:
        `%s` / `%(name)s` for pymssql, `?` for pyodbc. Returns the first result set as a list of
        {column: value} dicts (`fetch_dicts=False`: tuples), and `[]` when no rows come back. The results after
        it are read too, so an error in a later statement of a procedure or batch raises.
        `none_if_no_result_set=True` returns `None` when no statement produced a result set, and keeps `[]`
        for a query that matched zero rows."""
        conn = self.get_connection()
        try:
            cur = conn.cursor()
            try:
                if params is None:
                    cur.execute(sql)
                else:
                    cur.execute(sql, params if isinstance(params, dict) else tuple(params))
                rows = None
                while True:
                    if cur.description is not None:
                        found = [tuple(r) for r in cur.fetchall()]
                        if rows is None:
                            names = [d[0] for d in cur.description]
                            rows = [dict(zip(names, r)) for r in found] if fetch_dicts else found
                    if not cur.nextset():
                        break
            finally:
                cur.close()
            conn.commit()
        finally:
            conn.close()
        return [] if rows is None and not none_if_no_result_set else rows

    def insert_rows(self, schema: Optional[str], table: str, rows: Any, create_table: bool = False,
                    quote_identifiers: bool = False) -> int:
        """Insert `rows` (a list of dicts, or a DataFrame) into `schema.table` with driver binding
        (`executemany`, one transaction). Columns are the rows' keys in first-seen order; a key missing from a
        row is NULL; dicts and lists are bound as JSON text. `create_table=True` creates the table first when
        it is missing, with column types inferred from the first row's values (a NULL looks further down).
        Returns the number of rows inserted (0 for no rows: nothing runs). Names are always bracketed, which
        does not change how SQL Server matches them, so `quote_identifiers` has no effect; it is accepted so
        that the same call works on every database resource."""
        records = _row_dicts(rows)
        if not records:
            return 0
        cols = _columns_of(records)
        target = (_quote_ident(schema) + "." if schema else "") + _quote_ident(table)
        marker, col_list = "?" if self.driver == "pyodbc" else "%s", ", ".join(_quote_ident(c) for c in cols)
        if marker == "%s":
            col_list, insert_target = col_list.replace("%", "%%"), target.replace("%", "%%")
        else:
            insert_target = target
        conn = self.get_connection()
        try:
            cur = conn.cursor()
            try:
                if create_table:
                    col_defs = ", ".join(f"{_quote_ident(c)} {_column_type(_first_value(records, c))}" for c in cols)
                    name = target.replace("'", "''")
                    cur.execute(f"IF OBJECT_ID(N'{name}', N'U') IS NULL CREATE TABLE {target} ({col_defs})")
                cur.executemany(f"INSERT INTO {insert_target} ({col_list}) VALUES ({', '.join([marker] * len(cols))})",
                                [tuple(_bind_value(r.get(c)) for c in cols) for r in records])
            finally:
                cur.close()
            conn.commit()
        finally:
            conn.close()
        return len(records)


class MssqlResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a SQL Server / Azure SQL resource for use by other components."""

    resource_key: str = Field(
        default="mssql_resource",
        description="Resource key. Other components reference it via this name.",
    )
    host: str = Field(description="SQL Server hostname (e.g. 'myserver.database.windows.net')")
    port: int = Field(default=1433, description="SQL Server port")
    database: str = Field(description="Database name")
    username: str = Field(description="Login username")
    password_env_var: str = Field(description="Env var holding the password", json_schema_extra={"ui:widget": "env_var"})
    driver: str = Field(
        default="pymssql",
        description="'pymssql' (pure Python, default) or 'pyodbc' (requires ODBC Driver 18 installed)",
    )
    encrypt: bool = Field(
        default=True,
        description="Enable connection encryption. Required for Azure SQL.",
    )
    trust_server_certificate: bool = Field(
        default=False,
        description="When True, skip server-cert verification. Use only for self-signed local SQL Server.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Mssql Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = MssqlResource(
            host=self.host,
            port=self.port,
            database=self.database,
            username=self.username,
            password=dg.EnvVar(self.password_env_var),
            driver=self.driver,
            encrypt=self.encrypt,
            trust_server_certificate=self.trust_server_certificate,
        )
        return dg.Definitions(resources={self.resource_key: resource})

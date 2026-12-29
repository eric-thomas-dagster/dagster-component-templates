"""Oracle Database Resource component.

Mirrors mssql_resource / postgres_resource — provides a SQLAlchemy connection
string + connection factory other components can share via the Dagster resource
system. Works against Oracle Database (XE / Free / Enterprise) on-prem,
container images (`container-registry.oracle.com/database/free`), and Oracle
Autonomous Database / Oracle Cloud Infrastructure DBaaS.

Uses python-oracledb (thin mode) by default — no Oracle Instant Client needed.
Set `thick_mode: true` to enable advanced features that require the client.
"""
import datetime as _dt
import decimal as _decimal
import json as _json
import re as _re
import urllib.parse
from typing import Any, Dict, List, Optional, Sequence

import dagster as dg
from pydantic import Field

# Identifiers that need no quoting are left unquoted, so Oracle folds them to upper case like any unquoted SQL.
_PLAIN_IDENT_RE = _re.compile(r"^[A-Za-z][A-Za-z0-9_$#]*$")


def _quote_ident(name: str, force: bool = False) -> str:
    """Plain names stay bare; others (and every name with force=True) are double-quoted, embedded quotes doubled."""
    if not force and _PLAIN_IDENT_RE.match(name):
        return name
    return '"' + name.replace('"', '""') + '"'


def _column_type(value: Any) -> str:
    """Oracle column type for a Python value (create_table=True infers types from the rows)."""
    if isinstance(value, bool):
        return "NUMBER(1)"
    if isinstance(value, int):
        return "NUMBER(19)"
    if isinstance(value, float):
        return "BINARY_DOUBLE"
    if isinstance(value, _decimal.Decimal):
        return "NUMBER"
    if isinstance(value, _dt.datetime):
        return "TIMESTAMP"
    if isinstance(value, _dt.date):
        return "DATE"
    if isinstance(value, (bytes, bytearray)):
        return "BLOB"
    if isinstance(value, (dict, list)):
        return "CLOB"
    return "VARCHAR2(4000)"


def _bind_value(value: Any) -> Any:
    """Booleans are bound as 1 / 0 (NUMBER(1)); objects and arrays as JSON text; everything else as-is."""
    if isinstance(value, bool):
        return int(value)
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


class OracleResource(dg.ConfigurableResource):
    """Provides an Oracle Database connection string + connection factory."""

    host: str
    port: int = 1521
    service_name: Optional[str] = None
    sid: Optional[str] = None
    username: str
    password: str
    thick_mode: bool = False

    @property
    def connection_string(self) -> str:
        """SQLAlchemy URL for `oracledb`. Thin-mode by default; no Instant Client."""
        pw = urllib.parse.quote_plus(self.password)
        if self.service_name:
            return (
                f"oracle+oracledb://{self.username}:{pw}@{self.host}:{self.port}"
                f"/?service_name={self.service_name}"
            )
        if self.sid:
            return (
                f"oracle+oracledb://{self.username}:{pw}@{self.host}:{self.port}"
                f"/{self.sid}"
            )
        raise ValueError("Either service_name or sid must be set.")

    def get_engine(self):
        """Return a SQLAlchemy engine using the configured connection string."""
        from sqlalchemy import create_engine
        if self.thick_mode:
            import oracledb
            oracledb.init_oracle_client()
        return create_engine(self.connection_string)

    def get_connection(self):
        """Return a raw oracledb connection (thin-mode by default)."""
        import oracledb
        if self.thick_mode:
            oracledb.init_oracle_client()
        if self.service_name:
            dsn = oracledb.makedsn(self.host, self.port, service_name=self.service_name)
        else:
            dsn = oracledb.makedsn(self.host, self.port, sid=self.sid)
        return oracledb.connect(user=self.username, password=self.password, dsn=dsn)

    def execute(self, sql: str, params: Optional[Any] = None, fetch_dicts: bool = True,
                none_if_no_result_set: bool = False) -> Optional[list]:
        """Run one statement with driver binding (`:name` with a dict, `:1, :2` with a sequence) and commit.
        Returns the rows as a list of {column: value} dicts (`fetch_dicts=False`: tuples), and `[]` when the
        statement returns no rows. Column names keep the case Oracle reports: `ORDER_ID` for an unquoted
        `order_id`. (Rows read through `get_engine()` have those names lower-cased by SQLAlchemy.)
        CLOB and BLOB values are read into text / bytes.
        `none_if_no_result_set=True` returns `None` for a statement that produced no result set (DDL, DML,
        PL/SQL) and keeps `[]` for a query that matched zero rows."""
        conn = self.get_connection()
        try:
            cur = conn.cursor()
            try:
                cur.execute(sql, params if params is not None else [])
                if cur.description is None:
                    rows = None if none_if_no_result_set else []
                else:
                    names = [d[0] for d in cur.description]
                    # A LOB can only be read while its connection is open.
                    raw = [tuple(v.read() if hasattr(v, "read") else v for v in r) for r in cur.fetchall()]
                    rows = [dict(zip(names, r)) for r in raw] if fetch_dicts else raw
            finally:
                cur.close()
            conn.commit()
        finally:
            conn.close()
        return rows

    def insert_rows(self, schema: Optional[str], table: str, rows: Any, create_table: bool = False,
                    quote_identifiers: bool = False) -> int:
        """Insert `rows` (a list of dicts, or a DataFrame) into `schema.table` with driver binding
        (`executemany` with `:1, :2, ...` markers, one transaction). Columns are the rows' keys in
        first-seen order; a key missing from a row is NULL; booleans are bound as 1 / 0 and dicts and
        lists as JSON text. Plain identifiers stay unquoted (Oracle folds them to upper case); others
        are double-quoted. `create_table=True` runs `CREATE TABLE` first, with column types inferred
        from the first row's values (a NULL looks further down), and carries on when the table already
        exists (ORA-00955). Returns the number of rows inserted (0 for no rows: nothing runs).

        `quote_identifiers=True` double-quotes every schema, table and column name (embedded `"` doubled),
        in the INSERT and the `create_table` DDL, so names keep their exact case (`CustomerId` stays
        `CustomerId` instead of folding to `CUSTOMERID`). Default False, unchanged."""
        records = _row_dicts(rows)
        if not records:
            return 0
        cols = _columns_of(records)
        q = quote_identifiers
        target = (_quote_ident(schema, q) + "." if schema else "") + _quote_ident(table, q)
        col_list = ", ".join(_quote_ident(c, q) for c in cols)
        markers = ", ".join(f":{i + 1}" for i in range(len(cols)))
        values = [tuple(_bind_value(r.get(c)) for c in cols) for r in records]
        conn = self.get_connection()
        try:
            cur = conn.cursor()
            try:
                if create_table:
                    col_defs = ", ".join(f"{_quote_ident(c, q)} {_column_type(_first_value(records, c))}" for c in cols)
                    try:
                        cur.execute(f"CREATE TABLE {target} ({col_defs})")
                    except Exception as e:  # oracledb.DatabaseError
                        if "ORA-00955" not in str(e):
                            raise
                cur.executemany(f"INSERT INTO {target} ({col_list}) VALUES ({markers})", values)
            finally:
                cur.close()
            conn.commit()
        finally:
            conn.close()
        return len(records)


class OracleResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register an Oracle Database resource for use by other components.

    Pairs with the generic SQL components — `dataframe_to_table`,
    `sql_command_job`, `warehouse_maintenance_job` — by sharing its
    SQLAlchemy URL via `connection_string_env_var` semantics.

    Example (Docker Oracle Free):

        ```yaml
        type: dagster_community_components.OracleResourceComponent
        attributes:
          resource_key: oracle_resource
          host: localhost
          port: 1521
          service_name: FREEPDB1
          username: system
          password_env_var: ORACLE_PASSWORD
        ```

    Example (Oracle Autonomous Database):

        ```yaml
        type: dagster_community_components.OracleResourceComponent
        attributes:
          resource_key: oracle_resource
          host: adb.us-ashburn-1.oraclecloud.com
          port: 1522
          service_name: g1234abcd_my_adb_medium.adb.oraclecloud.com
          username: ADMIN
          password_env_var: ADW_PASSWORD
        ```
    """

    resource_key: str = Field(
        default="oracle_resource",
        description="Resource key. Other components reference it via this name.",
    )
    host: str = Field(description="Oracle DB host (e.g. 'localhost' or 'adb.us-ashburn-1.oraclecloud.com')")
    port: int = Field(default=1521, description="Oracle DB listener port (default 1521 on-prem; 1522 for ADB)")
    service_name: Optional[str] = Field(
        default=None,
        description="Oracle service name (e.g. 'FREEPDB1', 'ORCLCDB'). Either this OR sid is required.",
    )
    sid: Optional[str] = Field(
        default=None,
        description="Oracle SID (legacy; use service_name when possible).",
    )
    username: str = Field(description="Database username")
    password: Optional[str] = Field(default=None, description="Oracle password (literal). Set this OR password_env_var.")
    password_env_var: Optional[str] = Field(default=None, description="Env var holding the password. Set this OR password.", json_schema_extra={"ui:widget": "env_var"})
    thick_mode: bool = Field(
        default=False,
        description=(
            "Use python-oracledb thick mode (requires Oracle Instant Client on the host). "
            "Leave false for default thin-mode — pure Python, no client install."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Oracle Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = OracleResource(
            host=self.host,
            port=self.port,
            service_name=self.service_name,
            sid=self.sid,
            username=self.username,
            password=self.password if self.password else dg.EnvVar(self.password_env_var or ""),
            thick_mode=self.thick_mode,
        )
        return dg.Definitions(resources={self.resource_key: resource})

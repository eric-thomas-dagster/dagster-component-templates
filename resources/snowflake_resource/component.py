"""Snowflake Resource component."""
import contextlib
import datetime as _dt
import decimal as _decimal
import functools
import json as _json
import re as _re
from typing import Any, Dict, List, Optional, Sequence
import dagster as dg
from pydantic import Field, model_validator

_MISSING_DAGSTER_SNOWFLAKE = "SnowflakeResourceComponent needs the 'dagster-snowflake' package: pip install dagster-snowflake"

# Identifiers that need no quoting are left unquoted, so Snowflake folds them to upper case like any unquoted SQL.
_PLAIN_IDENT_RE = _re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def _quote_ident(name: str, force: bool = False) -> str:
    """Plain names stay bare; others (and every name with force=True) are double-quoted, embedded quotes doubled."""
    if not force and _PLAIN_IDENT_RE.match(name):
        return name
    return '"' + name.replace('"', '""') + '"'


def _column_type(value: Any) -> str:
    """Snowflake column type for a Python value (create_table=True infers types from the rows)."""
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, int):
        return "NUMBER(38, 0)"
    if isinstance(value, float):
        return "FLOAT"
    if isinstance(value, _decimal.Decimal):
        return "NUMBER(38, 9)"
    if isinstance(value, _dt.datetime):
        return "TIMESTAMP_NTZ"
    if isinstance(value, _dt.date):
        return "DATE"
    if isinstance(value, (bytes, bytearray)):
        return "BINARY"
    return "VARCHAR"


def _bind_value(value: Any) -> Any:
    """Objects and arrays are bound as JSON text (into a VARCHAR column; PARSE_JSON it to query as VARIANT)."""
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


class _SnowflakeSqlMethods:
    """execute() / insert_rows() over `self.get_connection()` (a context manager yielding a
    snowflake-connector connection). Mixed into dagster-snowflake's SnowflakeResource and into the
    deferred stand-in."""

    def execute(self, sql: str, params: Optional[Any] = None, fetch_dicts: bool = True,
                none_if_no_result_set: bool = False) -> Optional[list]:
        """Run one statement with driver binding (`%s` / `%(name)s` placeholders, the connector's default
        paramstyle). Returns the rows as a list of {column: value} dicts (`fetch_dicts=False`: tuples), and
        `[]` when the statement returns no rows. Column names are as Snowflake reports them (upper case for
        unquoted identifiers).
        `none_if_no_result_set=True` returns `None` for a statement that produced no result set
        (`cursor.description is None`: DDL, or DML with no RETURNING) and keeps `[]` for a query that
        matched zero rows, so the two can be told apart. Default False, unchanged."""
        with self.get_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(sql, params)
                if cur.description is None:
                    return None if none_if_no_result_set else []
                columns = [d[0] for d in cur.description]
                rows = cur.fetchall()
            finally:
                cur.close()
        if fetch_dicts:
            return [dict(zip(columns, r)) for r in rows]
        return [tuple(r) for r in rows]

    def insert_rows(self, schema: Optional[str], table: str, rows: Any, create_table: bool = False,
                    quote_identifiers: bool = False) -> int:
        """Insert `rows` (a list of dicts, or a DataFrame) into `schema.table` with driver binding
        (`executemany`, which the connector sends as multi-row INSERTs). Columns are the rows' keys in
        first-seen order; a key missing from a row is NULL; dicts and lists are bound as JSON text.
        Plain identifiers stay unquoted (Snowflake folds them to upper case); others are double-quoted.
        `create_table=True` runs `CREATE TABLE IF NOT EXISTS` first, with column types inferred from the
        first row's values (a NULL looks further down). Returns the number of rows inserted.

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
        insert_sql = f"INSERT INTO {target} ({col_list}) VALUES ({', '.join(['%s'] * len(cols))})"
        values = [tuple(_bind_value(r.get(c)) for c in cols) for r in records]
        with self.get_connection() as conn:
            cur = conn.cursor()
            try:
                if create_table:
                    col_defs = ", ".join(f"{_quote_ident(c, q)} {_column_type(_first_value(records, c))}" for c in cols)
                    cur.execute(f"CREATE TABLE IF NOT EXISTS {target} ({col_defs})")
                cur.executemany(insert_sql, values)
            finally:
                cur.close()
        return len(records)


@functools.lru_cache(maxsize=1)
def _snowflake_resource_class():
    """dagster-snowflake's SnowflakeResource with execute() / insert_rows() added."""
    from dagster_snowflake import SnowflakeResource

    class SnowflakeSqlResource(_SnowflakeSqlMethods, SnowflakeResource):
        pass

    return SnowflakeSqlResource


class _DeferredSnowflakeResource(_SnowflakeSqlMethods, dg.ConfigurableResource):
    """Stands in for dagster-snowflake's SnowflakeResource when dagster_snowflake can't be imported
    at load time, so the code location still loads (a project that declares the resource but never
    uses it keeps working). The first get_connection() / execute() / insert_rows() imports
    dagster_snowflake again and builds the real resource, or raises ImportError with the pip
    install hint."""

    account: Optional[str] = None
    user: Optional[str] = None
    password: Optional[str] = None
    private_key_path: Optional[str] = None
    private_key_password: Optional[str] = None
    database: Optional[str] = None
    warehouse: Optional[str] = None
    role: Optional[str] = None
    schema_name: Optional[str] = None

    def _real(self):
        try:
            import dagster_snowflake  # noqa: F401
        except ImportError as e:
            raise ImportError(_MISSING_DAGSTER_SNOWFLAKE) from e
        kwargs = {k: getattr(self, k) for k in ("account", "user", "password", "private_key_path",
                                                 "private_key_password", "database", "warehouse", "role")
                  if getattr(self, k) is not None}
        if self.schema_name is not None:
            kwargs["schema"] = self.schema_name
        return _snowflake_resource_class()(**kwargs)

    @contextlib.contextmanager
    def get_connection(self, raw_conn: bool = True):
        with self._real().get_connection(raw_conn=raw_conn) as conn:
            yield conn


class SnowflakeResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a dagster-snowflake SnowflakeResource for use by other components."""

    resource_key: str = Field(default="snowflake_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    account: Optional[str] = Field(default=None, description="Snowflake account identifier, e.g. 'xy12345.us-east-1'. Set this or account_env_var.")
    account_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Snowflake account identifier (secret-hygiene alternative to the plain `account` field -- account identifiers differ per environment, so teams often keep this out of checked-in YAML too).", json_schema_extra={"ui:widget": "env_var"})
    user: Optional[str] = Field(default=None, description="Snowflake username. Set this or user_env_var.")
    user_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Snowflake username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Snowflake password. Set exactly one of password_env_var / pat_env_var / private_key_path_env_var.", json_schema_extra={"ui:widget": "env_var"})
    pat_env_var: Optional[str] = Field(default=None, description="Environment variable holding a Snowflake Programmatic Access Token (passed as the connector's password field -- same convention as snowflake_stored_procedure_call_asset).", json_schema_extra={"ui:widget": "env_var"})
    private_key_path_env_var: Optional[str] = Field(default=None, description="Environment variable holding the path to an RSA private key file, for key-pair authentication.", json_schema_extra={"ui:widget": "env_var"})
    private_key_passphrase_env_var: Optional[str] = Field(default=None, description="Environment variable holding the private key file's passphrase, if it's encrypted. Only used with private_key_path_env_var.", json_schema_extra={"ui:widget": "env_var"})
    database: Optional[str] = Field(default=None, description="Default database")
    warehouse: Optional[str] = Field(default=None, description="Default warehouse")
    role: Optional[str] = Field(default=None, description="Default role")
    schema_name: Optional[str] = Field(default=None, description="Default schema")

    @model_validator(mode="after")
    def _validate_auth_fields(self):
        if not self.account and not self.account_env_var:
            raise ValueError("SnowflakeResourceComponent: set `account` or `account_env_var`.")
        if not self.user and not self.user_env_var:
            raise ValueError("SnowflakeResourceComponent: set `user` or `user_env_var`.")
        auth_methods = [m for m in (self.password_env_var, self.pat_env_var, self.private_key_path_env_var) if m]
        if len(auth_methods) != 1:
            raise ValueError(
                "SnowflakeResourceComponent: set exactly one of `password_env_var`, `pat_env_var`, "
                f"`private_key_path_env_var` (got {len(auth_methods)})."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Snowflake Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        try:
            resource_cls = _snowflake_resource_class()
        except ImportError:
            resource_cls = None  # deferred: the first get_connection() raises the pip install hint

        kwargs: dict = {
            "account": self.account or dg.EnvVar(self.account_env_var),
            "user": self.user or dg.EnvVar(self.user_env_var),
            "database": self.database,
            "warehouse": self.warehouse,
            "role": self.role,
        }
        if self.pat_env_var:
            kwargs["password"] = dg.EnvVar(self.pat_env_var)
        elif self.private_key_path_env_var:
            kwargs["private_key_path"] = dg.EnvVar(self.private_key_path_env_var)
            if self.private_key_passphrase_env_var:
                kwargs["private_key_password"] = dg.EnvVar(self.private_key_passphrase_env_var)
        else:
            kwargs["password"] = dg.EnvVar(self.password_env_var)

        if resource_cls is None:
            resource = _DeferredSnowflakeResource(schema_name=self.schema_name, **kwargs)
        else:
            resource = resource_cls(schema=self.schema_name, **kwargs)
        return dg.Definitions(resources={self.resource_key: resource})

"""Teradata Resource — teradatasql (the Teradata SQL Driver for Python).

Registers a Teradata connection other components and assets share through the
Dagster resource system. Built for BTEQ / TPT migrations:

  * ``execute(sql)`` returns ``(error_code, activity_count)``, the pair a BTEQ
    script checks after every statement (``.IF ERRORCODE <> 0``,
    ``.IF ACTIVITYCOUNT = 0``). It does not raise on a database error unless
    asked (``raise_on_error=True``).
  * ``bulk_load(table, rows)`` loads rows with FastLoad (teradatasql's
    ``{fn teradata_try_fastload}`` escape, which falls back to a regular batch
    insert when FastLoad cannot be used) and reports FastLoad errors/warnings.
  * ``bulk_export(sql)`` reads a result with FastExport
    (``{fn teradata_try_fastexport}``) into rows, a DataFrame or a CSV file.
  * ``query`` / ``query_df`` for ordinary reads; ``get_connection()`` for a raw
    DB-API connection; ``connection_string`` (teradatasqlalchemy) for the
    generic SQL components.

``teradatasql`` is imported on first use, so the code location loads without it.
"""
import re
import urllib.parse
from contextlib import contextmanager
from typing import Any, Dict, List, Optional, Sequence, Tuple

import dagster as dg
from pydantic import Field

_ERROR_CODE = re.compile(r"\[Error (\d+)\]")


def _import_teradatasql():
    try:
        import teradatasql
    except ImportError as e:
        raise ImportError(
            "teradata_resource needs the Teradata SQL Driver for Python: pip install teradatasql"
        ) from e
    return teradatasql


@contextmanager
def _cursor(con):
    """A cursor closed on exit (no reliance on the driver's own context-manager support)."""
    cur = con.cursor()
    try:
        yield cur
    finally:
        cur.close()


def _error_code(exc) -> int:
    """The Teradata error code in a teradatasql exception message ("[Error 3807] ..."); -1 if none."""
    codes = _ERROR_CODE.findall(str(exc))
    # The driver nests messages; the last code is the database's own.
    return int(codes[-1]) if codes else -1


class TeradataResource(dg.ConfigurableResource):
    """A Teradata connection via teradatasql. See the module docstring for the methods."""

    host: str
    port: int = 1025
    username: str
    password: Optional[str] = None
    database: Optional[str] = None
    logmech: Optional[str] = None
    encryptdata: bool = True
    tmode: Optional[str] = None
    connect_params: Optional[Dict[str, str]] = None

    def _connect_kwargs(self) -> Dict[str, str]:
        kw: Dict[str, str] = {
            "host": self.host,
            "dbs_port": str(self.port),
            "user": self.username,
            "encryptdata": "true" if self.encryptdata else "false",
        }
        if self.password:
            kw["password"] = self.password
        if self.database:
            kw["database"] = self.database
        if self.logmech:
            kw["logmech"] = self.logmech
        if self.tmode:
            kw["tmode"] = self.tmode
        for k, v in (self.connect_params or {}).items():
            kw[str(k)] = str(v)
        return kw

    @property
    def connection_string(self) -> str:
        """SQLAlchemy URL for the teradatasqlalchemy dialect (pip install teradatasqlalchemy)."""
        pw = urllib.parse.quote_plus(self.password or "")
        params = {k: v for k, v in self._connect_kwargs().items() if k not in ("host", "user", "password")}
        return (
            f"teradatasql://{urllib.parse.quote_plus(self.username)}:{pw}@{self.host}/?"
            + urllib.parse.urlencode(params)
        )

    def get_engine(self):
        """A SQLAlchemy engine (needs teradatasqlalchemy)."""
        from sqlalchemy import create_engine

        return create_engine(self.connection_string)

    @contextmanager
    def get_connection(self, autocommit: bool = True):
        """A teradatasql DB-API connection, closed on exit."""
        td = _import_teradatasql()
        con = td.connect(**self._connect_kwargs())
        try:
            if not autocommit:
                con.autocommit = False
            yield con
        finally:
            con.close()

    def execute(self, sql: str, params: Optional[Sequence[Any]] = None, raise_on_error: bool = False) -> Tuple[int, int]:
        """Run one statement. Returns (error_code, activity_count), as BTEQ's ERRORCODE / ACTIVITYCOUNT.

        error_code is 0 on success, else the Teradata error code from the driver
        (-1 when the message carries none), with activity_count 0. With
        raise_on_error=True a database error is raised instead. Connection errors
        (bad host, login failure) always raise."""
        td = _import_teradatasql()
        with self.get_connection() as con:
            with _cursor(con) as cur:
                try:
                    if params is None:
                        cur.execute(sql)
                    else:
                        cur.execute(sql, params)
                except td.DatabaseError as e:
                    if raise_on_error:
                        raise
                    return _error_code(e), 0
                count = cur.rowcount
                return 0, int(count) if count is not None and count >= 0 else 0

    def execute_statements(self, statements: Sequence[str], stop_on_error: bool = True) -> List[Tuple[int, int]]:
        """Run several statements on one session (a BTEQ script's body). One (error_code, activity_count) each.

        stop_on_error=True (default) stops after the first failing statement, like
        BTEQ's `.IF ERRORCODE <> 0 THEN .QUIT`."""
        td = _import_teradatasql()
        results: List[Tuple[int, int]] = []
        with self.get_connection() as con:
            with _cursor(con) as cur:
                for sql in statements:
                    try:
                        cur.execute(sql)
                    except td.DatabaseError as e:
                        results.append((_error_code(e), 0))
                        if stop_on_error:
                            break
                        continue
                    count = cur.rowcount
                    results.append((0, int(count) if count is not None and count >= 0 else 0))
        return results

    def query(self, sql: str, params: Optional[Sequence[Any]] = None) -> List[Dict[str, Any]]:
        """Rows of a SELECT as dicts."""
        with self.get_connection() as con:
            with _cursor(con) as cur:
                cur.execute(sql, params) if params is not None else cur.execute(sql)
                cols = [d[0] for d in (cur.description or [])]
                return [dict(zip(cols, row)) for row in cur.fetchall()]

    def query_df(self, sql: str, params: Optional[Sequence[Any]] = None):
        """A SELECT as a pandas DataFrame."""
        import pandas as pd

        with self.get_connection() as con:
            with _cursor(con) as cur:
                cur.execute(sql, params) if params is not None else cur.execute(sql)
                cols = [d[0] for d in (cur.description or [])]
                return pd.DataFrame([list(r) for r in cur.fetchall()], columns=cols)

    def bulk_load(
        self,
        table: str,
        rows,
        columns: Optional[Sequence[str]] = None,
        fastload: bool = True,
        batch_size: int = 100000,
        raise_on_error: bool = True,
    ) -> Dict[str, Any]:
        """Load rows into a table with FastLoad (or a plain batch insert with fastload=False).

        rows: a pandas DataFrame (its columns are used) or a sequence of row sequences
        (pass columns to name them). FastLoad needs an empty target table without
        secondary indexes; teradatasql falls back to a regular insert otherwise. The load
        runs in one transaction, committed at the end. Returns {"rows", "batches",
        "errors", "warnings"}; with FastLoad errors and raise_on_error=True (default) the
        load is rolled back and a RuntimeError raised."""
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        if hasattr(rows, "itertuples") and hasattr(rows, "columns"):
            columns = list(columns or rows.columns)
            data = [list(r) for r in rows.itertuples(index=False, name=None)]
        else:
            data = [list(r) for r in rows]
        if not data:
            return {"rows": 0, "batches": 0, "errors": [], "warnings": []}
        width = len(columns) if columns else len(data[0])
        col_sql = f" ({', '.join(columns)})" if columns else ""
        insert = f"INSERT INTO {table}{col_sql} VALUES ({', '.join('?' * width)})"
        prefix = "{fn teradata_try_fastload}" if fastload else ""
        errors: List[str] = []
        warnings: List[str] = []
        batches = 0
        with self.get_connection(autocommit=False) as con:
            with _cursor(con) as cur:
                try:
                    for i in range(0, len(data), batch_size):
                        cur.execute(prefix + insert, data[i:i + batch_size])
                        batches += 1
                    if fastload:
                        errors = _fetch_messages(cur, "{fn teradata_nativesql}{fn teradata_get_errors}" + insert)
                        warnings = _fetch_messages(cur, "{fn teradata_nativesql}{fn teradata_get_warnings}" + insert)
                    if errors and raise_on_error:
                        raise RuntimeError(f"FastLoad into {table} reported errors: {errors[:5]}")
                    con.commit()
                except Exception:
                    con.rollback()
                    raise
        return {"rows": len(data), "batches": batches, "errors": errors, "warnings": warnings}

    def bulk_export(self, sql: str, path: Optional[str] = None, fastexport: bool = True, as_dataframe: bool = True):
        """Read a SELECT with FastExport (fastexport=False: a regular read).

        path set: write the result to that CSV file (local path, or an fsspec URL such
        as s3://...) and return the row count. Otherwise return a DataFrame
        (as_dataframe=True, default) or a list of dicts."""
        prefix = "{fn teradata_try_fastexport}" if fastexport else ""
        with self.get_connection() as con:
            with _cursor(con) as cur:
                cur.execute(prefix + sql)
                cols = [d[0] for d in (cur.description or [])]
                fetched = cur.fetchall()
        if path is None and not as_dataframe:
            return [dict(zip(cols, r)) for r in fetched]
        import pandas as pd

        df = pd.DataFrame([list(r) for r in fetched], columns=cols)
        if path is None:
            return df
        df.to_csv(path, index=False)
        return len(df)


def _fetch_messages(cur, sql) -> List[str]:
    """FastLoad errors / warnings: teradatasql returns them as one string row, newline separated."""
    cur.execute(sql)
    out: List[str] = []
    for row in cur.fetchall() or []:
        for cell in row:
            if cell:
                out.extend(line for line in str(cell).splitlines() if line.strip())
    return out


class TeradataResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Teradata resource (teradatasql) for other components and assets.

    Methods: execute(sql) -> (error_code, activity_count) like BTEQ's ERRORCODE /
    ACTIVITYCOUNT; execute_statements([...]); query / query_df; bulk_load(table, rows)
    with FastLoad; bulk_export(sql, path=None) with FastExport; get_connection();
    connection_string (teradatasqlalchemy URL) for the generic SQL components.

    Example:
        ```yaml
        type: dagster_community_components.TeradataResourceComponent
        attributes:
          resource_key: teradata
          host: tdprod.example.com
          username: etl_user
          password_env_var: TERADATA_PASSWORD
          database: edw_stage
          logmech: TD2
        ```
    """

    resource_key: str = Field(
        default="teradata_resource",
        description="Resource key. Other components and assets reference it via this name.",
    )
    host: str = Field(description="Teradata host name or IP (the COP name or a load balancer).")
    port: int = Field(default=1025, description="Database port (teradatasql dbs_port). Default 1025.")
    username: str = Field(description="Login user name.")
    password_env_var: Optional[str] = Field(
        default=None,
        description="Environment variable holding the password. Unset for logon mechanisms without one (e.g. KRB5, JWT in connect_params).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    database: Optional[str] = Field(
        default=None,
        description="Default database for the session (unqualified table names resolve here).",
    )
    logmech: Optional[str] = Field(
        default=None,
        description="Logon mechanism: TD2 (driver default), LDAP, KRB5, TDNEGO, JWT, BROWSER, ...",
    )
    encryptdata: bool = Field(
        default=True,
        description="Encrypt data in transit (teradatasql encryptdata). Default true.",
    )
    tmode: Optional[str] = Field(
        default=None,
        description="Transaction mode: ANSI, TERA, or DEFAULT (driver default). BTEQ scripts usually ran in TERA.",
    )
    connect_params: Optional[Dict[str, str]] = Field(
        default=None,
        description="Other teradatasql connection parameters passed as-is, e.g. {sslmode: VERIFY-FULL, logdata: ..., cop: 'false'}. Keep secrets out: use password_env_var.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Teradata Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = TeradataResource(
            host=self.host,
            port=self.port,
            username=self.username,
            password=dg.EnvVar(self.password_env_var) if self.password_env_var else None,
            database=self.database,
            logmech=self.logmech,
            encryptdata=self.encryptdata,
            tmode=self.tmode,
            connect_params=self.connect_params,
        )
        return dg.Definitions(resources={self.resource_key: resource})

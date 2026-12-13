"""Teradata Resource — teradatasql (the Teradata SQL Driver for Python).

Registers a Teradata connection other components and assets share through the
Dagster resource system. Built for BTEQ / TPT migrations:

  * ``execute(sql)`` returns ``(error_code, activity_count)``, the pair a BTEQ
    script checks after every statement (``.IF ERRORCODE <> 0``,
    ``.IF ACTIVITYCOUNT = 0``). It does not raise on a database error unless
    asked (``raise_on_error=True``).
  * ``session()`` is one Teradata session for a whole BTEQ script: every
    statement runs on the same connection, so volatile tables, ``SET SESSION``
    / ``DATABASE`` settings and ``BT`` ... ``ET`` transactions carry from one
    statement to the next, while Python does the ``.IF ERRORCODE`` /
    ``.IF ACTIVITYCOUNT`` / ``.GOTO`` control flow between them::

        with teradata.session() as s:
            s.execute("SET SESSION DATEFORM = ANSIDATE")
            s.execute("CREATE VOLATILE TABLE vt AS (SELECT ...) WITH DATA ON COMMIT PRESERVE ROWS")
            if s.activity_count == 0:
                return
            s.execute("BT")
            if s.execute("UPDATE ...")[0] != 0:
                s.execute("ROLLBACK")
            s.execute("ET")

    (``execute`` / ``execute_statements`` on the resource itself open a new
    session per call, so nothing carries between calls.)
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


class TeradataSession:
    """One open Teradata session (a single connection), from ``TeradataResource.session()``.

    Everything run through it shares the session: volatile tables, SET SESSION /
    DATABASE settings, BT ... ET (Teradata-mode) transactions, global temporary
    table contents. After each ``execute`` the BTEQ status of the last statement
    is on ``error_code`` / ``activity_count`` / ``error_message``. A failed
    statement leaves the session open (Teradata rolls back the current
    transaction, as in BTEQ), so the script can branch on the error and go on."""

    def __init__(self, connection, td):
        self.connection = connection
        self._td = td
        self.error_code = 0
        self.activity_count = 0
        self.error_message: Optional[str] = None

    def execute(self, sql: str, params: Optional[Sequence[Any]] = None, raise_on_error: bool = False) -> Tuple[int, int]:
        """Run one statement on this session. Returns (error_code, activity_count) like
        TeradataResource.execute, and records them on the session."""
        with _cursor(self.connection) as cur:
            try:
                if params is None:
                    cur.execute(sql)
                else:
                    cur.execute(sql, params)
            except self._td.DatabaseError as e:
                self.error_code, self.activity_count, self.error_message = _error_code(e), 0, str(e)
                if raise_on_error:
                    raise
                return self.error_code, 0
            count = cur.rowcount
            self.error_code, self.error_message = 0, None
            self.activity_count = int(count) if count is not None and count >= 0 else 0
            return 0, self.activity_count

    def execute_statements(self, statements: Sequence[str], stop_on_error: bool = True) -> List[Tuple[int, int]]:
        """Run several statements on this session; one (error_code, activity_count) each.
        stop_on_error=True (default) stops after the first failing statement."""
        results: List[Tuple[int, int]] = []
        for sql in statements:
            results.append(self.execute(sql))
            if results[-1][0] != 0 and stop_on_error:
                break
        return results

    def query(self, sql: str, params: Optional[Sequence[Any]] = None) -> List[Dict[str, Any]]:
        """Rows of a SELECT as dicts (sees this session's volatile tables). Sets activity_count to the row count."""
        with _cursor(self.connection) as cur:
            cur.execute(sql, params) if params is not None else cur.execute(sql)
            cols = [d[0] for d in (cur.description or [])]
            rows = [dict(zip(cols, row)) for row in cur.fetchall()]
        self.error_code, self.error_message, self.activity_count = 0, None, len(rows)
        return rows

    def query_df(self, sql: str, params: Optional[Sequence[Any]] = None):
        """A SELECT as a pandas DataFrame (sees this session's volatile tables)."""
        import pandas as pd

        with _cursor(self.connection) as cur:
            cur.execute(sql, params) if params is not None else cur.execute(sql)
            cols = [d[0] for d in (cur.description or [])]
            df = pd.DataFrame([list(r) for r in cur.fetchall()], columns=cols)
        self.error_code, self.error_message, self.activity_count = 0, None, len(df)
        return df

    def commit(self) -> None:
        """Commit (for a session opened with autocommit=False)."""
        self.connection.commit()

    def rollback(self) -> None:
        """Roll back (for a session opened with autocommit=False)."""
        self.connection.rollback()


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

    @contextmanager
    def session(self, autocommit: bool = True, setup: Optional[Sequence[str]] = None):
        """One Teradata session for several statements (a BTEQ script's body), as a TeradataSession.

        All statements run on one connection, so volatile tables, SET SESSION and BT/ET
        transactions span them; branch on ``s.error_code`` / ``s.activity_count`` (or the
        (error_code, activity_count) each ``s.execute`` returns) between statements.
        setup: statements run first that must succeed (e.g. ["SET SESSION DATEFORM = ANSIDATE",
        "DATABASE edw_stage"]); a failing one raises. autocommit=False opens the session
        without autocommit: it commits when the block exits normally and rolls back if it
        raises. The session (and its volatile tables) ends when the block exits."""
        td = _import_teradatasql()
        with self.get_connection(autocommit=autocommit) as con:
            s = TeradataSession(con, td)
            for sql in setup or []:
                s.execute(sql, raise_on_error=True)
            if autocommit:
                yield s
                return
            try:
                yield s
            except BaseException:
                con.rollback()
                raise
            con.commit()

    def execute(self, sql: str, params: Optional[Sequence[Any]] = None, raise_on_error: bool = False) -> Tuple[int, int]:
        """Run one statement on a session of its own (see session() to keep one open). Returns (error_code, activity_count), as BTEQ's ERRORCODE / ACTIVITYCOUNT.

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
    ACTIVITYCOUNT; execute_statements([...]); session() -> one session for a whole
    BTEQ script (volatile tables, SET SESSION, BT/ET across statements); query / query_df; bulk_load(table, rows)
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

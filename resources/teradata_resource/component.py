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
import os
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


# ---------------------------------------------------------------------------
# BTEQ .IMPORT VARTEXT -> a checked mapping (parse_bteq_import) and a loader
# (import_vartext / import_bteq on the resource and on a session).
# ---------------------------------------------------------------------------
_DOT_CMD = re.compile(r"^\s*\.(\w+)\b(.*)$", re.S)
_IMPORT_OPT = re.compile(r"(\w+)\s*=\s*('(?:[^']|'')*'|\"[^\"]*\"|[^\s,;]+)")
_NAMED_PARAM = re.compile(r"'(?:[^']|'')*'|(?<![:\w]):([A-Za-z_]\w*)")


def _split_top_level(text: str, sep: str = ",") -> List[str]:
    out, depth, cur = [], 0, []
    for ch in text:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == sep and depth == 0:
            out.append("".join(cur).strip())
            cur = []
        else:
            cur.append(ch)
    if "".join(cur).strip():
        out.append("".join(cur).strip())
    return out


def _unquote(v: str) -> str:
    v = v.strip()
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "'\"":
        return v[1:-1].replace("''", "'") if v[0] == "'" else v[1:-1]
    return v


def parse_bteq_import(block: str) -> Dict[str, Any]:
    """Map one BTEQ import block to import_vartext() arguments, or raise ValueError naming
    what does not map. Accepted, in order:

        .IMPORT VARTEXT ['<delimiter>'] FILE=<path> [, SKIP=<n>]   (delimiter default '|')
        [.QUIET ON|OFF]
        [.REPEAT <n> | * [PACK <n>]]     (no .REPEAT: BTEQ runs the request for ONE record)
        USING (<name> VARCHAR(<n>), ...) <one request using :name>;
        [.IMPORT RESET]

    Returns {"path", "delimiter", "skip", "max_rows" (None = every record), "columns", "sql"}.
    Not mapped (ValueError): DATA / INDICDATA / REPORT imports (binary or fixed layouts),
    a USING field that is not VARCHAR (VARTEXT fields are character data), DDNAME=, several
    requests, and any other dot command."""
    text = block.strip()
    lines = text.splitlines()
    spec: Dict[str, Any] = {"delimiter": "|", "skip": 0, "max_rows": 1}
    i = 0
    seen_import = False
    request_lines: List[str] = []
    while i < len(lines):
        line = lines[i]
        i += 1
        if not line.strip() or line.strip().startswith("--"):
            continue
        m = _DOT_CMD.match(line)
        if m and request_lines:
            if m.group(1).upper() == "IMPORT" and m.group(2).strip().rstrip(";").strip().upper() == "RESET":
                continue
            raise ValueError(f"parse_bteq_import: .{m.group(1).upper()} after the request is not mapped.")
        if m:
            cmd, rest = m.group(1).upper(), m.group(2).strip().rstrip(";").strip()
            if cmd == "IMPORT":
                if rest.upper() == "RESET":
                    continue
                if seen_import:
                    raise ValueError("parse_bteq_import: one .IMPORT per block.")
                seen_import = True
                parts = rest.split(None, 1)
                fmt = parts[0].upper() if parts else ""
                if fmt != "VARTEXT":
                    raise ValueError(f"parse_bteq_import: .IMPORT {fmt or '?'} is not mapped (only VARTEXT: "
                                     "DATA / INDICDATA are binary record layouts, REPORT a fixed layout).")
                rest = parts[1] if len(parts) > 1 else ""
                dm = re.match(r"\s*('(?:[^']|'')*')\s*(.*)$", rest, re.S)
                if dm:
                    spec["delimiter"] = _unquote(dm.group(1))
                    rest = dm.group(2)
                opts = {k.upper(): _unquote(v) for k, v in _IMPORT_OPT.findall(rest)}
                unknown = set(opts) - {"FILE", "SKIP"}
                if unknown:
                    raise ValueError(f"parse_bteq_import: .IMPORT options {sorted(unknown)} are not mapped.")
                if "FILE" not in opts:
                    raise ValueError("parse_bteq_import: .IMPORT needs FILE=<path>.")
                spec["path"] = opts["FILE"]
                spec["skip"] = int(opts.get("SKIP", 0))
                if len(spec["delimiter"]) != 1:
                    raise ValueError(f"parse_bteq_import: delimiter {spec['delimiter']!r} must be one character.")
            elif cmd == "QUIET":
                continue
            elif cmd == "REPEAT":
                rm = re.match(r"(\*|\d+)(\s+PACK\s+\d+)?\s*$", rest, re.I)
                if not rm:
                    raise ValueError(f"parse_bteq_import: .REPEAT {rest!r} is not mapped.")
                spec["max_rows"] = None if rm.group(1) == "*" else int(rm.group(1))
            else:
                raise ValueError(f"parse_bteq_import: .{cmd} is not mapped in an import block.")
            continue
        request_lines.append(line)
    if not seen_import:
        raise ValueError("parse_bteq_import: no .IMPORT command.")
    request = "\n".join(request_lines).strip()
    if request.count(";") > 1 or (request.count(";") == 1 and not request.endswith(";")):
        raise ValueError("parse_bteq_import: exactly one request may follow .IMPORT.")
    request = request.rstrip(";").strip()
    um = re.match(r"USING\s*\(", request, re.I)
    if not um:
        raise ValueError("parse_bteq_import: the request must start with USING (...).")
    depth, j = 0, um.end() - 1
    for j in range(um.end() - 1, len(request)):
        depth += {"(": 1, ")": -1}.get(request[j], 0)
        if depth == 0:
            break
    fields = _split_top_level(request[um.end():j])
    columns: List[str] = []
    for f in fields:
        fm = re.match(r"([A-Za-z_]\w*)\s+(.+)$", f, re.S)
        if not fm:
            raise ValueError(f"parse_bteq_import: USING field {f!r} is not '<name> <type>'.")
        if not re.match(r"VARCHAR\s*\(", fm.group(2).strip(), re.I):
            raise ValueError(f"parse_bteq_import: USING field {fm.group(1)} is {fm.group(2).strip()}; "
                             "VARTEXT fields must be VARCHAR.")
        columns.append(fm.group(1))
    spec["columns"] = columns
    spec["sql"] = request[j + 1:].strip()
    _bind_named(spec["sql"], columns)  # every :name must be a USING field
    return spec


def _bind_named(sql: str, columns: Sequence[str]) -> Tuple[str, List[int]]:
    """':name' placeholders -> '?' and the field index for each (string literals left alone)."""
    lower = [c.lower() for c in columns]
    order: List[int] = []

    def repl(m):
        if m.group(1) is None:
            return m.group(0)
        name = m.group(1).lower()
        if name not in lower:
            raise ValueError(f"placeholder :{m.group(1)} is not one of the USING fields {list(columns)}")
        order.append(lower.index(name))
        return "?"

    return _NAMED_PARAM.sub(repl, sql), order


def _read_vartext(path: str, delimiter: str, skip: int, max_rows: Optional[int], width: int) -> List[List[Optional[str]]]:
    """VARTEXT records: one per line, split on the delimiter, an empty field is NULL; a record
    with the wrong number of fields raises (as BTEQ rejects it)."""
    rows: List[List[Optional[str]]] = []
    with open(path, encoding="utf-8", newline="") as f:
        for n, line in enumerate(f, start=1):
            if n <= skip:
                continue
            if max_rows is not None and len(rows) >= max_rows:
                break
            line = line.rstrip("\r\n")
            fields = line.split(delimiter)
            if len(fields) != width:
                raise ValueError(f"{path} line {n}: {len(fields)} fields, the USING clause has {width}.")
            rows.append([v if v != "" else None for v in fields])
    return rows


def _run_import(cur, path, sql, columns, delimiter, skip, max_rows, batch_size) -> Dict[str, int]:
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")
    bound_sql, order = _bind_named(sql, columns)
    rows = _read_vartext(path, delimiter, skip, max_rows, len(columns))
    data = [[r[k] for k in order] for r in rows]
    batches = 0
    for i in range(0, len(data), batch_size):
        cur.execute(bound_sql, data[i:i + batch_size])
        batches += 1
    return {"rows": len(data), "batches": batches}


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

    def import_vartext(self, path: str, sql: str, columns: Sequence[str], delimiter: str = "|", skip: int = 0,
                       max_rows: Optional[int] = None, batch_size: int = 10000) -> Dict[str, int]:
        """BTEQ .IMPORT VARTEXT on this session: each record of `path` binds its fields, in
        USING order (`columns`), to the :name placeholders of `sql`. An empty field is NULL.
        Sets activity_count to the records loaded; a database error raises."""
        with _cursor(self.connection) as cur:
            out = _run_import(cur, path, sql, columns, delimiter, skip, max_rows, batch_size)
        self.error_code, self.error_message, self.activity_count = 0, None, out["rows"]
        return out

    def import_bteq(self, block: str, base_dir: Optional[str] = None, batch_size: int = 10000) -> Dict[str, int]:
        """parse_bteq_import(block) then import_vartext on this session (a relative FILE= is
        resolved against base_dir when given)."""
        spec = parse_bteq_import(block)
        path = spec["path"]
        if base_dir and not os.path.isabs(path):
            path = os.path.join(base_dir, path)
        return self.import_vartext(path, spec["sql"], spec["columns"], spec["delimiter"], spec["skip"],
                                   spec["max_rows"], batch_size)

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

    def import_vartext(self, path: str, sql: str, columns: Sequence[str], delimiter: str = "|", skip: int = 0,
                       max_rows: Optional[int] = None, batch_size: int = 10000) -> Dict[str, int]:
        """BTEQ .IMPORT VARTEXT: load a delimited file through `sql` (USING-style :name
        placeholders, fields bound in `columns` order; an empty field is NULL). One
        transaction on a session of its own, committed at the end and rolled back on an
        error. Returns {"rows", "batches"}. parse_bteq_import() maps a BTEQ block to these
        arguments (or says why it can't)."""
        with self.get_connection(autocommit=False) as con:
            with _cursor(con) as cur:
                try:
                    out = _run_import(cur, path, sql, columns, delimiter, skip, max_rows, batch_size)
                    con.commit()
                except Exception:
                    con.rollback()
                    raise
        return out

    def import_bteq(self, block: str, base_dir: Optional[str] = None, batch_size: int = 10000) -> Dict[str, int]:
        """parse_bteq_import(block) then import_vartext (a relative FILE= is resolved against base_dir)."""
        spec = parse_bteq_import(block)
        path = spec["path"]
        if base_dir and not os.path.isabs(path):
            path = os.path.join(base_dir, path)
        return self.import_vartext(path, spec["sql"], spec["columns"], spec["delimiter"], spec["skip"],
                                   spec["max_rows"], batch_size)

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

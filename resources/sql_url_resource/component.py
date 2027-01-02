"""SQL URL Resource component."""
import re
from typing import Any, Callable, Dict, List, Optional, Union

import dagster as dg
from pydantic import Field, PrivateAttr

# Matches a psycopg2/pyformat-style named placeholder, e.g. `%(id)s`, and ONLY that
# exact shape -- a bare `%` (e.g. inside a `LIKE '%foo%'` pattern or a literal '100%'
# string) has no following `(...)s` group, so it never matches and is left untouched.
_PYFORMAT_PARAM_RE = re.compile(r"%\((\w+)\)s")


def _pyformat_to_named(query: str) -> str:
    """Translate `%(name)s`-style (pyformat) placeholders to SQLAlchemy's native
    `:name` style, so a dict `params` value works with either placeholder spelling.
    A no-op on a query that already uses `:name` (or has no placeholders at all) --
    the regex only fires on the literal `%(word)s` shape."""
    return _PYFORMAT_PARAM_RE.sub(r":\1", query)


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


def _result_rows(result, max_rows: Optional[int] = None) -> list:
    """The rows of a result, up to max_rows. On SQL Server the statements after the SELECT are run to their end too, so an
    error in one of them raises."""
    cursor = result.cursor
    if result.dialect.name != "mssql" or not hasattr(cursor, "nextset"):
        rows = []
        for i, row in enumerate(result):
            if max_rows is not None and i >= max_rows:
                break
            rows.append(row)
        return rows
    rows = []
    while max_rows is None or len(rows) < max_rows:
        want = 1000 if max_rows is None else min(1000, max_rows - len(rows))
        got = result.fetchmany(want)
        rows += got
        if len(got) < want:
            break
    if result.cursor is not None:
        while cursor.nextset():
            pass
    return rows


class SQLUrlResource(dg.ConfigurableResource):
    """Connect to any SQLAlchemy-supported database via a single connection URL
    (e.g. 'postgresql://user:pass@host:5432/dbname') instead of separate
    host/database/user/password fields -- the shape Airflow's generic SQL
    hooks/connections typically use. Dialect-agnostic: works with any URL
    scheme whose SQLAlchemy driver is installed (postgresql, mysql, mssql,
    sqlite, snowflake, bigquery, redshift via a postgresql+psycopg2 URL,
    duckdb, ...), unlike this repo's per-dialect resources (mssql_resource,
    doris_resource, db2_resource, ...) which each build their own connection
    string from host/database/user fields.
    """

    connection_url: str
    no_parameters: bool = Field(
        default=False,
        description=(
            "When True, a statement run with no params is sent to the DBAPI cursor as "
            "cursor.execute(sql) with no parameter collection at all (SQLAlchemy's "
            "no_parameters=True), so a literal '%' (e.g. LIKE 'a%') needs no '%%' escaping on "
            "pyformat/format drivers such as psycopg2 and pymysql. Default False: unchanged "
            "(an empty parameter collection is passed, and those drivers treat a lone '%' as a "
            "placeholder)."
        ),
    )

    _engine: Any = PrivateAttr(default=None)

    def _exec_unbound(self, conn, query: str):
        """Run a statement that has no params via the DBAPI driver directly."""
        if self.no_parameters:
            return conn.execution_options(no_parameters=True).exec_driver_sql(query)
        return conn.exec_driver_sql(query)

    def get_engine(self):
        """Escape hatch: the raw SQLAlchemy engine, for callers that want more
        than execute() offers (transactions, pandas.read_sql, reflection, ...).
        Returns a NEW engine each call, owned by the caller (call `.dispose()` when
        done); this resource's own helpers share one private engine instead."""
        from sqlalchemy import create_engine
        return _raise_late_errors(create_engine(self.connection_url))

    def _shared_engine(self):
        """The one engine (and connection pool) this resource's helpers reuse,
        created on first use and disposed in `teardown_after_execution`."""
        if self._engine is None:
            self._engine = self.get_engine()
        return self._engine

    def teardown_after_execution(self, context: dg.InitResourceContext) -> None:
        """Dispose the helpers' shared engine (closes its pooled connections). Runs even
        when a step fails; a no-op when no helper was called; never raises."""
        engine, self._engine = self._engine, None
        if engine is not None:
            try:
                engine.dispose()
            except Exception as e:  # cleanup must never fail the run
                (getattr(context, "log", None) or dg.get_dagster_logger()).warning(
                    f"sql_url_resource: error disposing the shared engine: {e}"
                )

    def execute(
        self,
        query: str,
        params: Optional[Union[Dict[str, Any], List[Any], tuple]] = None,
        autocommit: bool = True,
        max_rows: Optional[int] = None,
        fetch_dicts: bool = False,
        none_if_no_result_set: bool = False,
    ) -> Optional[List[Dict[str, Any]]]:
        """Run a query and return rows as a list of dicts. A SELECT (or any statement
        that produces a result set) returns its rows -- `[]` if it matched zero rows.
        A statement with no result set at all (DDL like `CREATE TABLE`, or DML like
        `INSERT`/`UPDATE`/`DELETE` with no `RETURNING` clause) returns `None` instead,
        after committing -- so a caller can tell "ran fine, wasn't a query" apart from
        "was a query, matched nothing" (matching Airflow's `DbApiHook.run(...,
        handler=fetch_all_handler)`, which returns `None` for a no-result-set statement
        and `[]`/a possibly-empty row list for a real query). This is determined by
        SQLAlchemy's own `CursorResult.returns_rows`, not by guessing from the SQL text.

        **Breaking change note:** earlier versions of this resource returned `[]` for
        both cases. A caller that does `if resource.execute(...):` or iterates the
        result is unaffected (`None` and `[]` are both falsy / both safely empty to
        iterate over via `for row in (result or [])`), but a caller that does
        `result == []` or `len(result)` to mean "ran, no rows" for a DDL/DML statement
        will need to check `is None` instead.

        `params` accepts a dict (named placeholders -- either SQLAlchemy's native
        `:name` style or psycopg2/pyformat `%(name)s` style, both work) or a list/tuple
        (positional placeholders, e.g. `?`/`%s` -- whatever the underlying DBAPI
        driver's own paramstyle is; passed through as-is, not translated, matching
        `sql_asset`'s convention). When `params` is omitted entirely, the query is
        sent via the DBAPI driver directly (`Connection.exec_driver_sql`), bypassing
        SQLAlchemy's `:name` bind-parameter parsing -- so a literal colon in a
        string, e.g. `SELECT ':ab'`, is never mistaken for an unfilled bind
        parameter. A list/tuple `params` also goes through `exec_driver_sql` (raw
        DBAPI positional binding), so it has the same literal-colon safety. Only a
        dict `params` uses SQLAlchemy's `text(query)` for named substitution; a
        query that both uses real `:name` params AND contains an unrelated literal
        colon in the same string can still collide there (SQLAlchemy/DBAPI's
        `:name` syntax can't otherwise distinguish a real placeholder from one
        inside a literal) -- a known limitation of named-parameter SQL, not
        something this resource works around.

        `autocommit=False`: since this method opens and closes one throwaway
        connection per call, there is no persistent session to commit later --
        skipping the commit means any DML is rolled back when the connection
        closes (not persisted). This is only useful to run a statement and
        observe its effect within that single call without persisting it; to
        actually commit multiple statements together (or not at all, as a group),
        use `execute_many()` instead, which holds one transaction open across all
        of them.

        `max_rows` caps how many rows are materialized into the returned list,
        to avoid pulling an unbounded result set fully into memory.

        `fetch_dicts=True` returns `[]` instead of `None` for a statement with no
        result set, so the result is always a list of dicts -- the shape
        `execute(sql, fetch_dicts=True)` has on the Postgres, Snowflake, Databricks SQL
        and Redshift resources. Default False: the `None`-vs-`[]` distinction above.

        `none_if_no_result_set=True` keeps the `None`-vs-`[]` distinction even with
        `fetch_dicts=True` (`None` for no result set, `[]` for zero rows) -- the same flag
        and meaning as on the Postgres, Snowflake and Databricks SQL resources.
        """
        from sqlalchemy import text

        engine = self._shared_engine()
        with engine.connect() as conn:
            if isinstance(params, dict):
                result = conn.execute(text(_pyformat_to_named(query)), params)
            elif params:
                result = conn.exec_driver_sql(query, tuple(params) if isinstance(params, list) else params)
            else:
                result = self._exec_unbound(conn, query)
            if result.returns_rows:
                rows: Optional[List[Dict[str, Any]]] = [dict(row._mapping) for row in _result_rows(result, max_rows)]
            else:
                rows = None
            if autocommit:
                conn.commit()
        if rows is None and fetch_dicts and not none_if_no_result_set:
            return []
        return rows

    def execute_many(
        self,
        statements: List[str],
        params_list: Optional[List[Optional[Union[Dict[str, Any], List[Any], tuple]]]] = None,
    ) -> List[Optional[List[Dict[str, Any]]]]:
        """Run several statements inside ONE transaction: all commit together, or
        all roll back together if any statement raises. Returns each statement's
        result in the same order as `statements` -- a (possibly empty) list of row
        dicts for a statement that produced a result set, or `None` for one that
        didn't (DDL/DML with no `RETURNING`), same `None`-vs-`[]` distinction as
        `execute()`. `params_list`, if given, must be the same length as
        `statements` -- `None` for a given position means that statement takes no
        params."""
        from sqlalchemy import text

        if params_list is not None and len(params_list) != len(statements):
            raise ValueError("params_list must be the same length as statements.")

        engine = self._shared_engine()
        all_rows: List[Optional[List[Dict[str, Any]]]] = []
        with engine.begin() as conn:
            for i, stmt in enumerate(statements):
                params = params_list[i] if params_list is not None else None
                if isinstance(params, dict):
                    result = conn.execute(text(_pyformat_to_named(stmt)), params)
                elif params:
                    result = conn.exec_driver_sql(stmt, tuple(params) if isinstance(params, list) else params)
                else:
                    result = self._exec_unbound(conn, stmt)
                if result.returns_rows:
                    all_rows.append([dict(row._mapping) for row in _result_rows(result)])
                else:
                    all_rows.append(None)
        return all_rows

    def get_records(
        self,
        query: str,
        params: Optional[Union[Dict[str, Any], List[Any], tuple]] = None,
        max_rows: Optional[int] = None,
    ) -> Optional[List[tuple]]:
        """Like `execute()`, but returns rows as tuples (column values in positional
        order) instead of dicts -- matching Airflow's `DbApiHook.get_records()`, for
        code written against that shape. Same `None`-vs-`[]` distinction as
        `execute()`: `None` for a statement with no result set, `[]` for a real query
        that matched zero rows. `params` accepts `:name` or `%(name)s`-style dicts,
        same as `execute()`."""
        from sqlalchemy import text

        engine = self._shared_engine()
        with engine.connect() as conn:
            if isinstance(params, dict):
                result = conn.execute(text(_pyformat_to_named(query)), params)
            elif params:
                result = conn.exec_driver_sql(query, tuple(params) if isinstance(params, list) else params)
            else:
                result = self._exec_unbound(conn, query)
            if result.returns_rows:
                rows: Optional[List[tuple]] = [tuple(row) for row in _result_rows(result, max_rows)]
            else:
                rows = None
            conn.commit()
        return rows

    def get_first(
        self,
        query: str,
        params: Optional[Union[Dict[str, Any], List[Any], tuple]] = None,
    ) -> Optional[tuple]:
        """First row only (as a tuple), or `None` if the query returns no rows --
        matching Airflow's `DbApiHook.get_first()`."""
        rows = self.get_records(query, params=params, max_rows=1)
        return rows[0] if rows else None

    def get_pandas_df(
        self,
        query: str,
        params: Optional[Union[Dict[str, Any], List[Any], tuple]] = None,
    ):
        """Query results as a `pandas.DataFrame` -- matching Airflow's
        `DbApiHook.get_pandas_df()`. `pandas` is an optional dependency of this
        resource (not required unless you call this method)."""
        try:
            import pandas as pd
        except ImportError as e:
            raise ImportError("get_pandas_df() requires pandas: pip install pandas") from e
        from sqlalchemy import text

        engine = self._shared_engine()
        with engine.connect() as conn:
            if isinstance(params, dict):
                return pd.read_sql(text(_pyformat_to_named(query)), conn, params=params)
            if params:
                # pandas.read_sql's positional-param support is DBAPI-paramstyle-specific
                # and inconsistent across dialects; go through exec_driver_sql (same
                # positional-binding path execute()/get_records() already use) and build
                # the DataFrame from the result instead, so this stays dialect-agnostic.
                result = conn.exec_driver_sql(query, tuple(params) if isinstance(params, list) else params)
                cols = list(result.keys()) if result.returns_rows else []
                data = [tuple(row) for row in result] if result.returns_rows else []
                return pd.DataFrame(data, columns=cols)
            return pd.read_sql(text(query), conn)

    def insert_rows(
        self,
        table: str,
        rows: List[Union[tuple, list]],
        target_fields: Optional[List[str]] = None,
        replace: bool = False,
        commit_every: int = 1000,
        *,
        schema: Optional[str] = None,
        create_table: bool = False,
        quote_identifiers: bool = False,
    ) -> int:
        """Bulk-insert `rows` (an iterable of tuples/lists, column values in
        positional order) into `table` -- matching Airflow's `DbApiHook.insert_rows()`.
        `target_fields`, if given, names the columns `rows`' values correspond to (an
        explicit column list in the generated INSERT); omit it to rely on the table's
        own natural column order. Batches every `commit_every` rows into one
        transaction (default 1000, matching Airflow's own default). Returns the number
        of rows inserted.

        `replace=True` (upsert-on-conflict) is currently only implemented for sqlite
        (`INSERT OR REPLACE`) -- other dialects need their own upsert syntax (e.g.
        Postgres/MySQL `ON CONFLICT`/`ON DUPLICATE KEY`) and raise `NotImplementedError`
        rather than silently falling back to a plain insert that would raise a
        constraint violation instead.

        Uses SQLAlchemy named bind parameters (`:c0`, `:c1`, ...) rather than a
        DBAPI-driver-specific positional placeholder (`?`/`%s`), so this works
        correctly across every dialect `connection_url` might point at, not just
        sqlite.

        `rows` may also be a list of dicts (or a pandas DataFrame): the columns are the
        dicts' keys in first-seen order (a key missing from a row is NULL; dicts and lists
        are bound as JSON text) and the INSERT is built with SQLAlchemy Core, which quotes
        identifiers as the dialect needs. Keyword-only `schema` qualifies the table, and
        `create_table=True` creates it first if it does not exist (`checkfirst`), with
        column types inferred from the first row's values (a NULL looks further down);
        tuple rows need `target_fields` to name the columns for that. Calling with keywords,
        `insert_rows(schema=..., table=..., rows=..., create_table=...)`, works the same on
        the Postgres, Snowflake, Databricks SQL and Oracle resources.

        Identifier quoting is the dialect's own (SQLAlchemy quotes mixed-case and unusual
        names, and leaves lower-case plain names bare); tuple rows put `table` and
        `target_fields` into the SQL as written. Keyword-only `quote_identifiers=True` quotes
        every schema, table and column name with the dialect's quoting (`"..."`, or back
        quotes on MySQL), in the INSERT and the `create_table` DDL, for both row shapes -- so
        a name keeps its exact case on a database that folds unquoted names. Default False,
        unchanged.
        """
        from sqlalchemy import text

        if hasattr(rows, "to_dict") and hasattr(rows, "columns"):
            rows = rows.to_dict(orient="records")
        rows = list(rows)
        if not rows:
            return 0
        if isinstance(rows[0], dict) or create_table:
            if not isinstance(rows[0], dict):
                if not target_fields:
                    raise ValueError("insert_rows(create_table=True) with tuple rows needs target_fields to name the columns.")
                rows = [dict(zip(target_fields, r)) for r in rows]
            return self._insert_dict_rows(schema, table, rows, create_table, replace, commit_every, quote_identifiers)
        engine = self._shared_engine()
        names = list(target_fields or [])
        if quote_identifiers:
            qi = engine.dialect.identifier_preparer.quote_identifier
            table, schema, names = qi(table), (qi(schema) if schema else schema), [qi(c) for c in names]
        if schema:
            table = f"{schema}.{table}"
        n = len(rows[0])
        param_names = [f"c{i}" for i in range(n)]
        cols = f" ({', '.join(names)})" if names else ""
        placeholders = ", ".join(f":{p}" for p in param_names)
        verb = "INSERT"
        if replace:
            if engine.dialect.name == "sqlite":
                verb = "INSERT OR REPLACE"
            else:
                raise NotImplementedError(
                    f"insert_rows(replace=True) is only implemented for sqlite; dialect "
                    f"{engine.dialect.name!r} needs its own upsert syntax (e.g. ON CONFLICT)."
                )
        stmt = text(f"{verb} INTO {table}{cols} VALUES ({placeholders})")
        inserted = 0
        with engine.begin() as conn:
            for i in range(0, len(rows), commit_every):
                chunk = rows[i:i + commit_every]
                conn.execute(stmt, [dict(zip(param_names, row)) for row in chunk])
                inserted += len(chunk)
        return inserted

    def _insert_dict_rows(self, schema, table, rows, create_table, replace, commit_every, quote_identifiers=False) -> int:
        """insert_rows() for dict rows: a SQLAlchemy Core Table built from the rows' keys."""
        import datetime as dt
        import decimal
        import json

        import sqlalchemy as sa

        def col_type(value):
            if isinstance(value, bool):
                return sa.Boolean()
            if isinstance(value, int):
                return sa.BigInteger()
            if isinstance(value, float):
                return sa.Float()
            if isinstance(value, decimal.Decimal):
                return sa.Numeric(38, 9)
            if isinstance(value, dt.datetime):
                return sa.DateTime()
            if isinstance(value, dt.date):
                return sa.Date()
            if isinstance(value, (bytes, bytearray)):
                return sa.LargeBinary()
            return sa.Text()

        cols: List[str] = []
        for r in rows:
            for k in r:
                if k not in cols:
                    cols.append(k)

        def first_value(c):
            return next((r[c] for r in rows if r.get(c) is not None), None)

        def bind(v):
            return json.dumps(v, default=str) if isinstance(v, (dict, list)) else v

        q = {"quote": True} if quote_identifiers else {}
        tq = {"quote": True, "quote_schema": True} if quote_identifiers else {}
        tbl = sa.Table(table, sa.MetaData(), *[sa.Column(c, col_type(first_value(c)), **q) for c in cols], schema=schema, **tq)
        values = [{c: bind(r.get(c)) for c in cols} for r in rows]
        engine = self._shared_engine()
        stmt = tbl.insert()
        if replace:
            if engine.dialect.name != "sqlite":
                raise NotImplementedError(
                    f"insert_rows(replace=True) is only implemented for sqlite; dialect "
                    f"{engine.dialect.name!r} needs its own upsert syntax (e.g. ON CONFLICT)."
                )
            stmt = stmt.prefix_with("OR REPLACE")
        inserted = 0
        with engine.begin() as conn:
            if create_table:
                tbl.create(conn, checkfirst=True)
            for i in range(0, len(values), commit_every):
                chunk = values[i:i + commit_every]
                conn.execute(stmt, chunk)
                inserted += len(chunk)
        return inserted

    def run(
        self,
        sql: Union[str, List[str]],
        parameters: Optional[Union[Dict[str, Any], List[Any], tuple]] = None,
        autocommit: Optional[bool] = None,
        return_last: bool = True,
        handler: Optional[Callable[[Any], Any]] = None,
    ):
        """Run a single statement, or a `;`-separated multi-statement string (or an
        explicit list of statements) -- matching Airflow's `DbApiHook.run()`.
        `return_last=True` (the default, matching Airflow's own default) returns only
        the LAST statement's result; `return_last=False` returns a list of every
        statement's result, in order (same shape `execute_many()` returns). Each
        statement's result is `None` if it produced no result set (DDL/DML), or a
        (possibly empty) list of rows if it did -- same `None`-vs-`[]` distinction as
        `execute()`. The same `parameters` are applied to every statement when given
        (accepts `:name` or `%(name)s`-style dicts, same as `execute()`).

        `handler`, if given, receives the raw DBAPI cursor right after each
        statement executes -- matching Airflow's `DbApiHook.run(..., handler=...)`,
        whose own built-in handlers are plain `lambda cur: cur.fetchall()` /
        `lambda cur: cur.fetchone()`. Its return value replaces this resource's own
        dict-row result for that statement, so pass e.g. `lambda cur: cur.fetchall()`
        for Airflow-identical tuple rows (a DBAPI cursor's `fetchall()` returns
        plain tuples, not dicts), or any other cursor-consuming callable. This path
        bypasses `execute()`/`execute_many()` entirely and runs each statement
        directly against the raw DBAPI cursor (`engine.raw_connection()`), so
        `%(name)s`-style named params are NOT auto-translated to `:name` here --
        pass `parameters` in whatever paramstyle your driver's DBAPI module expects
        (same requirement Airflow's own `handler=` path has). `autocommit` defaults
        to `True` here too (not Airflow's own `False` default), to stay consistent
        with every other method on this resource rather than silently flipping
        behavior depending on whether `handler` is set.

        `handler=None` (the default) is unchanged: dict rows via this resource's
        own `execute()`/`execute_many()`, exactly as before this parameter existed.

        Splitting a string on `;` is a plain text split, not a SQL parser -- a
        statement containing a literal `;` inside a quoted string literal will split
        incorrectly. Pass an explicit `List[str]` instead if any of your statements
        contain a literal semicolon.
        """
        if isinstance(sql, str):
            statements = [s.strip() for s in sql.split(";") if s.strip()]
        else:
            statements = list(sql)
        if not statements:
            return None if return_last else []

        if handler is not None:
            engine = self._shared_engine()
            raw_conn = engine.raw_connection()
            try:
                cursor = raw_conn.cursor()
                try:
                    results = []
                    for stmt in statements:
                        if parameters is not None:
                            cursor.execute(stmt, parameters)
                        else:
                            cursor.execute(stmt)
                        results.append(handler(cursor))
                    if autocommit if autocommit is not None else True:
                        raw_conn.commit()
                finally:
                    cursor.close()
            finally:
                raw_conn.close()
            return results[-1] if return_last else results

        if len(statements) == 1:
            rows = self.execute(statements[0], params=parameters, autocommit=autocommit if autocommit is not None else True)
            return rows if return_last else [rows]
        params_list = [parameters] * len(statements) if parameters is not None else None
        all_rows = self.execute_many(statements, params_list=params_list)
        return all_rows[-1] if return_last else all_rows


class SQLUrlResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a SQLUrlResource (connect via a single SQLAlchemy connection
    URL, dialect-agnostic) for use by other components -- the reusable
    "SQL by URL" shape Airflow's generic SQL hooks/connections use, callable
    from any op or asset a user writes rather than locked inside one asset.
    """

    resource_key: str = Field(default="sql_url_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    connection_url: Optional[str] = Field(default=None, description="Full SQLAlchemy connection URL (literal), e.g. 'postgresql://user:pass@host:5432/dbname'. Set this OR connection_url_env_var.")
    connection_url_env_var: Optional[str] = Field(default=None, description="Env var holding the full connection URL. Set this OR connection_url.", json_schema_extra={"ui:widget": "env_var"})
    no_parameters: bool = Field(
        default=False,
        description=(
            "When True, a statement run with no params is sent as cursor.execute(sql) with no "
            "parameter collection (SQLAlchemy no_parameters=True), so a literal '%' (LIKE 'a%') "
            "needs no '%%' escaping on pyformat/format drivers (psycopg2, pymysql). Default False: "
            "unchanged."
        ),
    )
    connection_uri_env_var: Optional[str] = Field(default=None, description="Older setting, still read so that projects made before library 0.10.281 keep working: another name for connection_url_env_var. Use that one instead.", json_schema_extra={"ui:widget": "env_var", "ui:hidden": True})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='SQL URL Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self.connection_url:
            url = self.connection_url
        elif self.connection_url_env_var:
            url = dg.EnvVar(self.connection_url_env_var)
        elif self.connection_uri_env_var:
            url = dg.EnvVar(self.connection_uri_env_var)
        else:
            raise ValueError("Set either 'connection_url' or 'connection_url_env_var'.")
        resource = SQLUrlResource(connection_url=url, no_parameters=self.no_parameters)
        return dg.Definitions(resources={self.resource_key: resource})

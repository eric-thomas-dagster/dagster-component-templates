"""ContextSqlToolServerComponent -- governed, read-only SQL access to a warehouse for an AI agent, gated by a
"context repo" of YAML table/metric definitions fetched from GitHub (or a local directory in dev mode).

Ported from a customer's ~800-line hand-rolled prototype (Hooli, `dagster-io/hooli-data-eng-pipelines`,
branch `context-analyst-checkpoints`) into a real, reusable component -- same dual-mode shape as
`github_pr_tools`/`agentic_pipeline_authoring_tools`/`dagster_instance_tools`/`dagster_workflow_tools`:
  1. An importable toolset (`ContextSqlTools`, plus the component that registers it as a Dagster resource)
     under `resource_key`.
  2. A self-contained stdio MCP server: `python -m <dotted.path.to.this.module>` (any backend; a
     `sql_resource_key` has to name one of the project's own connections).
`mcp_server_resource_key`, if set, ALSO registers a stdio MCP-server-shaped resource so any mcp_servers-aware
component can reference this server via `server_resource_key`.

Context source: the step's own settings (`tables`/`metrics`), a GitHub repo (`context_repo`/`context_ref`/`context_path`), or a local directory in dev mode
(`context_local_dir`, bypasses GitHub entirely). Files under `<context_path>/tables/*.yaml` define tables
(hidden/masked columns, a required_filter every query against that table gets rewritten to apply, grain,
columns, known issues); files under `<context_path>/metrics/*.yaml` define metrics (a `sql` query, or a
table+expression pair). Re-fetched only when the branch head SHA changes, checked at most once per
`context_ttl_seconds`.

Warehouse: a DuckDB file (`duckdb_path`, opened read-only with external access disabled), an existing
SQL resource (`sql_resource_key`, any resource in this repo exposing `.get_connection()`/`.get_engine()`,
and from the MCP server too when it names a DuckDB, Postgres, Redshift, Snowflake or Databricks SQL connection), OR a direct connection (`warehouse` + its per-warehouse
fields: `snowflake`, `bigquery`, `athena`, `redshift`, `databricks`, `postgresql`, `trino`, `motherduck`) --
set exactly one of the three. `warehouse` needs no Dagster resource system, so it
works from the standalone MCP server subprocess -- same env-var-indirected-credential pattern
`knowledge_graph_search_server`'s own `sql_tables` provider already established for Snowflake/BigQuery/
Databricks, extended here to Athena/Redshift/PostgreSQL/Trino/MotherDuck too.

Guardrail core (`sqlglot`, dialect matches the configured `warehouse` when one is set -- snowflake/
bigquery/databricks/redshift/postgres/trino natively, duckdb for `duckdb_path`/`motherduck`, trino for
athena (Presto/Trino-compatible SQL), the connection's own for the five kinds above, and "duckdb" for any
other `sql_resource_key`, see README's "SQL dialect" note): exactly one statement, SELECT/CTE/UNION only (no
Insert/Update/Delete/Create/Drop/Alter/Command), every real table qualified `{schema or 'main'}.{name}`
must be a key in the context's own table definitions (no separate static allowlist), `select *` is banned
only when an involved table has hidden/masked columns (`count(*)` is exempt), a hidden column can't even
be selected (hard rejection), a masked column is allowed but redacted (`"***"`) at row-materialization time,
and `required_filter` rewrites the AST to wrap the table in `(select * from t where <filter>) as <alias>`.

Tools: `context_status()`, `list_metrics()`, `list_tables()`, `describe_table(table)`,
`run_metric(metric, group_by=None, filters=None, limit=50)`, `run_query(sql)`.
"""
import datetime as _dt
import os
import re
import sys
import time
from contextlib import nullcontext
from typing import Any, Callable, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field, model_validator


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


class ContextSqlToolError(Exception):
    """A guardrail/user-facing failure (unknown table/metric, rejected SQL, bad filter) -- distinct from an
    unexpected crash, so `call()` can shape it into a clean {"error": ...} without a traceback."""


# ── Context-repo fetching + parsing ──────────────────────────────────────────────────────────────────────
def _ctx_gh_call(method: str, repo: str, path: str, *, token: Optional[str], params: Optional[Dict[str, Any]] = None) -> Any:
    import requests
    headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    resp = requests.request(method, f"https://api.github.com/repos/{repo}{path}", headers=headers, params=params, timeout=30)
    if resp.status_code >= 400:
        raise ContextSqlToolError(f"GitHub {method} {path} failed ({resp.status_code}): {resp.text[:300]}")
    return resp.json() if resp.content else {}


def _ctx_branch_head_sha(repo: str, ref: str, *, token: Optional[str]) -> str:
    return _ctx_gh_call("GET", repo, f"/commits/{ref}", token=token)["sha"]


def _ctx_fetch_tree(repo: str, sha: str, *, token: Optional[str]) -> List[Dict[str, Any]]:
    return _ctx_gh_call("GET", repo, f"/git/trees/{sha}", token=token, params={"recursive": "1"})["tree"]


def _ctx_fetch_file(repo: str, path: str, sha: str, *, token: Optional[str]) -> str:
    import base64
    item = _ctx_gh_call("GET", repo, f"/contents/{path}", token=token, params={"ref": sha})
    return base64.b64decode(item["content"]).decode("utf-8")


def _ctx_table_key(table_name: str) -> str:
    """Normalize a table def's own `table:` name the same way a query's real tables are qualified --
    `{schema or 'main'}.{name}`.lower() -- so `table: orders` in a context file matches an unqualified
    `FROM orders` AND an explicit `FROM main.orders`."""
    name = str(table_name).strip().lower()
    return name if "." in name else f"main.{name}"


def _ctx_classify_doc(path_rel: str, text: str, tables: Dict[str, Dict[str, Any]], metrics: Dict[str, Dict[str, Any]], problems: List[Dict[str, Any]]) -> None:
    """Parse one context-repo YAML file and file it into `tables`/`metrics`, or into `problems` if it's
    malformed or missing its required key -- never raises (a bad file in the context repo must not take
    down every other definition alongside it)."""
    import yaml

    try:
        data = yaml.safe_load(text)
    except Exception as e:  # noqa: BLE001 -- a bad YAML file is data, not a crash
        problems.append({"path": path_rel, "error": f"invalid YAML: {e}"})
        return
    if not isinstance(data, dict):
        problems.append({"path": path_rel, "error": "expected a YAML mapping at the top level"})
        return
    data = dict(data)
    data["_source"] = path_rel
    parts = path_rel.split("/")
    parent_dir = parts[-2] if len(parts) >= 2 else ""

    if parent_dir == "tables":
        if not data.get("table"):
            problems.append({"path": path_rel, "error": "tables/*.yaml file missing required 'table' key"})
            return
        key = _ctx_table_key(data["table"])
        tables[key] = {
            "table": data["table"],
            "hidden_columns": list(data.get("hidden_columns") or []),
            "masked_columns": list(data.get("masked_columns") or []),
            "required_filter": data.get("required_filter"),
            "description": data.get("description"),
            "grain": data.get("grain"),
            "columns": dict(data.get("columns") or {}),
            "known_issues": list(data.get("known_issues") or []),
            "_source": path_rel,
        }
    elif parent_dir == "metrics":
        if not data.get("name"):
            problems.append({"path": path_rel, "error": "metrics/*.yaml file missing required 'name' key"})
            return
        kind = data.get("kind") or "query"
        if kind == "query" and not data.get("sql"):
            problems.append({"path": path_rel, "error": f"metric {data['name']!r}: kind=='query' requires 'sql'"})
            return
        if kind != "query" and not (data.get("table") and data.get("expression")):
            problems.append({"path": path_rel, "error": f"metric {data['name']!r}: kind={kind!r} requires both 'table' and 'expression'"})
            return
        metrics[data["name"]] = {
            "name": data["name"], "kind": kind, "sql": data.get("sql"), "table": data.get("table"),
            "dimensions": list(data.get("dimensions") or []), "expression": data.get("expression"),
            "filter": data.get("filter"), "description": data.get("description"), "owner": data.get("owner"),
            "_source": path_rel,
        }
    # else: not a context definition file (e.g. a README.md alongside tables/ and metrics/) -- ignored, not a problem.
# END context-repo fetching + parsing


# ── SQL guardrail core (sqlglot, dialect "duckdb") ───────────────────────────────────────────────────────
_SQL_FILTER_OPS = frozenset({"=", "!=", "<", "<=", ">", ">=", "in"})
_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _sql_build_filter_where(filters: Optional[List[Dict[str, Any]]]) -> (Optional[str], List[Any]):
    """filter dicts {"column","op","value"} -> a parameterized WHERE fragment ('?' placeholders) + the
    bound params, in filter order. `column`/`op` are validated against a strict allowlist and interpolated
    directly as SQL text (never as a bind value) -- only `value` ever travels as a '?' param. The composed
    SQL this feeds into still goes through `_sql_validate_and_rewrite` same as any other query, so a filter
    naming a hidden column is still rejected and one naming a masked column is still redacted -- this
    function only needs to stop a filter dict from injecting arbitrary SQL via `column`/`op` themselves."""
    if not filters:
        return None, []
    clauses: List[str] = []
    params: List[Any] = []
    for f in filters:
        col, op, val = f.get("column"), f.get("op"), f.get("value")
        if not col or not _SQL_IDENT_RE.match(str(col)):
            raise ContextSqlToolError(f"invalid filter column name: {col!r}")
        if op not in _SQL_FILTER_OPS:
            raise ContextSqlToolError(f"invalid filter op {op!r}; must be one of {sorted(_SQL_FILTER_OPS)}")
        if op == "in":
            if not isinstance(val, (list, tuple)) or not val:
                raise ContextSqlToolError("filter op 'in' requires a non-empty list value")
            clauses.append(f"{col} IN ({', '.join(['?'] * len(val))})")
            params.extend(val)
        else:
            clauses.append(f"{col} {op} ?")
            params.append(val)
    return " AND ".join(clauses), params


CALLER_TOKEN = "{caller}"


def _caller_value(caller: Optional[str]) -> Optional[str]:
    """Who is asking, normalized (trimmed, lowercased); None when there is none. An unresolved template
    ('{tag.requester_email}' left as is because the run had no such tag) is no identity."""
    if caller is None:
        return None
    c = str(caller).strip().lower()
    return None if not c or "{" in c or "}" in c else c


def _bind_caller(required_filter: str, caller: Optional[str], dialect: str) -> str:
    """Put the caller into a required_filter as a quoted SQL literal (sqlglot escapes it), or NULL when there is no
    caller. NULL never equals anything, so `owner_email = {caller}` matches no rows without an identity, while the
    filter's other branches (e.g. `OR owner_email IS NULL` for shared rows) still apply. `'{caller}'` written with
    quotes is accepted too."""
    from sqlglot import exp
    c = _caller_value(caller)
    lit = exp.Literal.string(c).sql(dialect=dialect) if c is not None else "NULL"
    return required_filter.replace("'" + CALLER_TOKEN + "'", lit).replace(CALLER_TOKEN, lit)


def _sql_validate_and_rewrite(sql: str, tables: Dict[str, Dict[str, Any]], *, dialect: str = "duckdb",
                              caller: Optional[str] = None) -> Dict[str, Any]:
    """The guardrail core. Returns {"sql": rewritten_sql, "applied": [...], "masked_columns": {...}, "error": None}
    on success, or {"sql": None, "applied": [], "masked_columns": set(), "error": "<reason>"} on rejection --
    functionally the hand-rolled reference's (rewritten_sql, applied_rules, rejection_reason) 3-tuple, as a
    dict so the two "nothing to apply" and "no masking happened" cases aren't ambiguous with a positional None.
    """
    import sqlglot
    from sqlglot import exp

    empty = {"sql": None, "applied": [], "masked_columns": set()}

    try:
        statements = [s for s in sqlglot.parse(sql, dialect=dialect) if s is not None]
    except Exception as e:  # noqa: BLE001 -- a bad/malicious SQL string is data, not a crash
        return {**empty, "error": f"could not parse SQL: {e}"}
    if len(statements) != 1:
        return {**empty, "error": "Send exactly one statement."}
    stmt = statements[0]

    banned = (exp.Insert, exp.Update, exp.Delete, exp.Create, exp.Drop, exp.Alter, exp.Command)
    if isinstance(stmt, banned):
        return {**empty, "error": f"statement type {type(stmt).__name__} is not allowed; only SELECT/CTE/UNION statements may be run."}
    if not (isinstance(stmt, (exp.Select, exp.Union, exp.With)) or stmt.find(exp.Select) is not None):
        return {**empty, "error": "only SELECT/CTE/UNION statements are allowed."}

    def _defined(t) -> str:
        """The definition a table goes by. Postgres and Redshift call the default schema public, so there `orders` and
        `public.orders` are one table."""
        key = f"{(t.db or 'main').lower()}.{t.name.lower()}"
        if key not in tables and dialect in ("postgres", "redshift"):
            other = f"public.{t.name.lower()}" if not t.db else f"main.{t.name.lower()}" if t.db.lower() == "public" else key
            return other if other in tables else key
        return key

    cte_names = {c.alias.lower() for c in stmt.find_all(exp.CTE) if c.alias}
    real_tables: List[Any] = []  # (table_node, qualified_key)
    for t in stmt.find_all(exp.Table):
        if t.name and t.name.lower() in cte_names:
            continue  # a FROM reference to a CTE's own alias, not a real table
        real_tables.append((t, _defined(t)))

    unknown = sorted({key for _, key in real_tables if key not in tables})
    if unknown:
        return {**empty, "error": f"table(s) not defined in context: {', '.join(unknown)}. Defined: {', '.join(sorted(str(d['table']) for d in tables.values())[:50]) or 'none'}"}

    involved_defs = [tables[key] for _, key in real_tables]
    hidden_set = {c.lower() for d in involved_defs for c in (d.get("hidden_columns") or [])}
    masked_set = {c.lower() for d in involved_defs for c in (d.get("masked_columns") or [])}

    # select *: scoped to the real table(s) DIRECTLY in that particular SELECT's own FROM/JOIN -- not every
    # table anywhere in the whole statement. Without this, "SELECT * FROM _metric" (run_metric's own CTE
    # wrapper, selecting from a CTE that merely references a sensitive table several scopes down) would be
    # rejected for a table it never even mentions by name. A star still CANNOT bypass hidden/masked columns
    # by adding a layer of nesting -- `select * from (select * from orders) sub` is still rejected, because
    # the INNER scope's own star is still directly over `orders`.
    try:
        from sqlglot.optimizer.scope import build_scope
        scopes = list(build_scope(stmt).traverse())
    except Exception:  # noqa: BLE001 -- fall back to the conservative (whole-statement) check below
        scopes = None
    if scopes is not None:
        for scope in scopes:
            direct_stars = [e for e in scope.expression.selects if isinstance(e, exp.Star)]
            if not direct_stars:
                continue
            local_keys = {
                _defined(src)
                for src in scope.sources.values() if isinstance(src, exp.Table)
            }
            if any((tables.get(k) or {}).get("hidden_columns") or (tables.get(k) or {}).get("masked_columns") for k in local_keys):
                return {**empty, "error": "select * is not allowed on a table with hidden or masked columns; list columns explicitly."}
    else:
        has_real_star = any(not isinstance(star.parent, exp.Count) for star in stmt.find_all(exp.Star))
        if has_real_star and (hidden_set or masked_set):
            return {**empty, "error": "select * is not allowed on a table with hidden or masked columns; list columns explicitly."}

    for col in stmt.find_all(exp.Column):
        if col.name and col.name.lower() in hidden_set:
            return {**empty, "error": f"column {col.name!r} is hidden and cannot be selected. It is kept from you on purpose: tell the user so, and don't look for it elsewhere."}

    applied: List[str] = []
    referenced_masked = sorted({col.name.lower() for col in stmt.find_all(exp.Column) if col.name and col.name.lower() in masked_set})
    if referenced_masked:
        applied.append(f"masked columns redacted: {', '.join(referenced_masked)}")

    for t, key in real_tables:
        required_filter = tables[key].get("required_filter")
        if not required_filter:
            continue
        alias_name = t.alias or t.name
        per_caller = CALLER_TOKEN in required_filter
        bound = _bind_caller(required_filter, caller, dialect) if per_caller else required_filter
        bare = t.copy()
        bare.set("alias", None)
        inner = sqlglot.parse_one(f"SELECT * FROM {bare.sql(dialect=dialect)} WHERE ({bound})", dialect=dialect)
        subq = exp.Subquery(this=inner, alias=exp.TableAlias(this=exp.to_identifier(alias_name)))
        t.replace(subq)
        note = ""
        if per_caller:
            note = " (for the caller)" if _caller_value(caller) else " (no caller identity: {caller} is NULL)"
        applied.append(f"required_filter applied to {tables[key]['table']}: {required_filter}{note}")

    return {"sql": stmt.sql(dialect=dialect), "applied": applied, "masked_columns": masked_set, "error": None}
# END SQL guardrail core


# ── Warehouse execution (DuckDB file, or any .get_connection()/.get_engine() resource) ──────────────────
def _sql_connection_cm(resource: Any):
    """Same acquisition idiom as `sql_asset`'s own `_resolve_connection`: some resources' `.get_connection()`
    is already a context manager, others return a raw DBAPI connection directly -- normalize both to
    `with ... as conn`. Falls back to `.get_engine().raw_connection()` for a resource (e.g. `sql_url_resource`)
    that exposes only `get_engine()`."""
    if hasattr(resource, "get_connection"):
        raw_or_cm = resource.get_connection()
        # A raw connection (psycopg2's too) is closed here, and its own `with` can't end on a closed one.
        return raw_or_cm if hasattr(raw_or_cm, "__enter__") and not hasattr(raw_or_cm, "cursor") else nullcontext(raw_or_cm)
    if hasattr(resource, "get_engine"):
        return nullcontext(resource.get_engine().raw_connection())
    raise ContextSqlToolError(f"sql_resource_key resource {resource!r} must expose .get_connection() or .get_engine().")


#: `warehouse` -> the matching real sqlglot dialect name (confirmed against the installed sqlglot: all
#: seven parse successfully). Athena is Presto/Trino-compatible SQL with no dedicated sqlglot dialect of
#: its own, so "trino" is the closer match. MotherDuck IS DuckDB (same wire protocol/SQL surface), so it
#: keeps "duckdb". A `sql_resource_key` naming one of _CONNECTION_KINDS gets that database's dialect; any
#: other resource is still parsed as "duckdb" (see module docstring).
_WAREHOUSE_SQLGLOT_DIALECT = {
    "snowflake": "snowflake", "bigquery": "bigquery", "athena": "trino", "redshift": "redshift",
    "databricks": "databricks", "postgresql": "postgres", "trino": "trino", "motherduck": "duckdb",
}


#: What a saved connection says, by its component: (the warehouse it is, {this server's setting: the connection's}).
_CONNECTION_KINDS = {
    "DuckDBResourceComponent": ("duckdb", {"database": "database"}),
    "PostgresResourceComponent": ("postgresql", {"host": "host", "port": "port", "database": "database", "user": "username",
                                                 "password_env_var": "password_env_var", "sslmode": "sslmode"}),
    "RedshiftResourceComponent": ("redshift", {k: k for k in ("host", "port", "database", "user", "password_env_var")}),
    "SnowflakeResourceComponent": ("snowflake", {
        "account": "account", "account_env_var": "account_env_var", "user": "user", "user_env_var": "user_env_var",
        "password_env_var": "password_env_var", "pat_env_var": "pat_env_var", "private_key_path_env_var": "private_key_path_env_var",
        "private_key_passphrase_env_var": "private_key_passphrase_env_var",
        "database": "database", "schema_name": "schema_name", "warehouse": "warehouse", "role": "role"}),
    "DatabricksSqlResourceComponent": ("databricks", {"host": "server_hostname", "token_env_var": "access_token_env_var", "http_path": "http_path",
                                                      "catalog": "catalog", "schema_name": "schema_name"}),
}


def _setting(cfg: dict, name: str, default_env_var: str) -> Optional[str]:
    """What a saved connection says outright, else what the environment variable holds."""
    return cfg.get(name) or os.environ.get(cfg.get(f"{name}_env_var") or default_env_var)


def _build_warehouse_connection(cfg: dict):
    """One connection per call (no pooling) -- same short-lived-connection shape `duckdb_path` already
    uses, and simplest/safest for a tool whose calls are infrequent relative to a warehouse round-trip.
    Every credential is env-var-indirected (this repo's standing convention) -- never a plain-text field.
    Each builder below is confirmed against the real installed driver's own connect signature (not
    guessed) at the time this was written; a method/kwarg renamed in a later driver release would raise
    here, not silently misconnect."""
    warehouse = cfg["warehouse"]
    if warehouse == "snowflake":
        import snowflake.connector
        account = _setting(cfg, "snowflake_account", "SNOWFLAKE_ACCOUNT")
        user = _setting(cfg, "snowflake_user", "SNOWFLAKE_USER")
        key_file = os.environ.get(cfg.get("snowflake_private_key_path_env_var") or "") or None
        # A programmatic access token goes where the password goes.
        password = None if key_file else os.environ.get(cfg.get("snowflake_pat_env_var") or cfg.get("snowflake_password_env_var") or "SNOWFLAKE_PASSWORD")
        if not account or not user:
            raise ContextSqlToolError("warehouse='snowflake' requires snowflake_account_env_var and snowflake_user_env_var to resolve to set environment variables.")
        kwargs: Dict[str, Any] = {"account": account, "user": user}
        if password:
            kwargs["password"] = password
        if key_file:
            kwargs["private_key_file"] = key_file
            phrase = os.environ.get(cfg.get("snowflake_private_key_passphrase_env_var") or "")
            if phrase:
                kwargs["private_key_file_pwd"] = phrase
        for field, kw in (("snowflake_database", "database"), ("snowflake_schema", "schema"), ("snowflake_warehouse", "warehouse"), ("snowflake_role", "role")):
            if cfg.get(field):
                kwargs[kw] = cfg[field]
        return snowflake.connector.connect(**kwargs)
    if warehouse == "bigquery":
        from google.cloud import bigquery
        from google.cloud.bigquery.dbapi import connect as bq_connect
        return bq_connect(client=bigquery.Client(project=cfg.get("bigquery_project_id")))
    if warehouse == "databricks":
        host = re.sub(r"^https?://|/+$", "", _setting(cfg, "databricks_host", "DATABRICKS_HOST") or "")
        token = os.environ.get(cfg.get("databricks_token_env_var") or "DATABRICKS_TOKEN")
        http_path = cfg.get("databricks_http_path")
        if not host or not token or not http_path:
            raise ContextSqlToolError("warehouse='databricks' requires databricks_host_env_var/databricks_token_env_var (resolving to set environment variables) and databricks_http_path.")
        from databricks import sql as databricks_sql
        return databricks_sql.connect(server_hostname=host, http_path=http_path, access_token=token,
                                      **{kw: cfg[f"databricks_{kw}"] for kw in ("catalog", "schema") if cfg.get(f"databricks_{kw}")})
    if warehouse in ("postgresql", "redshift"):
        # Redshift is Postgres-wire-compatible -- same driver this repo's own dataframe_to_redshift
        # already uses (psycopg2), not a second driver for what's the same wire protocol.
        import psycopg2
        host = _setting(cfg, f"{warehouse}_host", f"{warehouse.upper()}_HOST")
        user = _setting(cfg, f"{warehouse}_user", f"{warehouse.upper()}_USER")
        password = os.environ.get(cfg.get(f"{warehouse}_password_env_var") or f"{warehouse.upper()}_PASSWORD")
        database = cfg.get(f"{warehouse}_database")
        if not host or not user or not database:
            raise ContextSqlToolError(f"warehouse={warehouse!r} requires {warehouse}_host_env_var/{warehouse}_user_env_var (resolving to set environment variables) and {warehouse}_database.")
        default_port = 5439 if warehouse == "redshift" else 5432
        ssl = {"sslmode": cfg[f"{warehouse}_sslmode"]} if cfg.get(f"{warehouse}_sslmode") else {}
        if warehouse == "postgresql":  # a SELECT can call a function that writes: the database itself has to refuse
            ssl["options"] = "-c default_transaction_read_only=on"
        return psycopg2.connect(host=host, port=int(cfg.get(f"{warehouse}_port") or default_port),
                                 dbname=database, user=user, password=password, **ssl)
    if warehouse == "trino":
        import trino.dbapi
        host = os.environ.get(cfg.get("trino_host_env_var") or "TRINO_HOST")
        user = os.environ.get(cfg.get("trino_user_env_var") or "TRINO_USER")
        if not host or not user:
            raise ContextSqlToolError("warehouse='trino' requires trino_host_env_var and trino_user_env_var to resolve to set environment variables.")
        return trino.dbapi.connect(
            host=host, port=int(cfg.get("trino_port") or 8080), user=user,
            catalog=cfg.get("trino_catalog"), schema=cfg.get("trino_schema"),
            http_scheme=cfg.get("trino_http_scheme") or "https",
        )
    if warehouse == "athena":
        import pyathena
        region = os.environ.get(cfg.get("athena_region_env_var") or "AWS_REGION")
        staging_dir = cfg.get("athena_s3_staging_dir")
        if not region or not staging_dir:
            raise ContextSqlToolError("warehouse='athena' requires athena_s3_staging_dir and athena_region_env_var to resolve to a set environment variable.")
        return pyathena.connect(s3_staging_dir=staging_dir, region_name=region, work_group=cfg.get("athena_work_group"))
    if warehouse == "motherduck":
        import duckdb
        token = os.environ.get(cfg.get("motherduck_token_env_var") or "MOTHERDUCK_TOKEN")
        if not token:
            raise ContextSqlToolError("warehouse='motherduck' requires motherduck_token_env_var to resolve to a set environment variable.")
        database = cfg.get("motherduck_database") or "my_db"
        return duckdb.connect(f"md:{database}?motherduck_token={token}")
    raise ContextSqlToolError(f"unsupported warehouse: {warehouse!r}")


def _run_sql(sql: str, params: Optional[List[Any]], *, duckdb_path: Optional[str], sql_resource_getter: Optional[Callable[[], Any]], warehouse_cfg: Optional[dict] = None, max_rows: int) -> (List[str], List[List[Any]], bool):
    """Executes `sql` against whichever backend is configured and returns (columns, rows, truncated).
    `fetchmany(max_rows + 1)`: if that returns more than `max_rows` rows, the result was truncated -- the
    extra (max_rows + 1)-th row is dropped, never returned, only used to detect the truncation."""
    if duckdb_path:
        import duckdb
        conn_cm = nullcontext(duckdb.connect(duckdb_path, read_only=True, config={"enable_external_access": False}))
    elif warehouse_cfg:
        conn_cm = nullcontext(_build_warehouse_connection(warehouse_cfg))
    else:
        if sql_resource_getter is None:
            raise ContextSqlToolError("no warehouse backend configured (set duckdb_path, sql_resource_key, or warehouse).")
        conn_cm = _sql_connection_cm(sql_resource_getter())

    with conn_cm as conn:
        # conn.cursor() works uniformly here: DuckDB's connection supports it (confirmed live) same as any
        # other DBAPI connection sql_resource_key might hand back -- one call shape for both backends,
        # rather than branching on which backend is configured.
        cursor = conn.cursor()
        cursor.execute(sql, params) if params else cursor.execute(sql)
        columns = [d[0] for d in (cursor.description or [])]
        rows = [list(r) for r in cursor.fetchmany(max_rows + 1)]
        truncated = len(rows) > max_rows
        rows = rows[:max_rows]
        try:
            conn.close()
        except Exception:  # noqa: BLE001 -- best-effort close, never fails the call over it
            pass
        return columns, rows, truncated


def _ensure_duckdb_seeded(path: str, seed_on_missing: Optional[Dict[str, List[Dict[str, Any]]]]) -> None:
    """If `path` doesn't exist and `seed_on_missing` is configured, build it with these literal
    {table_name: [row dicts]} -- a minimal, dependency-free fallback so a run pod that never ran a
    real seed/build asset first (e.g. SeedDataAssetComponent) still has SOMETHING to query, instead
    of crashing at startup. On Dagster+ Hybrid in particular, a fresh pod's local disk has no state
    until something writes it -- this makes the tool server self-sufficient rather than depending
    on run ordering against a separate asset. Mirrors (does NOT import -- see this repo's
    self-contained-component convention) SeedDataAssetComponent's own duckdb-write idiom:
    conn.register() a pandas DataFrame, CREATE OR REPLACE TABLE ... AS SELECT * FROM it.

    Deliberately literal-rows only (no generator rules, no Faker) -- this is a crash-prevention
    fallback, not a replacement for SeedDataAssetComponent's own richer deterministic generation;
    use that component as a real upstream asset when you want generated (not hand-listed) seed
    data. Never rebuilds an EXISTING file, even if seed_on_missing is still configured -- only
    fires when the destination is genuinely absent, so leaving this set doesn't risk clobbering
    real data on a later restart. Not safe against two pods racing to build the same shared path
    concurrently (no locking) -- fine for independent per-pod local disk, not for a shared mount."""
    if os.path.exists(path) or not seed_on_missing:
        return
    import duckdb
    import pandas as pd

    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = duckdb.connect(path)
    try:
        for table_name, rows in seed_on_missing.items():
            df = pd.DataFrame(rows)
            conn.register("_context_sql_seed_df", df)
            try:
                conn.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM _context_sql_seed_df")
            finally:
                conn.unregister("_context_sql_seed_df")
    finally:
        conn.close()


def _redact_rows(columns: List[str], rows: List[List[Any]], masked_columns: set) -> List[List[Any]]:
    if not masked_columns:
        return rows
    masked_idx = {i for i, c in enumerate(columns) if c.lower() in masked_columns}
    if not masked_idx:
        return rows
    return [[("***" if i in masked_idx else v) for i, v in enumerate(row)] for row in rows]
# END warehouse execution


ALL_TOOLS = ("context_status", "list_metrics", "list_tables", "describe_table", "run_metric", "run_query")


class ContextSqlTools:
    """Governed, read-only SQL access to a warehouse, gated by a context repo of table/metric YAML
    definitions. `call(tool, args)` is the one safe entry point (allow-list, audit, size cap, error
    shaping); the `t_*` methods are the raw implementations."""

    def __init__(
        self, *,
        context_repo: Optional[str] = None, context_ref: str = "main", context_path: str = "context",
        context_github_token: Optional[str] = None, context_local_dir: Optional[str] = None,
        context_ttl_seconds: float = 15.0,
        tables: Optional[List[Dict[str, Any]]] = None, metrics: Optional[List[Dict[str, Any]]] = None,
        warehouse_max_rows: int = 200,
        duckdb_path: Optional[str] = None, sql_resource_getter: Optional[Callable[[], Any]] = None,
        warehouse_cfg: Optional[dict] = None, sql_dialect: Optional[str] = None,
        allow: Optional[List[str]] = None, max_result_chars: int = 20000,
        audit: Optional[Callable[[str], None]] = None,
        caller: Optional[str] = None,
    ):
        import logging
        # Who is asking, for required_filter's {caller}. Set by the server (CONTEXT_SQL_TOOL_SERVER_CALLER, fixed when
        # the MCP server is spawned) or by app code (call(..., caller=...)); no tool takes it as an argument.
        self.caller = caller
        self._call_caller: Optional[str] = None
        self.context_repo = context_repo
        self.context_ref = context_ref
        self.context_path = context_path.strip("/")
        self.context_github_token = context_github_token
        self.context_local_dir = context_local_dir
        self.inline_tables = list(tables or [])
        self.inline_metrics = list(metrics or [])
        self.context_ttl_seconds = max(0.0, float(context_ttl_seconds))
        self.warehouse_max_rows = max(1, int(warehouse_max_rows))
        self.duckdb_path = duckdb_path
        self.sql_resource_getter = sql_resource_getter
        self.warehouse_cfg = warehouse_cfg
        self.sql_dialect = sql_dialect or _WAREHOUSE_SQLGLOT_DIALECT.get((warehouse_cfg or {}).get("warehouse"), "duckdb")

        if allow is None:
            allow = list(ALL_TOOLS)
        unknown = sorted(set(allow) - set(ALL_TOOLS))
        if unknown:
            raise ValueError(f"unknown tool(s) in allow: {unknown}; valid: {list(ALL_TOOLS)}")
        self.allow = frozenset(allow)
        self.max_result_chars = max(2000, int(max_result_chars))
        self._audit = audit or (lambda line: logging.getLogger("context_sql_tool_server.audit").info(line))

        self._tables: Dict[str, Dict[str, Any]] = {}
        self._metrics: Dict[str, Dict[str, Any]] = {}
        self._problems: List[Dict[str, Any]] = []
        self._commit: Optional[str] = None
        self._loaded = False
        self._last_check = 0.0

    def tool_names(self) -> List[str]:
        return [t for t in ALL_TOOLS if t in self.allow]

    def call(self, tool: str, args: Optional[Dict[str, Any]] = None, *, run_id: Optional[str] = None,
             caller: Optional[str] = None) -> Dict[str, Any]:
        """caller (app code only; overrides the configured caller for this call) -- see required_filter's {caller}."""
        self._call_caller = caller
        try:
            return self._call(tool, args)
        finally:
            self._call_caller = None

    def _call(self, tool: str, args: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        import json
        args = dict(args or {})
        try:
            self._audit(f"context_sql_tool_server call tool={tool} args={json.dumps(args, default=str)[:300]}")
        except Exception:  # an audit sink must never break a call
            pass
        if tool not in ALL_TOOLS:
            return {"error": f"unknown tool {tool!r}; available: {self.tool_names()}"}
        if tool not in self.allow:
            return {"error": f"tool {tool!r} is not enabled (allowed: {self.tool_names()})"}
        try:
            result = getattr(self, f"t_{tool}")(**args)
        except ContextSqlToolError as e:
            result = {"error": str(e)}
        except TypeError as e:
            return {"error": f"bad arguments for {tool}: {e}"}
        except Exception as e:  # noqa: BLE001 -- surface as data, the agent loop must not crash
            return {"error": f"{tool} failed: {type(e).__name__}: {str(e).splitlines()[0][:300] if str(e) else ''}"}
        return self._fit(result)

    def _fit(self, result):
        import json
        cap = self.max_result_chars
        text = json.dumps(result, default=str)
        if len(text) <= cap:
            return result
        return {"truncated": True, "preview": text[: max(0, cap - 40)]}

    # -- context-repo refresh -------------------------------------------------------------------------------
    def _ensure_fresh(self, force: bool = False) -> None:
        now = time.time()
        if not force and self._loaded and (now - self._last_check) < self.context_ttl_seconds:
            return
        if self.inline_tables or self.inline_metrics:
            if not self._loaded:
                self._load_inline()
            self._commit = "inline"
            self._last_check = now
            self._loaded = True
            return
        if self.context_local_dir:
            self._load_local()
            self._commit = "local"
            self._last_check = now
            self._loaded = True
            return
        if not self.context_repo:
            raise ContextSqlToolError("no context source configured (set tables, context_repo or context_local_dir).")
        sha = _ctx_branch_head_sha(self.context_repo, self.context_ref, token=self.context_github_token)
        self._last_check = now
        if force or sha != self._commit or not self._loaded:
            self._load_github(sha)
            self._commit = sha
        self._loaded = True

    def _load_github(self, sha: str) -> None:
        tables: Dict[str, Dict[str, Any]] = {}
        metrics: Dict[str, Dict[str, Any]] = {}
        problems: List[Dict[str, Any]] = []
        prefix = f"{self.context_path}/" if self.context_path else ""
        entries = _ctx_fetch_tree(self.context_repo, sha, token=self.context_github_token)
        for entry in entries:
            path = entry.get("path", "")
            if entry.get("type") != "blob" or not path.startswith(prefix) or not path.endswith((".yaml", ".yml")):
                continue
            rel = path[len(prefix):] if prefix else path
            try:
                text = _ctx_fetch_file(self.context_repo, path, sha, token=self.context_github_token)
            except ContextSqlToolError as e:
                problems.append({"path": rel, "error": str(e)})
                continue
            _ctx_classify_doc(rel, text, tables, metrics, problems)
        self._tables, self._metrics, self._problems = tables, metrics, problems

    def _load_inline(self) -> None:
        """The definitions in the step's own settings, held to the same rules as the files."""
        import json
        tables: Dict[str, Dict[str, Any]] = {}
        metrics: Dict[str, Dict[str, Any]] = {}
        problems: List[Dict[str, Any]] = []
        for kind, name, docs in (("tables", "table", self.inline_tables), ("metrics", "name", self.inline_metrics)):
            for n, doc in enumerate(docs, start=1):
                called = str((doc.get(name) if isinstance(doc, dict) else None) or n).replace("/", "_")
                _ctx_classify_doc(f"{kind}/{called}", json.dumps(doc, default=str), tables, metrics, problems)
        self._tables, self._metrics, self._problems = tables, metrics, problems

    def _load_local(self) -> None:
        tables: Dict[str, Dict[str, Any]] = {}
        metrics: Dict[str, Dict[str, Any]] = {}
        problems: List[Dict[str, Any]] = []
        root = self.context_local_dir
        for dirpath, _dirnames, filenames in os.walk(root):
            for fn in filenames:
                if not fn.endswith((".yaml", ".yml")):
                    continue
                full = os.path.join(dirpath, fn)
                rel = os.path.relpath(full, root).replace(os.sep, "/")
                try:
                    with open(full, "r", encoding="utf-8") as f:
                        text = f.read()
                except OSError as e:
                    problems.append({"path": rel, "error": str(e)})
                    continue
                _ctx_classify_doc(rel, text, tables, metrics, problems)
        self._tables, self._metrics, self._problems = tables, metrics, problems

    def _short_sha(self) -> Optional[str]:
        # 7-char short SHA (matches the hand-rolled reference) -- short enough to show in a tool result or a
        # log line without it dominating, and git's own `--short` default is also 7 chars for a repo this size.
        return (self._commit or None) if self._commit in ("local", "inline") else ((self._commit or "")[:7] or None)

    # -- query execution -------------------------------------------------------------------------------------
    def _execute_guarded(self, sql: str, params: Optional[List[Any]] = None) -> Dict[str, Any]:
        guard = _sql_validate_and_rewrite(sql, self._tables, dialect=self.sql_dialect,
                                          caller=self._call_caller if self._call_caller is not None else self.caller)
        if guard["error"]:
            raise ContextSqlToolError(guard["error"])
        columns, rows, truncated = _run_sql(
            guard["sql"], params, duckdb_path=self.duckdb_path, sql_resource_getter=self.sql_resource_getter,
            warehouse_cfg=self.warehouse_cfg, max_rows=self.warehouse_max_rows,
        )
        rows = _redact_rows(columns, rows, guard["masked_columns"])
        return {
            "columns": columns, "rows": rows, "truncated": truncated, "sql": guard["sql"],
            "context_applied": guard["applied"], "context_sha": self._short_sha(),
        }

    def _name(self, name: str) -> str:
        """A column or table as this database has to be asked for it: quoted when it has a space, or capitals that
        Postgres would otherwise lowercase."""
        parts = str(name).split(".")
        folds = self.sql_dialect in ("postgres", "redshift")
        if all(_SQL_IDENT_RE.match(p) and not (folds and p != p.lower()) for p in parts):
            return str(name)
        from sqlglot import exp
        return ".".join(exp.to_identifier(p, quoted=True).sql(dialect=self.sql_dialect) for p in parts)

    def _column(self, name: str) -> str:
        """A column's name can have a dot in it, which is no schema."""
        from sqlglot import exp
        return self._name(name) if "." not in str(name) else exp.to_identifier(str(name), quoted=True).sql(dialect=self.sql_dialect)

    def _agreed(self, most: int) -> str:
        defined = "".join(f"\n- {m['name']}: {str(m['description'] or '').strip()}".rstrip(": ") for m in self._metrics.values())
        return f" These numbers have one agreed definition. For any of them, call run_metric and not run_query, also when it is split up or for some rows only:{defined[:most]}" if defined else ""

    def instructions(self) -> str:
        """What the server itself says. Claude Code shows this from the start, and a tool's own description only once it is looked for."""
        try:
            self._ensure_fresh()
        except Exception:  # noqa: BLE001 -- GitHub out of reach: the tools say so when they are called
            return _calendar().strip()
        return (_calendar() + self._agreed(1500)).strip()

    def told_up_front(self, most: int = 6000) -> str:
        """The tables that are defined, with their columns, for run_query's own description: an agent that
        knows them doesn't have to guess names or ask first. Hidden columns aren't in it. The numbers with a definition come
        first: with only the tables in view, a model wrote its own sum for "revenue"."""
        try:
            self._ensure_fresh()
        except Exception:  # noqa: BLE001 -- GitHub out of reach: the tools say so when they are called
            return ""
        if not self._tables:
            return ""
        kinds = {"postgres": "PostgreSQL", "duckdb": "DuckDB", "redshift": "Redshift", "snowflake": "Snowflake", "databricks": "Databricks", "bigquery": "BigQuery"}
        agreed = self._agreed(most // 2)
        agreed = f"{agreed}\nFor anything else:" if agreed else ""
        out = f"{_calendar()}{agreed} Write {kinds.get(self.sql_dialect, self.sql_dialect)} SQL. Use the names exactly as written here, quotes included. Tables:"
        for d in self._tables.values():
            hidden = {str(c).lower() for c in d["hidden_columns"]}
            columns = [self._column(c) + (f" {m['type']}" if isinstance(m, dict) and m.get("type") else "") for c, m in d["columns"].items() if str(c).lower() not in hidden]
            line = f"\n- {self._name(d['table'])}: {str(d['description'] or '').strip().rstrip('.')}".rstrip(": ") + (f". Columns: {', '.join(columns)}" if columns else "")
            if len(out) + len(line) > most:
                return out + "\n- and more: list_tables has them all."
            out += line
        return out

    # -- tools -------------------------------------------------------------------------------------------------
    def t_context_status(self) -> Dict[str, Any]:
        self._ensure_fresh()
        return {
            "repo": self.context_repo, "ref": self.context_ref, "commit": self._short_sha(),
            "tables": sorted(d["table"] for d in self._tables.values()),
            "metrics": sorted(self._metrics.keys()),
            "problems": list(self._problems),
        }

    def t_list_metrics(self) -> List[Dict[str, Any]]:
        self._ensure_fresh()
        return [
            {"name": m["name"], "description": m["description"], "kind": m["kind"], "dimensions": m["dimensions"], "owner": m["owner"]}
            for m in sorted(self._metrics.values(), key=lambda x: x["name"])
        ]

    def t_list_tables(self) -> List[Dict[str, Any]]:
        self._ensure_fresh()
        return [
            {"table": d["table"], "description": d["description"], "grain": d["grain"]}
            for d in sorted(self._tables.values(), key=lambda x: x["table"])
        ]

    def t_describe_table(self, table: str) -> Dict[str, Any]:
        self._ensure_fresh()
        key = _ctx_table_key(table)
        d = self._tables.get(key)
        if not d:
            raise ContextSqlToolError(f"table {table!r} is not defined in context")
        hidden = {c.lower() for c in d["hidden_columns"]}
        masked = {c.lower() for c in d["masked_columns"]}
        columns: List[Dict[str, Any]] = []
        for col_name, col_meta in (d["columns"] or {}).items():
            if col_name.lower() in hidden:
                continue  # hidden columns never appear, even here
            col_type, col_desc = None, None
            if isinstance(col_meta, dict):
                col_type, col_desc = col_meta.get("type"), col_meta.get("description")
            elif isinstance(col_meta, str):
                col_desc = col_meta
            columns.append({"column": col_name, "type": col_type, "description": col_desc, "masked": col_name.lower() in masked})

        visible_cols = [c for c in (d["columns"] or {}) if c.lower() not in hidden]
        sample: Any
        try:
            select_list = ", ".join(self._column(c) for c in visible_cols) if visible_cols else "*"
            sample_sql = f"SELECT {select_list} FROM {self._name(d['table'])} LIMIT 5"
            sample_result = self._execute_guarded(sample_sql)
            sample = {"columns": sample_result["columns"], "rows": sample_result["rows"]}
        except Exception as e:  # noqa: BLE001 -- what the table holds is still worth telling when it can't be read
            sample = {"error": (str(e).splitlines() or [type(e).__name__])[0][:300]}

        return {
            "table": d["table"], "description": d["description"], "grain": d["grain"],
            "columns": columns, "known_issues": d["known_issues"],
            "sample": sample, "defined_in": d["_source"], "context_commit": self._short_sha(),
        }

    def t_run_metric(self, metric: str, group_by: Optional[List[str]] = None, filters: Optional[List[Dict[str, Any]]] = None, limit: int = 50) -> Dict[str, Any]:
        self._ensure_fresh()
        m = self._metrics.get(metric)
        if not m:
            raise ContextSqlToolError(f"metric {metric!r} is not defined in context")
        group_by = list(group_by or [])
        for g in group_by:
            if not _SQL_IDENT_RE.match(str(g)):
                raise ContextSqlToolError(f"invalid group_by column name: {g!r}")
        where_sql, params = _sql_build_filter_where(filters)
        if params and self.sql_dialect != "duckdb":  # only DuckDB's driver takes "?": elsewhere a value goes in as an escaped literal
            from sqlglot import exp
            parts = where_sql.split("?")
            where_sql, params = "".join(p + v for p, v in zip(parts, [*(exp.convert(v).sql(dialect=self.sql_dialect) for v in params), ""])), []

        if m["kind"] == "query":
            base = m["sql"].rstrip().rstrip(";")
            sql = f"WITH _metric AS ({base}) SELECT * FROM _metric"
            if where_sql:
                sql += f" WHERE {where_sql}"
            if group_by:
                sql += " GROUP BY " + ", ".join(group_by)
            sql += f" LIMIT {int(limit)}"
        else:
            select_list = [*group_by, f"{m['expression']} AS value"]
            sql = f"SELECT {', '.join(select_list)} FROM {m['table']}"
            wheres = []
            if m.get("filter"):
                wheres.append(f"({m['filter']})")
            if where_sql:
                wheres.append(where_sql)
            if wheres:
                sql += " WHERE " + " AND ".join(wheres)
            if group_by:
                sql += " GROUP BY " + ", ".join(group_by)
            sql += f" LIMIT {int(limit)}"

        result = self._execute_guarded(sql, params or None)
        result["definition_from"] = m["_source"]
        return result

    def t_run_query(self, sql: str) -> Dict[str, Any]:
        self._ensure_fresh()
        return self._execute_guarded(sql)


def _calendar(today: Optional[_dt.date] = None) -> str:
    """Today, and when this and last week and month were: a model left to work these out picks the wrong days."""
    day = today or _dt.date.today()
    week, month = day - _dt.timedelta(days=day.weekday()), day.replace(day=1)
    before = month - _dt.timedelta(days=1)
    return (f" Today is {day:%A} {day}. This week began on Monday {week}; last week was {week - _dt.timedelta(days=7)} to {week - _dt.timedelta(days=1)}. "
            f"This month began on {month}; last month was {before.replace(day=1)} to {before}.")


def _this_module_name() -> str:
    """The real importable dotted path for `python -m <this>` -- `__name__` alone is `"__main__"` both for
    `python component.py` and for `python -m dotted.path`; `__spec__.name` is the real dotted path only the
    `-m` form sets. Same mechanism as every other dual-mode tool component's own copy."""
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError(
        "context_sql_tool_server's mcp_server_resource_key path must be run as `python -m <dotted.path.to.this.module>`, "
        "not `python component.py` directly. See README.md."
    )


class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource (name/type/command/url/env/headers/headers_env) -- inlined
    here rather than imported (confirmed not importable across components). Same copy every other dual-mode
    tool component in this repo carries."""

    name: str
    type: Literal["http", "sse", "stdio"] = "stdio"
    command: Optional[List[str]] = None
    url: Optional[str] = None
    env: Optional[Dict[str, str]] = None
    headers: Optional[Dict[str, str]] = None
    headers_env: Optional[Dict[str, str]] = None
    live_env_passthrough: Optional[List[str]] = None

    def model_dump(self, *args, **kwargs):
        dumped = super().model_dump(*args, **kwargs)
        passthrough = dumped.pop("live_env_passthrough", None)
        if dumped.get("type") == "stdio" and passthrough:
            env = dict(dumped.get("env") or {})
            for var_name in passthrough:
                value = os.environ.get(var_name)
                if value:
                    env[var_name] = value
            dumped["env"] = env
        return dumped


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class _ConnectionSettings(dg.Model):
    """What a database connection says, under this server's names for it."""

    chosen: Optional[str] = None
    host: Optional[str] = None
    port: Optional[int] = None
    database: Optional[str] = None
    user: Optional[str] = None
    user_env_var: Optional[str] = None
    password_env_var: Optional[str] = None
    sslmode: Optional[str] = None
    account: Optional[str] = None
    account_env_var: Optional[str] = None
    pat_env_var: Optional[str] = None
    private_key_path_env_var: Optional[str] = None
    private_key_passphrase_env_var: Optional[str] = None
    warehouse: Optional[str] = None
    role: Optional[str] = None
    catalog: Optional[str] = None
    schema_name: Optional[str] = None
    http_path: Optional[str] = None
    token_env_var: Optional[str] = None


def _connection_type(context, chosen: str) -> Optional[str]:
    """Which component the connection named `chosen` is, e.g. PostgresResourceComponent. None when this project's defs have none by that name."""
    import importlib
    from pathlib import Path

    import yaml

    here = Path(context.path)
    root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
    for path in sorted(root.rglob("*.yaml")):
        if path.name not in ("defs.yaml", "component.yaml"):
            continue
        text = path.read_text(encoding="utf-8")
        if "ResourceComponent" not in text:
            continue
        for doc in yaml.safe_load_all(text):
            if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                continue
            module, _, cls = doc["type"].rpartition(".")
            name = (doc.get("attributes") or {}).get("resource_key")
            if not name:  # left out: it goes by its component's default name
                try:
                    name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                except (ImportError, AttributeError, KeyError, ValueError):
                    continue
            if name == chosen:
                return cls
    return None


def _pack(value: Dict[str, Any]) -> str:
    """Definitions as one environment variable. Squeezed: Windows holds 32,767 characters in one, and many tables are more."""
    import base64
    import json
    import zlib
    return base64.b64encode(zlib.compress(json.dumps(value, default=str).encode("utf-8"), 9)).decode("ascii")


def _unpack(text: str) -> Dict[str, Any]:
    import base64
    import json
    import zlib
    return json.loads(zlib.decompress(base64.b64decode(text)).decode("utf-8"))


class ContextSqlToolServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Governed, read-only SQL access to a warehouse for an AI agent, gated by a context repo of table/metric
    YAML definitions. Registers a resource (default key `context_sql_tool_server`); set
    `mcp_server_resource_key` to also register a stdio MCP-server resource (duckdb_path or warehouse
    backend, or a sql_resource_key naming one of this project's own connections)."""

    resource_key: str = Field(default="context_sql_tool_server", description="Resource key the toolset is registered under.")

    # -- context source ------------------------------------------------------------------------------------
    context_repo: Optional[str] = Field(default=None, description="GitHub repository the context definitions live in, 'owner/repo'. Set exactly one of tables / context_repo / context_local_dir.")
    context_ref: str = Field(default="main", description="Branch (or tag/SHA) context_repo's definitions are read from.")
    context_path: str = Field(default="context", description="Path, within context_repo, to the directory containing tables/*.yaml and metrics/*.yaml.")
    context_github_token_env_var: Optional[str] = Field(default=None, description="Env var holding a GitHub token for reading context_repo. Unset: unauthenticated (fine for a public repo, rate-limited).", json_schema_extra={"ui:widget": "env_var"})
    context_local_dir: Optional[str] = Field(
        default=None,
        description=(
            "Dev-mode escape hatch: a local directory (already at the context root -- containing tables/ and "
            "metrics/ subdirectories directly, not context_repo's own context_path prefix) read instead of "
            "GitHub, bypassing it entirely. Set exactly one of tables / context_repo / context_local_dir."
        ),
    )
    tables: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "The tables an agent may read, written here instead of in files: each is what a tables/*.yaml file holds "
            "(table, description, grain, columns, hidden_columns, masked_columns, required_filter). Needs no GitHub "
            "repository or folder. Set this, context_repo or context_local_dir."
        ),
    )
    metrics: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Goes with `tables`: numbers with a fixed definition, each what a metrics/*.yaml file holds (name, sql, or table and expression).",
    )
    context_ttl_seconds: float = Field(default=15.0, description="Seconds between re-checking the context repo's branch head SHA. The full tree + file contents are only re-fetched if that SHA actually changed since the last check.")

    # -- warehouse backend -----------------------------------------------------------------------------------
    warehouse_max_rows: int = Field(default=200, description="Row cap per query. Detected via fetchmany(max_rows + 1); the result's `truncated` flag is set when more rows existed.")
    duckdb_path: Optional[str] = Field(
        default=None,
        description=(
            "Path to a DuckDB database file, opened read-only (duckdb.connect(path, read_only=True, "
            "config={'enable_external_access': False})) -- no writes, no external file/HTTP access from SQL "
            "even if a query could otherwise reach it. Set exactly one of duckdb_path / sql_resource_key / warehouse."
        ),
    )
    seed_on_missing: Optional[Dict[str, List[Dict[str, Any]]]] = Field(
        default=None,
        description=(
            "duckdb_path only. {table_name: [row dicts]} to build the file with if it doesn't exist yet when "
            "this starts, instead of failing -- e.g. on Dagster+ Hybrid, a run pod that hasn't run a real "
            "seed/build asset first (such as SeedDataAssetComponent) would otherwise just crash with no data. "
            "Literal rows only (no generator rules) -- this is a crash-prevention fallback, not a replacement "
            "for a real upstream seed asset. Never rebuilds a file that already exists, even if this stays "
            "configured. No cross-pod locking -- fine for independent per-pod local disk, not a shared mount."
        ),
    )
    sql_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Key of an existing registered resource exposing .get_connection() (a DBAPI connection, directly "
            "or via its own @contextmanager -- same contract as sql_asset's resource_key) or .get_engine() (a "
            "SQLAlchemy engine, e.g. sql_url_resource). Set exactly one of duckdb_path / sql_resource_key / "
            "warehouse. NOTE: this asset's required_resource_keys names it, Dagster's own hard requirement "
            "for reading a resource dynamically by name -- a project that hasn't registered this resource yet "
            "can't load (dg check defs / dg dev fail) until it is. With mcp_server_resource_key, a standalone process "
            "that has no Dagster resources, the connection's settings are read from this project instead: that works for "
            "DuckDB, Postgres, Redshift, Snowflake and Databricks SQL connections."
        ),
    )
    warehouse: Optional[Literal["snowflake", "bigquery", "athena", "redshift", "databricks", "postgresql", "trino", "motherduck"]] = Field(
        default=None,
        description=(
            "Connect directly to a warehouse, needing no Dagster resource system -- unlike sql_resource_key, "
            "this works from the standalone MCP server subprocess with nothing else set up. Set exactly one of duckdb_path / "
            "sql_resource_key / warehouse, plus that warehouse's own fields below. The guardrail parses SQL "
            "with the matching real sqlglot dialect for this warehouse."
        ),
    )
    snowflake_account_env_var: Optional[str] = Field(default="SNOWFLAKE_ACCOUNT", description="warehouse='snowflake': env var holding the account identifier.", json_schema_extra={"ui:widget": "env_var"})
    snowflake_user_env_var: Optional[str] = Field(default="SNOWFLAKE_USER", description="warehouse='snowflake': env var holding the username.", json_schema_extra={"ui:widget": "env_var"})
    snowflake_password_env_var: Optional[str] = Field(default="SNOWFLAKE_PASSWORD", description="warehouse='snowflake': env var holding the password.", json_schema_extra={"ui:widget": "env_var"})
    snowflake_database: Optional[str] = Field(default=None, description="warehouse='snowflake': database name.")
    snowflake_schema: Optional[str] = Field(default=None, description="warehouse='snowflake': schema name.")
    snowflake_warehouse: Optional[str] = Field(default=None, description="warehouse='snowflake': virtual warehouse. Uses the user default if unset.")
    bigquery_project_id: Optional[str] = Field(default=None, description="warehouse='bigquery': GCP project for the job. Defaults to the ambient credentials' project.")
    databricks_host_env_var: Optional[str] = Field(default="DATABRICKS_HOST", description="warehouse='databricks': env var holding the workspace URL.", json_schema_extra={"ui:widget": "env_var"})
    databricks_token_env_var: Optional[str] = Field(default="DATABRICKS_TOKEN", description="warehouse='databricks': env var holding a personal access token.", json_schema_extra={"ui:widget": "env_var"})
    databricks_http_path: Optional[str] = Field(default=None, description="warehouse='databricks': SQL warehouse HTTP path, e.g. /sql/1.0/warehouses/<id>.")
    postgresql_host_env_var: Optional[str] = Field(default="POSTGRESQL_HOST", description="warehouse='postgresql': env var holding the host.", json_schema_extra={"ui:widget": "env_var"})
    postgresql_port: Optional[int] = Field(default=None, description="warehouse='postgresql': port. Default 5432.")
    postgresql_database: Optional[str] = Field(default=None, description="warehouse='postgresql': database name.")
    postgresql_user_env_var: Optional[str] = Field(default="POSTGRESQL_USER", description="warehouse='postgresql': env var holding the username.", json_schema_extra={"ui:widget": "env_var"})
    postgresql_password_env_var: Optional[str] = Field(default="POSTGRESQL_PASSWORD", description="warehouse='postgresql': env var holding the password.", json_schema_extra={"ui:widget": "env_var"})
    redshift_host_env_var: Optional[str] = Field(default="REDSHIFT_HOST", description="warehouse='redshift': env var holding the cluster endpoint. Redshift is Postgres-wire-compatible -- connects via the same psycopg2 driver this repo's dataframe_to_redshift already uses.", json_schema_extra={"ui:widget": "env_var"})
    redshift_port: Optional[int] = Field(default=None, description="warehouse='redshift': port. Default 5439.")
    redshift_database: Optional[str] = Field(default=None, description="warehouse='redshift': database name.")
    redshift_user_env_var: Optional[str] = Field(default="REDSHIFT_USER", description="warehouse='redshift': env var holding the username.", json_schema_extra={"ui:widget": "env_var"})
    redshift_password_env_var: Optional[str] = Field(default="REDSHIFT_PASSWORD", description="warehouse='redshift': env var holding the password.", json_schema_extra={"ui:widget": "env_var"})
    trino_host_env_var: Optional[str] = Field(default="TRINO_HOST", description="warehouse='trino': env var holding the coordinator host.", json_schema_extra={"ui:widget": "env_var"})
    trino_port: Optional[int] = Field(default=None, description="warehouse='trino': port. Default 8080.")
    trino_user_env_var: Optional[str] = Field(default="TRINO_USER", description="warehouse='trino': env var holding the username.", json_schema_extra={"ui:widget": "env_var"})
    trino_catalog: Optional[str] = Field(default=None, description="warehouse='trino': catalog name.")
    trino_schema: Optional[str] = Field(default=None, description="warehouse='trino': schema name.")
    trino_http_scheme: Optional[str] = Field(default="https", description="warehouse='trino': 'http' or 'https'.")
    athena_s3_staging_dir: Optional[str] = Field(default=None, description="warehouse='athena': s3:// path Athena writes query results to.")
    athena_region_env_var: Optional[str] = Field(default="AWS_REGION", description="warehouse='athena': env var holding the AWS region.", json_schema_extra={"ui:widget": "env_var"})
    athena_work_group: Optional[str] = Field(default=None, description="warehouse='athena': Athena workgroup.")
    motherduck_database: Optional[str] = Field(default=None, description="warehouse='motherduck': database name within your MotherDuck account.")
    motherduck_token_env_var: Optional[str] = Field(default="MOTHERDUCK_TOKEN", description="warehouse='motherduck': env var holding the MotherDuck service token.", json_schema_extra={"ui:widget": "env_var"})

    # -- guardrails / dispatch ----------------------------------------------------------------------------------
    allow: Optional[List[str]] = Field(default=None, description=f"Hard allow-list of tools (default: all). Valid: {', '.join(ALL_TOOLS)}.")
    max_result_chars: int = Field(default=20000, description="Upper bound on the serialized size of any tool result.")
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "If set, ALSO registers a stdio MCP-server-shaped resource under this key (python -m this module). "
            "Works with duckdb_path, warehouse, or a sql_resource_key naming a DuckDB, Postgres, Redshift, Snowflake or "
            "Databricks SQL connection in this project. Any mcp_servers-aware component can then reference it via "
            "server_resource_key."
        ),
    )
    caller_template: Optional[str] = Field(
        default=None,
        description=(
            "Per-user rows on the stdio MCP server: template for CONTEXT_SQL_TOOL_SERVER_CALLER (who is asking), resolved "
            "by the calling agent's {tag.*} substitution when the server is spawned, e.g. '{tag.requester_email}'. A "
            "table's required_filter can then use {caller}, e.g. `owner_email = {caller} OR owner_email IS NULL`: it "
            "becomes the caller as a quoted literal, or NULL when there is no identity (or the run lacks the tag), so "
            "personal rows disappear and shared rows stay. Tables whose filter doesn't use {caller} are unaffected. "
            "No tool takes a caller argument, so the agent can't ask as someone else."
        ),
    )
    mcp_extra_env_vars: Optional[List[str]] = Field(default=None, description="mcp_server_resource_key only. Extra env var NAMES to copy into the spawned MCP server's env (context_github_token_env_var, if set, is always passed through).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("allow", "mcp_extra_env_vars"), csv=(), tags=())

    @model_validator(mode="after")
    def _validate_context_source(self):
        if sum(bool(x) for x in (self.tables or self.metrics, self.context_repo, self.context_local_dir)) != 1:
            raise ValueError("ContextSqlToolServerComponent: set exactly one of `tables` (with `metrics`), `context_repo` or `context_local_dir` -- not more than one, not none.")
        return self

    @model_validator(mode="after")
    def _validate_warehouse_backend(self):
        if sum(bool(x) for x in (self.duckdb_path, self.sql_resource_key, self.warehouse)) != 1:
            raise ValueError("ContextSqlToolServerComponent: set exactly one of `duckdb_path`, `sql_resource_key`, or `warehouse` -- not more than one, not none.")
        return self

    def _connected(self, context) -> Optional[dict]:
        """The connection `sql_resource_key` names, as this server's own settings. Only settings: a password stays in the
        environment variable the connection names."""
        kind, fields = next(((k, f) for t, (k, f) in _CONNECTION_KINDS.items() if t == _connection_type(context, self.sql_resource_key)), (None, {}))
        if kind is None:
            return None
        found = _use_connection(_ConnectionSettings(chosen=self.sql_resource_key), context, fields, key="chosen")
        said = {k: v for k, v in found.model_dump().items() if k != "chosen" and v not in (None, "")}
        return {"warehouse": kind, **{f"{kind}_{k.removesuffix('_name')}": v for k, v in said.items()}}

    def _warehouse_cfg(self) -> Optional[dict]:
        if not self.warehouse:
            return None
        cfg: Dict[str, Any] = {"warehouse": self.warehouse}
        for name in (
            "snowflake_account_env_var", "snowflake_user_env_var", "snowflake_password_env_var",
            "snowflake_database", "snowflake_schema", "snowflake_warehouse", "bigquery_project_id",
            "databricks_host_env_var", "databricks_token_env_var", "databricks_http_path",
            "postgresql_host_env_var", "postgresql_port", "postgresql_database", "postgresql_user_env_var", "postgresql_password_env_var",
            "redshift_host_env_var", "redshift_port", "redshift_database", "redshift_user_env_var", "redshift_password_env_var",
            "trino_host_env_var", "trino_port", "trino_user_env_var", "trino_catalog", "trino_schema", "trino_http_scheme",
            "athena_s3_staging_dir", "athena_region_env_var", "athena_work_group",
            "motherduck_database", "motherduck_token_env_var",
        ):
            cfg[name] = getattr(self, name)
        return cfg

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Context Sql Tool Server", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        context_repo = self.context_repo
        context_ref = self.context_ref
        context_path = self.context_path
        context_github_token_env_var = self.context_github_token_env_var
        context_local_dir = self.context_local_dir
        context_ttl_seconds = self.context_ttl_seconds
        warehouse_max_rows = self.warehouse_max_rows
        duckdb_path = self.duckdb_path
        seed_on_missing = self.seed_on_missing
        sql_resource_key = self.sql_resource_key
        warehouse_cfg = self._warehouse_cfg()
        tables, metrics = self.tables, self.metrics
        # An agent's server is a process of its own, without Dagster's resources: it is told the connection's settings.
        server_duckdb, server_cfg, dialect = duckdb_path, warehouse_cfg, None
        if sql_resource_key:
            connected = self._connected(context) if getattr(context, "path", None) else None
            if connected is None and self.mcp_server_resource_key:
                raise ValueError(
                    f"ContextSqlToolServerComponent: sql_resource_key={sql_resource_key!r} has to name a DuckDB, Postgres, Redshift, Snowflake or "
                    "Databricks SQL connection in this project for mcp_server_resource_key. Otherwise use duckdb_path or warehouse."
                )
            if connected:
                dialect = _WAREHOUSE_SQLGLOT_DIALECT.get(connected["warehouse"], "duckdb")
                if connected["warehouse"] == "duckdb":
                    server_duckdb = connected.get("duckdb_database")
                    if self.mcp_server_resource_key and (not server_duckdb or server_duckdb.startswith(("md:", ":memory:"))):
                        raise ValueError(f"ContextSqlToolServerComponent: the connection {sql_resource_key!r} isn't a DuckDB file, so another process can't open it.")
                else:
                    server_cfg = connected
        allow = list(self.allow) if self.allow else None
        if allow is not None:
            bad = sorted(set(allow) - set(ALL_TOOLS))
            if bad:
                raise ValueError(f"unknown tool(s) in allow: {bad}; valid: {list(ALL_TOOLS)}")
        max_chars = int(self.max_result_chars)

        def _init(init_context: dg.InitResourceContext) -> ContextSqlTools:
            if duckdb_path:
                _ensure_duckdb_seeded(duckdb_path, seed_on_missing)
            sql_resource_getter = (lambda: getattr(init_context.resources, sql_resource_key)) if sql_resource_key else None
            return ContextSqlTools(
                context_repo=context_repo, context_ref=context_ref, context_path=context_path,
                context_github_token=(os.environ.get(context_github_token_env_var) if context_github_token_env_var else None),
                context_local_dir=context_local_dir, context_ttl_seconds=context_ttl_seconds,
                tables=tables, metrics=metrics, sql_dialect=dialect,
                warehouse_max_rows=warehouse_max_rows, duckdb_path=duckdb_path, sql_resource_getter=sql_resource_getter,
                warehouse_cfg=warehouse_cfg, allow=allow, max_result_chars=max_chars,
            )

        res = dg.ResourceDefinition(
            resource_fn=_init,
            required_resource_keys={sql_resource_key} if sql_resource_key else None,
            description="Governed, read-only SQL access to a warehouse, gated by a context repo of table/metric definitions.",
        )
        resources: Dict[str, Any] = {self.resource_key: res}

        if self.mcp_server_resource_key:
            # In full: an agent such as Claude Code starts the server from a folder of its own, where data/shop.duckdb isn't.
            in_full = lambda path: os.path.abspath(os.path.expanduser(path)) if path else ""  # noqa: E731
            mcp_env: Dict[str, str] = {
                "CONTEXT_SQL_TOOL_SERVER_CONTEXT_REF": context_ref,
                "CONTEXT_SQL_TOOL_SERVER_CONTEXT_PATH": context_path,
                "CONTEXT_SQL_TOOL_SERVER_CONTEXT_TTL_SECONDS": str(context_ttl_seconds),
                "CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_MAX_ROWS": str(warehouse_max_rows),
                "CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH": in_full(server_duckdb),
                "CONTEXT_SQL_TOOL_SERVER_MAX_CHARS": str(max_chars),
            }
            if tables or metrics:
                mcp_env["CONTEXT_SQL_TOOL_SERVER_CONTEXT_INLINE"] = _pack({"tables": tables or [], "metrics": metrics or []})
            if context_repo:
                mcp_env["CONTEXT_SQL_TOOL_SERVER_CONTEXT_REPO"] = context_repo
            if context_local_dir:
                mcp_env["CONTEXT_SQL_TOOL_SERVER_CONTEXT_LOCAL_DIR"] = in_full(context_local_dir)
            if context_github_token_env_var:
                mcp_env["CONTEXT_SQL_TOOL_SERVER_CONTEXT_GITHUB_TOKEN_ENV_VAR"] = context_github_token_env_var
            if allow:
                mcp_env["CONTEXT_SQL_TOOL_SERVER_ALLOW"] = ",".join(allow)
            if self.caller_template:
                mcp_env["CONTEXT_SQL_TOOL_SERVER_CALLER"] = self.caller_template
            if seed_on_missing:
                import json as _json
                mcp_env["CONTEXT_SQL_TOOL_SERVER_SEED_ON_MISSING_JSON"] = _json.dumps(seed_on_missing)
            warehouse_env_vars: List[str] = []
            if server_cfg:
                import json as _json
                mcp_env["CONTEXT_SQL_TOOL_SERVER_WAREHOUSE"] = server_cfg["warehouse"]
                mcp_env["CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_CFG_JSON"] = _json.dumps(server_cfg)
                for k, v in server_cfg.items():
                    if k.endswith("_env_var") and v:
                        warehouse_env_vars.append(v)
            passthrough = ([context_github_token_env_var] if context_github_token_env_var else []) + warehouse_env_vars + list(self.mcp_extra_env_vars or [])
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key, type="stdio", command=[sys.executable, "-m", _this_module_name()],
                env=mcp_env, live_env_passthrough=passthrough,
            )

        return dg.Definitions(resources=resources)


# ── stdio MCP server entrypoint:  python -m <this module>  (or  python component.py) ────────────────────
def build_mcp_server(tools: ContextSqlTools):
    """MCP server (official `mcp` package) exposing exactly the allowed tools. Works on mcp 1.x and 2.x."""
    try:  # mcp 2.x renamed FastMCP -> MCPServer (mcp.server.fastmcp now raises ModuleNotFoundError)
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:  # mcp 1.x
        from mcp.server.fastmcp import FastMCP as _Server

    try:  # the SDK's own ToolError, not this module's ContextSqlToolError
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError  # mcp 2.x
    except ImportError:
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError  # mcp 1.x

    from mcp.types import ToolAnnotations
    only_reads = ToolAnnotations(readOnlyHint=True)  # none of them changes anything, whatever its name: agent_eval keeps such tools in a test

    mcp = _Server("context-sql-tool-server", instructions=tools.instructions() or None)
    allowed = set(tools.tool_names())

    def _tool(fn):
        if fn.__name__ in allowed:
            more = tools.told_up_front() if fn.__name__ == "run_query" else ""
            mcp.tool(description=(fn.__doc__ or "") + more, annotations=only_reads)(fn)
        return fn

    def _mcp_call(name: str, args: Dict[str, Any]) -> Dict[str, Any]:
        """tools.call() never raises -- a bad-arguments or failure comes back as a plain {"error": ...} dict,
        which the MCP transport would otherwise hand back as a NORMAL (isError=False) result. Re-raising the
        SDK's own ToolError makes the failure visible as a real isError=True CallToolResult -- same reasoning
        as github_pr_tools' own _mcp_call."""
        result = tools.call(name, args)
        if isinstance(result, dict) and "error" in result:
            raise _SdkToolError(result["error"])
        return result

    @_tool
    def context_status() -> dict:
        """The context repo's current commit, the tables/metrics it defines, and any files that failed to parse."""
        return _mcp_call("context_status", {})

    @_tool
    def list_metrics() -> list:
        """Every metric the context defines: name, description, kind, dimensions, owner."""
        return _mcp_call("list_metrics", {})

    @_tool
    def list_tables() -> list:
        """Every table the context defines: name, description, grain."""
        return _mcp_call("list_tables", {})

    @_tool
    def describe_table(table: str) -> dict:
        """A table's columns (hidden ones never appear; masked ones are flagged), known issues, and a 5-row sample."""
        return _mcp_call("describe_table", {"table": table})

    @_tool
    def run_metric(metric: str, group_by: list = None, filters: list = None, limit: int = 50) -> dict:
        """Run a defined metric. filters is a list of {"column","op" (= != < <= > >= in),"value"}."""
        return _mcp_call("run_metric", {"metric": metric, "group_by": group_by, "filters": filters, "limit": limit})

    @_tool
    def run_query(sql: str) -> dict:
        """Run one read-only SQL statement (SELECT/CTE/UNION only) against the context's own table allowlist."""
        return _mcp_call("run_query", {"sql": sql})

    return mcp


def main(argv: Optional[List[str]] = None) -> None:
    """Env (a sql_resource_key arrives here as one of these backends): CONTEXT_SQL_TOOL_SERVER_CONTEXT_REPO,
    _CONTEXT_LOCAL_DIR or _CONTEXT_INLINE (exactly one; the last is _pack()'s form of `tables` and `metrics`), _CONTEXT_REF (default main), _CONTEXT_PATH (default context),
    _CONTEXT_GITHUB_TOKEN_ENV_VAR, _CONTEXT_TTL_SECONDS (default 15), _WAREHOUSE_MAX_ROWS (default 200),
    _ALLOW (csv), _MAX_CHARS (default 20000), _CALLER (optional -- who is asking, for required_filter's {caller}), _SEED_ON_MISSING_JSON (optional, duckdb_path only, {table_name:
    [row dicts]} JSON -- see seed_on_missing's own field docstring). Warehouse backend: set exactly one of
    _DUCKDB_PATH, or _WAREHOUSE (one of snowflake/bigquery/athena/redshift/databricks/postgresql/trino/
    motherduck) + _WAREHOUSE_CFG_JSON (the component's own per-warehouse fields, as one JSON object --
    built_defs already assembles this for you; the credential fields inside it are env var NAMES, resolved
    from the environment at connect time, same as every other field in this file, never read as literal
    values from this JSON blob)."""
    import json
    import logging
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")  # stdout is the MCP channel
    duckdb_path = os.environ.get("CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH") or None
    warehouse_cfg_json = os.environ.get("CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_CFG_JSON")
    warehouse_cfg = json.loads(warehouse_cfg_json) if warehouse_cfg_json else None
    if bool(duckdb_path) == bool(warehouse_cfg):
        raise RuntimeError("Set exactly one of CONTEXT_SQL_TOOL_SERVER_DUCKDB_PATH or _WAREHOUSE_CFG_JSON (via _WAREHOUSE) for the standalone MCP server.")
    context_repo = os.environ.get("CONTEXT_SQL_TOOL_SERVER_CONTEXT_REPO") or None
    context_local_dir = os.environ.get("CONTEXT_SQL_TOOL_SERVER_CONTEXT_LOCAL_DIR") or None
    packed = os.environ.get("CONTEXT_SQL_TOOL_SERVER_CONTEXT_INLINE")
    inline = _unpack(packed) if packed else {}
    if sum(bool(x) for x in (context_repo, context_local_dir, inline)) != 1:
        raise RuntimeError("Set exactly one of CONTEXT_SQL_TOOL_SERVER_CONTEXT_REPO, _CONTEXT_LOCAL_DIR or _CONTEXT_INLINE.")
    token_env_var = os.environ.get("CONTEXT_SQL_TOOL_SERVER_CONTEXT_GITHUB_TOKEN_ENV_VAR")
    allow_env = os.environ.get("CONTEXT_SQL_TOOL_SERVER_ALLOW")
    allow = [t.strip() for t in allow_env.split(",") if t.strip()] if allow_env else None
    seed_on_missing_json = os.environ.get("CONTEXT_SQL_TOOL_SERVER_SEED_ON_MISSING_JSON")
    seed_on_missing = json.loads(seed_on_missing_json) if seed_on_missing_json else None
    if duckdb_path:
        _ensure_duckdb_seeded(duckdb_path, seed_on_missing)
    tools = ContextSqlTools(
        context_repo=context_repo, context_ref=os.environ.get("CONTEXT_SQL_TOOL_SERVER_CONTEXT_REF", "main"),
        context_path=os.environ.get("CONTEXT_SQL_TOOL_SERVER_CONTEXT_PATH", "context"),
        context_github_token=(os.environ.get(token_env_var) if token_env_var else None),
        context_local_dir=context_local_dir, tables=inline.get("tables"), metrics=inline.get("metrics"),
        context_ttl_seconds=float(os.environ.get("CONTEXT_SQL_TOOL_SERVER_CONTEXT_TTL_SECONDS", "15")),
        warehouse_max_rows=int(os.environ.get("CONTEXT_SQL_TOOL_SERVER_WAREHOUSE_MAX_ROWS", "200")),
        duckdb_path=duckdb_path, sql_resource_getter=None, warehouse_cfg=warehouse_cfg,
        allow=allow, max_result_chars=int(os.environ.get("CONTEXT_SQL_TOOL_SERVER_MAX_CHARS", "20000")),
        caller=os.environ.get("CONTEXT_SQL_TOOL_SERVER_CALLER"),
    )
    build_mcp_server(tools).run(transport="stdio")


if __name__ == "__main__":
    main()

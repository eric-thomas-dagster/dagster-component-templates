"""SchemaDriftNarratorComponent -- introspects two live database schemas (a "source" and a
"target" -- typically the same tables in two environments, e.g. staging vs. prod, or the same
connection at two points in time) and has an LLM narrate what changed in plain English.

Dagster equivalent of Astronomer's Airflow `@task.llm_schema_compare`. Deliberately NOT an asset
check (it has no pass/fail verdict) -- it's a summarization tool, the same way
`document_summarizer` summarizes a document rather than grading it.

Same dual-mode shape as `knowledge_search_server`/`context_sql_tool_server`:
  1. An importable resource (`SchemaDriftNarratorResource`, registered under `resource_key`) with
     a `compare_schemas()` method, plus an asset that calls it on every materialization (useful on
     a schedule/sensor -- "tell me what changed in prod's schema since last week").
  2. A self-contained stdio MCP server (`python -m <dotted.path.to.this.module>`) exposing
     `compare_schemas(source_schema=None, target_schema=None)` as a tool, so any agent component
     can call it on demand ("did anything change between these two schemas?").
`mcp_server_resource_key`, if set, ALSO registers a stdio MCP-server-shaped resource so any
mcp_servers-aware component can reference this server via `server_resource_key`.

Introspection (columns + primary key, via `information_schema`/dialect-native catalog views) is an
inlined, trimmed copy of `database_tables_migration`'s own `fetch_columns`/`fetch_primary_key`/
`list_tables` -- same dialect coverage, same query shapes -- per this repo's self-contained-
component convention (no cross-component imports). Foreign keys are intentionally left out of the
diff for this first version to keep the comparison focused on what's most likely to matter for a
quick drift narration (column/type/nullability/primary-key changes); a follow-up could add them.
"""
import fnmatch
import json
import logging
import os
import sys
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from dagster import AssetExecutionContext, Definitions, MetadataValue, asset
from pydantic import ConfigDict, Field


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


VALID_DIALECTS = {"postgres", "mysql", "mssql", "oracle", "db2", "snowflake", "redshift", "duckdb"}

_SCHEME_ALIASES = {
    "postgres://": "postgresql+psycopg2://",
    "postgresql://": "postgresql+psycopg2://",
    "mysql://": "mysql+pymysql://",
    "mssql://": "mssql+pyodbc://",
    "sqlserver://": "mssql+pyodbc://",
    "oracle://": "oracle+oracledb://",
    "db2://": "ibm_db_sa://",
    "redshift://": "redshift+redshift_connector://",
    "duckdb://": "duckdb:///",
}


def _validate_dialect(dialect: str, role: str = "source") -> None:
    if dialect not in VALID_DIALECTS:
        raise ValueError(f"{role}_dialect={dialect!r} not supported. Use one of {sorted(VALID_DIALECTS)}.")


def _require_env(env_var: str, what: str) -> str:
    value = os.environ.get(env_var)
    if not value:
        raise ValueError(f"env var {env_var!r} ({what}) is not set")
    return value


def _engine_for_url(url: str):
    from sqlalchemy import create_engine

    for prefix, sa_prefix in _SCHEME_ALIASES.items():
        if url.startswith(prefix) and not url.startswith(sa_prefix):
            url = sa_prefix + url[len(prefix):]
            break
    return create_engine(url)


def _list_tables(conn, dialect: str, schema: Optional[str]) -> List[Tuple[str, str]]:
    """Returns [(schema, table_name), ...], scoped to `schema` when given."""
    from sqlalchemy import text

    if dialect in ("postgres", "mysql", "snowflake", "redshift", "duckdb", "mssql"):
        sql = "SELECT table_schema, table_name FROM information_schema.tables WHERE table_type = 'BASE TABLE'"
        if dialect in ("postgres", "redshift"):
            sql += " AND table_schema NOT IN ('pg_catalog','information_schema')"
        elif dialect == "snowflake":
            sql += " AND table_schema <> 'INFORMATION_SCHEMA'"
        elif dialect == "mysql":
            sql += " AND table_schema NOT IN ('mysql','sys','information_schema','performance_schema')"
        if schema:
            sql += " AND table_schema = :s"
        rows = conn.execute(text(sql), {"s": schema} if schema else {}).fetchall()
    elif dialect == "oracle":
        sql = "SELECT owner, table_name FROM all_tables"
        params: Dict[str, Any] = {}
        if schema:
            sql += " WHERE owner = :s"
            params["s"] = schema.upper()
        rows = conn.execute(text(sql), params).fetchall()
    elif dialect == "db2":
        sql = "SELECT tabschema, tabname FROM syscat.tables WHERE type = 'T'"
        params = {}
        if schema:
            sql += " AND tabschema = :s"
            params["s"] = schema.upper()
        rows = conn.execute(text(sql), params).fetchall()
    else:
        raise ValueError(f"Unsupported dialect for table listing: {dialect}")
    return [(str(r[0]), str(r[1])) for r in rows]


def _fetch_columns(conn, dialect: str, schema: Optional[str], table: str) -> List[Dict[str, Any]]:
    """Returns [{name, data_type, char_max_length, num_precision, num_scale, nullable, default}, ...]."""
    from sqlalchemy import text

    if dialect in ("postgres", "mysql", "snowflake", "redshift", "duckdb", "mssql"):
        sql = (
            "SELECT column_name, data_type, character_maximum_length, numeric_precision, "
            "numeric_scale, is_nullable, column_default FROM information_schema.columns "
            f"WHERE table_name = :t {'AND table_schema = :s' if schema else ''} ORDER BY ordinal_position"
        )
        params = {"t": table, **({"s": schema} if schema else {})}
        rows = conn.execute(text(sql), params).fetchall()
    elif dialect == "oracle":
        sql = (
            "SELECT column_name, data_type, data_length, data_precision, data_scale, nullable, data_default "
            f"FROM all_tab_columns WHERE table_name = :t {'AND owner = :s' if schema else ''} ORDER BY column_id"
        )
        params = {"t": table.upper(), **({"s": schema.upper()} if schema else {})}
        rows = conn.execute(text(sql), params).fetchall()
    elif dialect == "db2":
        sql = (
            "SELECT colname, typename, length, scale, NULL AS num_scale, nulls, default FROM syscat.columns "
            f"WHERE tabname = :t {'AND tabschema = :s' if schema else ''} ORDER BY colno"
        )
        params = {"t": table.upper(), **({"s": schema.upper()} if schema else {})}
        rows = conn.execute(text(sql), params).fetchall()
    else:
        raise ValueError(f"Unsupported dialect for column fetch: {dialect}")

    out = []
    for r in rows:
        nullable_raw = r[5]
        nullable = (nullable_raw.upper() in ("YES", "Y")) if isinstance(nullable_raw, str) else bool(nullable_raw)
        out.append({
            "name": str(r[0]), "data_type": str(r[1]), "char_max_length": r[2],
            "num_precision": r[3], "num_scale": r[4], "nullable": nullable, "default": r[6],
        })
    return out


def _fetch_primary_key(conn, dialect: str, schema: Optional[str], table: str) -> Optional[Dict[str, Any]]:
    from sqlalchemy import text

    if dialect in ("postgres", "mysql", "snowflake", "redshift", "duckdb", "mssql"):
        sql = (
            "SELECT tc.constraint_name, kcu.column_name FROM information_schema.table_constraints tc "
            "JOIN information_schema.key_column_usage kcu ON tc.constraint_name = kcu.constraint_name "
            "AND tc.table_schema = kcu.table_schema WHERE tc.constraint_type = 'PRIMARY KEY' "
            f"AND tc.table_name = :t {'AND tc.table_schema = :s' if schema else ''} ORDER BY kcu.ordinal_position"
        )
        params = {"t": table, **({"s": schema} if schema else {})}
        rows = conn.execute(text(sql), params).fetchall()
    elif dialect == "oracle":
        sql = (
            "SELECT c.constraint_name, cc.column_name FROM all_constraints c "
            "JOIN all_cons_columns cc ON c.constraint_name = cc.constraint_name AND c.owner = cc.owner "
            f"WHERE c.constraint_type = 'P' AND c.table_name = :t {'AND c.owner = :s' if schema else ''} ORDER BY cc.position"
        )
        params = {"t": table.upper(), **({"s": schema.upper()} if schema else {})}
        rows = conn.execute(text(sql), params).fetchall()
    else:
        return None

    if not rows:
        return None
    return {"name": str(rows[0][0]), "columns": [str(r[1]) for r in rows]}


def _apply_patterns(discovered: List[Tuple[str, str]], include_patterns: Optional[List[str]], exclude_patterns: Optional[List[str]]) -> List[Tuple[str, str]]:
    out = discovered
    if include_patterns:
        out = [(s, n) for s, n in out if any(fnmatch.fnmatch(f"{s}.{n}".lower(), p.lower()) for p in include_patterns)]
    if exclude_patterns:
        out = [(s, n) for s, n in out if not any(fnmatch.fnmatch(f"{s}.{n}".lower(), p.lower()) for p in exclude_patterns)]
    return out


def _introspect(engine, dialect: str, schema: Optional[str], include_patterns, exclude_patterns) -> Dict[str, Dict[str, Any]]:
    """{table_key: {"columns": {col_name: col_dict}, "primary_key": [...]}}.

    Keyed by BARE table name when `schema` scopes introspection to exactly one schema -- the whole
    point of source_schema/target_schema is comparing "the same" table across two environments
    that may use different schema names entirely (e.g. source_schema='staging' vs.
    target_schema='prod'), so the schema name itself must not be part of a table's identity for
    diffing purposes. Keyed by `schema.table` only when `schema` is omitted (introspecting every
    schema the connection can see), since there's no single schema correspondence to strip and
    bare names could genuinely collide across schemas."""
    out: Dict[str, Dict[str, Any]] = {}
    with engine.connect() as conn:
        tables = _apply_patterns(_list_tables(conn, dialect, schema), include_patterns, exclude_patterns)
        for table_schema, table_name in tables:
            key = table_name if schema else f"{table_schema}.{table_name}"
            cols = _fetch_columns(conn, dialect, table_schema, table_name)
            pk = _fetch_primary_key(conn, dialect, table_schema, table_name)
            out[key] = {
                "columns": {c["name"]: c for c in cols},
                "primary_key": pk["columns"] if pk else [],
            }
    return out


def compute_schema_diff(source: Dict[str, Dict[str, Any]], target: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """Structured diff: tables/columns added/removed, type/nullability/primary-key changes --
    always relative to source -> target (e.g. "tables_added" means present in target, not source)."""
    source_tables, target_tables = set(source), set(target)
    diff: Dict[str, Any] = {
        "tables_added": sorted(target_tables - source_tables),
        "tables_removed": sorted(source_tables - target_tables),
        "tables_changed": {},
    }
    for table in sorted(source_tables & target_tables):
        s_cols, t_cols = source[table]["columns"], target[table]["columns"]
        columns_added = sorted(set(t_cols) - set(s_cols))
        columns_removed = sorted(set(s_cols) - set(t_cols))
        type_changes = []
        nullability_changes = []
        for name in sorted(set(s_cols) & set(t_cols)):
            s_col, t_col = s_cols[name], t_cols[name]
            if s_col["data_type"] != t_col["data_type"]:
                type_changes.append({"column": name, "from": s_col["data_type"], "to": t_col["data_type"]})
            if s_col["nullable"] != t_col["nullable"]:
                nullability_changes.append({"column": name, "from": s_col["nullable"], "to": t_col["nullable"]})
        pk_changed = source[table]["primary_key"] != target[table]["primary_key"]
        if columns_added or columns_removed or type_changes or nullability_changes or pk_changed:
            diff["tables_changed"][table] = {
                "columns_added": columns_added, "columns_removed": columns_removed,
                "type_changes": type_changes, "nullability_changes": nullability_changes,
                "primary_key_changed": pk_changed,
                "primary_key_from": source[table]["primary_key"] if pk_changed else None,
                "primary_key_to": target[table]["primary_key"] if pk_changed else None,
            }
    return diff


def diff_is_empty(diff: Dict[str, Any]) -> bool:
    return not diff["tables_added"] and not diff["tables_removed"] and not diff["tables_changed"]


def narrate_diff(diff: Dict[str, Any], *, model: str, api_key_env_var: Optional[str]) -> str:
    """Calls an LLM (via litellm, same convention as llm_judge/document_summarizer) to turn the
    structured diff into a plain-English summary. Never called when the diff is empty (handled by
    the caller) -- no need to burn a call confirming nothing changed."""
    try:
        import litellm
    except ImportError:
        raise ImportError("pip install litellm>=1.0.0")

    kwargs: Dict[str, Any] = {"model": model}
    if api_key_env_var:
        kwargs["api_key"] = _require_env(api_key_env_var, "LLM API key")

    messages = [
        {
            "role": "system",
            "content": (
                "You summarize database schema changes for a data engineer reading a change report. "
                "Be concise and specific (name tables/columns), call out anything that looks like it "
                "could break downstream consumers (a removed/renamed column, a narrowed type, a column "
                "that became non-nullable, a changed primary key). Plain prose, no markdown headers."
            ),
        },
        {"role": "user", "content": f"Schema diff (source -> target), as JSON:\n{json.dumps(diff, indent=2)}"},
    ]
    response = litellm.completion(messages=messages, **kwargs)
    return (response.choices[0].message.content or "").strip()


class SchemaDriftNarratorResource(dg.ConfigurableResource):
    """Introspects a source and target schema and narrates the diff with an LLM. Both
    `source_schema`/`target_schema` can be overridden per-call (e.g. from an MCP tool argument);
    the component-level values are only the default."""

    source_connection_string_env_var: str = Field(description="Env var holding the source database's SQLAlchemy connection URL.", json_schema_extra={"ui:widget": "env_var"})
    source_dialect: Literal["postgres", "mysql", "mssql", "oracle", "db2", "snowflake", "redshift", "duckdb"] = Field(description="Source database dialect.")
    source_schema: Optional[str] = Field(default=None, description="Source schema/namespace to scope introspection to. Omit to introspect every non-system schema the connection can see.")
    target_connection_string_env_var: str = Field(description="Env var holding the target database's SQLAlchemy connection URL.", json_schema_extra={"ui:widget": "env_var"})
    target_dialect: Literal["postgres", "mysql", "mssql", "oracle", "db2", "snowflake", "redshift", "duckdb"] = Field(description="Target database dialect.")
    target_schema: Optional[str] = Field(default=None, description="Target schema/namespace to scope introspection to. Omit to introspect every non-system schema the connection can see.")
    include_patterns: Optional[List[str]] = Field(default=None, description="fnmatch glob patterns against 'schema.table' (case-insensitive) -- only matching tables are compared. Applied before exclude_patterns.")
    exclude_patterns: Optional[List[str]] = Field(default=None, description="fnmatch glob patterns against 'schema.table' (case-insensitive) -- matching tables are dropped from the comparison.")
    model_id: str = Field(alias="model", default="gpt-5.4-mini", description="LLM model used to narrate the diff (litellm model string).")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding the LLM provider's API key.", json_schema_extra={"ui:widget": "env_var"})

    model_config = ConfigDict(populate_by_name=True)

    def compare_schemas(self, source_schema: Optional[str] = None, target_schema: Optional[str] = None) -> Dict[str, Any]:
        _validate_dialect(self.source_dialect, "source")
        _validate_dialect(self.target_dialect, "target")
        source_engine = _engine_for_url(_require_env(self.source_connection_string_env_var, "source connection string"))
        target_engine = _engine_for_url(_require_env(self.target_connection_string_env_var, "target connection string"))
        source = _introspect(source_engine, self.source_dialect, source_schema or self.source_schema, self.include_patterns, self.exclude_patterns)
        target = _introspect(target_engine, self.target_dialect, target_schema or self.target_schema, self.include_patterns, self.exclude_patterns)
        diff = compute_schema_diff(source, target)
        narrative = "No schema differences found." if diff_is_empty(diff) else narrate_diff(diff, model=self.model_id, api_key_env_var=self.api_key_env_var)
        return {
            "diff": diff, "narrative": narrative,
            "tables_added": len(diff["tables_added"]), "tables_removed": len(diff["tables_removed"]),
            "tables_changed": len(diff["tables_changed"]),
        }


# ─── MCP tool-server mode ────────────────────────────────────────────────────────────────────────

class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource (name/type/command/url/env/headers/headers_env) --
    inlined here per this repo's self-contained-component convention (not importable across
    components), same shape as knowledge_search_server/hybrid_knowledge_search_server's own copies."""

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


def _this_module_name() -> str:
    if __spec__ is not None:
        return __spec__.name
    raise RuntimeError(
        "schema_drift_narrator's stdio MCP server must be run as `python -m <dotted.path.to.this.module>` "
        "(e.g. `python -m dagster_community_components.assets.ai.schema_drift_narrator.component`), not "
        "`python component.py` directly."
    )


def build_mcp_server(resource: SchemaDriftNarratorResource, server_name: str = "schema-drift-narrator"):
    """MCP server (official `mcp` package). Works on mcp 1.x and 2.x (same compat shim as
    knowledge_search_server's/dagster_instance_tools' own build_mcp_server)."""
    try:  # mcp 2.x renamed FastMCP -> MCPServer (mcp.server.fastmcp now raises ModuleNotFoundError)
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:  # mcp 1.x
        from mcp.server.fastmcp import FastMCP as _Server

    mcp = _Server(server_name)

    @mcp.tool()
    def compare_schemas(source_schema: Optional[str] = None, target_schema: Optional[str] = None) -> dict:
        """Introspects the configured source/target databases and returns {diff, narrative,
        tables_added, tables_removed, tables_changed}. source_schema/target_schema override the
        component's own defaults for this one call."""
        return resource.compare_schemas(source_schema=source_schema, target_schema=target_schema)

    return mcp


def main(argv: Optional[List[str]] = None) -> None:
    """Env: SCHEMA_DRIFT_SOURCE_CONNECTION_STRING_ENV_VAR / SCHEMA_DRIFT_SOURCE_DIALECT /
    SCHEMA_DRIFT_SOURCE_SCHEMA, SCHEMA_DRIFT_TARGET_CONNECTION_STRING_ENV_VAR /
    SCHEMA_DRIFT_TARGET_DIALECT / SCHEMA_DRIFT_TARGET_SCHEMA (all required except the two *_SCHEMA
    vars), SCHEMA_DRIFT_MODEL (default gpt-5.4-mini), SCHEMA_DRIFT_API_KEY_ENV_VAR (optional),
    SCHEMA_DRIFT_INCLUDE_PATTERNS / SCHEMA_DRIFT_EXCLUDE_PATTERNS (optional, comma-separated)."""
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")  # stdout is the MCP channel

    def _csv(env_var: str) -> Optional[List[str]]:
        v = os.environ.get(env_var)
        return [p.strip() for p in v.split(",") if p.strip()] if v else None

    resource = SchemaDriftNarratorResource(
        source_connection_string_env_var=_require_env("SCHEMA_DRIFT_SOURCE_CONNECTION_STRING_ENV_VAR", "source connection string env var name"),
        source_dialect=_require_env("SCHEMA_DRIFT_SOURCE_DIALECT", "source dialect"),
        source_schema=os.environ.get("SCHEMA_DRIFT_SOURCE_SCHEMA"),
        target_connection_string_env_var=_require_env("SCHEMA_DRIFT_TARGET_CONNECTION_STRING_ENV_VAR", "target connection string env var name"),
        target_dialect=_require_env("SCHEMA_DRIFT_TARGET_DIALECT", "target dialect"),
        target_schema=os.environ.get("SCHEMA_DRIFT_TARGET_SCHEMA"),
        include_patterns=_csv("SCHEMA_DRIFT_INCLUDE_PATTERNS"),
        exclude_patterns=_csv("SCHEMA_DRIFT_EXCLUDE_PATTERNS"),
        model=os.environ.get("SCHEMA_DRIFT_MODEL", "gpt-5.4-mini"),
        api_key_env_var=os.environ.get("SCHEMA_DRIFT_API_KEY_ENV_VAR"),
    )
    build_mcp_server(resource).run(transport="stdio")


# ─── Component ───────────────────────────────────────────────────────────────────────────────────

class SchemaDriftNarratorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers a `SchemaDriftNarratorResource` (default key `schema_drift_narrator`) and an asset
    that compares a source and target schema on every materialization -- run it on a schedule/sensor
    to get "what changed since last time" (point source_connection_string_env_var/source_schema at
    a snapshot of the same database, or at a genuinely different one, e.g. staging vs. prod).

    Run THIS FILE as the stdio MCP server (`python -m dagster_community_components.assets.ai.
    schema_drift_narrator.component`) for on-demand agent use -- see README.md.

    Example:
        ```yaml
        type: dagster_community_components.SchemaDriftNarratorComponent
        attributes:
          asset_name: prod_schema_drift
          source_connection_string_env_var: STAGING_DATABASE_URL
          source_dialect: postgres
          target_connection_string_env_var: PROD_DATABASE_URL
          target_dialect: postgres
          model: gpt-5.4-mini
          api_key_env_var: OPENAI_API_KEY
        ```
    """

    model_config = ConfigDict(populate_by_name=True)

    asset_name: str = Field(description="Output Dagster asset name.")
    resource_key: str = Field(default="schema_drift_narrator", description="Dagster resource key the in-process SchemaDriftNarratorResource is registered under.")
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "If set, ALSO registers a stdio MCP-server-shaped resource under this key, built from "
            "this component's own settings -- python -m this module, with SCHEMA_DRIFT_* env vars set "
            "from source/target connection/dialect/schema/model/api_key_env_var/include_patterns/"
            "exclude_patterns. Any mcp_servers-aware component (mcp_tool_call, mcp_tool_picker, the "
            "agent components, agentic_pipeline) can then reference it via server_resource_key."
        ),
    )
    source_connection_string_env_var: str = Field(description="Env var holding the source database's SQLAlchemy connection URL.", json_schema_extra={"ui:widget": "env_var"})
    source_dialect: Literal["postgres", "mysql", "mssql", "oracle", "db2", "snowflake", "redshift", "duckdb"] = Field(description="Source database dialect.")
    source_schema: Optional[str] = Field(default=None, description="Source schema/namespace to scope introspection to. Omit to introspect every non-system schema the connection can see.")
    target_connection_string_env_var: str = Field(description="Env var holding the target database's SQLAlchemy connection URL.", json_schema_extra={"ui:widget": "env_var"})
    target_dialect: Literal["postgres", "mysql", "mssql", "oracle", "db2", "snowflake", "redshift", "duckdb"] = Field(description="Target database dialect.")
    target_schema: Optional[str] = Field(default=None, description="Target schema/namespace to scope introspection to. Omit to introspect every non-system schema the connection can see.")
    include_patterns: Optional[List[str]] = Field(default=None, description="fnmatch glob patterns against 'schema.table' (case-insensitive) -- only matching tables are compared. Applied before exclude_patterns.")
    exclude_patterns: Optional[List[str]] = Field(default=None, description="fnmatch glob patterns against 'schema.table' (case-insensitive) -- matching tables are dropped from the comparison.")
    model_id: str = Field(alias="model", default="gpt-5.4-mini", description="LLM model used to narrate the diff (litellm model string).")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var holding the LLM provider's API key.", json_schema_extra={"ui:widget": "env_var"})
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description override.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Extra asset tags.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners",), csv=(), tags=("asset_tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Schema Drift Narrator", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> Definitions:
        resource = SchemaDriftNarratorResource(
            source_connection_string_env_var=self.source_connection_string_env_var,
            source_dialect=self.source_dialect, source_schema=self.source_schema,
            target_connection_string_env_var=self.target_connection_string_env_var,
            target_dialect=self.target_dialect, target_schema=self.target_schema,
            include_patterns=self.include_patterns, exclude_patterns=self.exclude_patterns,
            model=self.model_id, api_key_env_var=self.api_key_env_var,
        )
        resources: Dict[str, Any] = {self.resource_key: resource}

        if self.mcp_server_resource_key:
            mcp_env: Dict[str, str] = {
                "SCHEMA_DRIFT_SOURCE_CONNECTION_STRING_ENV_VAR": self.source_connection_string_env_var,
                "SCHEMA_DRIFT_SOURCE_DIALECT": self.source_dialect,
                "SCHEMA_DRIFT_TARGET_CONNECTION_STRING_ENV_VAR": self.target_connection_string_env_var,
                "SCHEMA_DRIFT_TARGET_DIALECT": self.target_dialect,
                "SCHEMA_DRIFT_MODEL": self.model_id,
            }
            if self.source_schema:
                mcp_env["SCHEMA_DRIFT_SOURCE_SCHEMA"] = self.source_schema
            if self.target_schema:
                mcp_env["SCHEMA_DRIFT_TARGET_SCHEMA"] = self.target_schema
            if self.include_patterns:
                mcp_env["SCHEMA_DRIFT_INCLUDE_PATTERNS"] = ",".join(self.include_patterns)
            if self.exclude_patterns:
                mcp_env["SCHEMA_DRIFT_EXCLUDE_PATTERNS"] = ",".join(self.exclude_patterns)
            if self.api_key_env_var:
                mcp_env["SCHEMA_DRIFT_API_KEY_ENV_VAR"] = self.api_key_env_var
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key, type="stdio",
                command=[sys.executable, "-m", _this_module_name()], env=mcp_env,
                # The connection string VALUES (and API key value) are secrets never put in mcp_env
                # above (only the env var NAMES are) -- live_env_passthrough copies them in fresh
                # from this process's own environment at run time, same mechanism
                # knowledge_search_server/hybrid_knowledge_search_server already use.
                live_env_passthrough=[v for v in (
                    self.source_connection_string_env_var, self.target_connection_string_env_var, self.api_key_env_var,
                ) if v],
            )

        tags = dict(self.asset_tags or {})
        tags.setdefault("dagster-community/schema-drift-narrator", self.resource_key)

        @asset(
            name=self.asset_name,
            group_name=self.group_name,
            description=self.description or "Compares a source and target database schema and has an LLM narrate the drift.",
            owners=self.owners or [],
            tags=tags,
            required_resource_keys={self.resource_key},
        )
        def _schema_drift_asset(context: AssetExecutionContext):
            schema_resource: SchemaDriftNarratorResource = getattr(context.resources, self.resource_key)
            result = schema_resource.compare_schemas()
            context.add_output_metadata({
                "narrative": MetadataValue.md(result["narrative"]),
                "tables_added": MetadataValue.int(result["tables_added"]),
                "tables_removed": MetadataValue.int(result["tables_removed"]),
                "tables_changed": MetadataValue.int(result["tables_changed"]),
                "diff": MetadataValue.json(result["diff"]),
            })
            return result

        return Definitions(assets=[_schema_drift_asset], resources=resources)


if __name__ == "__main__":
    main()

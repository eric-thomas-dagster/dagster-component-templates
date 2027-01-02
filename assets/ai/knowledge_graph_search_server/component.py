"""KnowledgeGraphSearchServerComponent -- lets an agent search a knowledge graph built by
KnowledgeGraphBuilderComponent, via search_entities/get_entity/get_neighbors/find_path/
top_entities tools returning plain JSON.

Same dual-mode shape as `knowledge_search_server`/`dagster_workflow_tools`:
  1. An importable `KnowledgeGraphSearchResource` (graph-read logic duplicated here from
     `knowledge_graph_builder`'s own graph-store I/O -- not imported across components,
     this repo's standalone-component convention; structurally checked in tests/test_drift.py)
     registered under `resource_key`.
  2. A self-contained stdio MCP server: `python -m <dotted.path.to.this.module>`.
`mcp_server_resource_key`, if set, ALSO registers a stdio MCP-server-shaped resource (same
convention as `knowledge_search_server`'s own `mcp_server_resource_key`) so any
mcp_servers-aware component can reference this server via `server_resource_key`.

Backends: `provider='networkx'` loads the graph file ONCE at server start and serves every
tool call from that in-memory graph (restart the server to pick up a rebuilt graph -- there is
no live-reload). `provider='postgres'` reads the builder's two Postgres tables into the same
in-memory graph and re-reads them once it is older than `postgres_refresh_seconds` (default 60),
so every networkx tool behaves identically on it. `provider='neo4j'` / `'falkordb'` issue a live, read-only query per tool call
instead (neo4j: `session(default_access_mode=READ)`; falkordb has no separate read-only session
mode in its Python client, so this is enforced only by never issuing a write clause in the
Cypher below) -- not exercised against a live server in this repo's own test suite (no
account/service available here); reviewed directly against the `neo4j` driver and
`falkordb-py`'s documented `select_graph`/`query` API, same caveat as the builder component.

Always emits one small inspection asset (`inspection_asset_name`), tagged
`dagster-community/knowledge-graph-search`, reporting the configured provider/graph settings,
mirroring `knowledge_search_server`'s own inspection-asset precedent.
"""
import json
import logging
import os
import sys
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from dagster import AssetExecutionContext, AssetKey, Definitions, MetadataValue, asset
from pydantic import Field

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


# BEGIN knowledge-graph-store core (duplicated from knowledge_graph_builder's own write_graph/
# reuse_from helpers -- read-only subset -- see tests/test_drift.py)
def _build_networkx_graph(path: str):
    import json
    import networkx as nx
    if not os.path.exists(path):
        return nx.MultiDiGraph()
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    return nx.node_link_graph(data, directed=True, multigraph=True, edges="edges")


def _build_neo4j_driver(uri: str, username: Optional[str], password: Optional[str]):
    from neo4j import GraphDatabase
    auth = (username, password) if username else None
    return GraphDatabase.driver(uri, auth=auth)


def _build_falkordb_graph(host: str, port: int, username: Optional[str], password: Optional[str], graph_name: str):
    from falkordb import FalkorDB
    db = FalkorDB(host=host, port=port, username=username, password=password)
    return db.select_graph(graph_name)


def _run_graph_query(provider: str, cfg: dict, query: str, params: dict) -> List[Dict[str, Any]]:
    """'memgraph' and 'arcadedb' are NOT separate drivers -- both speak Bolt+plain-openCypher through
    this exact same `neo4j` package, confirmed live this session against real `memgraph/memgraph` and
    `arcadedata/arcadedb` Docker images (every Cypher shape this file emits round-tripped correctly
    against both, unmodified). The one real difference is `database`: Memgraph is single-database and
    REJECTS a named database argument (confirmed: `session(database="neo4j")` raises "Tried to
    retrieve an unknown database" against a real Memgraph instance) -- omit/None is the only valid
    value. ArcadeDB does not auto-provision a default database the way Neo4j does -- `database` must
    name one you already created (e.g. via its HTTP API, `POST /api/v1/server` with `{"command":
    "create database <name>"}`) before this can connect to it."""
    if provider in ("neo4j", "memgraph", "arcadedb"):
        uri = cfg.get("uri")
        if not uri:
            raise ValueError(f"KnowledgeGraphSearch: provider={provider!r} requires `uri`.")
        username = os.environ.get(cfg["username_env_var"]) if cfg.get("username_env_var") else cfg.get("username")
        password = os.environ.get(cfg["password_env_var"]) if cfg.get("password_env_var") else None
        driver = _build_neo4j_driver(uri, username, password)
        configured_db = cfg.get("database")
        if provider == "memgraph":
            if configured_db and configured_db != "neo4j":
                raise ValueError(f"KnowledgeGraphSearch: provider='memgraph' does not support a named `database` ({configured_db!r} given) -- Memgraph is single-database; leave `database` unset.")
            database = None
        elif provider == "arcadedb":
            if not configured_db or configured_db == "neo4j":
                raise ValueError("KnowledgeGraphSearch: provider='arcadedb' requires `database` -- ArcadeDB does not auto-provision a default database; create one first and name it here.")
            database = configured_db
        else:
            database = configured_db or "neo4j"
        try:
            with driver.session(database=database, default_access_mode="READ") as session:
                result = session.run(query, params)
                return [dict(r) for r in result]
        finally:
            driver.close()
    if provider == "falkordb":
        host = cfg.get("host", "localhost")
        port = int(cfg.get("port", 6379))
        username = os.environ.get(cfg["username_env_var"]) if cfg.get("username_env_var") else None
        password = os.environ.get(cfg["password_env_var"]) if cfg.get("password_env_var") else None
        g = _build_falkordb_graph(host, port, username, password, cfg.get("graph_name", "knowledge_graph"))
        result = g.query(query, params)
        columns = getattr(result, "header", None)
        if columns:
            col_names = [c[1] if isinstance(c, (list, tuple)) else c for c in columns]
            return [dict(zip(col_names, row)) for row in result.result_set]
        return [dict(zip(params.keys(), row)) for row in result.result_set]
    raise ValueError(f"unsupported provider {provider!r}")
# END knowledge-graph-store core


# BEGIN postgres graph store helper (inlined per component; keep copies identical, see tests/test_postgres_graph_store_drift.py)
# provider='postgres': the knowledge graph lives in two plain Postgres tables, so it can sit in the
# same database as a pgvector knowledge base (or any managed Postgres -- Neon, Supabase, RDS, Cloud
# SQL) with no graph extension to install:
#   <table_prefix>_nodes (graph, name, type, attrs JSONB, position)  PRIMARY KEY (graph, name)
#   <table_prefix>_edges (id, graph, source, target, relation, attrs JSONB)
# `attrs` holds every other node/edge property exactly as the networkx store keeps it (aliases,
# mention_count, fields; confidence, chunk_ids, source_ids, content_hashes, evidences, timestamps,
# conflict_*), so the two stores are lossless copies of each other. `graph` is the graph_name, so
# several graphs can share one pair of tables. The graph is read into a networkx MultiDiGraph
# and every write is read-modify-write in ONE transaction under a transaction-scoped advisory lock
# keyed on the tables and graph name: concurrent writers (partitioned runs, a live capture server)
# wait for each other instead of losing each other's updates. Connection: `url_env_var` names the
# env var holding the Postgres URL (default DATABASE_URL), never the URL itself.

def _pg_graph_tables(table_prefix):
    import re
    prefix = table_prefix or "knowledge_graph"
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$", prefix):
        raise ValueError(
            f"provider='postgres': table_prefix={prefix!r} must be a plain identifier or schema.identifier "
            "(letters, digits, underscore; not starting with a digit)."
        )
    parts = prefix.split(".")
    return tuple(parts[:-1] + [parts[-1] + "_nodes"]), tuple(parts[:-1] + [parts[-1] + "_edges"])


def _psycopg_url(url: str) -> str:
    """psycopg takes postgresql:// URLs; the same env var often holds SQLAlchemy's postgresql+psycopg:// form
    (the receipt store reads it through SQLAlchemy), so drop the +driver part."""
    import re as _re
    return _re.sub(r"^postgres(?:ql)?\+[A-Za-z0-9_]+://", "postgresql://", url.strip())


def _pg_graph_url(cfg):
    import os
    if cfg.get("connection"):
        return _psycopg_url(cfg["connection"].connection_string)
    var = cfg.get("url_env_var") or "DATABASE_URL"
    url = os.environ.get(var)
    if not url:
        raise ValueError(f"provider='postgres': env var {var!r} (the Postgres URL) is not set or is empty.")
    return _psycopg_url(url)


def _pg_graph_ensure_tables(conn, nodes_t, edges_t):
    from psycopg import sql
    conn.execute(sql.SQL(
        "CREATE TABLE IF NOT EXISTS {} (graph text NOT NULL, name text NOT NULL, type text, "
        "attrs jsonb NOT NULL DEFAULT '{{}}'::jsonb, position integer, PRIMARY KEY (graph, name))"
    ).format(sql.Identifier(*nodes_t)))
    conn.execute(sql.SQL(
        "CREATE TABLE IF NOT EXISTS {} (id bigserial PRIMARY KEY, graph text NOT NULL, source text NOT NULL, "
        "target text NOT NULL, relation text, attrs jsonb NOT NULL DEFAULT '{{}}'::jsonb)"
    ).format(sql.Identifier(*edges_t)))
    for col in ("source", "target"):
        conn.execute(sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (graph, {})").format(
            sql.Identifier(f"{edges_t[-1]}_{col}_idx"), sql.Identifier(*edges_t), sql.Identifier(col)))


def _pg_graph_read(conn, nodes_t, edges_t, graph_name):
    import networkx as nx
    from psycopg import sql
    g = nx.MultiDiGraph()
    for name, type_, attrs in conn.execute(
            sql.SQL("SELECT name, type, attrs FROM {} WHERE graph = %s ORDER BY position, name").format(sql.Identifier(*nodes_t)),
            (graph_name,)).fetchall():
        data = dict(attrs or {})
        data["type"] = type_
        g.add_node(name, **data)
    for source, target, relation, attrs in conn.execute(
            sql.SQL("SELECT source, target, relation, attrs FROM {} WHERE graph = %s ORDER BY id").format(sql.Identifier(*edges_t)),
            (graph_name,)).fetchall():
        data = dict(attrs or {})
        data["relation"] = relation
        g.add_edge(source, target, **data)
    return g


def _pg_graph_write(conn, nodes_t, edges_t, graph_name, g):
    from psycopg import sql
    from psycopg.types.json import Jsonb
    conn.execute(sql.SQL("DELETE FROM {} WHERE graph = %s").format(sql.Identifier(*edges_t)), (graph_name,))
    conn.execute(sql.SQL("DELETE FROM {} WHERE graph = %s").format(sql.Identifier(*nodes_t)), (graph_name,))
    with conn.cursor() as cur:
        # position keeps networkx's node order, so ties in degree/mention rankings come back the same.
        node_rows = [(graph_name, name, data.get("type"), Jsonb({k: v for k, v in data.items() if k != "type"}), i)
                     for i, (name, data) in enumerate(g.nodes(data=True))]
        if node_rows:
            cur.executemany(sql.SQL("INSERT INTO {} (graph, name, type, attrs, position) VALUES (%s, %s, %s, %s, %s)").format(
                sql.Identifier(*nodes_t)), node_rows)
        edge_rows = [(graph_name, u, v, data.get("relation"), Jsonb({k: val for k, val in data.items() if k != "relation"}))
                     for u, v, data in g.edges(data=True)]
        if edge_rows:
            cur.executemany(sql.SQL("INSERT INTO {} (graph, source, target, relation, attrs) VALUES (%s, %s, %s, %s, %s)").format(
                sql.Identifier(*edges_t)), edge_rows)


def _pg_graph_load(cfg, graph_name):
    """Read-only: the stored graph as a networkx MultiDiGraph (empty when the tables don't exist yet)."""
    import networkx as nx
    import psycopg
    nodes_t, edges_t = _pg_graph_tables(cfg.get("table_prefix"))
    with psycopg.connect(_pg_graph_url(cfg)) as conn:
        exists = conn.execute("SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
                              (".".join(nodes_t), ".".join(edges_t))).fetchone()[0]
        if not exists:
            return nx.MultiDiGraph()
        return _pg_graph_read(conn, nodes_t, edges_t, graph_name)


import contextlib as _pg_contextlib  # noqa: E402


@_pg_contextlib.contextmanager
def _pg_graph_session(cfg, graph_name):
    """Read-modify-write: yields the stored graph (networkx MultiDiGraph); when the block exits
    cleanly the stored graph is replaced with it, in the same transaction that read it. An error
    inside the block rolls everything back and leaves the stored graph untouched."""
    import psycopg
    nodes_t, edges_t = _pg_graph_tables(cfg.get("table_prefix"))
    with psycopg.connect(_pg_graph_url(cfg)) as conn:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                         (f"knowledge_graph:{'.'.join(nodes_t)}:{graph_name}",))
            _pg_graph_ensure_tables(conn, nodes_t, edges_t)
            g = _pg_graph_read(conn, nodes_t, edges_t, graph_name)
            yield g
            _pg_graph_write(conn, nodes_t, edges_t, graph_name, g)
# END postgres graph store helper


# BEGIN sql_tables read path -- recursive-CTE graph traversal over knowledge_graph_builder's
# execution_mode='sql' output tables (<output_table>_nodes/<output_table>_edges). Same 3
# dialects as the builder's own SQL mode. get_neighbors/find_path use `WITH RECURSIVE` (BigQuery
# requires the RECURSIVE keyword; Snowflake accepts it but doesn't require it; Databricks
# requires Runtime 17.1+ -- GA Aug 2025, confirmed via Databricks' own docs -- older runtimes
# reject the keyword outright, with no graceful degradation available in SQL itself). Cycle
# prevention and the returned path are both carried as an array column through the recursion
# (ARRAY_APPEND/ARRAY_CONCAT/concat, per dialect) -- a documented, standard technique for all 3,
# not a repo-specific trick. No alias matching (the sql_tables node schema has no aliases
# column -- that's the python-mode 'resolve' step, not available in SQL mode).
def _sql_str(value: Any) -> str:
    s = str(value).replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r")
    return f"'{s}'"


def _sql_table_columns(cfg: dict, dialect: str, tbl: str) -> List[str]:
    """Column names of `tbl` in ordinal order, [] when it does not exist -- duplicated verbatim
    (this repo's standalone-component convention) from knowledge_graph_builder's own copy. Lets
    get_entity/search_entities/top_entities degrade gracefully (NULL, not a crash) against a table
    written by a knowledge_graph_builder version that predates conflict_status/competing_objects/
    fields -- those three columns only exist when the writer actually ran detect_conflicts/
    entity_schema."""
    parts = [p.strip("`") for p in tbl.split(".")]
    name, schema = parts[-1], parts[-2] if len(parts) >= 2 else None
    if schema is None:
        if dialect == "bigquery":
            raise ValueError(f"table {tbl!r} has no dataset part; BigQuery tables need dataset.table")
        schema_pred = f"LOWER(table_schema) = LOWER({'CURRENT_SCHEMA()' if dialect == 'snowflake_cortex' else 'current_schema()'})"
    else:
        schema_pred = f"LOWER(table_schema) = LOWER({_sql_str(schema)})"
    if dialect == "bigquery":
        info = (f"`{parts[0]}`." if len(parts) >= 3 else "") + f"{schema}.INFORMATION_SCHEMA.COLUMNS"
    else:
        info = (f"{parts[-3]}." if len(parts) >= 3 else "") + "information_schema.columns"
    rows = _run_sql_tables_query(
        cfg, f"SELECT column_name FROM {info} WHERE {schema_pred} AND LOWER(table_name) = LOWER({_sql_str(name)}) ORDER BY ordinal_position")
    return [str(r["column_name"]) for r in rows]


def _sql_qualify(name: str, dialect: str) -> str:
    return f"`{name}`" if dialect == "bigquery" else name


def _sql_tables_names(output_table: str, dialect: str) -> "Tuple[str, str]":
    return _sql_qualify(f"{output_table}_nodes", dialect), _sql_qualify(f"{output_table}_edges", dialect)


def _build_snowflake_connection(cfg: dict):
    import snowflake.connector
    account = os.environ.get(cfg.get("snowflake_account_env_var") or "SNOWFLAKE_ACCOUNT")
    user = os.environ.get(cfg.get("snowflake_user_env_var") or "SNOWFLAKE_USER")
    password = os.environ.get(cfg.get("snowflake_password_env_var") or "SNOWFLAKE_PASSWORD")
    if not account or not user:
        raise ValueError("KnowledgeGraphSearch: provider='sql_tables' sql_dialect='snowflake_cortex' requires snowflake_account_env_var and snowflake_user_env_var to be set in the environment.")
    kwargs: Dict[str, Any] = {"account": account, "user": user}
    if password:
        kwargs["password"] = password
    if cfg.get("snowflake_database"):
        kwargs["database"] = cfg["snowflake_database"]
    if cfg.get("snowflake_schema"):
        kwargs["schema"] = cfg["snowflake_schema"]
    if cfg.get("snowflake_warehouse"):
        kwargs["warehouse"] = cfg["snowflake_warehouse"]
    return snowflake.connector.connect(**kwargs)


def _build_bigquery_client(cfg: dict):
    from google.cloud import bigquery
    return bigquery.Client(project=cfg.get("bigquery_project_id"))


def _build_databricks_connection(cfg: dict):
    host = os.environ.get(cfg.get("databricks_host_env_var") or "DATABRICKS_HOST")
    token = os.environ.get(cfg.get("databricks_token_env_var") or "DATABRICKS_TOKEN")
    http_path = cfg.get("databricks_http_path")
    if not host or not token or not http_path:
        raise ValueError("KnowledgeGraphSearch: provider='sql_tables' sql_dialect='databricks' requires databricks_host_env_var/databricks_token_env_var (set in the environment) and databricks_http_path.")
    from databricks import sql as databricks_sql
    return databricks_sql.connect(server_hostname=host, http_path=http_path, access_token=token)


def _maybe_json_list(value: Any) -> List[Any]:
    """Array-typed columns come back as a native list from most connectors, but defensively
    handle a JSON-encoded string too (wire-format details vary by connector/result-format
    version) rather than assume one or the other."""
    if value is None:
        return []
    if isinstance(value, str):
        import json
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return []
    return list(value)


def _maybe_json_dict(value: Any) -> Optional[Dict[str, Any]]:
    """Same defensive handling as _maybe_json_list, but for a dict-shaped property --
    knowledge_graph_builder's write_graph persists a node's entity_schema fields natively (a plain
    networkx node attr dict) or as a JSON-encoded string (neo4j/falkordb properties can't hold a
    nested map). Returns None (not {}) when there's nothing -- 'not evaluated', same convention
    conflict_status already uses, not 'evaluated and empty'."""
    if value is None:
        return None
    if isinstance(value, str):
        import json
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return None
        return parsed if isinstance(parsed, dict) else None
    return dict(value) if value else None


def _run_sql_tables_query(cfg: dict, sql: str) -> List[Dict[str, Any]]:
    dialect = cfg.get("sql_dialect")
    if dialect == "snowflake_cortex":
        conn = _build_snowflake_connection(cfg)
        try:
            cur = conn.cursor()
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
        finally:
            conn.close()
    if dialect == "bigquery":
        client = _build_bigquery_client(cfg)
        result = client.query(sql).result()
        return [dict(row.items()) for row in result]
    if dialect == "databricks":
        conn = _build_databricks_connection(cfg)
        try:
            cur = conn.cursor()
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
        finally:
            conn.close()
    raise ValueError(f"KnowledgeGraphSearch: provider='sql_tables' requires sql_dialect to be one of 'snowflake_cortex', 'bigquery', 'databricks'; got {dialect!r}.")


def _sql_array_fns(dialect: str) -> Dict[str, Any]:
    # "empty" is explicitly typed ARRAY<STRING> (not a bare `[]`/`array()`): BigQuery/Databricks
    # infer an untyped empty array/literal's element type from context, and a recursive CTE's
    # anchor and recursive terms must agree column-for-column -- an inferred type that doesn't
    # match the recursive term's real STRING elements (relation names) raises a type-mismatch
    # error (confirmed with a DuckDB stand-in; sqlglot's parse-only check can't catch this since
    # it's a type error, not a syntax error). Snowflake's ARRAY holds heterogeneous VARIANT
    # elements, so ARRAY_CONSTRUCT() has no such ambiguity.
    if dialect == "bigquery":
        return {"ctor": lambda x: f"[{x}]", "empty": "CAST([] AS ARRAY<STRING>)", "append": lambda arr, x: f"ARRAY_CONCAT({arr}, [{x}])", "contains": lambda arr, x: f"{x} IN UNNEST({arr})"}
    if dialect == "databricks":
        return {"ctor": lambda x: f"array({x})", "empty": "CAST(array() AS ARRAY<STRING>)", "append": lambda arr, x: f"concat({arr}, array({x}))", "contains": lambda arr, x: f"array_contains({arr}, {x})"}
    return {"ctor": lambda x: f"ARRAY_CONSTRUCT({x})", "empty": "ARRAY_CONSTRUCT()", "append": lambda arr, x: f"ARRAY_APPEND({arr}, {x})",
            "contains": lambda arr, x: f"ARRAY_CONTAINS(({x})::VARIANT, {arr})"}


def _build_sql_neighbors_query(dialect: str, edges_tbl: str, name: str, hops: int, relation: Optional[str]) -> str:
    # Databricks also supports a `) MAX RECURSION LEVEL n` safety clause (confirmed against its own
    # docs), but it's not load-bearing here -- the `n.depth < hops` predicate below already bounds
    # recursion to a SMALLER depth than that platform's own default (100) ever would, for every
    # hops/max_hops value this component allows (capped at 3/6) -- and it's omitted since sqlglot
    # 28.0.0 has no parser support for it (confirmed directly), so it can't be sqlglot-validated
    # the way every other statement in this file is.
    fns = _sql_array_fns(dialect)
    qname = _sql_str(name)
    other = "(CASE WHEN e.source = n.name THEN e.target ELSE e.source END)"
    relation_filter = f"e.relation = {_sql_str(relation)}" if relation else "TRUE"
    return (
        f"WITH RECURSIVE neighbors (name, depth, path) AS (\n"
        f"  SELECT {qname}, 0, {fns['ctor'](qname)}\n"
        f"  UNION ALL\n"
        f"  SELECT {other}, n.depth + 1, {fns['append']('n.path', other)}\n"
        f"  FROM {edges_tbl} AS e JOIN neighbors AS n ON (e.source = n.name OR e.target = n.name)\n"
        f"  WHERE n.depth < {int(hops)} AND {relation_filter} AND NOT {fns['contains']('n.path', other)}\n"
        f")\n"
        f"SELECT name, MIN(depth) AS depth FROM neighbors WHERE name != {qname} GROUP BY name ORDER BY depth"
    )


def _build_sql_path_query(dialect: str, edges_tbl: str, source: str, target: str, max_hops: int) -> str:
    fns = _sql_array_fns(dialect)
    qsource, qtarget = _sql_str(source), _sql_str(target)
    other = "(CASE WHEN e.source = p.name THEN e.target ELSE e.source END)"
    return (
        f"WITH RECURSIVE paths (name, depth, path, rels) AS (\n"
        f"  SELECT {qsource}, 0, {fns['ctor'](qsource)}, {fns['empty']}\n"
        f"  UNION ALL\n"
        f"  SELECT {other}, p.depth + 1, {fns['append']('p.path', other)}, {fns['append']('p.rels', 'e.relation')}\n"
        f"  FROM {edges_tbl} AS e JOIN paths AS p ON (e.source = p.name OR e.target = p.name)\n"
        f"  WHERE p.depth < {int(max_hops)} AND NOT {fns['contains']('p.path', other)}\n"
        f")\n"
        f"SELECT path, rels FROM paths WHERE name = {qtarget} ORDER BY depth LIMIT 1"
    )


def _build_sql_search_entities_query(nodes_tbl: str, query: str, type: Optional[str], limit: int, has_fields_col: bool = False) -> str:
    q = _sql_str(f"%{query.lower()}%")
    type_filter = f"AND type = {_sql_str(type)}" if type is not None else ""
    fields_select = ", fields" if has_fields_col else ", NULL AS fields"
    return (f"SELECT id, name, type, mentions{fields_select} FROM {nodes_tbl} "
            f"WHERE LOWER(name) LIKE {q} {type_filter} "
            f"ORDER BY mentions DESC LIMIT {int(limit)}")


def _build_sql_top_entities_query(nodes_tbl: str, type: Optional[str], limit: int) -> str:
    type_filter = f"WHERE type = {_sql_str(type)} " if type is not None else ""
    return f"SELECT name, type, mentions FROM {nodes_tbl} {type_filter}ORDER BY mentions DESC LIMIT {int(limit)}"


def _build_sql_entity_relations_queries(edges_tbl: str, name: str, has_conflict_cols: bool = False) -> "Tuple[str, str]":
    qname = _sql_str(name)
    conflict_select = ", conflict_status, competing_objects" if has_conflict_cols else ", NULL AS conflict_status, NULL AS competing_objects"
    out_q = f"SELECT target AS other, relation, confidence, mention_count, evidence{conflict_select} FROM {edges_tbl} WHERE source = {qname}"
    in_q = f"SELECT source AS other, relation, confidence, mention_count, evidence{conflict_select} FROM {edges_tbl} WHERE target = {qname}"
    return out_q, in_q
# END sql_tables read path


def _check_required_env_var(var_name: Optional[str], *, label: str) -> None:
    if var_name and not os.environ.get(var_name):
        raise ValueError(
            f"KnowledgeGraphSearch: {label} env var {var_name!r} is not set in this process's "
            "environment. If this is a stdio MCP server, confirm it's listed in "
            "live_env_passthrough so its value is copied in from the spawning process at run time."
        )


class KnowledgeGraphSearchResource(dg.ConfigurableResource):
    """Searches a knowledge graph built by KnowledgeGraphBuilderComponent. `provider='networkx'`
    loads the graph file once, at resource construction, into memory (`_load()` is called lazily
    on first use and cached on the instance -- a pydantic ConfigurableResource can't hold extra
    mutable state as a declared field without it becoming part of the schema, so the cache lives
    in a module-level dict keyed by id(self) instead)."""

    provider: Literal["networkx", "postgres", "neo4j", "falkordb", "sql_tables", "memgraph", "arcadedb"] = Field(default="networkx", description="Graph store the knowledge graph lives in. 'postgres' reads the two tables knowledge_graph_builder's write_graph provider='postgres' writes (<table_prefix>_nodes/_edges). 'memgraph'/'arcadedb' both speak Bolt+Cypher through the same neo4j driver as 'neo4j' -- confirmed live this session, same connection fields apply.")
    path: Optional[str] = Field(default=None, description="networkx only: local JSON file path (written by KnowledgeGraphBuilderComponent's write_graph step).")
    uri: Optional[str] = Field(default=None, description="neo4j only: bolt/neo4j connection URI.")
    username: Optional[str] = Field(default=None, description="neo4j: the username, when it isn't kept in an env var.")
    username_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the password.", json_schema_extra={"ui:widget": "env_var"})
    database: str = Field(default="neo4j", description="neo4j/memgraph/arcadedb: database name. Memgraph REJECTS any named database -- leave this at its default; arcadedb requires naming a database you already created (it has no default database).")
    host: str = Field(default="localhost", description="falkordb only: Redis host.")
    port: int = Field(default=6379, description="falkordb only: Redis port.")
    graph_name: str = Field(default="knowledge_graph", description="neo4j/falkordb: the `graph` tag / FalkorDB graph key the builder wrote under. networkx: only used to name the default file path when `path` is unset.")
    max_results: int = Field(default=50, description="Cap on rows returned by search_entities/get_neighbors/top_entities.")
    url_env_var: Optional[str] = Field(default=None, description="postgres only: env var holding the Postgres URL (default DATABASE_URL). Same value as the builder's write_graph step.", json_schema_extra={"ui:widget": "env_var"})
    postgres_url: Optional[str] = Field(default=None, description="postgres only: the Postgres URL without its password, which is then read from password_env_var. Used instead of url_env_var.")
    table_prefix: Optional[str] = Field(default=None, description="postgres only: the builder's write_graph table_prefix (reads <table_prefix>_nodes/_edges; default knowledge_graph; may be schema-qualified).")
    postgres_refresh_seconds: int = Field(default=60, description="postgres only: re-read the graph from Postgres when the in-memory copy is older than this many seconds, so a rebuilt graph shows up without restarting the server. 0 re-reads on every tool call.")
    sql_dialect: Optional[str] = Field(default=None, description="sql_tables only: 'snowflake_cortex', 'bigquery', or 'databricks' -- same 3 dialects as knowledge_graph_builder's own execution_mode='sql'.")
    output_table: Optional[str] = Field(default=None, description="sql_tables only: the base table name knowledge_graph_builder's write_graph step wrote under (reads <output_table>_nodes/<output_table>_edges).")
    snowflake_account_env_var: str = Field(default="SNOWFLAKE_ACCOUNT", description="sql_tables + sql_dialect='snowflake_cortex': env var holding the Snowflake account identifier.", json_schema_extra={"ui:widget": "env_var"})
    snowflake_user_env_var: str = Field(default="SNOWFLAKE_USER", description="sql_tables + sql_dialect='snowflake_cortex': env var holding the Snowflake username.", json_schema_extra={"ui:widget": "env_var"})
    snowflake_password_env_var: Optional[str] = Field(default="SNOWFLAKE_PASSWORD", description="sql_tables + sql_dialect='snowflake_cortex': env var holding the Snowflake password.", json_schema_extra={"ui:widget": "env_var"})
    snowflake_database: Optional[str] = Field(default=None, description="sql_tables + sql_dialect='snowflake_cortex': database name.")
    snowflake_schema: Optional[str] = Field(default="PUBLIC", description="sql_tables + sql_dialect='snowflake_cortex': schema name.")
    snowflake_warehouse: Optional[str] = Field(default=None, description="sql_tables + sql_dialect='snowflake_cortex': virtual warehouse. Uses the user default if unset.")
    databricks_host_env_var: str = Field(default="DATABRICKS_HOST", description="sql_tables + sql_dialect='databricks': env var holding the workspace URL.", json_schema_extra={"ui:widget": "env_var"})
    databricks_token_env_var: str = Field(default="DATABRICKS_TOKEN", description="sql_tables + sql_dialect='databricks': env var holding a personal access token.", json_schema_extra={"ui:widget": "env_var"})
    databricks_http_path: Optional[str] = Field(default=None, description="sql_tables + sql_dialect='databricks': SQL warehouse HTTP path, e.g. /sql/1.0/warehouses/<id>.")
    bigquery_project_id: Optional[str] = Field(default=None, description="sql_tables + sql_dialect='bigquery': GCP project for the BQ job. Defaults to the ambient credentials' project.")
    lenses: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description=(
            "{lens_name: [entity_schema type keys it includes]} -- same declared lenses as "
            "knowledge_graph_builder's/knowledge_graph_capture_server's own `lenses` (configured "
            "independently here, not shared). Pass `lens` to search_entities/top_entities to "
            "narrow results to that lens's type subset; it expands to 'any of these types', the "
            "same filtering code path the single `type` argument already uses -- not a second "
            "filtering mechanism."
        ),
    )

    def _resolve_lens(self, type_: Optional[str], lens: Optional[str]) -> Tuple[Optional[str], Optional[set]]:
        """Returns (type_, allowed_types): allowed_types is a set ('any of these') when `lens`
        narrows the candidate types, else None (no lens-driven constraint). Raises if `lens`
        isn't a declared key, or if `type_` is given but isn't itself inside that lens."""
        if lens is None:
            return type_, None
        if not self.lenses or lens not in self.lenses:
            raise ValueError(f"lens {lens!r} is not a declared key in this server's `lenses`.")
        allowed = set(self.lenses[lens])
        if type_ is not None and type_ not in allowed:
            raise ValueError(f"type {type_!r} is not in lens {lens!r}'s declared type list.")
        return type_, allowed

    def _sql_cfg(self) -> dict:
        return {
            "sql_dialect": self.sql_dialect, "output_table": self.output_table,
            "snowflake_account_env_var": self.snowflake_account_env_var, "snowflake_user_env_var": self.snowflake_user_env_var,
            "snowflake_password_env_var": self.snowflake_password_env_var, "snowflake_database": self.snowflake_database,
            "snowflake_schema": self.snowflake_schema, "snowflake_warehouse": self.snowflake_warehouse,
            "databricks_host_env_var": self.databricks_host_env_var, "databricks_token_env_var": self.databricks_token_env_var,
            "databricks_http_path": self.databricks_http_path, "bigquery_project_id": self.bigquery_project_id,
        }

    def _cfg(self) -> dict:
        return {
            "path": self.path, "uri": self.uri, "username": self.username, "username_env_var": self.username_env_var,
            "password_env_var": self.password_env_var, "database": self.database,
            "host": self.host, "port": self.port, "graph_name": self.graph_name,
        }

    def _graph(self):
        cache = _NETWORKX_GRAPH_CACHE
        key = id(self)
        if self.provider == "postgres":
            import time
            loaded = _POSTGRES_GRAPH_LOADED_AT.get(key)
            if key not in cache or loaded is None or time.monotonic() - loaded >= self.postgres_refresh_seconds:
                where = {"url_env_var": self.url_env_var}
                if self.postgres_url:
                    from types import SimpleNamespace
                    from urllib.parse import quote
                    password = os.environ.get(self.password_env_var or "")
                    login, _, rest = self.postgres_url.partition("@")
                    where = {"connection": SimpleNamespace(connection_string=f"{login}:{quote(password, safe='')}@{rest}" if password else self.postgres_url)}
                cache[key] = _pg_graph_load({**where, "table_prefix": self.table_prefix}, self.graph_name)
                _POSTGRES_GRAPH_LOADED_AT[key] = time.monotonic()
            return cache[key]
        if key not in cache:
            path = self.path or f"./{self.graph_name}.json"
            cache[key] = _build_networkx_graph(path)
        return cache[key]

    def _sql_tables(self) -> "Tuple[str, str]":
        if not self.output_table:
            raise ValueError("KnowledgeGraphSearch: provider='sql_tables' requires `output_table` (the base name knowledge_graph_builder's write_graph step wrote under).")
        if self.sql_dialect not in ("snowflake_cortex", "bigquery", "databricks"):
            raise ValueError(f"KnowledgeGraphSearch: provider='sql_tables' requires sql_dialect to be one of 'snowflake_cortex', 'bigquery', 'databricks'; got {self.sql_dialect!r}.")
        return _sql_tables_names(self.output_table, self.sql_dialect)

    def search_entities(self, query: str, type: Optional[str] = None, lens: Optional[str] = None) -> dict:
        try:
            type, allowed_types = self._resolve_lens(type, lens)
        except ValueError as e:
            return {"error": str(e)}
        q = query.lower()
        if self.provider == "sql_tables":
            nodes_tbl, _ = self._sql_tables()
            cfg = self._sql_cfg()
            has_fields_col = "fields" in _sql_table_columns(cfg, self.sql_dialect, nodes_tbl)
            sql = _build_sql_search_entities_query(nodes_tbl, query, type, self.max_results, has_fields_col)
            rows = _run_sql_tables_query(cfg, sql)
            entities = [{"name": r["name"], "type": r["type"], "mention_count": r["mentions"], "aliases": None, "fields": _maybe_json_dict(r.get("fields"))} for r in rows]
            if allowed_types is not None:
                entities = [e for e in entities if e["type"] in allowed_types]
            return {"entities": entities}
        if self.provider in ("networkx", "postgres"):
            g = self._graph()
            hits = []
            for name, data in g.nodes(data=True):
                aliases = data.get("aliases") or []
                if q in name.lower() or any(q in a.lower() for a in aliases):
                    if type is not None and data.get("type") != type:
                        continue
                    if allowed_types is not None and data.get("type") not in allowed_types:
                        continue
                    hits.append({"name": name, "type": data.get("type"), "mention_count": data.get("mention_count"), "aliases": aliases, "fields": (data.get("fields") or None)})
            return {"entities": hits[: self.max_results]}
        records = _run_graph_query(
            self.provider, self._cfg(),
            "MATCH (n {graph: $graph_name}) WHERE (toLower(n.name) CONTAINS $q "
            "OR any(a IN n.aliases WHERE toLower(a) CONTAINS $q)) AND ($type IS NULL OR n.type = $type) "
            "AND ($types IS NULL OR n.type IN $types) "
            "RETURN n.name AS name, n.type AS type, n.mention_count AS mention_count, n.aliases AS aliases, n.fields AS fields LIMIT $limit",
            {"graph_name": self.graph_name, "q": q, "type": type, "types": (list(allowed_types) if allowed_types is not None else None), "limit": self.max_results},
        )
        for r in records:
            r["fields"] = _maybe_json_dict(r.get("fields"))
        return {"entities": records}

    def get_entity(self, name: str) -> dict:
        if self.provider == "sql_tables":
            nodes_tbl, edges_tbl = self._sql_tables()
            cfg = self._sql_cfg()
            has_fields_col = "fields" in _sql_table_columns(cfg, self.sql_dialect, nodes_tbl)
            fields_select = ", fields" if has_fields_col else ", NULL AS fields"
            node_rows = _run_sql_tables_query(cfg, f"SELECT type, mentions{fields_select} FROM {nodes_tbl} WHERE id = {_sql_str(name)}")
            if not node_rows:
                return {"error": f"entity {name!r} not found"}
            has_conflict_cols = "conflict_status" in _sql_table_columns(cfg, self.sql_dialect, edges_tbl)
            out_q, in_q = _build_sql_entity_relations_queries(edges_tbl, name, has_conflict_cols)
            out_rows = _run_sql_tables_query(cfg, out_q)
            in_rows = _run_sql_tables_query(cfg, in_q)
            relations = (
                [{"direction": "out", "relation": r["relation"], "other": r["other"], "confidence": r["confidence"], "mention_count": r["mention_count"], "evidence": r["evidence"], "conflict_status": r.get("conflict_status"), "competing_objects": _maybe_json_list(r.get("competing_objects"))} for r in out_rows]
                + [{"direction": "in", "relation": r["relation"], "other": r["other"], "confidence": r["confidence"], "mention_count": r["mention_count"], "evidence": r["evidence"], "conflict_status": r.get("conflict_status"), "competing_objects": _maybe_json_list(r.get("competing_objects"))} for r in in_rows]
            )
            return {"name": name, "type": node_rows[0]["type"], "aliases": None, "fields": _maybe_json_dict(node_rows[0].get("fields")), "mention_count": node_rows[0]["mentions"], "relations": relations}
        if self.provider in ("networkx", "postgres"):
            g = self._graph()
            if not g.has_node(name):
                return {"error": f"entity {name!r} not found"}
            data = g.nodes[name]
            relations = []
            for u, v, edata in g.out_edges(name, data=True):
                relations.append({"direction": "out", "relation": edata.get("relation"), "other": v, "confidence": edata.get("confidence"), "mention_count": edata.get("mention_count"), "evidence": (edata.get("evidences") or [None])[0], "conflict_status": edata.get("conflict_status"), "competing_objects": edata.get("competing_objects") or [], "timestamps": edata.get("timestamps") or []})
            for u, v, edata in g.in_edges(name, data=True):
                relations.append({"direction": "in", "relation": edata.get("relation"), "other": u, "confidence": edata.get("confidence"), "mention_count": edata.get("mention_count"), "evidence": (edata.get("evidences") or [None])[0], "conflict_status": edata.get("conflict_status"), "competing_objects": edata.get("competing_objects") or [], "timestamps": edata.get("timestamps") or []})
            return {"name": name, "type": data.get("type"), "aliases": data.get("aliases"), "fields": (data.get("fields") or None), "mention_count": data.get("mention_count"), "relations": relations}
        out_rows = _run_graph_query(
            self.provider, self._cfg(),
            "MATCH (n {name: $name, graph: $graph_name}) OPTIONAL MATCH (n)-[r]->(m) "
            "RETURN n.type AS type, n.aliases AS aliases, n.mention_count AS mention_count, n.fields AS fields, "
            "'out' AS direction, r.relation AS relation, m.name AS other, r.confidence AS confidence, "
            "r.mention_count AS rel_mention_count, r.evidences[0] AS evidence, "
            "r.conflict_status AS conflict_status, r.competing_objects AS competing_objects, r.timestamps AS timestamps",
            {"name": name, "graph_name": self.graph_name},
        )
        in_rows = _run_graph_query(
            self.provider, self._cfg(),
            "MATCH (n {name: $name, graph: $graph_name})<-[r]-(m) "
            "RETURN 'in' AS direction, r.relation AS relation, m.name AS other, r.confidence AS confidence, "
            "r.mention_count AS rel_mention_count, r.evidences[0] AS evidence, "
            "r.conflict_status AS conflict_status, r.competing_objects AS competing_objects, r.timestamps AS timestamps",
            {"name": name, "graph_name": self.graph_name},
        )
        if not out_rows:
            return {"error": f"entity {name!r} not found"}
        base = out_rows[0]
        relations = [
            {"direction": r["direction"], "relation": r["relation"], "other": r["other"], "confidence": r["confidence"], "mention_count": r.get("rel_mention_count"), "evidence": r["evidence"], "conflict_status": r.get("conflict_status"), "competing_objects": _maybe_json_list(r.get("competing_objects")), "timestamps": (r.get("timestamps") or [])}
            for r in out_rows + in_rows if r.get("other") is not None
        ]
        return {"name": name, "type": base["type"], "aliases": base["aliases"], "fields": _maybe_json_dict(base.get("fields")), "mention_count": base["mention_count"], "relations": relations}

    def get_neighbors(self, name: str, hops: int = 1, relation: Optional[str] = None) -> dict:
        hops = max(1, min(int(hops), 3))
        if self.provider == "sql_tables":
            nodes_tbl, edges_tbl = self._sql_tables()
            sql = _build_sql_neighbors_query(self.sql_dialect, edges_tbl, name, hops, relation)
            rows = _run_sql_tables_query(self._sql_cfg(), sql)
            names = [r["name"] for r in rows]
            types = {}
            if names:
                names_sql = ", ".join(_sql_str(n) for n in names)
                types = {r["id"]: r["type"] for r in _run_sql_tables_query(self._sql_cfg(), f"SELECT id, type FROM {nodes_tbl} WHERE id IN ({names_sql})")}
            results = [{"name": r["name"], "type": types.get(r["name"]), "distance": int(r["depth"])} for r in rows]
            return {"neighbors": results[: self.max_results]}
        if self.provider in ("networkx", "postgres"):
            g = self._graph()
            if not g.has_node(name):
                return {"error": f"entity {name!r} not found"}
            undirected = g.to_undirected(as_view=True)
            visited = {name: 0}
            frontier = [name]
            for d in range(1, hops + 1):
                next_frontier = []
                for node in frontier:
                    for nbr in undirected.neighbors(node):
                        if nbr in visited:
                            continue
                        if relation is not None:
                            edges_between = list(g.get_edge_data(node, nbr, default={}).values()) + list(g.get_edge_data(nbr, node, default={}).values())
                            if not any(e.get("relation") == relation for e in edges_between):
                                continue
                        visited[nbr] = d
                        next_frontier.append(nbr)
                frontier = next_frontier
            results = [
                {"name": n, "type": g.nodes[n].get("type"), "distance": d}
                for n, d in sorted(visited.items(), key=lambda kv: kv[1]) if n != name
            ]
            return {"neighbors": results[: self.max_results]}
        query = (
            f"MATCH p=(n {{name: $name, graph: $graph_name}})-[r*1..{hops}]-(m) "
            "WHERE $relation IS NULL OR all(rel IN r WHERE rel.relation = $relation) "
            "RETURN DISTINCT m.name AS name, m.type AS type, length(p) AS distance "
            "ORDER BY distance LIMIT $limit"
        )
        records = _run_graph_query(self.provider, self._cfg(), query, {"name": name, "graph_name": self.graph_name, "relation": relation, "limit": self.max_results})
        return {"neighbors": records}

    def find_path(self, source: str, target: str, max_hops: int = 4) -> dict:
        max_hops = max(1, min(int(max_hops), 6))
        if self.provider == "sql_tables":
            _, edges_tbl = self._sql_tables()
            sql = _build_sql_path_query(self.sql_dialect, edges_tbl, source, target, max_hops)
            rows = _run_sql_tables_query(self._sql_cfg(), sql)
            if not rows:
                return {"path": None}
            path = _maybe_json_list(rows[0]["path"])
            rels = _maybe_json_list(rows[0]["rels"])
            return {"path": path, "relations": rels}
        if self.provider in ("networkx", "postgres"):
            import networkx as nx
            g = self._graph()
            if not g.has_node(source) or not g.has_node(target):
                return {"error": "source or target entity not found"}
            undirected = g.to_undirected(as_view=True)
            try:
                path = nx.shortest_path(undirected, source, target)
            except nx.NetworkXNoPath:
                return {"path": None}
            if len(path) - 1 > max_hops:
                return {"path": None}
            relations = []
            for u, v in zip(path, path[1:]):
                edges_between = list(g.get_edge_data(u, v, default={}).values()) + list(g.get_edge_data(v, u, default={}).values())
                relations.append(edges_between[0].get("relation") if edges_between else None)
            return {"path": path, "relations": relations}
        query = (
            f"MATCH p=shortestPath((a {{name: $source, graph: $graph_name}})-[*1..{max_hops}]-(b {{name: $target, graph: $graph_name}})) "
            "RETURN [n IN nodes(p) | n.name] AS path, [r IN relationships(p) | r.relation] AS relations"
        )
        records = _run_graph_query(self.provider, self._cfg(), query, {"source": source, "target": target, "graph_name": self.graph_name})
        if not records:
            return {"path": None}
        return {"path": records[0]["path"], "relations": records[0]["relations"]}

    def top_entities(self, type: Optional[str] = None, lens: Optional[str] = None) -> dict:
        try:
            type, allowed_types = self._resolve_lens(type, lens)
        except ValueError as e:
            return {"error": str(e)}
        if self.provider == "sql_tables":
            nodes_tbl, _ = self._sql_tables()
            sql = _build_sql_top_entities_query(nodes_tbl, type, self.max_results)
            rows = _run_sql_tables_query(self._sql_cfg(), sql)
            entities = [{"name": r["name"], "type": r["type"], "mention_count": r["mentions"]} for r in rows]
            if allowed_types is not None:
                entities = [e for e in entities if e["type"] in allowed_types]
            return {"entities": entities}
        if self.provider in ("networkx", "postgres"):
            g = self._graph()
            rows = [
                {"name": n, "type": data.get("type"), "mention_count": data.get("mention_count", 0)}
                for n, data in g.nodes(data=True)
                if (type is None or data.get("type") == type) and (allowed_types is None or data.get("type") in allowed_types)
            ]
            rows.sort(key=lambda r: -(r["mention_count"] or 0))
            return {"entities": rows[: self.max_results]}
        records = _run_graph_query(
            self.provider, self._cfg(),
            "MATCH (n {graph: $graph_name}) WHERE ($type IS NULL OR n.type = $type) "
            "AND ($types IS NULL OR n.type IN $types) "
            "RETURN n.name AS name, n.type AS type, n.mention_count AS mention_count "
            "ORDER BY n.mention_count DESC LIMIT $limit",
            {"graph_name": self.graph_name, "type": type, "types": (list(allowed_types) if allowed_types is not None else None), "limit": self.max_results},
        )
        return {"entities": records}


_NETWORKX_GRAPH_CACHE: Dict[int, Any] = {}
_POSTGRES_GRAPH_LOADED_AT: Dict[int, float] = {}


class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource -- inlined per this repo's convention, same
    field shape as knowledge_search_server's/dagster_workflow_tools' own copy (checked in
    tests/test_drift.py)."""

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
        "knowledge_graph_search_server's stdio MCP server must be run as "
        "`python -m <dotted.path.to.this.module>`, not `python component.py` directly "
        "-- the spawned server's own command needs a real importable module name "
        "(available via __spec__.name). See README.md."
    )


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


class _GraphSettings(dg.Model):
    """What a graph database connection says, before it is put in this server's own terms."""

    chosen: Optional[str] = None
    uri: Optional[str] = None
    host: Optional[str] = None
    port: Optional[int] = None
    database: Optional[str] = None
    username: Optional[str] = None
    username_env_var: Optional[str] = None
    password: Optional[str] = None
    password_env_var: Optional[str] = None
    sslmode: Optional[str] = None


def _connected(component, context):
    """The component with its connection's address and login in it. Never a secret: the password stays in its env var."""
    from urllib.parse import quote

    fields = [f for f in _GraphSettings.model_fields if f != "chosen"]
    try:
        c = _use_connection(_GraphSettings(chosen=component.graph_resource_key), context, {f: f for f in fields}, key="chosen")
    except ValueError as e:
        raise ValueError(str(e).replace("chosen=", "graph_resource_key=")) from e
    if c.password and not c.password_env_var:
        raise ValueError(f"The connection {component.graph_resource_key!r} has its password written in it. Put it in an environment variable (password_env_var) to use it here.")
    provider = component.provider
    if "provider" not in component.model_fields_set:  # the kind of connection says which store it is
        provider = "neo4j" if c.uri else "postgres" if c.database else "falkordb"
    login = {"provider": provider, "username": c.username, "username_env_var": c.username_env_var, "password_env_var": c.password_env_var}
    if provider in ("neo4j", "memgraph", "arcadedb") and c.uri:
        named = provider != "memgraph" and "database" not in component.model_fields_set and c.database
        return component.model_copy(update={**login, "uri": c.uri, **({"database": c.database} if named else {})})
    if provider == "falkordb" and c.host:
        return component.model_copy(update={**login, "host": c.host, "port": c.port or 6379})
    if provider == "postgres" and c.host and c.username:
        url = f"postgresql://{quote(c.username, safe='')}@{c.host}:{c.port or 5432}/{c.database}?sslmode={c.sslmode or 'prefer'}"
        return component.model_copy(update={**login, "postgres_url": url})
    raise ValueError(f"graph_resource_key={component.graph_resource_key!r} is not a connection that provider={provider!r} can use.")


class KnowledgeGraphSearchServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers a `KnowledgeGraphSearchResource` (default key `knowledge_graph_search`) and,
    always, a small inspection asset reporting its settings. Run THIS FILE as the stdio MCP
    server for agentic_pipeline (`python -m dagster_community_components.assets.ai.
    knowledge_graph_search_server.component`) -- see README.md."""

    resource_key: str = Field(default="knowledge_graph_search", description="Dagster resource key the in-process KnowledgeGraphSearchResource is registered under.")
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "If set, ALSO registers a stdio MCP-server-shaped resource under this key, built from "
            "this component's own settings (python -m this module, with KNOWLEDGE_GRAPH_SEARCH_* "
            "env vars). Any mcp_servers-aware component can then reference it via server_resource_key."
        ),
    )
    provider: Literal["networkx", "postgres", "neo4j", "falkordb", "sql_tables", "memgraph", "arcadedb"] = Field(default="networkx", description="Graph store the knowledge graph lives in. 'postgres' reads the two tables knowledge_graph_builder's write_graph provider='postgres' writes (<table_prefix>_nodes/_edges). 'memgraph'/'arcadedb' both speak Bolt+Cypher through the same neo4j driver as 'neo4j' -- confirmed live this session, same connection fields apply.")
    path: Optional[str] = Field(default=None, description="networkx only: local JSON file path (written by KnowledgeGraphBuilderComponent's write_graph step).")
    uri: Optional[str] = Field(default=None, description="neo4j only: bolt/neo4j connection URI.")
    graph_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the graph database connection to use, set up once in this project: Neo4j (also for Memgraph and ArcadeDB), FalkorDB or Postgres. It is used instead of the address and login here, and says which provider it is when `provider` is left out.")
    username: Optional[str] = Field(default=None, description="neo4j: the username, when it isn't kept in an env var.")
    username_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the password.", json_schema_extra={"ui:widget": "env_var"})
    database: str = Field(default="neo4j", description="neo4j/memgraph/arcadedb: database name. Memgraph REJECTS any named database -- leave this at its default; arcadedb requires naming a database you already created (it has no default database).")
    host: str = Field(default="localhost", description="falkordb only: Redis host.")
    port: int = Field(default=6379, description="falkordb only: Redis port.")
    graph_name: str = Field(default="knowledge_graph", description="neo4j/falkordb: the `graph` tag / FalkorDB graph key the builder wrote under. networkx: only used to name the default file path when `path` is unset.")
    max_results: int = Field(default=50, description="Cap on rows returned by search_entities/get_neighbors/top_entities.")
    url_env_var: Optional[str] = Field(default=None, description="postgres only: env var holding the Postgres URL (default DATABASE_URL). Same value as the builder's write_graph step.", json_schema_extra={"ui:widget": "env_var"})
    postgres_url: Optional[str] = Field(default=None, description="postgres only: the Postgres URL without its password, which is then read from password_env_var. Used instead of url_env_var.")
    table_prefix: Optional[str] = Field(default=None, description="postgres only: the builder's write_graph table_prefix (reads <table_prefix>_nodes/_edges; default knowledge_graph; may be schema-qualified).")
    postgres_refresh_seconds: int = Field(default=60, description="postgres only: re-read the graph from Postgres when the in-memory copy is older than this many seconds, so a rebuilt graph shows up without restarting the server. 0 re-reads on every tool call.")
    sql_dialect: Optional[str] = Field(default=None, description="sql_tables only: 'snowflake_cortex', 'bigquery', or 'databricks' -- same 3 dialects as knowledge_graph_builder's own execution_mode='sql'.")
    output_table: Optional[str] = Field(default=None, description="sql_tables only: the base table name knowledge_graph_builder's write_graph step wrote under (reads <output_table>_nodes/<output_table>_edges).")
    snowflake_account_env_var: str = Field(default="SNOWFLAKE_ACCOUNT", description="sql_tables + sql_dialect='snowflake_cortex': env var holding the Snowflake account identifier.", json_schema_extra={"ui:widget": "env_var"})
    snowflake_user_env_var: str = Field(default="SNOWFLAKE_USER", description="sql_tables + sql_dialect='snowflake_cortex': env var holding the Snowflake username.", json_schema_extra={"ui:widget": "env_var"})
    snowflake_password_env_var: Optional[str] = Field(default="SNOWFLAKE_PASSWORD", description="sql_tables + sql_dialect='snowflake_cortex': env var holding the Snowflake password.", json_schema_extra={"ui:widget": "env_var"})
    snowflake_database: Optional[str] = Field(default=None, description="sql_tables + sql_dialect='snowflake_cortex': database name.")
    snowflake_schema: Optional[str] = Field(default="PUBLIC", description="sql_tables + sql_dialect='snowflake_cortex': schema name.")
    snowflake_warehouse: Optional[str] = Field(default=None, description="sql_tables + sql_dialect='snowflake_cortex': virtual warehouse. Uses the user default if unset.")
    databricks_host_env_var: str = Field(default="DATABRICKS_HOST", description="sql_tables + sql_dialect='databricks': env var holding the workspace URL.", json_schema_extra={"ui:widget": "env_var"})
    databricks_token_env_var: str = Field(default="DATABRICKS_TOKEN", description="sql_tables + sql_dialect='databricks': env var holding a personal access token.", json_schema_extra={"ui:widget": "env_var"})
    databricks_http_path: Optional[str] = Field(default=None, description="sql_tables + sql_dialect='databricks': SQL warehouse HTTP path, e.g. /sql/1.0/warehouses/<id>.")
    bigquery_project_id: Optional[str] = Field(default=None, description="sql_tables + sql_dialect='bigquery': GCP project for the BQ job. Defaults to the ambient credentials' project.")
    lenses: Optional[Dict[str, List[str]]] = Field(default=None, description="{lens_name: [entity_schema type keys it includes]}. See KnowledgeGraphSearchResource's own field description.")
    inspection_asset_name: Optional[str] = Field(default="knowledge_graph_search_tools", description="Asset key for the inspection asset reporting this server's configured settings. null for none, when only agents use this server.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Dict[str, Any]] = Field(default=None, description="Extra asset tags, applied to the inspection asset.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners",), csv=(), tags=("asset_tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Knowledge Graph Search Server", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> Definitions:
        if self.graph_resource_key:
            self = _connected(self, context)
        if self.provider in ("neo4j", "memgraph", "arcadedb") and not self.uri:
            raise ValueError(f"KnowledgeGraphSearchServerComponent: provider={self.provider!r} requires `uri`.")
        if self.provider == "arcadedb" and (not self.database or self.database == "neo4j"):
            raise ValueError("KnowledgeGraphSearchServerComponent: provider='arcadedb' requires `database` -- ArcadeDB does not auto-provision a default database; create one first and name it here.")
        if self.provider == "memgraph" and self.database and self.database != "neo4j":
            raise ValueError(f"KnowledgeGraphSearchServerComponent: provider='memgraph' does not support a named `database` ({self.database!r} given) -- Memgraph is single-database; leave `database` unset.")
        if self.provider == "sql_tables":
            if not self.output_table:
                raise ValueError("KnowledgeGraphSearchServerComponent: provider='sql_tables' requires `output_table`.")
            if self.sql_dialect not in ("snowflake_cortex", "bigquery", "databricks"):
                raise ValueError("KnowledgeGraphSearchServerComponent: provider='sql_tables' requires sql_dialect to be one of 'snowflake_cortex', 'bigquery', 'databricks'.")
        resource = KnowledgeGraphSearchResource(
            provider=self.provider, path=self.path, uri=self.uri, username=self.username, username_env_var=self.username_env_var,
            password_env_var=self.password_env_var, database=self.database, host=self.host, port=self.port,
            graph_name=self.graph_name, max_results=self.max_results,
            url_env_var=self.url_env_var, postgres_url=self.postgres_url, table_prefix=self.table_prefix, postgres_refresh_seconds=self.postgres_refresh_seconds,
            sql_dialect=self.sql_dialect, output_table=self.output_table,
            snowflake_account_env_var=self.snowflake_account_env_var, snowflake_user_env_var=self.snowflake_user_env_var,
            snowflake_password_env_var=self.snowflake_password_env_var, snowflake_database=self.snowflake_database,
            snowflake_schema=self.snowflake_schema, snowflake_warehouse=self.snowflake_warehouse,
            databricks_host_env_var=self.databricks_host_env_var, databricks_token_env_var=self.databricks_token_env_var,
            databricks_http_path=self.databricks_http_path, bigquery_project_id=self.bigquery_project_id,
            lenses=self.lenses,
        )
        resources: Dict[str, Any] = {self.resource_key: resource}

        if self.mcp_server_resource_key:
            mcp_env = {
                "KNOWLEDGE_GRAPH_SEARCH_PROVIDER": self.provider,
                "KNOWLEDGE_GRAPH_SEARCH_GRAPH_NAME": self.graph_name,
                "KNOWLEDGE_GRAPH_SEARCH_DATABASE": self.database,
                "KNOWLEDGE_GRAPH_SEARCH_HOST": self.host,
                "KNOWLEDGE_GRAPH_SEARCH_PORT": str(self.port),
                "KNOWLEDGE_GRAPH_SEARCH_MAX_RESULTS": str(self.max_results),
            }
            if self.path:
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_PATH"] = self.path
            if self.provider == "postgres":
                if self.url_env_var:
                    mcp_env["KNOWLEDGE_GRAPH_SEARCH_URL_ENV_VAR"] = self.url_env_var
                if self.postgres_url:
                    mcp_env["KNOWLEDGE_GRAPH_SEARCH_POSTGRES_URL"] = self.postgres_url
                if self.table_prefix:
                    mcp_env["KNOWLEDGE_GRAPH_SEARCH_TABLE_PREFIX"] = self.table_prefix
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_POSTGRES_REFRESH_SECONDS"] = str(self.postgres_refresh_seconds)
            if self.uri:
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_URI"] = self.uri
            if self.username:
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_USERNAME"] = self.username
            if self.username_env_var:
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_USERNAME_ENV_VAR"] = self.username_env_var
            if self.password_env_var:
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_PASSWORD_ENV_VAR"] = self.password_env_var
            if self.provider == "sql_tables":
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_SQL_DIALECT"] = self.sql_dialect
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_OUTPUT_TABLE"] = self.output_table
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_ACCOUNT_ENV_VAR"] = self.snowflake_account_env_var
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_USER_ENV_VAR"] = self.snowflake_user_env_var
                if self.snowflake_password_env_var:
                    mcp_env["KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_PASSWORD_ENV_VAR"] = self.snowflake_password_env_var
                if self.snowflake_database:
                    mcp_env["KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_DATABASE"] = self.snowflake_database
                if self.snowflake_schema:
                    mcp_env["KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_SCHEMA"] = self.snowflake_schema
                if self.snowflake_warehouse:
                    mcp_env["KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_WAREHOUSE"] = self.snowflake_warehouse
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_DATABRICKS_HOST_ENV_VAR"] = self.databricks_host_env_var
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_DATABRICKS_TOKEN_ENV_VAR"] = self.databricks_token_env_var
                if self.databricks_http_path:
                    mcp_env["KNOWLEDGE_GRAPH_SEARCH_DATABRICKS_HTTP_PATH"] = self.databricks_http_path
                if self.bigquery_project_id:
                    mcp_env["KNOWLEDGE_GRAPH_SEARCH_BIGQUERY_PROJECT_ID"] = self.bigquery_project_id
            if self.lenses:
                mcp_env["KNOWLEDGE_GRAPH_SEARCH_LENSES"] = json.dumps(self.lenses)
            passthrough = [v for v in (
                self.username_env_var, self.password_env_var,
                (self.url_env_var or "DATABASE_URL") if self.provider == "postgres" and not self.postgres_url else None,
                self.snowflake_account_env_var if self.provider == "sql_tables" else None,
                self.snowflake_user_env_var if self.provider == "sql_tables" else None,
                self.snowflake_password_env_var if self.provider == "sql_tables" else None,
                self.databricks_host_env_var if self.provider == "sql_tables" else None,
                self.databricks_token_env_var if self.provider == "sql_tables" else None,
            ) if v]
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key, type="stdio",
                command=[sys.executable, "-m", _this_module_name()], env=mcp_env,
                live_env_passthrough=passthrough,
            )

        if not self.inspection_asset_name:
            return Definitions(resources=resources)

        tags = dict(self.asset_tags or {})
        tags.setdefault("dagster-community/knowledge-graph-search", self.graph_name)

        provider, graph_name, path_ = self.provider, self.graph_name, self.path

        @asset(
            key=AssetKey.from_user_string(self.inspection_asset_name),
            group_name=self.group_name,
            description=self.description or "Reports the knowledge-graph-search server's configured provider/graph settings.",
            owners=self.owners or [],
            tags=tags,
            # This asset is a page about the server, so Dagster shows the server as what it uses.
            required_resource_keys={self.mcp_server_resource_key or self.resource_key},
        )
        def _inspection_asset(context: AssetExecutionContext):
            md = {
                "provider": MetadataValue.text(provider),
                "graph_name": MetadataValue.text(graph_name),
                "tool_names": MetadataValue.json(["search_entities", "get_entity", "get_neighbors", "find_path", "top_entities"]),
                "tool_descriptions": MetadataValue.json({
                    "search_entities": "Fuzzy name/alias search over entities, optionally filtered by type and/or lens. Includes entity_schema fields when configured.",
                    "get_entity": "Exact-name lookup: an entity's attributes (incl. entity_schema fields), relations, and evidence.",
                    "get_neighbors": "Entities within N hops (<=3) of a given entity, optionally filtered by relation.",
                    "find_path": "Shortest path (<=6 hops) between two entities.",
                    "top_entities": "Entities ranked by mention_count, optionally filtered by type and/or lens.",
                }),
            }
            if path_:
                md["path"] = MetadataValue.text(path_)
            context.add_output_metadata(md)

        return Definitions(assets=[_inspection_asset], resources=resources)


# ── stdio MCP server entrypoint:  python -m <dotted.path.to.this.module>  ───────────────
def build_mcp_server(resource: KnowledgeGraphSearchResource, server_name: str = "knowledge-graph-search"):
    try:
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:
        from mcp.server.fastmcp import FastMCP as _Server

    mcp = _Server(server_name)

    @mcp.tool()
    def search_entities(query: str, type: Optional[str] = None, lens: Optional[str] = None) -> dict:
        """Fuzzy name/alias search over entities. Returns {"entities": [{name, type, mention_count,
        aliases, fields}, ...]} on success; a failure raises a tool error. fields is set only when
        the source knowledge_graph_builder pipeline configured entity_schema for this entity's
        type (null otherwise) -- the validated, declared field values for that entity (e.g. a
        Hypothesis's domain/confidence_level). `lens` (a declared key in this server's own
        `lenses`) narrows results to that lens's type subset -- 'any of these types', using the
        exact same filtering as `type` (which may be combined with `lens` as long as `type` is
        itself one of the lens's types)."""
        return _safe(resource.search_entities, query, type, lens)

    @mcp.tool()
    def get_entity(name: str) -> dict:
        """Exact-name lookup. Returns {name, type, aliases, fields, mention_count, relations:
        [{direction, relation, other, confidence, mention_count, evidence, conflict_status,
        competing_objects}, ...]} on success; a failure (e.g. an unknown name) raises a tool
        error. conflict_status is set only when the source pipeline ran a `detect_conflicts`
        step: 'sole' means no other source disagrees; 'current'/'majority' means this is the
        accepted answer for that (subject, relation) pair; 'superseded'/'minority' means a
        DIFFERENT object won for the same relation -- check competing_objects (and consider the
        'other' entity on the winning relation instead) before treating this one as fact.
        Otherwise null/empty (not evaluated). fields is set only when the source pipeline
        configured entity_schema for this entity's type -- its validated, declared field values
        (e.g. a Hypothesis's domain/confidence_level); otherwise null, not {}."""
        return _safe(resource.get_entity, name)

    @mcp.tool()
    def get_neighbors(name: str, hops: int = 1, relation: Optional[str] = None) -> dict:
        """Entities within `hops` (capped at 3) of `name`, optionally filtered by relation. Returns
        {"neighbors": [{name, type, distance}, ...]} on success; a failure raises a tool error."""
        return _safe(resource.get_neighbors, name, hops, relation)

    @mcp.tool()
    def find_path(source: str, target: str, max_hops: int = 4) -> dict:
        """Shortest path (capped at 6 hops) between two entities. Returns {"path": [names] or null,
        "relations": [relation per hop]} on success; a failure raises a tool error."""
        return _safe(resource.find_path, source, target, max_hops)

    @mcp.tool()
    def top_entities(type: Optional[str] = None, lens: Optional[str] = None) -> dict:
        """Entities ranked by mention_count, optionally filtered by type and/or lens (same
        narrowing rule as search_entities' own `lens`). Returns {"entities": [...]}."""
        return _safe(resource.top_entities, type, lens)

    return mcp


def _sdk_tool_error_cls():
    """The MCP SDK's own ToolError class -- NOT a same-named class defined anywhere in this
    module: the SDK's tool dispatch (mcp/server/mcpserver/tools/base.py `Tool.run`) only keeps a
    raised exception's own message when it recognizes the exception as ITS OWN ToolError/
    ResourceError -- anything else is treated as an unexpected crash and replaced with a
    generic 'Error executing tool <name>' before it reaches the client, throwing away the
    reason the agent needs to act on."""
    try:  # mcp 2.x (confirmed live, 2.3.0)
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError
    except ImportError:  # mcp 1.x (stable FastMCP API, not live-verified here)
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError
    return _SdkToolError


def _safe(fn, *args, **kwargs) -> dict:
    """Each `KnowledgeGraphSearchResource` method is both (a) called directly here, in the MCP
    wrapper, and (b) a resource method other code may call directly for the asset/op path, where
    it must keep its documented never-raises, {"error": ...}-on-failure contract unchanged (see
    existing tests in tests/test_knowledge_graph_search_server.py asserting that directly).
    This wrapper is what adapts that contract for MCP: a raised exception (sql_tables
    misconfiguration, etc.) OR a successful-looking {"error": ...} return (networkx "entity not
    found", etc.) are both re-raised as the MCP SDK's own ToolError, so the `mcp` package's own
    exception handling (both fastmcp 1.x and mcp.server.mcpserver 2.x catch any exception from a
    registered tool function) turns the failure into a real isError=True CallToolResult --
    instead of either shape reading as a NORMAL (isError=False), successful result to whatever is
    counting failed tool calls in the agent loop."""
    try:
        result = fn(*args, **kwargs)
    except Exception as e:  # noqa: BLE001 -- surface as a real MCP tool error, the agent loop must see the failure
        raise _sdk_tool_error_cls()(f"{type(e).__name__}: {e}") from e
    if isinstance(result, dict) and "error" in result:
        raise _sdk_tool_error_cls()(result["error"])
    return result


def main(argv: Optional[List[str]] = None) -> None:
    """Env: KNOWLEDGE_GRAPH_SEARCH_PROVIDER (default networkx), KNOWLEDGE_GRAPH_SEARCH_PATH
    (networkx), KNOWLEDGE_GRAPH_SEARCH_URI/_USERNAME_ENV_VAR/_PASSWORD_ENV_VAR/_DATABASE (neo4j),
    KNOWLEDGE_GRAPH_SEARCH_HOST/_PORT (falkordb), KNOWLEDGE_GRAPH_SEARCH_GRAPH_NAME,
    KNOWLEDGE_GRAPH_SEARCH_MAX_RESULTS (default 50). provider='postgres':
    KNOWLEDGE_GRAPH_SEARCH_URL_ENV_VAR, _TABLE_PREFIX, _POSTGRES_REFRESH_SECONDS. provider='sql_tables':
    KNOWLEDGE_GRAPH_SEARCH_SQL_DIALECT, _OUTPUT_TABLE, _SNOWFLAKE_ACCOUNT_ENV_VAR/_USER_ENV_VAR/
    _PASSWORD_ENV_VAR/_DATABASE/_SCHEMA/_WAREHOUSE, _DATABRICKS_HOST_ENV_VAR/_TOKEN_ENV_VAR/
    _HTTP_PATH, _BIGQUERY_PROJECT_ID. KNOWLEDGE_GRAPH_SEARCH_LENSES (JSON-encoded)."""
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")
    lenses_env = os.environ.get("KNOWLEDGE_GRAPH_SEARCH_LENSES")
    resource = KnowledgeGraphSearchResource(
        provider=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_PROVIDER", "networkx"),
        path=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_PATH"),
        uri=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_URI"),
        username=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_USERNAME"),
        username_env_var=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_USERNAME_ENV_VAR"),
        password_env_var=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_PASSWORD_ENV_VAR"),
        database=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_DATABASE", "neo4j"),
        host=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_HOST", "localhost"),
        port=int(os.environ.get("KNOWLEDGE_GRAPH_SEARCH_PORT", "6379")),
        graph_name=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_GRAPH_NAME", "knowledge_graph"),
        max_results=int(os.environ.get("KNOWLEDGE_GRAPH_SEARCH_MAX_RESULTS", "50")),
        url_env_var=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_URL_ENV_VAR"),
        postgres_url=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_POSTGRES_URL"),
        table_prefix=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_TABLE_PREFIX"),
        postgres_refresh_seconds=int(os.environ.get("KNOWLEDGE_GRAPH_SEARCH_POSTGRES_REFRESH_SECONDS", "60")),
        sql_dialect=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_SQL_DIALECT"),
        output_table=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_OUTPUT_TABLE"),
        snowflake_account_env_var=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_ACCOUNT_ENV_VAR", "SNOWFLAKE_ACCOUNT"),
        snowflake_user_env_var=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_USER_ENV_VAR", "SNOWFLAKE_USER"),
        snowflake_password_env_var=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_PASSWORD_ENV_VAR", "SNOWFLAKE_PASSWORD"),
        snowflake_database=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_DATABASE"),
        snowflake_schema=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_SCHEMA", "PUBLIC"),
        snowflake_warehouse=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_SNOWFLAKE_WAREHOUSE"),
        databricks_host_env_var=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_DATABRICKS_HOST_ENV_VAR", "DATABRICKS_HOST"),
        databricks_token_env_var=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_DATABRICKS_TOKEN_ENV_VAR", "DATABRICKS_TOKEN"),
        databricks_http_path=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_DATABRICKS_HTTP_PATH"),
        bigquery_project_id=os.environ.get("KNOWLEDGE_GRAPH_SEARCH_BIGQUERY_PROJECT_ID"),
        lenses=(json.loads(lenses_env) if lenses_env else None),
    )
    build_mcp_server(resource).run(transport="stdio")


if __name__ == "__main__":
    main()

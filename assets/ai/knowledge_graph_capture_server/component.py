"""KnowledgeGraphCaptureServerComponent -- a live, conversational WRITE path into the SAME
knowledge graph store `KnowledgeGraphBuilderComponent` builds in batch. `knowledge_graph_search_server`
is the read-side sibling; this is the write side -- an agent can append a fact mid-conversation
(e.g. "the customer said their region is Austin now") instead of only through a scheduled/
triggered batch run over documents.

One MCP tool: `capture_triple(subject, relation, object, subject_type?, object_type?, confidence?,
evidence?, source?)`. On each call it:

  1. Loads the live graph store fresh (no in-memory cache -- unlike `knowledge_graph_search_server`'s
     networkx mode, which loads once at server start for read performance, a WRITE path must never
     read a stale snapshot: a capture call always re-reads the current file/live query before
     mutating, so concurrent captures and an interleaved batch `write_graph` run are never silently
     clobbered).
  2. Looks up every EXISTING edge for the same `(subject, relation)` pair.
  3. Recomputes conflict status across the WHOLE group -- every existing object for that pair, plus
     this capture -- using the SAME majority/minority decision rule
     `knowledge_graph_builder`'s `detect_conflicts` op uses: the object with the highest total
     `mention_count` wins (`'majority'`); every other distinct object is `'minority'`; a group with
     one distinct object is `'sole'`. **Rewrites `conflict_status`/`competing_objects` on EVERY edge
     in the group**, not just the new one -- a capture can flip who's majority (2-1 becomes 2-2
     becomes 3-2 the other way), and a stale `'majority'` left on the wrong edge would be worse than
     leaving it unlabeled.
  4. Persists the triple: increments `mention_count` if the exact `(subject, relation, object)` edge
     already exists, otherwise creates it with `mention_count=1`. Node `mention_count` is likewise
     incremented per capture, NOT overwritten -- different from `write_graph`'s own batch semantics
     (there, a run's node/edge `mention_count` reflects that run's own row count, since a batch run
     sees its own full snapshot of triples; a capture call sees exactly one new mention at a time, so
     accumulating is the only semantics that makes sense here).
  5. Returns `{written: True, conflict_status, competing_objects, node_count, edge_count}` for the
     JUST-CAPTURED triple (or `{"error": ...}` on failure -- the resource method never raises, same
     contract as `knowledge_graph_search_server`'s own resource methods; the MCP tool wrapper (`_safe`)
     converts that into a real MCP `ToolError` so an agent loop's failed-call accounting sees it).

Two real, documented limitations (updated from an earlier version of this file -- not hidden):

- **Exact string match only, by default.** There is still no `resolve`-equivalent merge pass run
  automatically -- `subject`/`object` match an existing node by plain string equality unless
  `embedding_similarity_threshold` is explicitly configured (off by default, to keep the common
  case fast and free). When set, an incoming name that doesn't exactly match first compares by
  embedding similarity (same `embed_provider`/`embed_model`/`embed_api_key_env_var` shape as
  `knowledge_graph_builder`'s own `resolve` op) against existing same-type nodes, bounded by
  `max_entities_for_embedding_resolve` (falls back to exact-match with a logged warning past that
  cap, same safety valve `resolve` uses for the same reason). This re-embeds the candidate pool on
  every qualifying call with no cross-call cache -- a real, accepted latency/cost tradeoff for
  opting in, not something to enable by default on a large graph.
- **`'current'`/`'superseded'` now works when timestamp data is available; mention-count is the
  fallback, not the only path.** `write_graph` persists a `timestamps` array per edge (every
  mention gets one -- the column-supplied value when `timestamp_column` is set, else that write's
  own wall-clock time), and a live capture does the same. When EVERY competing object in a
  `(subject, relation)` group has a timestamp, the newest wins (`'current'`) and the rest are
  `'superseded'`; when any one is missing (most commonly an edge written before this existed),
  it falls back to `'majority'`/`'minority'` by mention count. The response's `timestamp_basis`
  field (`'recency'` or `'mention_count'`) reports which rule actually decided it, rather than
  leaving that silent.

Optional `entity_schema` (same declared `{TypeName: {fields: {field: {type, required?, values?}}}}`
shape as `knowledge_graph_builder`'s own `extract.entity_schema`): validates `capture_triple`'s
`subject_fields`/`object_fields` and persists them onto the node (networkx: per-key merge, never
clobbers an already-persisted field; neo4j/falkordb: simpler whole-blob "first write wins", same
simplification `write_graph` uses for that path). Two more real, documented limitations on top of
the two above: this component's `entity_schema` is configured INDEPENDENTLY from
`knowledge_graph_builder`'s own -- there is no shared source of truth between the batch pipeline
and live captures, keep them in sync by hand; and there is no conflict detection for field VALUES
the way `detect_conflicts` handles disagreeing triple objects -- a capture providing a different
value for an already-persisted field key is silently ignored (first write wins), never flagged.

Same dual-mode shape as `knowledge_graph_search_server`:
  1. An importable `KnowledgeGraphCaptureResource` (graph-store I/O duplicated here from
     `knowledge_graph_builder`'s own write_graph helpers -- not imported across components, this
     repo's standalone-component convention) registered under `resource_key`.
  2. A self-contained stdio MCP server: `python -m <dotted.path.to.this.module>`.
`mcp_server_resource_key`, if set, ALSO registers a stdio MCP-server-shaped resource (same
convention as `knowledge_graph_search_server`'s own `mcp_server_resource_key`).

Backends: `provider='networkx'` (a local JSON file, read-modify-written on every call) or `'neo4j'`/
`'falkordb'` (a live `MERGE`/`SET` Cypher write per call). `provider='sql_tables'` is refused at
component-build time -- a live conversational write doesn't fit `knowledge_graph_builder`'s
warehouse-native SQL execution mode the way batch reads do.

Always emits one small inspection asset (`inspection_asset_name`), tagged
`dagster-community/knowledge-graph-capture`, mirroring `knowledge_graph_search_server`'s own
inspection-asset precedent.

A second MCP tool, `capture_text(text, lens?, min_confidence?, source?)`, closes what used to be
the one real gap against comparable products: live, single-call structuring. Raw
text in, the SAME LLM extraction `knowledge_graph_builder`'s batch `extract` op uses (duplicated
here, this repo's convention), one or more triples out, each written via `capture_triple` (so
entity_schema/lens/closed_vocabulary/auto_discover all apply identically -- not reimplemented).
Requires `model` (a litellm model string) to be configured. Same exact-match-only entity
resolution limitation as `capture_triple` -- there is still no `resolve` step at capture time.

`lenses` (`{lens_name: [entity_schema type keys it includes]}`, validated at build time -- every
listed type must be a declared `entity_schema` key) narrows which types a given call may use,
without creating a second ontology: "one ontology, many lenses." Pass `lens` to `capture_triple`
or `capture_text` to activate one; it always behaves as closed_vocabulary over just that lens's
subset, regardless of this server's own `closed_vocabulary` setting.

`auto_discover` (bool, default off) runs after every successful capture, for whichever of
subject/object was BRAND-NEW in that call (a pure new-relationship-between-two-already-known-
entities capture has nothing new to seed candidate search from, so it's skipped): two candidate
channels (embedding similarity against every other node's name; shared 1-hop-neighbor overlap),
admitted by a per-call z-score standardized against only THAT call's own candidate pool -- never
a globally-fit/calibrated probability, and nothing is persisted across calls. This is a deliberate
choice, not an oversight: a comparable product built and later publicly retired an
isotonic-regression-calibrated version of this exact admission policy after finding passive labels
(silence treated as implicit approval, an explicit human reject being rare) structurally cannot
calibrate anything -- every fit degenerated to predicting near-certainty for any well-scoring
candidate, because there were almost never real negative examples above the link threshold. Their
own replay data showed the simpler per-call relative z-score performs BETTER. Admitted candidates
get a neutral, untyped `relates_to` edge (`method='auto-discovered'`) -- never a typed discourse
relation; call `capture_triple` directly for that. A candidate already directly connected to the
new node by any edge is skipped (path-redundancy guard). The neo4j/falkordb path re-embeds every
existing node's name on every call to compute the embedding channel -- fine for a small graph, a
real cost at scale, documented, not optimized in this build.
"""
import contextlib
import hashlib
import json
import logging
import os
import re
import sys
from datetime import datetime, timezone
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


# BEGIN knowledge-graph-store core (duplicated from knowledge_graph_builder's own write_graph
# helpers -- this repo's standalone-component convention, not imported across components)
def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _normalize_entity_key(name: str) -> str:
    return "".join(ch for ch in str(name).lower() if ch.isalnum())


# BEGIN embed-helpers (keep byte-identical across files -- see tests/test_knowledge_graph_helpers_drift.py)
def _embed_texts(texts: List[str], provider: str, model: Optional[str], api_key_env_var: Optional[str],
                 login: Optional[dict] = None) -> List[List[float]]:
    """login: the api_key and api_base of a model connection, used instead of api_key_env_var."""
    if provider == "sentence_transformers":
        from sentence_transformers import SentenceTransformer
        return SentenceTransformer(model or "all-MiniLM-L6-v2").encode(texts, normalize_embeddings=True, show_progress_bar=False).tolist()
    if provider == "openai":
        import openai
        client = openai.OpenAI(api_key=login["api_key"], base_url=login.get("api_base")) if login else openai.OpenAI(
            api_key=os.environ.get(api_key_env_var or "OPENAI_API_KEY"))
        resp = client.embeddings.create(model=model or "text-embedding-3-small", input=texts)
        return [d.embedding for d in resp.data]
    if provider == "cohere":
        import cohere
        client = cohere.Client(api_key=login["api_key"] if login else os.environ.get(api_key_env_var or "COHERE_API_KEY"))
        resp = client.embed(texts=texts, model=model or "embed-english-v3.0", input_type="clustering")
        return list(resp.embeddings)
    if provider == "litellm":
        import litellm
        login = login or {"api_key": os.environ.get(api_key_env_var) if api_key_env_var else None}
        resp = litellm.embedding(model=model or "text-embedding-3-small", input=texts, **login)
        return [d["embedding"] for d in resp.data]
    if provider == "voyage":
        import json as _json
        import urllib.request as _urlreq
        _out: List[List[float]] = []
        for _i in range(0, len(texts), 128):
            _req = _urlreq.Request("https://api.voyageai.com/v1/embeddings", data=_json.dumps({"input": texts[_i:_i + 128], "model": model or "voyage-4"}).encode("utf-8"),
                                   headers={"Content-Type": "application/json", "Authorization": "Bearer " + (login["api_key"] if login else os.environ.get(api_key_env_var or "VOYAGE_API_KEY", ""))})
            with _urlreq.urlopen(_req, timeout=120) as _resp:
                _out.extend(d["embedding"] for d in sorted(_json.loads(_resp.read())["data"], key=lambda d: d["index"]))
        return _out
    raise ValueError(f"resolve op: unsupported embed_provider {provider!r}. Valid: sentence_transformers, openai, cohere, litellm, voyage.")
# END embed-helpers


# BEGIN cosine-helper (keep byte-identical across files -- see tests/test_knowledge_graph_helpers_drift.py)
def _cosine(a: List[float], b: List[float]) -> float:
    import math
    dot = sum(x * y for x, y in zip(a, b))
    na, nb = math.sqrt(sum(x * x for x in a)) or 1.0, math.sqrt(sum(y * y for y in b)) or 1.0
    return dot / (na * nb)
# END cosine-helper


def _resolve_canonical_name(
    name: str, type_: Optional[str], candidate_names: List[str], candidate_types: Dict[str, Optional[str]],
    threshold: Optional[float], embed_provider: str, embed_model: Optional[str], embed_api_key_env_var: Optional[str],
    max_entities: int,
) -> str:
    """Returns `name` unchanged if embedding-based resolution is off, over the size cap, or finds
    no match above `threshold` -- otherwise returns the existing candidate name it resolves to.
    Only compares within the same type bucket (mirroring knowledge_graph_builder's `resolve` op),
    and only among names that do NOT already exactly match (an exact match is handled earlier,
    for free, by the caller -- this is strictly the "didn't match exactly" fallback)."""
    if threshold is None:
        return name
    bucket = [c for c in candidate_names if candidate_types.get(c) == type_ and _normalize_entity_key(c) != _normalize_entity_key(name)]
    if not bucket:
        return name
    if len(bucket) > max_entities:
        logging.getLogger(__name__).warning(
            f"embedding-based entity resolution: {len(bucket)} same-type candidates exceeds "
            f"max_entities_for_embedding_resolve={max_entities}; falling back to exact-match-only for this capture."
        )
        return name
    vectors = _embed_texts([name] + bucket, embed_provider, embed_model, embed_api_key_env_var)
    name_vec, bucket_vecs = vectors[0], vectors[1:]
    scores = [(c, _cosine(name_vec, v)) for c, v in zip(bucket, bucket_vecs)]
    best_name, best_score = max(scores, key=lambda kv: kv[1])
    return best_name if best_score >= threshold else name


def _build_networkx_graph(path: str):
    import networkx as nx
    if not os.path.exists(path):
        return nx.MultiDiGraph()
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    return nx.node_link_graph(data, directed=True, multigraph=True, edges="edges")


def _save_networkx_graph(g, path: str) -> None:
    import networkx as nx
    data = nx.node_link_data(g, edges="edges")
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f)


def _build_neo4j_driver(uri: str, username: Optional[str], password: Optional[str]):
    from neo4j import GraphDatabase
    auth = (username, password) if username else None
    return GraphDatabase.driver(uri, auth=auth)


def _build_falkordb_graph(host: str, port: int, username: Optional[str], password: Optional[str], graph_name: str):
    from falkordb import FalkorDB
    db = FalkorDB(host=host, port=port, username=username, password=password)
    return db.select_graph(graph_name)


def _run_graph_query(provider: str, cfg: dict, query: str, params: dict) -> List[Dict[str, Any]]:
    """Write-capable (not read-only) -- a capture call needs MERGE/SET, unlike
    knowledge_graph_search_server's own read-only copy of this same helper.

    'memgraph' and 'arcadedb' are NOT separate drivers -- both speak the Bolt protocol and
    plain openCypher through this exact same `neo4j` Python package, confirmed live this
    session against real `memgraph/memgraph` and `arcadedata/arcadedb` Docker images (every
    Cypher shape this file emits -- MERGE/MATCH/OPTIONAL MATCH, inline relationship property
    filters, ON CREATE/ON MATCH SET, list- and JSON-string-valued properties -- round-tripped
    correctly against both, unmodified). The one real difference is the `database` default:
    Memgraph is single-database and REJECTS a named database argument entirely (confirmed:
    `session(database="neo4j")` raises "Tried to retrieve an unknown database" against a real
    Memgraph instance) -- `database` must be omitted/None for memgraph. ArcadeDB does not
    auto-provision a default database the way Neo4j does -- `database` must name a database
    you already created (e.g. via ArcadeDB's own HTTP API, `POST /api/v1/server` with
    `{"command": "create database <name>"}`) before this can connect to it."""
    if provider in ("neo4j", "memgraph", "arcadedb"):
        uri = cfg.get("uri")
        if not uri:
            raise ValueError(f"KnowledgeGraphCapture: provider={provider!r} requires `uri`.")
        username = os.environ.get(cfg["username_env_var"]) if cfg.get("username_env_var") else None
        password = os.environ.get(cfg["password_env_var"]) if cfg.get("password_env_var") else None
        driver = _build_neo4j_driver(uri, username, password)
        configured_db = cfg.get("database")
        if provider == "memgraph":
            # Confirmed live: Memgraph rejects ANY named database, including the shared "neo4j"
            # field default -- the only valid value is None. A user who explicitly set something
            # else gets a clear error instead of a confusing live failure from the driver.
            if configured_db and configured_db != "neo4j":
                raise ValueError(f"KnowledgeGraphCapture: provider='memgraph' does not support a named `database` ({configured_db!r} given) -- Memgraph is single-database; leave `database` unset.")
            database = None
        elif provider == "arcadedb":
            if not configured_db or configured_db == "neo4j":
                raise ValueError("KnowledgeGraphCapture: provider='arcadedb' requires `database` -- ArcadeDB does not auto-provision a default database; create one first (e.g. via its HTTP API) and name it here.")
            database = configured_db
        else:
            database = configured_db or "neo4j"
        try:
            with driver.session(database=database) as session:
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


def _check_required_env_var(var_name: Optional[str], *, label: str) -> None:
    if var_name and not os.environ.get(var_name):
        raise ValueError(
            f"KnowledgeGraphCapture: {label} env var {var_name!r} is not set in this process's "
            "environment. If this is a stdio MCP server, confirm it's listed in "
            "live_env_passthrough so its value is copied in from the spawning process at run time."
        )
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


# Duplicated from knowledge_graph_builder's own _validate_entity_fields -- this repo's
# standalone-component convention, not imported across components.
# BEGIN entity_schema-validation (keep byte-identical across files -- see tests/test_knowledge_graph_helpers_drift.py)
def _validate_entity_fields(
    entity_type: Optional[str], raw_fields: Optional[dict], entity_schema: Optional[Dict[str, Any]],
) -> Tuple[Dict[str, Any], List[str]]:
    """Validates raw_fields against entity_schema[entity_type]['fields'] (a no-op, ({}, []), when
    entity_type isn't a declared key -- closed_vocabulary handles "undeclared type" separately).
    A declared field missing from raw_fields is a violation only if required=True. A field in
    raw_fields but NOT declared for this type is silently dropped, not a violation -- the schema
    is authoritative for what gets persisted, not a permissive passthrough."""
    if not entity_schema or not entity_type or entity_type not in entity_schema:
        return {}, []
    declared = (entity_schema.get(entity_type) or {}).get("fields") or {}
    raw_fields = raw_fields if isinstance(raw_fields, dict) else {}
    cleaned: Dict[str, Any] = {}
    violations: List[str] = []
    for field_name, spec in declared.items():
        spec = spec or {}
        ftype = spec.get("type", "string")
        if field_name not in raw_fields or raw_fields[field_name] is None:
            if spec.get("required"):
                violations.append(f"{entity_type}.{field_name}: required field missing")
            continue
        value = raw_fields[field_name]
        if ftype == "string":
            if not isinstance(value, str):
                violations.append(f"{entity_type}.{field_name}: expected string, got {type(value).__name__}")
                continue
            cleaned[field_name] = value
        elif ftype == "number":
            if isinstance(value, bool):
                violations.append(f"{entity_type}.{field_name}: expected number, got bool")
                continue
            if isinstance(value, (int, float)):
                cleaned[field_name] = value
            elif isinstance(value, str):
                try:
                    cleaned[field_name] = float(value) if "." in value else int(value)
                except ValueError:
                    violations.append(f"{entity_type}.{field_name}: expected number, got {value!r}")
                    continue
            else:
                violations.append(f"{entity_type}.{field_name}: expected number, got {type(value).__name__}")
                continue
        elif ftype == "boolean":
            if isinstance(value, bool):
                cleaned[field_name] = value
            elif isinstance(value, str) and value.strip().lower() in ("true", "false"):
                cleaned[field_name] = value.strip().lower() == "true"
            else:
                violations.append(f"{entity_type}.{field_name}: expected boolean, got {value!r}")
                continue
        elif ftype == "enum":
            values = spec.get("values") or []
            if value not in values:
                violations.append(f"{entity_type}.{field_name}: {value!r} not in declared enum values {values!r}")
                continue
            cleaned[field_name] = value
        else:
            violations.append(f"{entity_type}.{field_name}: unsupported declared field type {ftype!r} (must be string/number/boolean/enum)")
            continue
    return cleaned, violations
# END entity_schema-validation


# Duplicated from knowledge_graph_builder's own extract-op machinery -- this repo's
# standalone-component convention, not imported across components. Powers capture_text's
# live, single-call structuring (raw text -> triples), the one piece this server didn't have
# until this build: knowledge_graph_builder's batch `extract` op was the only place real LLM
# extraction happened, and only over a scheduled document corpus, never inline in one call.
def _extract_json_block(text: str) -> Any:
    text = (text or "").strip()
    try:
        return json.loads(text)
    except Exception:
        pass
    m = re.search(r"```(?:json)?\s*(.*?)```", text, re.DOTALL)
    if m:
        return json.loads(m.group(1).strip())
    raise ValueError(f"no valid JSON found in text: {text[:200]!r}")


_STOPWORD_ENTITY_BLOCKLIST = {
    "i", "you", "he", "she", "it", "we", "they", "me", "him", "her", "us", "them",
    "this", "that", "these", "those", "who", "whom", "which", "what",
    "a", "an", "the", "some", "any", "no", "all", "each", "every", "either", "neither",
    "my", "your", "his", "its", "our", "their", "mine", "yours", "ours", "theirs",
    "here", "there", "something", "someone", "anything", "anyone", "nothing", "everything",
}


def _entity_text_is_noisy(text: Optional[str], min_entity_chars: int) -> bool:
    stripped = (text or "").strip()
    if not stripped:
        return True
    if not any(c.isalpha() for c in stripped):
        return True
    if len(stripped) < min_entity_chars:
        return True
    return stripped.lower() in _STOPWORD_ENTITY_BLOCKLIST


_EXTRACT_PROMPT_TEMPLATE = """Extract factual relationship triples from the text below. Return ONLY a \
JSON array, no prose, no markdown fence. Each element: {{"subject": str, "subject_type": str, \
"relation": str, "object": str, "object_type": str, "confidence": float between 0 and 1, \
"evidence": a short verbatim quote from the text supporting this triple}}.
{entity_hint}{relation_hint}{schema_hint}
If nothing qualifies, return [].

Text:
\"\"\"
{text}
\"\"\""""

_ENTITY_SCHEMA_HINT_TEMPLATE = """
This text may also describe entities of these declared types, each with declared fields. For \
every subject/object whose type matches one of these, ALSO return "subject_fields"/"object_fields" \
(JSON objects) with values for any of that type's fields you find evidence for in the text -- \
omit a field entirely (don't guess) if the text doesn't support a value for it. Entities of other \
types need no subject_fields/object_fields (use {{}} or omit).

Declared types and fields:
{schema_description}"""


def _describe_entity_schema(entity_schema: Dict[str, Dict[str, Any]]) -> str:
    lines = []
    for etype, spec in (entity_schema or {}).items():
        fields = (spec or {}).get("fields") or {}
        field_descs = []
        for fname, fspec in fields.items():
            fspec = fspec or {}
            ftype = fspec.get("type", "string")
            bits = [f"enum: {', '.join(str(v) for v in fspec['values'])}"] if ftype == "enum" and fspec.get("values") else [ftype]
            if fspec.get("required"):
                bits.append("required")
            field_descs.append(f"{fname} ({', '.join(bits)})")
        lines.append(f"- {etype}: {', '.join(field_descs) if field_descs else '(no fields declared)'}")
    return "\n".join(lines)


def _extract_llm_call(text: str, *, model: str, api_key_env_var: Optional[str], entity_types: Optional[List[str]],
                       relation_types: Optional[List[str]], entity_schema: Optional[Dict[str, Any]] = None,
                       temperature: float = 0.0) -> List[Dict[str, Any]]:
    import litellm
    entity_hint = f"\nUse only these entity types (or 'OTHER' if none fit): {entity_types}." if entity_types else ""
    relation_hint = f"\nUse only these relation types (or your own short verb-phrase if none fit): {relation_types}." if relation_types else ""
    schema_hint = _ENTITY_SCHEMA_HINT_TEMPLATE.format(schema_description=_describe_entity_schema(entity_schema)) if entity_schema else ""
    prompt = _EXTRACT_PROMPT_TEMPLATE.format(entity_hint=entity_hint, relation_hint=relation_hint, schema_hint=schema_hint, text=text)
    api_key = os.environ.get(api_key_env_var) if api_key_env_var else None
    resp = litellm.completion(
        model=model, messages=[{"role": "user", "content": prompt}], api_key=api_key, temperature=temperature,
        drop_params=True,  # the newest Claude models take no temperature
    )
    content = resp.choices[0].message.content or "[]"
    parsed = _extract_json_block(content)
    if not isinstance(parsed, list):
        raise ValueError(f"capture_text (llm): model did not return a JSON array: {content[:200]!r}")
    return parsed


# Duplicated from knowledge_graph_builder's own resolve-op embedding helper -- powers
# auto-discovery's embedding-similarity candidate channel.
def _embed_texts(texts: List[str], provider: str, model: Optional[str], api_key_env_var: Optional[str]) -> List[List[float]]:
    if provider == "sentence_transformers":
        from sentence_transformers import SentenceTransformer
        return SentenceTransformer(model or "all-MiniLM-L6-v2").encode(texts, normalize_embeddings=True, show_progress_bar=False).tolist()
    if provider == "openai":
        import openai
        client = openai.OpenAI(api_key=os.environ.get(api_key_env_var or "OPENAI_API_KEY"))
        resp = client.embeddings.create(model=model or "text-embedding-3-small", input=texts)
        return [d.embedding for d in resp.data]
    if provider == "cohere":
        import cohere
        client = cohere.Client(api_key=os.environ.get(api_key_env_var or "COHERE_API_KEY"))
        resp = client.embed(texts=texts, model=model or "embed-english-v3.0", input_type="clustering")
        return list(resp.embeddings)
    if provider == "litellm":
        import litellm
        api_key = os.environ.get(api_key_env_var) if api_key_env_var else None
        resp = litellm.embedding(model=model or "text-embedding-3-small", input=texts, api_key=api_key)
        return [d["embedding"] for d in resp.data]
    if provider == "voyage":
        import json as _json
        import urllib.request as _urlreq
        _out: List[List[float]] = []
        for _i in range(0, len(texts), 128):
            _req = _urlreq.Request("https://api.voyageai.com/v1/embeddings", data=_json.dumps({"input": texts[_i:_i + 128], "model": model or "voyage-4"}).encode("utf-8"),
                                   headers={"Content-Type": "application/json", "Authorization": "Bearer " + os.environ.get(api_key_env_var or "VOYAGE_API_KEY", "")})
            with _urlreq.urlopen(_req, timeout=120) as _resp:
                _out.extend(d["embedding"] for d in sorted(_json.loads(_resp.read())["data"], key=lambda d: d["index"]))
        return _out
    raise ValueError(f"auto_discover: unsupported embed_provider {provider!r}. Valid: sentence_transformers, openai, cohere, litellm, voyage.")


def _cosine(a: List[float], b: List[float]) -> float:
    import math
    dot = sum(x * y for x, y in zip(a, b))
    na, nb = math.sqrt(sum(x * x for x in a)) or 1.0, math.sqrt(sum(y * y for y in b)) or 1.0
    return dot / (na * nb)


def _zscores(raw_scores: Dict[str, float]) -> Dict[str, float]:
    """Standardizes each candidate's raw score against the MEAN/POPULATION-STDEV of only this
    one call's own candidate pool -- never a globally-fit model, nothing persisted across
    calls. This is deliberately the simpler of two designs we considered: a comparable product's
    own public postmortem on an isotonic-regression-calibrated admission policy found it had to be
    retired after months in production, because passive labels (silence = implicit yes, an
    explicit human reject is rare) can't produce real negative examples above the link
    threshold -- every fit degenerated to predicting probability 1.0 for anything that scored
    well. They replaced it with exactly this -- a per-call relative z-score against the
    call's own pool -- and their own replay data showed it performs BETTER (higher precision,
    far fewer links) than the calibrated version it replaced. A pool of fewer than 2 candidates,
    or one with zero variance, has no meaningful "background" to stand out from -- every member
    standardizes to z=0."""
    if len(raw_scores) < 2:
        return {k: 0.0 for k in raw_scores}
    values = list(raw_scores.values())
    mean = sum(values) / len(values)
    variance = sum((v - mean) ** 2 for v in values) / len(values)
    if variance <= 0:
        return {k: 0.0 for k in raw_scores}
    stdev = variance ** 0.5
    return {k: (v - mean) / stdev for k, v in raw_scores.items()}


def _resolve_entity_schema_for_lens(
    entity_schema: Optional[Dict[str, Any]], lenses: Optional[Dict[str, List[str]]], lens: Optional[str],
) -> Dict[str, Any]:
    """A lens is a NARROWER VIEW over the one shared entity_schema, never a separate ontology --
    same "one ontology, many lenses" principle a comparable product documents. When
    `lens` is given, this ALWAYS behaves as closed_vocabulary over just that lens's declared
    type subset, regardless of this server's own closed_vocabulary setting: "what the AI is
    allowed to find is governed by the active lens" only means something if an out-of-lens type
    is actually rejected, not merely unused."""
    if not entity_schema:
        raise ValueError("a `lens` requires `entity_schema` to be configured on this server.")
    if not lenses or lens not in lenses:
        raise ValueError(f"lens {lens!r} is not a declared key in this server's `lenses`.")
    allowed = set(lenses[lens])
    return {t: spec for t, spec in entity_schema.items() if t in allowed}


def _parse_iso_ts(value: Optional[str]) -> Optional[datetime]:
    """Stdlib-only ISO-8601 parse (no pandas dependency in this component) -- every timestamp
    this repo writes comes from `datetime(...).isoformat()`, which `fromisoformat` always
    accepts on Python >= 3.10 (this repo's floor). Returns None for anything else instead of
    raising, since a malformed/foreign value should degrade to the mention_count fallback."""
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None


def _conflict_statuses(counts: Dict[str, int], latest_ts: Optional[Dict[str, str]] = None) -> Tuple[Dict[str, str], str]:
    """Same majority/minority/sole decision rule as knowledge_graph_builder's own
    `_do_detect_conflicts` -- the highest total mention_count wins. When `latest_ts` has a
    (parseable) timestamp for EVERY object in `counts`, uses recency instead -- the newest wins
    ('current'), the rest are 'superseded' -- returning `timestamp_basis='recency'`. Falls back
    to mention-count ('majority'/'minority', `timestamp_basis='mention_count'`) when any object
    in the group is missing a timestamp (e.g. an edge written before per-mention timestamps
    existed) -- this basis is reported in the caller's response rather than silently chosen."""
    if len(counts) <= 1:
        return {o: "sole" for o in counts}, "n/a"
    if latest_ts:
        parsed = {o: _parse_iso_ts(latest_ts.get(o)) for o in counts}
        if all(v is not None for v in parsed.values()):
            winner = max(parsed, key=lambda o: parsed[o])
            return {o: ("current" if o == winner else "superseded") for o in counts}, "recency"
    winner = max(counts, key=lambda o: counts[o])
    return {o: ("majority" if o == winner else "minority") for o in counts}, "mention_count"


def _competing_objects(counts: Dict[str, int], statuses: Dict[str, str], for_object: str) -> List[Dict[str, Any]]:
    return [
        {"object": o, "mention_count": c, "status": statuses[o]}
        for o, c in counts.items() if o != for_object
    ]


class KnowledgeGraphCaptureResource(dg.ConfigurableResource):
    """Writes a single triple into a knowledge graph built by KnowledgeGraphBuilderComponent.
    Unlike KnowledgeGraphSearchResource (read-only, caches a networkx graph in memory at first
    use for performance), every `capture_triple` call reloads the graph fresh -- see the module
    docstring's "no in-memory cache" note."""

    provider: Literal["networkx", "postgres", "neo4j", "falkordb", "memgraph", "arcadedb"] = Field(default="networkx", description="Graph store to write into. 'postgres' writes the two tables knowledge_graph_builder's write_graph provider='postgres' uses (<table_prefix>_nodes/_edges), each capture read-modify-written in one locked transaction. 'memgraph'/'arcadedb' both speak Bolt+Cypher through the same neo4j driver as 'neo4j' -- confirmed live this session, same connection fields apply. 'sql_tables' is not supported -- see module docstring.")
    path: Optional[str] = Field(default=None, description="networkx only: local JSON file path (same file KnowledgeGraphBuilderComponent's write_graph step wrote).")
    uri: Optional[str] = Field(default=None, description="neo4j only: bolt/neo4j connection URI.")
    username_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the password.", json_schema_extra={"ui:widget": "env_var"})
    database: str = Field(default="neo4j", description="neo4j/memgraph/arcadedb: database name. Memgraph REJECTS any named database -- leave this at its default; arcadedb requires naming a database you already created (it has no default database).")
    host: str = Field(default="localhost", description="falkordb only: Redis host.")
    port: int = Field(default=6379, description="falkordb only: Redis port.")
    graph_name: str = Field(default="knowledge_graph", description="neo4j/falkordb: the `graph` tag / FalkorDB graph key the builder wrote under. networkx: only used to name the default file path when `path` is unset.")
    url_env_var: Optional[str] = Field(default=None, description="postgres only: env var holding the Postgres URL (default DATABASE_URL). Same value as the builder's write_graph step.", json_schema_extra={"ui:widget": "env_var"})
    table_prefix: Optional[str] = Field(default=None, description="postgres only: the builder's write_graph table_prefix (<table_prefix>_nodes/_edges; default knowledge_graph; may be schema-qualified).")
    entity_schema: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Declared {TypeName: {fields: {field: {type, required?, values?}}}} schema, same shape "
            "as knowledge_graph_builder's extract.entity_schema -- configured INDEPENDENTLY here, "
            "not shared with the batch pipeline; keep both in sync by hand for consistent "
            "enforcement. Validates subject_fields/object_fields passed to capture_triple."
        ),
    )
    closed_vocabulary: bool = Field(
        default=False,
        description="Requires entity_schema. Rejects (returns {error: ...}, writes nothing) a capture whose subject_type or object_type isn't a declared entity_schema key.",
    )
    on_invalid_field: Literal["drop_field", "drop_entity", "fail"] = Field(
        default="drop_field",
        description=(
            "Governs a subject_fields/object_fields validation failure against entity_schema: "
            "'drop_field' (default, captures the triple, drops just the bad field), 'drop_entity' "
            "or 'fail' (both reject the capture entirely -- returns {error: ...}, writes nothing; "
            "'drop_entity' has no batch-equivalent meaning here since a capture is always exactly "
            "one triple, unlike knowledge_graph_builder's extract where it drops one triple out of "
            "many)."
        ),
    )
    lenses: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description=(
            "{lens_name: [entity_schema type keys it includes]}. A lens narrows which of the "
            "one shared entity_schema's types a given capture_triple/capture_text call may use -- "
            "it is never a separate ontology. Every type name listed must be a declared "
            "entity_schema key (validated at component build time)."
        ),
    )
    model: Optional[str] = Field(default=None, description="capture_text only: litellm model string for live extraction. Required to use capture_text.")
    api_key_env_var: Optional[str] = Field(default=None, description="capture_text only: env var holding the model's API key.", json_schema_extra={"ui:widget": "env_var"})
    entity_types: Optional[List[str]] = Field(default=None, description="capture_text only: closed-vocabulary hint for the extractor (same meaning as knowledge_graph_builder's extract.entity_types).")
    relation_types: Optional[List[str]] = Field(default=None, description="capture_text only: closed-vocabulary hint for the extractor (same meaning as knowledge_graph_builder's extract.relation_types).")
    entity_filter: Literal["basic", "none"] = Field(default="basic", description="capture_text only: 'basic' drops noisy entities (pronouns, stopwords, empty/too-short text) before writing, same rule as knowledge_graph_builder's own extract.entity_filter.")
    min_entity_chars: int = Field(default=3, description="capture_text only, entity_filter='basic': minimum entity text length.")
    min_confidence: float = Field(default=0.0, description="capture_text only: drops an extracted triple whose own reported confidence is below this (a per-call min_confidence argument overrides this default).")
    auto_discover: bool = Field(
        default=False,
        description=(
            "When true, every successful capture_triple/capture_text call also runs auto-discovery: "
            "look for EXISTING, DIFFERENT nodes worth linking to (not duplicates -- that's entity "
            "resolution, which this component doesn't do beyond exact-match; auto-discovery finds "
            "genuinely distinct-but-related nodes) for whichever of subject/object was brand-new "
            "in this call (a pure new-relationship-between-two-already-known-entities call has "
            "nothing new to seed candidate search from, so it's skipped). Writes a neutral, untyped "
            "'relates_to' edge (method='auto-discovered') for admitted candidates -- never a typed "
            "discourse relation; an agent that wants a specific relationship should call "
            "capture_triple directly instead."
        ),
    )
    embed_provider: Literal["sentence_transformers", "openai", "cohere", "litellm", "voyage"] = Field(default="sentence_transformers", description="auto_discover and/or embedding_similarity_threshold: embedding provider, shared by both features.")
    embed_model: Optional[str] = Field(default=None, description="auto_discover and/or embedding_similarity_threshold: embedding model name (provider-specific default if unset).")
    embed_api_key_env_var: Optional[str] = Field(default=None, description="auto_discover and/or embedding_similarity_threshold: env var holding the embedding provider's API key.", json_schema_extra={"ui:widget": "env_var"})
    embedding_similarity_threshold: Optional[float] = Field(
        default=None,
        description=(
            "Off by default (exact-string-match-only entity resolution, same as today). When set, "
            "an incoming subject/object that does NOT exactly match an existing node is compared by "
            "embedding similarity (same embed_provider/embed_model/embed_api_key_env_var as "
            "auto_discover, and the same cosine-similarity mechanism knowledge_graph_builder's own "
            "`resolve` op uses) against existing nodes of the SAME type, and merged into the "
            "best-matching one if its score clears this threshold -- the as-captured name is kept "
            "as an alias of the resolved canonical node. This re-embeds the candidate pool on every "
            "qualifying call with no cross-call cache -- a real latency/cost tradeoff for opting in, "
            "not something to enable by default on a large graph."
        ),
    )
    max_entities_for_embedding_resolve: int = Field(default=500, description="embedding_similarity_threshold only: skip the embedding comparison (fall back to exact-match, with a logged warning) when the same-type candidate pool exceeds this size -- same safety-valve purpose as knowledge_graph_builder's own resolve op field of this name.")
    auto_link_min_similarity: float = Field(default=0.65, description="auto_discover only: minimum cosine similarity for a node to even become an embedding-channel candidate.")
    auto_link_candidate_pool: int = Field(default=60, description="auto_discover only: max candidates considered from the embedding channel.")
    auto_link_z_min: float = Field(
        default=1.75,
        description=(
            "auto_discover only: a candidate links only if its score standardizes to at least this "
            "many standard deviations above this ONE call's own candidate pool mean -- a relative, "
            "per-call z-score, never a globally-fit/calibrated probability. See _zscores' own "
            "docstring for why: a comparable product built and then retired an isotonic-"
            "regression-calibrated version of this exact admission policy after finding passive "
            "labels (silence treated as implicit approval) can't produce real negative examples, so "
            "every calibration fit degenerated to predicting near-certainty for anything that scored "
            "well. Their own replay data showed the simpler z-score approach performs better."
        ),
    )
    auto_link_max_links: int = Field(default=10, description="auto_discover only: hard cap on admitted links per call, best z-score first.")
    auto_link_suggest_threshold: float = Field(default=0.65, description="auto_discover only: raw score (not z-score) floor for a candidate to appear in the response's suggested_links list when it didn't clear auto_link_z_min -- never written as an edge, just returned for a human/agent to decide.")

    def _cfg(self) -> dict:
        return {
            "path": self.path, "uri": self.uri, "username_env_var": self.username_env_var,
            "password_env_var": self.password_env_var, "database": self.database,
            "host": self.host, "port": self.port, "graph_name": self.graph_name,
        }

    def _load_store_graph(self):
        """networkx/postgres: the current graph, read fresh (read-only)."""
        if self.provider == "postgres":
            return _pg_graph_load({"url_env_var": self.url_env_var, "table_prefix": self.table_prefix}, self.graph_name)
        return _build_networkx_graph(self.path or f"./{self.graph_name}.json")

    @contextlib.contextmanager
    def _store_session(self):
        """networkx/postgres read-modify-write: yields the current graph and persists it on clean
        exit. postgres does both in one transaction under an advisory lock, so a capture racing a
        builder run (or another capture) can't drop either one's writes."""
        if self.provider == "postgres":
            with _pg_graph_session({"url_env_var": self.url_env_var, "table_prefix": self.table_prefix}, self.graph_name) as g:
                yield g
            return
        path = self.path or f"./{self.graph_name}.json"
        g = _build_networkx_graph(path)
        yield g
        _save_networkx_graph(g, path)

    def capture_triple(
        self, subject: str, relation: str, object: str,
        subject_type: Optional[str] = None, object_type: Optional[str] = None,
        confidence: Optional[float] = None, evidence: Optional[str] = None, source: Optional[str] = None,
        subject_fields: Optional[dict] = None, object_fields: Optional[dict] = None,
        lens: Optional[str] = None, valid_at: Optional[str] = None,
    ) -> dict:
        if not subject or not relation or not object:
            return {"error": "capture_triple: subject, relation, and object are all required and must be non-empty."}
        if valid_at is not None and _parse_iso_ts(valid_at) is None:
            return {"error": f"capture_triple: valid_at={valid_at!r} is not a parseable ISO-8601 timestamp."}
        effective_schema = self.entity_schema
        force_closed_vocab = self.closed_vocabulary
        if lens is not None:
            try:
                effective_schema = _resolve_entity_schema_for_lens(self.entity_schema, self.lenses, lens)
            except ValueError as e:
                return {"error": f"capture_triple: {e}"}
            force_closed_vocab = True
        cleaned_subject_fields: Optional[Dict[str, Any]] = None
        cleaned_object_fields: Optional[Dict[str, Any]] = None
        if effective_schema:
            if force_closed_vocab and (subject_type not in effective_schema or object_type not in effective_schema):
                reason = f"lens {lens!r}" if lens is not None else "closed_vocabulary=True"
                return {"error": f"capture_triple: {reason} requires both subject_type ({subject_type!r}) and object_type ({object_type!r}) to be declared types."}
            cleaned_s, violations_s = _validate_entity_fields(subject_type, subject_fields, effective_schema)
            cleaned_o, violations_o = _validate_entity_fields(object_type, object_fields, effective_schema)
            violations = violations_s + violations_o
            if violations:
                if self.on_invalid_field in ("drop_entity", "fail"):
                    return {"error": f"capture_triple: entity_schema violation(s): {violations}"}
                # 'drop_field' (default): keep going -- cleaned_s/cleaned_o already have the bad field(s) stripped
            cleaned_subject_fields = cleaned_s or None
            cleaned_object_fields = cleaned_o or None
        if self.provider in ("networkx", "postgres"):
            result = self._capture_networkx(subject, relation, object, subject_type, object_type, confidence, evidence, source, cleaned_subject_fields, cleaned_object_fields, valid_at)
        else:
            result = self._capture_graph_query(subject, relation, object, subject_type, object_type, confidence, evidence, source, cleaned_subject_fields, cleaned_object_fields, valid_at)
        new_node_names = result.pop("_new_node_names", [])
        if "error" in result:
            return result
        if self.auto_discover:
            type_by_name = {subject: subject_type, object: object_type}
            result["auto_discovery"] = {
                name: self._run_auto_discovery(name, type_by_name.get(name)) for name in new_node_names
            }
        return result

    def _capture_networkx(self, subject, relation, object_, subject_type, object_type, confidence, evidence, source,
                           subject_fields=None, object_fields=None, valid_at=None) -> dict:
        with self._store_session() as g:

            raw_subject, raw_object = subject, object_
            if self.embedding_similarity_threshold is not None:
                all_names = list(g.nodes())
                types_by_name = {n: g.nodes[n].get("type") for n in all_names}
                if not g.has_node(subject):
                    subject = _resolve_canonical_name(
                        subject, subject_type, all_names, types_by_name, self.embedding_similarity_threshold,
                        self.embed_provider, self.embed_model, self.embed_api_key_env_var, self.max_entities_for_embedding_resolve,
                    )
                if not g.has_node(object_):
                    object_ = _resolve_canonical_name(
                        object_, object_type, all_names, types_by_name, self.embedding_similarity_threshold,
                        self.embed_provider, self.embed_model, self.embed_api_key_env_var, self.max_entities_for_embedding_resolve,
                    )

            existing_edges: Dict[str, Dict[str, Any]] = {}
            if g.has_node(subject):
                for _, v, k, data in g.edges(subject, keys=True, data=True):
                    if data.get("relation") == relation:
                        existing_edges[v] = {"key": k, "data": data}

            counts = {o: int(info["data"].get("mention_count") or 0) for o, info in existing_edges.items()}
            counts[object_] = counts.get(object_, 0) + 1
            now_iso = datetime.now(timezone.utc).isoformat()
            this_ts = valid_at or now_iso
            # Recency-based ranking only kicks in when THIS call supplies an explicit valid_at --
            # otherwise every capture's bare wall-clock "now" would always "win" over mention_count
            # purely by being the most recent API call, which isn't a meaningful recency signal (two
            # captures a millisecond apart aren't "this one is more current"). A batch write_graph
            # run's own timestamp_column (an explicit, caller-chosen column) still counts here --
            # only the auto-wall-clock fallback is excluded from ranking, though it's still stored in
            # `timestamps` for provenance either way.
            latest_ts = None
            if valid_at is not None:
                latest_ts = {
                    o: max((info["data"].get("timestamps") or []), default=None) for o, info in existing_edges.items()
                }
                latest_ts[object_] = this_ts
            statuses, timestamp_basis = _conflict_statuses(counts, latest_ts)
            gid = _sha256(f"{_normalize_entity_key(subject)}\x1f{_normalize_entity_key(relation)}")[:16]
            capture_id = f"capture:{_sha256(f'{subject}' + chr(31) + relation + chr(31) + object_ + chr(31) + str(evidence) + chr(31) + str(source) + chr(31) + now_iso)[:12]}"

            new_node_names: List[str] = []
            for name, raw_name, typ, fields in (
                (subject, raw_subject, subject_type, subject_fields), (object_, raw_object, object_type, object_fields),
            ):
                if g.has_node(name):
                    nd = g.nodes[name]
                    nd["mention_count"] = int(nd.get("mention_count") or 0) + 1
                    if typ and not nd.get("type"):
                        nd["type"] = typ
                    aliases = set(nd.get("aliases") or [])
                    aliases.add(name)
                    aliases.add(raw_name)  # the as-captured name, when embedding resolution mapped it to an existing canonical node
                    nd["aliases"] = sorted(aliases)
                    # Same first-non-null-wins rule as knowledge_graph_builder's write_graph: never
                    # clobber an already-persisted field with this capture's value for the same key.
                    existing_fields = dict(nd.get("fields") or {})
                    if fields:
                        for fk, fv in fields.items():
                            if fk not in existing_fields and fv is not None:
                                existing_fields[fk] = fv
                    nd["fields"] = existing_fields
                else:
                    g.add_node(name, type=typ, aliases=[name], mention_count=1, fields=dict(fields or {}))
                    new_node_names.append(name)

            # rewrite status on every PRE-EXISTING edge in the group (this capture's own edge is
            # handled separately below, whether it's new or a repeat)
            for o, info in existing_edges.items():
                if o == object_:
                    continue
                data = info["data"]
                data["conflict_group_id"] = gid
                data["conflict_status"] = statuses[o]
                data["competing_objects"] = _competing_objects(counts, statuses, o)

            if object_ in existing_edges:
                data = existing_edges[object_]["data"]
                data["mention_count"] = counts[object_]
                if confidence is not None and (data.get("confidence") is None or confidence > data["confidence"]):
                    data["confidence"] = confidence
                data.setdefault("chunk_ids", []).append(capture_id)
                data.setdefault("source_ids", []).append(source or capture_id)
                data.setdefault("content_hashes", []).append(capture_id)
                data.setdefault("evidences", []).append(evidence)
                data.setdefault("timestamps", []).append(this_ts)
                data["conflict_group_id"] = gid
                data["conflict_status"] = statuses[object_]
                data["competing_objects"] = _competing_objects(counts, statuses, object_)
            else:
                g.add_edge(
                    subject, object_, relation=relation, confidence=confidence, mention_count=1,
                    chunk_ids=[capture_id], source_ids=[source or capture_id],
                    content_hashes=[capture_id], evidences=[evidence], timestamps=[this_ts],
                    conflict_group_id=gid, conflict_status=statuses[object_],
                    competing_objects=_competing_objects(counts, statuses, object_),
                )

        return {
            "written": True, "conflict_status": statuses[object_], "timestamp_basis": timestamp_basis,
            "competing_objects": _competing_objects(counts, statuses, object_),
            "node_count": g.number_of_nodes(), "edge_count": g.number_of_edges(),
            "_new_node_names": new_node_names,
        }

    def _capture_graph_query(self, subject, relation, object_, subject_type, object_type, confidence, evidence, source,
                              subject_fields=None, object_fields=None, valid_at=None) -> dict:
        cfg = self._cfg()
        graph_name = self.graph_name
        raw_subject, raw_object = subject, object_
        if self.embedding_similarity_threshold is not None:
            try:
                all_rows = _run_graph_query(
                    self.provider, cfg, "MATCH (n:Entity {graph: $graph_name}) RETURN n.name AS name, n.type AS type",
                    {"graph_name": graph_name},
                )
            except Exception as e:  # noqa: BLE001
                return {"error": f"{type(e).__name__}: {e}"}
            all_names = [r["name"] for r in all_rows]
            types_by_name = {r["name"]: r.get("type") for r in all_rows}
            if subject not in all_names:
                subject = _resolve_canonical_name(
                    subject, subject_type, all_names, types_by_name, self.embedding_similarity_threshold,
                    self.embed_provider, self.embed_model, self.embed_api_key_env_var, self.max_entities_for_embedding_resolve,
                )
            if object_ not in all_names:
                object_ = _resolve_canonical_name(
                    object_, object_type, all_names, types_by_name, self.embedding_similarity_threshold,
                    self.embed_provider, self.embed_model, self.embed_api_key_env_var, self.max_entities_for_embedding_resolve,
                )
        try:
            existing_rows = _run_graph_query(
                self.provider, cfg,
                "MATCH (a:Entity {name: $subject, graph: $graph_name})-[rel:RELATION {relation: $relation, graph: $graph_name}]->(b) "
                "RETURN b.name AS object, rel.mention_count AS mention_count, rel.timestamps AS timestamps",
                {"subject": subject, "relation": relation, "graph_name": graph_name},
            )
        except Exception as e:  # noqa: BLE001 -- connection/driver errors surface as {"error": ...}, never raise (resource contract)
            return {"error": f"{type(e).__name__}: {e}"}

        counts = {r["object"]: int(r.get("mention_count") or 0) for r in existing_rows}
        is_repeat = object_ in counts
        counts[object_] = counts.get(object_, 0) + 1
        now_iso = datetime.now(timezone.utc).isoformat()
        this_ts = valid_at or now_iso
        # Same "only rank by recency when THIS call gave an explicit valid_at" rule as the
        # networkx path -- see its own comment for why a bare wall-clock "now" isn't a
        # meaningful recency signal on its own.
        latest_ts_by_object = None
        if valid_at is not None:
            latest_ts_by_object = {r["object"]: max((r.get("timestamps") or []), default=None) for r in existing_rows}
            latest_ts_by_object[object_] = this_ts
        statuses, timestamp_basis = _conflict_statuses(counts, latest_ts_by_object)
        gid = _sha256(f"{_normalize_entity_key(subject)}\x1f{_normalize_entity_key(relation)}")[:16]
        capture_id = f"capture:{_sha256(f'{subject}' + chr(31) + relation + chr(31) + object_ + chr(31) + str(evidence) + chr(31) + str(source) + chr(31) + now_iso)[:12]}"

        try:
            existing_names = {
                r["name"] for r in _run_graph_query(
                    self.provider, cfg,
                    "MATCH (n:Entity {graph: $graph_name}) WHERE n.name IN $names RETURN n.name AS name",
                    {"graph_name": graph_name, "names": [subject, object_]},
                )
            }
            new_node_names = [n for n in (subject, object_) if n not in existing_names]
            for name, raw_name, typ, fields in (
                (subject, raw_subject, subject_type, subject_fields), (object_, raw_object, object_type, object_fields),
            ):
                # `names_to_add` folds in raw_name too -- the as-captured name, when embedding
                # resolution mapped it onto an existing canonical node (a no-op list when
                # embedding_similarity_threshold is unset, since raw_name == name then).
                names_to_add = sorted({name, raw_name})
                if fields:
                    # Simplified vs. networkx's per-KEY merge above: whole-blob "first write wins"
                    # (coalesce never overwrites an existing n.fields with this capture's) -- same
                    # documented simplification knowledge_graph_builder's write_graph uses for this
                    # provider path. Only sent at all when this capture actually has fields, so a
                    # capture with no entity_schema configured sends the EXACT same query as before.
                    _run_graph_query(
                        self.provider, cfg,
                        "MERGE (n:Entity {name: $name, graph: $graph_name}) "
                        "ON CREATE SET n.type = $type, n.aliases = $names_to_add, n.mention_count = 1, n.fields = $fields "
                        "ON MATCH SET n.type = coalesce($type, n.type), "
                        "n.aliases = coalesce(n.aliases, []) + [x IN $names_to_add WHERE NOT x IN coalesce(n.aliases, [])], "
                        "n.mention_count = coalesce(n.mention_count, 0) + 1, "
                        "n.fields = coalesce(n.fields, $fields)",
                        {"name": name, "graph_name": graph_name, "type": typ, "fields": json.dumps(fields), "names_to_add": names_to_add},
                    )
                else:
                    _run_graph_query(
                        self.provider, cfg,
                        "MERGE (n:Entity {name: $name, graph: $graph_name}) "
                        "ON CREATE SET n.type = $type, n.aliases = $names_to_add, n.mention_count = 1 "
                        "ON MATCH SET n.type = coalesce($type, n.type), "
                        "n.aliases = coalesce(n.aliases, []) + [x IN $names_to_add WHERE NOT x IN coalesce(n.aliases, [])], "
                        "n.mention_count = coalesce(n.mention_count, 0) + 1",
                        {"name": name, "graph_name": graph_name, "type": typ, "names_to_add": names_to_add},
                    )

            # rewrite status on every PRE-EXISTING edge in the group other than this capture's own
            for o in counts:
                if o == object_:
                    continue
                _run_graph_query(
                    self.provider, cfg,
                    "MATCH (a:Entity {name: $subject, graph: $graph_name})-[rel:RELATION {relation: $relation, graph: $graph_name}]->(b:Entity {name: $other, graph: $graph_name}) "
                    "SET rel.conflict_group_id = $gid, rel.conflict_status = $status, rel.competing_objects = $competing",
                    {"subject": subject, "relation": relation, "other": o, "graph_name": graph_name,
                     "gid": gid, "status": statuses[o], "competing": json.dumps(_competing_objects(counts, statuses, o))},
                )

            if is_repeat:
                _run_graph_query(
                    self.provider, cfg,
                    "MATCH (a:Entity {name: $subject, graph: $graph_name})-[rel:RELATION {relation: $relation, graph: $graph_name}]->(b:Entity {name: $object, graph: $graph_name}) "
                    "SET rel.mention_count = coalesce(rel.mention_count, 0) + 1, "
                    "rel.confidence = CASE WHEN $confidence IS NOT NULL AND (rel.confidence IS NULL OR $confidence > rel.confidence) THEN $confidence ELSE rel.confidence END, "
                    "rel.chunk_ids = coalesce(rel.chunk_ids, []) + $capture_id, rel.source_ids = coalesce(rel.source_ids, []) + $source_id, "
                    "rel.content_hashes = coalesce(rel.content_hashes, []) + $capture_id, rel.evidences = coalesce(rel.evidences, []) + $evidence, "
                    "rel.timestamps = coalesce(rel.timestamps, []) + $this_ts, "
                    "rel.conflict_group_id = $gid, rel.conflict_status = $status, rel.competing_objects = $competing",
                    {"subject": subject, "relation": relation, "object": object_, "graph_name": graph_name,
                     "confidence": confidence, "capture_id": capture_id, "source_id": (source or capture_id), "evidence": evidence,
                     "this_ts": this_ts, "gid": gid, "status": statuses[object_], "competing": json.dumps(_competing_objects(counts, statuses, object_))},
                )
            else:
                _run_graph_query(
                    self.provider, cfg,
                    "MATCH (a:Entity {name: $subject, graph: $graph_name}), (b:Entity {name: $object, graph: $graph_name}) "
                    "MERGE (a)-[rel:RELATION {relation: $relation, graph: $graph_name}]->(b) "
                    "ON CREATE SET rel.mention_count = 1, rel.confidence = $confidence, "
                    "rel.chunk_ids = [$capture_id], rel.source_ids = [$source_id], rel.content_hashes = [$capture_id], rel.evidences = [$evidence], "
                    "rel.timestamps = [$this_ts], "
                    "rel.conflict_group_id = $gid, rel.conflict_status = $status, rel.competing_objects = $competing",
                    {"subject": subject, "relation": relation, "object": object_, "graph_name": graph_name,
                     "confidence": confidence, "capture_id": capture_id, "source_id": (source or capture_id), "evidence": evidence,
                     "this_ts": this_ts, "gid": gid, "status": statuses[object_], "competing": json.dumps(_competing_objects(counts, statuses, object_))},
                )

            counts_rows = _run_graph_query(
                self.provider, cfg,
                "MATCH (n {graph: $graph_name}) WITH count(n) AS nodes "
                "OPTIONAL MATCH ()-[r {graph: $graph_name}]->() RETURN nodes, count(r) AS edges",
                {"graph_name": graph_name},
            )
        except Exception as e:  # noqa: BLE001
            return {"error": f"{type(e).__name__}: {e}"}

        node_count = counts_rows[0]["nodes"] if counts_rows else None
        edge_count = counts_rows[0]["edges"] if counts_rows else None
        return {
            "written": True, "conflict_status": statuses[object_], "timestamp_basis": timestamp_basis,
            "competing_objects": _competing_objects(counts, statuses, object_),
            "node_count": node_count, "edge_count": edge_count,
            "_new_node_names": new_node_names,
        }

    def capture_text(
        self, text: str, lens: Optional[str] = None, min_confidence: Optional[float] = None, source: Optional[str] = None,
        valid_at: Optional[str] = None,
    ) -> dict:
        """Live, single-call structuring: raw text in, graph updated out, synchronously -- the
        actual gap this build closes. Reuses knowledge_graph_builder's own extraction call
        (duplicated here, this repo's convention) to turn `text` into triples, then writes each
        one via `capture_triple` (so entity_schema/lens/closed_vocabulary/auto_discover all
        apply identically, not reimplemented). Same exact-match-only entity resolution
        limitation as `capture_triple` -- there is no `resolve` step at capture time."""
        if not text or not text.strip():
            return {"error": "capture_text: `text` must be non-empty."}
        if valid_at is not None and _parse_iso_ts(valid_at) is None:
            return {"error": f"capture_text: valid_at={valid_at!r} is not a parseable ISO-8601 timestamp."}
        if not self.model:
            return {"error": "capture_text: this server's `model` is not configured -- required for live extraction."}
        effective_schema = self.entity_schema
        if lens is not None:
            try:
                effective_schema = _resolve_entity_schema_for_lens(self.entity_schema, self.lenses, lens)
            except ValueError as e:
                return {"error": f"capture_text: {e}"}
        try:
            triples = _extract_llm_call(
                text, model=self.model, api_key_env_var=self.api_key_env_var,
                entity_types=self.entity_types, relation_types=self.relation_types,
                entity_schema=effective_schema,
            )
        except Exception as e:  # noqa: BLE001 -- never raises, same resource contract as capture_triple
            return {"error": f"capture_text: extraction failed: {type(e).__name__}: {e}"}

        min_conf = self.min_confidence if min_confidence is None else float(min_confidence)
        results: List[dict] = []
        skipped = 0
        for t in triples:
            if not isinstance(t, dict) or not t.get("subject") or not t.get("object") or not t.get("relation"):
                skipped += 1
                continue
            confidence = t.get("confidence")
            try:
                confidence = float(confidence) if confidence is not None else None
            except (TypeError, ValueError):
                confidence = None
            if confidence is not None and confidence < min_conf:
                skipped += 1
                continue
            subject_text, object_text = str(t["subject"]).strip(), str(t["object"]).strip()
            if self.entity_filter == "basic" and (_entity_text_is_noisy(subject_text, self.min_entity_chars) or _entity_text_is_noisy(object_text, self.min_entity_chars)):
                skipped += 1
                continue
            subject_type = (str(t["subject_type"]).strip() if t.get("subject_type") else None)
            object_type = (str(t["object_type"]).strip() if t.get("object_type") else None)
            evidence = (str(t.get("evidence")).strip() if t.get("evidence") else text[:300])
            result = self.capture_triple(
                subject=subject_text, relation=str(t["relation"]).strip(), object=object_text,
                subject_type=subject_type, object_type=object_type, confidence=confidence,
                evidence=evidence, source=source, subject_fields=t.get("subject_fields"),
                object_fields=t.get("object_fields"), lens=lens, valid_at=valid_at,
            )
            results.append(result)

        written = sum(1 for r in results if r.get("written"))
        errored = sum(1 for r in results if "error" in r)
        return {
            "triples_extracted": len(triples), "triples_written": written,
            "triples_errored": errored, "triples_skipped": skipped, "results": results,
        }

    # ── auto-discovery (z-score-against-own-pool; see _zscores' docstring for why not a
    # calibrated model) ──────────────────────────────────────────────────────────────────────

    def _networkx_discovery_corpus(self, name: str) -> Tuple[List[str], Dict[str, set]]:
        g = self._load_store_graph()
        if not g.has_node(name):
            return [], {}
        all_names = list(g.nodes())
        undirected = g.to_undirected(as_view=True)
        neighbor_map = {n: set(undirected.neighbors(n)) for n in all_names}
        return all_names, neighbor_map

    def _graph_query_discovery_corpus(self, name: str) -> Tuple[List[str], Dict[str, set]]:
        cfg = self._cfg()
        graph_name = self.graph_name
        name_rows = _run_graph_query(self.provider, cfg, "MATCH (n:Entity {graph: $graph_name}) RETURN n.name AS name", {"graph_name": graph_name})
        all_names = [r["name"] for r in name_rows]
        neighbor_map: Dict[str, set] = {}
        for n in all_names:
            rows = _run_graph_query(
                self.provider, cfg,
                "MATCH (a:Entity {name: $name, graph: $graph_name})-[r {graph: $graph_name}]-(b) RETURN DISTINCT b.name AS other",
                {"name": n, "graph_name": graph_name},
            )
            neighbor_map[n] = {r["other"] for r in rows}
        return all_names, neighbor_map

    def _write_auto_discovered_edge(self, a: str, b: str, score: float, zscore: float, channel: str) -> None:
        # The edge attribute is named `channel`, NOT `source` -- networkx's own node_link_data
        # format already uses "source"/"target" as the structural edge-endpoint keys, so an
        # attribute literally named "source" gets silently clobbered on the next save/load
        # round-trip (this file's capture_triple code already avoids this the same way, via
        # `source_ids` rather than `source`, for the same reason).
        if self.provider in ("networkx", "postgres"):
            with self._store_session() as g:
                g.add_edge(a, b, relation="relates_to", method="auto-discovered", score=score, zscore=zscore, channel=channel, mention_count=1)
        else:
            _run_graph_query(
                self.provider, self._cfg(),
                "MATCH (a:Entity {name: $a, graph: $graph_name}), (b:Entity {name: $b, graph: $graph_name}) "
                "MERGE (a)-[rel:RELATION {relation: 'relates_to', graph: $graph_name}]->(b) "
                "ON CREATE SET rel.method = 'auto-discovered', rel.score = $score, rel.zscore = $zscore, rel.channel = $channel, rel.mention_count = 1",
                {"a": a, "b": b, "graph_name": self.graph_name, "score": score, "zscore": zscore, "channel": channel},
            )

    def _run_auto_discovery(self, name: str, entity_type: Optional[str]) -> dict:
        """Looks for EXISTING, DIFFERENT nodes worth linking to `name` (not duplicates -- that's
        entity resolution, out of scope here). Two candidate channels (embedding similarity,
        shared 1-hop neighbors); admission is a z-score standardized against only THIS call's
        own candidate pool (see `_zscores`), never a globally-fit/calibrated probability.
        Writes a neutral 'relates_to' edge for admitted candidates; returns suggested (cleared
        the raw suggest floor but not the z-floor) and a dropped count. A candidate already
        directly connected to `name` by any edge (1-hop, any relation) is skipped entirely
        (path-redundancy guard) -- never double-linked."""
        if self.provider in ("networkx", "postgres"):
            all_names, neighbor_map = self._networkx_discovery_corpus(name)
        else:
            all_names, neighbor_map = self._graph_query_discovery_corpus(name)
        other_names = [n for n in all_names if n != name]
        if not other_names:
            return {"linked": [], "suggested_links": [], "dropped_count": 0}

        already_connected = neighbor_map.get(name, set())
        candidates: Dict[str, Dict[str, Any]] = {}

        try:
            vectors = _embed_texts([name] + other_names, self.embed_provider, self.embed_model, self.embed_api_key_env_var)
            name_vec, other_vecs = vectors[0], vectors[1:]
            scored = []
            for other, vec in zip(other_names, other_vecs):
                if other in already_connected:
                    continue
                sim = _cosine(name_vec, vec)
                if sim >= self.auto_link_min_similarity:
                    scored.append((other, sim))
            scored.sort(key=lambda kv: -kv[1])
            for other, sim in scored[: self.auto_link_candidate_pool]:
                candidates[other] = {"cosine": sim, "shared_neighbors": 0, "source": "embedding"}
        except Exception:  # noqa: BLE001 -- embeddings are best-effort; degrades to the neighbor channel alone
            pass

        my_neighbors = neighbor_map.get(name, set())
        for other in other_names:
            if other in already_connected:
                continue
            shared = len(my_neighbors & neighbor_map.get(other, set()))
            if shared <= 0:
                continue
            if other in candidates:
                candidates[other]["shared_neighbors"] = shared
                candidates[other]["source"] = "both"
            else:
                candidates[other] = {"cosine": None, "shared_neighbors": shared, "source": "neighbor"}

        if not candidates:
            return {"linked": [], "suggested_links": [], "dropped_count": 0}

        raw_scores: Dict[str, float] = {}
        for other, info in candidates.items():
            if info["cosine"] is not None:
                raw_scores[other] = min(info["cosine"] + info["shared_neighbors"] * 0.03, 0.99)
            else:
                # Neighbor-only candidate: no embedding score available. Scored on a separate,
                # smaller scale (0.15 per shared neighbor, same 0.99 cap) -- not directly
                # comparable to a cosine score, but z-standardization (the only thing
                # admission reads) makes that comparability unnecessary.
                raw_scores[other] = min(info["shared_neighbors"] * 0.15, 0.99)

        zscores = _zscores(raw_scores)
        ranked = sorted(raw_scores.keys(), key=lambda o: zscores[o], reverse=True)

        linked: List[dict] = []
        suggested: List[dict] = []
        for other in ranked:
            z, score, info = zscores[other], raw_scores[other], candidates[other]
            if z >= self.auto_link_z_min and len(linked) < self.auto_link_max_links:
                self._write_auto_discovered_edge(name, other, score, z, info["source"])
                linked.append({"other": other, "score": score, "zscore": z, "source": info["source"], "reason": "z_prefix"})
            elif score >= self.auto_link_suggest_threshold:
                suggested.append({
                    "other": other, "score": score, "zscore": z, "source": info["source"],
                    "reason": "cap_cut" if z >= self.auto_link_z_min else "z_floor_cut",
                })
        dropped_count = len(candidates) - len(linked) - len(suggested)
        return {"linked": linked, "suggested_links": suggested, "dropped_count": dropped_count}


class _McpServerShapeResource(dg.ConfigurableResource):
    """Minimal MCPServerResource-shaped resource -- inlined per this repo's convention, same
    field shape as knowledge_graph_search_server's own copy."""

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
        "knowledge_graph_capture_server's stdio MCP server must be run as "
        "`python -m <dotted.path.to.this.module>`, not `python component.py` directly "
        "-- the spawned server's own command needs a real importable module name "
        "(available via __spec__.name). See README.md."
    )


class KnowledgeGraphCaptureServerComponent(dg.Component, dg.Model, dg.Resolvable):
    """Registers a `KnowledgeGraphCaptureResource` (default key `knowledge_graph_capture`) and,
    always, a small inspection asset reporting its settings. Run THIS FILE as the stdio MCP
    server (`python -m dagster_community_components.assets.ai.knowledge_graph_capture_server.
    component`) -- see README.md."""

    resource_key: str = Field(default="knowledge_graph_capture", description="Dagster resource key the in-process KnowledgeGraphCaptureResource is registered under.")
    mcp_server_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "If set, ALSO registers a stdio MCP-server-shaped resource under this key, built from "
            "this component's own settings (python -m this module, with KNOWLEDGE_GRAPH_CAPTURE_* "
            "env vars). Any mcp_servers-aware component can then reference it via server_resource_key."
        ),
    )
    provider: Literal["networkx", "postgres", "neo4j", "falkordb", "memgraph", "arcadedb"] = Field(default="networkx", description="Graph store to write into. 'postgres' writes the two tables knowledge_graph_builder's write_graph provider='postgres' uses (<table_prefix>_nodes/_edges), each capture read-modify-written in one locked transaction. 'memgraph'/'arcadedb' both speak Bolt+Cypher through the same neo4j driver as 'neo4j' -- confirmed live this session, same connection fields apply. 'sql_tables' is not supported -- see module docstring.")
    path: Optional[str] = Field(default=None, description="networkx only: local JSON file path (same file KnowledgeGraphBuilderComponent's write_graph step wrote).")
    uri: Optional[str] = Field(default=None, description="neo4j only: bolt/neo4j connection URI.")
    username_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="neo4j/falkordb: env var holding the password.", json_schema_extra={"ui:widget": "env_var"})
    database: str = Field(default="neo4j", description="neo4j/memgraph/arcadedb: database name. Memgraph REJECTS any named database -- leave this at its default; arcadedb requires naming a database you already created (it has no default database).")
    host: str = Field(default="localhost", description="falkordb only: Redis host.")
    port: int = Field(default=6379, description="falkordb only: Redis port.")
    graph_name: str = Field(default="knowledge_graph", description="neo4j/falkordb: the `graph` tag / FalkorDB graph key the builder wrote under. networkx: only used to name the default file path when `path` is unset.")
    url_env_var: Optional[str] = Field(default=None, description="postgres only: env var holding the Postgres URL (default DATABASE_URL). Same value as the builder's write_graph step.", json_schema_extra={"ui:widget": "env_var"})
    table_prefix: Optional[str] = Field(default=None, description="postgres only: the builder's write_graph table_prefix (<table_prefix>_nodes/_edges; default knowledge_graph; may be schema-qualified).")
    entity_schema: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Declared {TypeName: {fields: {field: {type, required?, values?}}}} schema, same shape "
            "as knowledge_graph_builder's extract.entity_schema -- configured INDEPENDENTLY, not "
            "shared with the batch pipeline. Validates capture_triple's subject_fields/object_fields."
        ),
    )
    closed_vocabulary: bool = Field(default=False, description="Requires entity_schema. Rejects a capture whose subject_type/object_type isn't a declared entity_schema key.")
    on_invalid_field: Literal["drop_field", "drop_entity", "fail"] = Field(default="drop_field", description="Governs a subject_fields/object_fields validation failure -- see KnowledgeGraphCaptureResource's own field description.")
    lenses: Optional[Dict[str, List[str]]] = Field(default=None, description="{lens_name: [entity_schema type keys it includes]}. See KnowledgeGraphCaptureResource's own field description.")
    model: Optional[str] = Field(default=None, description="capture_text only: litellm model string for live extraction. Required to use capture_text.")
    api_key_env_var: Optional[str] = Field(default=None, description="capture_text only: env var holding the model's API key.", json_schema_extra={"ui:widget": "env_var"})
    entity_types: Optional[List[str]] = Field(default=None, description="capture_text only: closed-vocabulary hint for the extractor.")
    relation_types: Optional[List[str]] = Field(default=None, description="capture_text only: closed-vocabulary hint for the extractor.")
    entity_filter: Literal["basic", "none"] = Field(default="basic", description="capture_text only: 'basic' drops noisy entities before writing.")
    min_entity_chars: int = Field(default=3, description="capture_text only, entity_filter='basic': minimum entity text length.")
    min_confidence: float = Field(default=0.0, description="capture_text only: drops an extracted triple below this confidence by default.")
    auto_discover: bool = Field(default=False, description="Runs auto-discovery after every successful capture -- see KnowledgeGraphCaptureResource's own field description.")
    embedding_similarity_threshold: Optional[float] = Field(default=None, description="Off by default (exact-match-only entity resolution). See KnowledgeGraphCaptureResource's own field description.")
    max_entities_for_embedding_resolve: int = Field(default=500, description="embedding_similarity_threshold only: size cap before falling back to exact-match. See KnowledgeGraphCaptureResource's own field description.")
    embed_provider: Literal["sentence_transformers", "openai", "cohere", "litellm", "voyage"] = Field(default="sentence_transformers", description="auto_discover and/or embedding_similarity_threshold: embedding provider, shared by both features.")
    embed_model: Optional[str] = Field(default=None, description="auto_discover and/or embedding_similarity_threshold: embedding model name.")
    embed_api_key_env_var: Optional[str] = Field(default=None, description="auto_discover and/or embedding_similarity_threshold: env var holding the embedding provider's API key.", json_schema_extra={"ui:widget": "env_var"})
    auto_link_min_similarity: float = Field(default=0.65, description="auto_discover only: minimum cosine similarity to become an embedding-channel candidate.")
    auto_link_candidate_pool: int = Field(default=60, description="auto_discover only: max candidates considered from the embedding channel.")
    auto_link_z_min: float = Field(default=1.75, description="auto_discover only: per-call z-score admission floor -- see KnowledgeGraphCaptureResource's own field description for why this is a relative z-score, not a calibrated probability.")
    auto_link_max_links: int = Field(default=10, description="auto_discover only: hard cap on admitted links per call, best z-score first.")
    auto_link_suggest_threshold: float = Field(default=0.65, description="auto_discover only: raw-score floor for a candidate to appear as a suggestion when it didn't clear the z-floor.")
    inspection_asset_name: str = Field(default="knowledge_graph_capture_tools", description="Asset key for the inspection asset reporting this server's configured settings.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Dict[str, Any]] = Field(default=None, description="Extra asset tags, applied to the inspection asset.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("owners", "entity_types", "relation_types"), csv=(), tags=("asset_tags",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Knowledge Graph Capture Server", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> Definitions:
        if self.provider in ("neo4j", "memgraph", "arcadedb") and not self.uri:
            raise ValueError(f"KnowledgeGraphCaptureServerComponent: provider={self.provider!r} requires `uri`.")
        if self.provider == "arcadedb" and (not self.database or self.database == "neo4j"):
            raise ValueError("KnowledgeGraphCaptureServerComponent: provider='arcadedb' requires `database` -- ArcadeDB does not auto-provision a default database; create one first and name it here.")
        if self.provider == "memgraph" and self.database and self.database != "neo4j":
            raise ValueError(f"KnowledgeGraphCaptureServerComponent: provider='memgraph' does not support a named `database` ({self.database!r} given) -- Memgraph is single-database; leave `database` unset.")
        for lens_name, types in (self.lenses or {}).items():
            if not self.entity_schema:
                raise ValueError(f"KnowledgeGraphCaptureServerComponent: lens {lens_name!r} requires `entity_schema` to be configured.")
            bad = [t for t in types if t not in self.entity_schema]
            if bad:
                raise ValueError(f"KnowledgeGraphCaptureServerComponent: lens {lens_name!r} names type(s) {bad!r} not declared in `entity_schema`.")

        resource = KnowledgeGraphCaptureResource(
            provider=self.provider, path=self.path, uri=self.uri, username_env_var=self.username_env_var,
            password_env_var=self.password_env_var, database=self.database, host=self.host, port=self.port,
            graph_name=self.graph_name, url_env_var=self.url_env_var, table_prefix=self.table_prefix,
            entity_schema=self.entity_schema,
            closed_vocabulary=self.closed_vocabulary, on_invalid_field=self.on_invalid_field,
            lenses=self.lenses, model=self.model, api_key_env_var=self.api_key_env_var,
            entity_types=self.entity_types, relation_types=self.relation_types,
            entity_filter=self.entity_filter, min_entity_chars=self.min_entity_chars,
            min_confidence=self.min_confidence, auto_discover=self.auto_discover,
            embedding_similarity_threshold=self.embedding_similarity_threshold,
            max_entities_for_embedding_resolve=self.max_entities_for_embedding_resolve,
            embed_provider=self.embed_provider, embed_model=self.embed_model,
            embed_api_key_env_var=self.embed_api_key_env_var,
            auto_link_min_similarity=self.auto_link_min_similarity,
            auto_link_candidate_pool=self.auto_link_candidate_pool,
            auto_link_z_min=self.auto_link_z_min, auto_link_max_links=self.auto_link_max_links,
            auto_link_suggest_threshold=self.auto_link_suggest_threshold,
        )
        resources: Dict[str, Any] = {self.resource_key: resource}

        if self.mcp_server_resource_key:
            mcp_env = {
                "KNOWLEDGE_GRAPH_CAPTURE_PROVIDER": self.provider,
                "KNOWLEDGE_GRAPH_CAPTURE_GRAPH_NAME": self.graph_name,
                "KNOWLEDGE_GRAPH_CAPTURE_DATABASE": self.database,
                "KNOWLEDGE_GRAPH_CAPTURE_HOST": self.host,
                "KNOWLEDGE_GRAPH_CAPTURE_PORT": str(self.port),
            }
            if self.path:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_PATH"] = self.path
            if self.url_env_var:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_URL_ENV_VAR"] = self.url_env_var
            if self.table_prefix:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_TABLE_PREFIX"] = self.table_prefix
            if self.uri:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_URI"] = self.uri
            if self.username_env_var:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_USERNAME_ENV_VAR"] = self.username_env_var
            if self.password_env_var:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_PASSWORD_ENV_VAR"] = self.password_env_var
            if self.entity_schema:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_ENTITY_SCHEMA"] = json.dumps(self.entity_schema)
            if self.closed_vocabulary:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_CLOSED_VOCABULARY"] = "true"
            if self.on_invalid_field != "drop_field":
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_ON_INVALID_FIELD"] = self.on_invalid_field
            if self.lenses:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_LENSES"] = json.dumps(self.lenses)
            if self.model:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_MODEL"] = self.model
            if self.api_key_env_var:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_API_KEY_ENV_VAR"] = self.api_key_env_var
            if self.entity_types:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_ENTITY_TYPES"] = json.dumps(self.entity_types)
            if self.relation_types:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_RELATION_TYPES"] = json.dumps(self.relation_types)
            if self.entity_filter != "basic":
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_ENTITY_FILTER"] = self.entity_filter
            if self.min_entity_chars != 3:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_MIN_ENTITY_CHARS"] = str(self.min_entity_chars)
            if self.min_confidence:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_MIN_CONFIDENCE"] = str(self.min_confidence)
            if self.auto_discover or self.embedding_similarity_threshold is not None:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_EMBED_PROVIDER"] = self.embed_provider
                if self.embed_model:
                    mcp_env["KNOWLEDGE_GRAPH_CAPTURE_EMBED_MODEL"] = self.embed_model
                if self.embed_api_key_env_var:
                    mcp_env["KNOWLEDGE_GRAPH_CAPTURE_EMBED_API_KEY_ENV_VAR"] = self.embed_api_key_env_var
            if self.auto_discover:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_AUTO_DISCOVER"] = "true"
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_AUTO_LINK_MIN_SIMILARITY"] = str(self.auto_link_min_similarity)
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_AUTO_LINK_CANDIDATE_POOL"] = str(self.auto_link_candidate_pool)
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_AUTO_LINK_Z_MIN"] = str(self.auto_link_z_min)
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_AUTO_LINK_MAX_LINKS"] = str(self.auto_link_max_links)
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_AUTO_LINK_SUGGEST_THRESHOLD"] = str(self.auto_link_suggest_threshold)
            if self.embedding_similarity_threshold is not None:
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_EMBEDDING_SIMILARITY_THRESHOLD"] = str(self.embedding_similarity_threshold)
                mcp_env["KNOWLEDGE_GRAPH_CAPTURE_MAX_ENTITIES_FOR_EMBEDDING_RESOLVE"] = str(self.max_entities_for_embedding_resolve)
            passthrough = [v for v in (self.username_env_var, self.password_env_var, self.api_key_env_var, self.embed_api_key_env_var) if v]
            resources[self.mcp_server_resource_key] = _McpServerShapeResource(
                name=self.mcp_server_resource_key, type="stdio",
                command=[sys.executable, "-m", _this_module_name()], env=mcp_env,
                live_env_passthrough=passthrough,
            )

        tags = dict(self.asset_tags or {})
        tags.setdefault("dagster-community/knowledge-graph-capture", self.graph_name)

        provider, graph_name, path_ = self.provider, self.graph_name, self.path

        @asset(
            key=AssetKey.from_user_string(self.inspection_asset_name),
            group_name=self.group_name,
            description=self.description or "Reports the knowledge-graph-capture server's configured provider/graph settings.",
            owners=self.owners or [],
            tags=tags,
            # This asset is a page about the server, so Dagster shows the server as what it uses.
            required_resource_keys={self.mcp_server_resource_key or self.resource_key},
        )
        def _inspection_asset(context: AssetExecutionContext):
            md = {
                "provider": MetadataValue.text(provider),
                "graph_name": MetadataValue.text(graph_name),
                "tool_names": MetadataValue.json(["capture_triple", "capture_text"]),
                "tool_descriptions": MetadataValue.json({
                    "capture_triple": "Writes one (subject, relation, object) triple into the live graph, recomputing conflict_status/competing_objects across the whole (subject, relation) group. Validates subject_fields/object_fields against entity_schema when configured; an optional lens narrows that to a declared type subset.",
                    "capture_text": "Live, single-call structuring: raw text in, graph updated out. Extracts triples the same way knowledge_graph_builder's batch extract op does, then writes each via capture_triple. Requires `model` to be configured.",
                }),
            }
            if path_:
                md["path"] = MetadataValue.text(path_)
            context.add_output_metadata(md)

        return Definitions(assets=[_inspection_asset], resources=resources)


# ── stdio MCP server entrypoint:  python -m <dotted.path.to.this.module>  ───────────────
def build_mcp_server(resource: KnowledgeGraphCaptureResource, server_name: str = "knowledge-graph-capture"):
    try:
        from mcp.server.mcpserver import MCPServer as _Server
    except ImportError:
        from mcp.server.fastmcp import FastMCP as _Server

    mcp = _Server(server_name)

    @mcp.tool()
    def capture_triple(
        subject: str, relation: str, object: str,
        subject_type: Optional[str] = None, object_type: Optional[str] = None,
        confidence: Optional[float] = None, evidence: Optional[str] = None, source: Optional[str] = None,
        subject_fields: Optional[dict] = None, object_fields: Optional[dict] = None,
        lens: Optional[str] = None, valid_at: Optional[str] = None,
    ) -> dict:
        """Write one (subject, relation, object) triple into the live knowledge graph. Exact
        string match only -- find the canonical entity name first via
        knowledge_graph_search_server's search_entities, or this creates a new node. Returns
        {written, conflict_status, timestamp_basis, competing_objects, node_count, edge_count}.
        conflict_status is 'sole' (no other source disagrees); 'current'/'superseded' when every
        competing object in this (subject, relation) group has a timestamp (timestamp_basis=
        'recency' -- the newest wins); otherwise 'majority'/'minority' by mention count
        (timestamp_basis='mention_count' -- an edge written before per-mention timestamps existed
        is missing one, so this is the common case for older data). `valid_at` (optional ISO-8601
        string) is when this fact was actually true/relevant, e.g. "I realized today that X
        happened last Tuesday" passes last Tuesday's date -- there is no AI inference of temporal
        references from text, only an explicit caller-supplied value; omit it to use this call's
        own wall-clock time instead. subject_fields/object_fields are validated against this
        server's own entity_schema (configured independently from knowledge_graph_builder's --
        keep both in sync by hand) when the entity's type matches a declared key; an undeclared
        field is silently dropped, and a validation failure is governed by on_invalid_field (may
        reject the whole capture). `lens` (a declared key in this server's `lenses`) narrows
        subject_type/object_type to just that lens's subset of entity_schema -- always enforced
        as a closed vocabulary over that subset, regardless of this server's own
        closed_vocabulary setting. When this server's auto_discover is on, the response also
        includes an `auto_discovery` key for whichever of subject/object was brand-new in this
        call. A failure (including an entity_schema/lens rejection, or an unparseable valid_at)
        raises a tool error."""
        return _safe(resource.capture_triple, subject, relation, object, subject_type, object_type, confidence, evidence, source, subject_fields, object_fields, lens, valid_at)

    @mcp.tool()
    def capture_text(
        text: str, lens: Optional[str] = None, min_confidence: Optional[float] = None, source: Optional[str] = None,
        valid_at: Optional[str] = None,
    ) -> dict:
        """Live, single-call structuring: raw text in, the live graph updated out, synchronously
        -- no separate extraction step, no batch run. Runs the same LLM-based extraction
        knowledge_graph_builder's batch `extract` op uses, then writes each resulting triple via
        capture_triple (same conflict/provenance/entity_schema/lens/auto_discover/timestamp
        handling -- see capture_triple's own docstring for conflict_status/timestamp_basis).
        Requires this server's `model` to be configured. Exact-match-only entity resolution --
        same documented limitation as capture_triple, there is no `resolve` step at capture time;
        find the canonical entity name first via knowledge_graph_search_server's search_entities
        if you want a new mention to merge into an existing node rather than create a new one.
        `valid_at` (optional ISO-8601 string, no AI inference from the text) applies to every
        triple this call extracts, same semantics as capture_triple's own. A single call may
        extract and write several triples. Returns {triples_extracted, triples_written,
        triples_errored, triples_skipped, results: [one capture_triple-shaped result per
        extracted triple]}. A failure (e.g. the model call itself failing, or an unparseable
        valid_at) raises a tool error."""
        return _safe(resource.capture_text, text, lens, min_confidence, source, valid_at)

    return mcp


def _sdk_tool_error_cls():
    """The MCP SDK's own ToolError class -- see knowledge_graph_search_server's identical helper
    for why this matters (only an exception the SDK recognizes as its own keeps its message)."""
    try:  # mcp 2.x (confirmed live, 2.3.0)
        from mcp.server.mcpserver.exceptions import ToolError as _SdkToolError
    except ImportError:  # mcp 1.x (stable FastMCP API, not live-verified here)
        from mcp.server.fastmcp.exceptions import ToolError as _SdkToolError
    return _SdkToolError


def _safe(fn, *args, **kwargs) -> dict:
    """Adapts KnowledgeGraphCaptureResource's never-raises, {"error": ...}-on-failure contract
    (kept for direct resource callers) into a real MCP ToolError, same pattern as
    knowledge_graph_search_server's own `_safe`."""
    try:
        result = fn(*args, **kwargs)
    except Exception as e:  # noqa: BLE001 -- surface as a real MCP tool error, the agent loop must see the failure
        raise _sdk_tool_error_cls()(f"{type(e).__name__}: {e}") from e
    if isinstance(result, dict) and "error" in result:
        raise _sdk_tool_error_cls()(result["error"])
    return result


def main(argv: Optional[List[str]] = None) -> None:
    """Env: KNOWLEDGE_GRAPH_CAPTURE_PROVIDER (default networkx), KNOWLEDGE_GRAPH_CAPTURE_PATH
    (networkx), KNOWLEDGE_GRAPH_CAPTURE_URI/_USERNAME_ENV_VAR/_PASSWORD_ENV_VAR/_DATABASE (neo4j),
    KNOWLEDGE_GRAPH_CAPTURE_HOST/_PORT (falkordb), KNOWLEDGE_GRAPH_CAPTURE_URL_ENV_VAR/_TABLE_PREFIX
    (postgres), KNOWLEDGE_GRAPH_CAPTURE_GRAPH_NAME,
    KNOWLEDGE_GRAPH_CAPTURE_ENTITY_SCHEMA (JSON-encoded), KNOWLEDGE_GRAPH_CAPTURE_CLOSED_VOCABULARY
    ('true' to enable), KNOWLEDGE_GRAPH_CAPTURE_ON_INVALID_FIELD, KNOWLEDGE_GRAPH_CAPTURE_LENSES
    (JSON-encoded), KNOWLEDGE_GRAPH_CAPTURE_MODEL/_API_KEY_ENV_VAR/_ENTITY_TYPES (JSON-encoded)/
    _RELATION_TYPES (JSON-encoded)/_ENTITY_FILTER/_MIN_ENTITY_CHARS/_MIN_CONFIDENCE (capture_text),
    KNOWLEDGE_GRAPH_CAPTURE_AUTO_DISCOVER ('true' to enable) and its own
    _EMBED_PROVIDER/_EMBED_MODEL/_EMBED_API_KEY_ENV_VAR/_AUTO_LINK_MIN_SIMILARITY/
    _AUTO_LINK_CANDIDATE_POOL/_AUTO_LINK_Z_MIN/_AUTO_LINK_MAX_LINKS/_AUTO_LINK_SUGGEST_THRESHOLD."""
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format="%(message)s")
    entity_schema_env = os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_ENTITY_SCHEMA")
    lenses_env = os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_LENSES")
    entity_types_env = os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_ENTITY_TYPES")
    relation_types_env = os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_RELATION_TYPES")
    resource = KnowledgeGraphCaptureResource(
        provider=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_PROVIDER", "networkx"),
        path=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_PATH"),
        uri=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_URI"),
        username_env_var=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_USERNAME_ENV_VAR"),
        password_env_var=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_PASSWORD_ENV_VAR"),
        database=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_DATABASE", "neo4j"),
        host=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_HOST", "localhost"),
        port=int(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_PORT", "6379")),
        graph_name=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_GRAPH_NAME", "knowledge_graph"),
        url_env_var=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_URL_ENV_VAR"),
        table_prefix=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_TABLE_PREFIX"),
        entity_schema=(json.loads(entity_schema_env) if entity_schema_env else None),
        closed_vocabulary=(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_CLOSED_VOCABULARY", "").strip().lower() == "true"),
        on_invalid_field=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_ON_INVALID_FIELD", "drop_field"),
        lenses=(json.loads(lenses_env) if lenses_env else None),
        model=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_MODEL"),
        api_key_env_var=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_API_KEY_ENV_VAR"),
        entity_types=(json.loads(entity_types_env) if entity_types_env else None),
        relation_types=(json.loads(relation_types_env) if relation_types_env else None),
        entity_filter=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_ENTITY_FILTER", "basic"),
        min_entity_chars=int(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_MIN_ENTITY_CHARS", "3")),
        min_confidence=float(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_MIN_CONFIDENCE", "0.0")),
        auto_discover=(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_AUTO_DISCOVER", "").strip().lower() == "true"),
        embedding_similarity_threshold=(
            float(os.environ["KNOWLEDGE_GRAPH_CAPTURE_EMBEDDING_SIMILARITY_THRESHOLD"])
            if "KNOWLEDGE_GRAPH_CAPTURE_EMBEDDING_SIMILARITY_THRESHOLD" in os.environ else None
        ),
        max_entities_for_embedding_resolve=int(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_MAX_ENTITIES_FOR_EMBEDDING_RESOLVE", "500")),
        embed_provider=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_EMBED_PROVIDER", "sentence_transformers"),
        embed_model=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_EMBED_MODEL"),
        embed_api_key_env_var=os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_EMBED_API_KEY_ENV_VAR"),
        auto_link_min_similarity=float(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_AUTO_LINK_MIN_SIMILARITY", "0.65")),
        auto_link_candidate_pool=int(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_AUTO_LINK_CANDIDATE_POOL", "60")),
        auto_link_z_min=float(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_AUTO_LINK_Z_MIN", "1.75")),
        auto_link_max_links=int(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_AUTO_LINK_MAX_LINKS", "10")),
        auto_link_suggest_threshold=float(os.environ.get("KNOWLEDGE_GRAPH_CAPTURE_AUTO_LINK_SUGGEST_THRESHOLD", "0.65")),
    )
    build_mcp_server(resource).run(transport="stdio")


if __name__ == "__main__":
    main()

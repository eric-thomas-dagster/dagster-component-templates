# HybridKnowledgeSearchServerComponent

Combined vector + graph retrieval over one corpus, joined by `chunk_id`.
Pair `context_engineering_pipeline` (a vector knowledge base) with
`knowledge_graph_builder` (a knowledge graph) over the SAME chunks (see
each component's own "shared chunk-id contract") and search both through
ONE MCP server tool. Agents can still use `knowledge_search_server` /
`knowledge_graph_search_server` separately -- this adds the combined one.

Same dual-mode shape as those two:

1. An importable `HybridKnowledgeSearchResource`, registered under `resource_key`.
2. A self-contained stdio MCP server: `python -m
   dagster_community_components.assets.ai.hybrid_knowledge_search_server.component`.

## Config

Two independent, nested blocks -- not this component's own flat fields,
since they're genuinely separate store configurations being composed:

- **`vector_store`**: identical fields to `knowledge_search_server`'s own
  `KnowledgeSearchResource` (`provider` -- `chromadb`/`pinecone`/`qdrant`/
  `faiss`/`s3vectors`/`lancedb` -- `connection_string`,
  `collection_name` [required], `api_key_env_var`, `embed_provider`,
  `embed_model`, `embed_api_key_env_var`, `text_metadata_key`,
  `vector_bucket_name`, `aws_region`, `demo_mode`,
  `lancedb_storage_options` -- `provider: lancedb` only, passed through
  unmodified to `lancedb.connect(storage_options=...)`, same contract as
  `vector_store_query`'s own field).

  **`demo_mode` default:** `true`, and this is a deliberate, repo-wide
  convention shared by every s3vectors-capable component here
  (`vector_store_writer`, `vector_store_query`, `knowledge_search_server`,
  and this one) -- not an inconsistency specific to this component. It
  only affects `provider: s3vectors` (every other provider ignores it).
  On Dagster+ Hybrid in particular, leaving it unset means a search
  silently queries a local JSON-file fake instead of your real AWS
  account -- a working-looking knowledge base that's actually empty or
  stale, with no error. Set `demo_mode: false` and `aws_region`
  explicitly for production/Hybrid use; this component also logs one
  warning (not per-query -- de-duped per bucket/collection) the first
  time a search runs against `s3vectors` in `demo_mode`, specifically so
  this doesn't go unnoticed the way it did here.
- **`graph`**: identical fields to `knowledge_graph_search_server`'s own
  `KnowledgeGraphSearchResource` (`provider`, `path`, `uri`,
  `username_env_var`, `password_env_var`, `database`, `host`, `port`,
  `graph_name`, and, for `provider: sql_tables`: `sql_dialect`,
  `output_table`, `snowflake_*`, `databricks_*`, `bigquery_project_id` --
  see that component's README for the full field list and caveats).

## The `search` tool

`search(query, top_k=5, hops=1, mode="hybrid")`:

- **`mode: vector`**: vector search only -- `{"passages": [...]}`, no graph expansion.
- **`mode: graph`**: starts from entities matching the query text (fuzzy
  name/alias search), expands `hops` steps, and returns every chunk those
  entities (and their neighbors) appear in, plus the supporting triples --
  no vector step.
- **`mode: hybrid`** (default): vector search AND graph expansion (seeded
  by both the entities mentioned in the top vector hits AND entities
  matching the query text directly), merged and de-duplicated by
  `chunk_id`. Each passage's `paths` field names how it was found
  (`"vector"`, `"graph:hop_<N>:<entity>"`, or both).

Graph-only passages (reached by traversal, not a direct vector hit) have
`text`/`source`/`doc_id: null` **unless** `vector_store.provider` is
`chromadb`, in which case a best-effort `collection.get(ids=[chunk_id])`
backfills them -- chromadb is the only provider here with a cheap
get-by-id lookup; every other provider is left `null` rather than
guessed at. `score` has no graph-only equivalent (traversal has no
relevance score) and stays `null` regardless of provider.

Entity matching (both `mode: graph` seeding and `search_entities`) does a
case-insensitive substring match, plus a lightweight plural/singular
normalization (common English suffixes, not real stemming -- no new
runtime dependency) so a query like `"invoices"` still matches a node
named `"invoice"`, and vice versa.

The final `passages` list is capped by `min(top_k, max_results)` --
`top_k` is the per-call ask (including in `mode: graph`, where vector
search never runs to apply its own cap); `max_results` (default 50) is a
hard ceiling no call can exceed. Every other result (`triples`, entity
search, neighbors, ...) is capped by `max_results` alone.

## Closed-loop receipts (`receipts_db_path` or `receipts_sql_url_env_var`)

Without this, a knowledge base built with `context_engineering_pipeline`'s `receipts:`
policy learns nothing when agents reach it through this search server -- only the generated
FastMCP gateway and `rag_pipeline` ever called `record_retrieval`.

Set `receipts_db_path` to a SQLite file path, or (on Dagster+ Serverless/Hybrid, where a local file is lost between runs) `receipts_sql_url_env_var` / `receipts_sql_connection` to keep receipts in Postgres, Snowflake or any SQLAlchemy database, and:
- `search` records a retrieval receipt per call that has a vector component (`mode: vector` or
  `hybrid`) for its vector-sourced passages (chunk ids and scores only -- never the query or
  chunk text) and returns `receipt_id`. `mode: graph` alone records nothing (no ranked vector
  retrieval to attribute a receipt to).
- Quarantined chunks (`feedback_quarantined` metadata, the same field `write_vector_store`'s
  receipts policy stamps) are always dropped from vector results, whether or not
  `receipts_db_path` is set -- **and from graph-expanded results too**: a chunk reached purely
  through a graph hop (never a vector hit for that particular query) is point-checked against
  the same `feedback_quarantined` metadata before being returned, so it can't resurface just by
  being graph-adjacent to something relevant. This point check works for `provider: chromadb`
  and `provider: pgvector`; for every other vector provider a graph-only chunk's quarantine
  status isn't checked, a documented limitation rather than a silent gap.
- A new `record_feedback(receipt_id, signal, user_id?)` tool is exposed. `signal` is one of
  `thumbs_up`, `thumbs_down`, `accepted`, `edited`, `escalated`, `reopened`, `closed_won`,
  `closed_lost`, `reformulated`. `user_id`, if given, becomes the outcome's `outcome_ref`: a
  later call with the same `user_id` for the same `receipt_id` supersedes the earlier one.
- The inspection asset reports `retrievals_recorded`/`outcomes_recorded` counts.
- Each receipt's `dagster_run_id` column is stamped from `run_id_template` (default `{run_id}`,
  set via the `HYBRID_KG_SEARCH_RUN_ID` env var when launched through `mcp_server_resource_key`
  -- the calling agent's own generic `{run_id}` substitution resolves it before the subprocess
  is spawned). This is what lets a downstream asset (e.g. `slack_reply`) look up which receipts
  its own run produced. Set `run_id_template: null` to skip stamping it.

**Why a plain file path, not a `receipts_resource_key`:** `search`/`record_feedback` run
inside this server's own stdio MCP subprocess (`python -m <this module>`, launched from plain
environment variables), which has no Dagster `context.resources` to resolve a resource key
from. `receipts_db_path` is read directly by that subprocess (via
`HYBRID_KG_SEARCH_RECEIPTS_DB_PATH` when launched through `mcp_server_resource_key`) using a
small, self-contained writer (SQLite, or SQL through `receipts_sql_url_env_var`), not the full
`ContextReceiptStore` (no usage sensor, no rerank priors here). To read the receipts back (for
example from `context_engineering_pipeline`'s `receipts:`), register a `ContextReceiptStoreComponent`
on the SAME storage: `backend: sqlite, database_path: <same path>`, or `backend: sql` with the same
URL env var, `sql_schema` and `sql_table_prefix`. See
`knowledge_search_server`'s own README for the same mechanism in more detail.

Outcomes recorded via `record_feedback` are real-time, in-session feedback. For outcomes that
arrive later from an external system, use `receipt_outcome_ingestion` instead.

## Per-user scoping (personal context)

Same settings as `knowledge_search_server` (`scope_metadata_key`, `scope_user_template`, `scope_shared_values`,
`scope_include_unscoped`), applied to every path through the graph too:

- **Vector hits** are filtered in the store where it can (pgvector, lancedb, qdrant, pinecone) and checked again after.
- **Chunks reached through the graph** are returned only if their owner, looked up by `chunk_id` in the vector store, lets the caller see them. The lookup works on pgvector, chromadb and lancedb. On other stores, or if the lookup fails, graph-only chunks are dropped: it fails closed.
- **Triples** only come from chunks the caller may see. `get_chunks_for_entity` and `get_graph_context` are filtered the same way.
- **`search_entities`, `get_entity`, `get_neighbors` and `find_path` are refused**, and the MCP server doesn't offer them. Entity names, relations and evidence quotes are extracted from everyone's chunks, so they could reveal someone's private notes. `search` still walks the graph internally and returns only what the caller may see.
- The caller is fixed by the server (`HYBRID_KG_SEARCH_SCOPE_USER`, or `search(scope_user=...)` in-process), never by the agent. No identity means shared chunks only.

## Other tools (drive it step by step)

| Tool | Returns |
|---|---|
| `search_entities(query, type?)` | Fuzzy name/alias search over graph entities |
| `get_entity(name)` | Exact-name lookup: attributes, relations, evidence |
| `get_neighbors(name, hops=1, relation?)` | Entities within `hops` (capped at 3) |
| `find_path(source, target, max_hops=4)` | Shortest path (capped at 6 hops) between two entities |
| `get_chunks_for_entity(name)` | Every `chunk_id` an entity appears in |
| `get_graph_context(chunk_id)` | Entities + triples associated with a given `chunk_id` |

## Corpus-overlap check

The inspection asset (`inspection_asset_name`) reports
`overlap_with_knowledge_base`: the Jaccard overlap (`|intersection| /
|union|`) between the vector collection's chunk ids and the graph's chunk
ids -- **only** computed when `vector_store.provider == "chromadb"` and
`graph.provider` is `"networkx"`, `"postgres"` or `"sql_tables"` (the combinations where
listing every id in both stores is cheap). Every other provider combination reports
`overlap_with_knowledge_base: null` with an `overlap_note` explaining why,
rather than silently guessing. A low overlap after both pipelines have
run usually means they weren't pointed at the same chunk ids -- see the
shared chunk-id contract in `knowledge_graph_builder`'s README. The same
check also reports `chunk_count_vector` and `chunk_count_graph` (also
`null` for an unsupported provider combination) -- the raw per-side chunk
id counts the overlap fraction was computed from.

## Reranking (`rerank_model`)

Set `rerank_model` and `search` re-ranks the passages found by vector and graph search by how well they answer the query before returning the top `top_k`. A passage reached only through the graph is ordered by relevance instead of left at the end. Each returned
passage's `score` then becomes the reranker's relevance score (higher is better), not the store's similarity or
distance, so don't compare scores across servers with and without a reranker. It costs one rerank call per
search, over at most `top_k * 4` candidates.

- **Dedicated reranker (best):** `cohere/rerank-english-v3.0` with `COHERE_API_KEY`, or `voyage/rerank-2` with
  `VOYAGE_API_KEY` (Voyage names come from litellm's list and aren't covered by this repo's tests). Set
  `rerank_api_key_env_var` to the matching variable; litellm must be installed in the code location.
- **Only an OpenAI or Anthropic key:** `llm/gpt-5.4-mini` or `llm/anthropic/claude-haiku-5-5` has a chat model
  score each passage 0 to 1 in one call. Set `rerank_api_key_env_var` to `OPENAI_API_KEY` or
  `ANTHROPIC_API_KEY`. A reply that isn't a JSON array with one number per passage raises instead of silently
  keeping the old order, and scores are clamped to 0-1. Prefer a small model.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"hybrid_knowledge_search"` | Dagster resource key the in-process HybridKnowledgeSearchResource is registered under. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Dict[str, Any]` | — | Extra asset tags, applied to the inspection asset. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource under this key. |
| `vector_store` | `Dict[str, Any]` | `dict()` | Same fields as knowledge_search_server's KnowledgeSearchResource (provider [incl. lancedb], connection_string, collection_name [required], api_key_env_var, embed_provider, embed_model, embed_api_key_env_var, text_metadat… _(full docs in schema.json + component README)_ |
| `graph` | `Dict[str, Any]` | `dict()` | Same fields as knowledge_graph_search_server's KnowledgeGraphSearchResource (provider [networkx\|postgres\|neo4j\|falkordb\|memgraph\|arcadedb\|sql_tables], path, uri, username_env_var, password_env_var, database, host… _(full docs in schema.json + component README)_ |
| `knowledge_base` | `str` | — | Optional UI-linking label. |
| `max_results` | `int` | `50` | Cap on rows returned by any list-returning method. |
| `rerank_model` | `str` | — | Any litellm-supported rerank model (e.g. 'cohere/rerank-english-v3.0'), or 'llm/<chat model>' (e.g. 'llm/gpt-5.4-mini', 'llm/anthropic/claude-haiku-5-5') to have a chat model score the passages when you have no rerank API… _(full docs in schema.json + component README)_ |
| `rerank_api_key_env_var` | `str` | `"COHERE_API_KEY"` | Only used when rerank_model is set: env var holding the rerank provider's API key. |
| `receipts_db_path` | `str` | — | SQLite file path. When set, search() records a retrieval receipt per call with a vector component (mode='vector' or 'hybrid') and a new record_feedback(receipt_id, signal, user_id?) tool is exposed. Quarantined chunks ar… _(full docs in schema.json + component README)_ |
| `receipts_sql_url_env_var` | `str` | — | Env var holding a SQLAlchemy URL -- an alternative to receipts_db_path for Dagster+ Hybrid (a local sqlite file is lost on every redeploy, since agent runs/sensors/the pipeline run in different pods). Configure at most o… _(full docs in schema.json + component README)_ |
| `receipts_sql_connection` | `Dict[str, Any]` | — | Connect with the vendor's own Python connector, no SQLAlchemy URL needed -- a second alternative to receipts_db_path, needed for Snowflake key-pair auth (a SQLAlchemy URL cannot carry connect_args). Configure at most one… _(full docs in schema.json + component README)_ |
| `receipts_sql_schema` | `str` | — | receipts_sql_url_env_var/receipts_sql_connection only -- namespace holding the five receipt tables. Must already exist (this writer never issues CREATE SCHEMA). |
| `receipts_sql_table_prefix` | `str` | — | receipts_sql_url_env_var/receipts_sql_connection only -- prefix for the five receipt table names. |
| `scope_metadata_key` | `str` | — | Per-user scoping: the chunk metadata field naming who may see a chunk (e.g. 'owner'; carry it onto chunks with context_engineering_pipeline's metadata_columns). See HybridKnowledgeSearchResource.scope_metadata_key and th… _(full docs in schema.json + component README)_ |
| `scope_user_template` | `str` | — | Per-user scoping on the stdio MCP server: template for HYBRID_KG_SEARCH_SCOPE_USER (who is asking), resolved by the calling agent's {tag.*} substitution when the server is spawned, e.g. '{tag.requester_email}'. The tools… _(full docs in schema.json + component README)_ |
| `scope_shared_values` | `List[str]` | `list()` | Per-user scoping: values of scope_metadata_key everyone may see. |
| `scope_include_unscoped` | `bool` | `true` | Per-user scoping: also return chunks with no scope_metadata_key. |
| `run_id_template` | `str` | `"{run_id}"` | Template for the HYBRID_KG_SEARCH_RUN_ID env var set on the stdio MCP server (only when mcp_server_resource_key is also set) -- the calling agent component's own generic {run_id}/{tag.*} substitution resolves it to the r… _(full docs in schema.json + component README)_ |
| `inspection_asset_name` | `str` | `"hybrid_knowledge_search_tools"` | Asset key for the inspection asset reporting this server's configured settings and the corpus-overlap check. |

[//]: # (FIELDS:END)

## Example YAML

```yaml
# 1. context_engineering_pipeline chunks once and builds the vector index (per_step_ops
#    so the chunk step is its own asset; see knowledge_graph_builder's README).
type: dagster_community_components.ContextEngineeringPipelineComponent
attributes:
  asset_name: support_kb
  upstream_asset_key: raw_support_tickets
  id_column: ticket_id
  text_column: body
  per_step_ops: true
  steps:
    - {id: chunks, op: chunk, chunk_size: 500, chunk_overlap: 50}
    - {id: embedded, op: embed, provider: sentence_transformers}
    - {id: indexed, op: write_vector_store, provider: chromadb, collection_name: support_kb}
---
# 2. knowledge_graph_builder reuses the SAME chunks (support_kb_chunks) -- no re-chunking.
type: dagster_community_components.KnowledgeGraphBuilderComponent
attributes:
  asset_name: support_kg
  upstream_asset_key: support_kb_chunks
  id_column: ticket_id
  text_column: body
  steps:
    - {id: triples, op: extract, method: llm, model: gpt-5.4-mini, api_key_env_var: OPENAI_API_KEY}
    - {id: resolved, op: resolve, min_mentions: 2}
    - {id: graph, op: write_graph, provider: networkx, path: /tmp/support_kg.json}
---
# 3. hybrid_knowledge_search_server searches both, joined by chunk_id.
type: dagster_community_components.HybridKnowledgeSearchServerComponent
attributes:
  resource_key: support_hybrid_search
  mcp_server_resource_key: support_hybrid_search_mcp
  knowledge_base: support_kb
  vector_store:
    provider: chromadb
    connection_string: ./chroma_db
    collection_name: support_kb
  graph:
    provider: networkx
    path: /tmp/support_kg.json
    graph_name: support_kg
```

Then an agent component can reference it:

```yaml
type: dagster_community_components.AnthropicAgentComponent
attributes:
  asset_name: support_agent
  mcp_servers:
    - server_resource_key: support_hybrid_search_mcp
```

### `graph.provider: postgres`

When `knowledge_graph_builder`'s `write_graph` step ran with `provider: postgres`,
point `graph` at the same tables (`<table_prefix>_nodes`/`_edges`).
`url_env_var` names the env var holding the Postgres URL (default
`DATABASE_URL`). The graph is loaded into memory like `networkx` and reloaded
once that copy is older than `postgres_refresh_seconds` (default 60), so
facts captured by `knowledge_graph_capture_server` show up without a restart.

```yaml
  graph:
    provider: postgres
    url_env_var: DATABASE_URL
    table_prefix: support_kg
    graph_name: support
```

### `graph.provider: sql_tables`

When `knowledge_graph_builder` ran with `execution_mode='sql'` instead, point
`graph` at its `<output_table>_nodes`/`_edges` tables directly:

```yaml
type: dagster_community_components.HybridKnowledgeSearchServerComponent
attributes:
  resource_key: support_hybrid_search
  vector_store:
    provider: chromadb
    connection_string: ./chroma_db
    collection_name: support_kb
  graph:
    provider: sql_tables
    sql_dialect: snowflake_cortex
    output_table: support_kg
    snowflake_account_env_var: SNOWFLAKE_ACCOUNT
    snowflake_user_env_var: SNOWFLAKE_USER
    snowflake_password_env_var: SNOWFLAKE_PASSWORD
```

## Inputs and Outputs

| | Type | Description |
|-|------|-------------|
| Input | none | Reads the vector store and graph store directly, not a Dagster asset input |
| Output | none | Registers a resource (and optional MCP server resource) plus a small inspection asset |

## Out of scope

Community summaries (Microsoft GraphRAG-style "global" queries over
entity-cluster summaries) and a gateway MCP that proxies other MCP
servers are explicitly not built here.

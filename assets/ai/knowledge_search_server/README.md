# knowledge_search_server

Lets an agent search a knowledge base built by
[`context_engineering_pipeline`](../context_engineering_pipeline) (an `embed` +
`write_vector_store` step pair), via a `search_knowledge(query, top_k=5)` tool returning
each chunk's text, score, source, doc id, and chunk id as JSON.

| Tool | Does |
|---|---|
| `search_knowledge(query, top_k=5)` | Embeds `query` with the same embed provider/model the index was built with, queries the vector store for the nearest `top_k` chunks, and returns them. |

```json
{
  "chunks": [
    {"chunk_id": "doc-1_0", "text": "Our return policy is 30 days.", "score": 0.91, "source": "docs_kb", "doc_id": "doc-1"}
  ]
}
```

`source` is the chunk's `source_asset_key` metadata (which pipeline/asset built it);
`doc_id` is its `source_id` metadata (which upstream document/row the chunk came from --
distinct from `chunk_id` when one document produced multiple chunks). Both are stamped by
`write_vector_store`'s own `stamp_provenance` convention.

## This needs its own explicit settings -- it does not read another asset's config

`provider`/`connection_string`/`collection_name`/`embed_provider`/`embed_model` must match
whatever the `context_engineering_pipeline` instance that built the index actually used.
There is no way to read another component's step config from just an asset name across
component boundaries at build time (the same constraint already applies to
`dagster_workflow_tools`/`skill_resource`'s own `definitions_module`/source fields;
`context_engineering_pipeline`'s own `reuse_from` knob takes the same explicit shape
rather than resolving another asset's config by name). `knowledge_base` is an *optional
UI-linking label only* -- the literal value of the `dagster-community/knowledge-base-name`
tag `context_engineering_pipeline` already stamps on its own final step -- not something
this component reads or validates.

## Supported providers

`chromadb`, `pinecone`, `qdrant`, `faiss`, `s3vectors` -- matching every provider
`VectorStoreWriterComponent` can write to (confirmed against its own dispatch). `faiss` reads
the local `.faiss` index + sidecar metadata pickle `write_vector_store` writes directly, no
service needed. `s3vectors` needs `vector_bucket_name` (+ `aws_region`, unless `demo_mode`,
default `true`, which instead reads the same local JSON file `write_vector_store`'s own
`demo_mode` writes -- round-trips end to end with zero AWS account). `lancedb` is writable by
`vector_store_query` but not by the writer, so it's intentionally not listed here -- nothing
to search yet.

`pgvector` searches the Postgres table `context_engineering_pipeline`'s `write_vector_store` op
writes with `provider: pgvector` -- the persistent option on Dagster+ Serverless, where a local
chromadb path is gone by the next run, and it can share the database your receipts already use.
`collection_name` is the table (`schema.table` works); `api_key_env_var` names the env var holding
the Postgres URL (default `DATABASE_URL`); needs `pip install 'psycopg[binary]'`. Pair it with a
hosted `embed_provider` (`openai`, `cohere` or `litellm`) and the build needs no torch at all.

**Several sources, one search:** with pgvector, `collection_name` can list several tables, comma-separated, e.g.
`public.kb_website,public.kb_notion,public.kb_drive`. Build one `context_engineering_pipeline` per source, each into
its own table, all with the same embedding model. Each refreshes and fails on its own, without one big union in
memory, and the agent still sees one `search_knowledge` tool returning the nearest chunks across all of them.

## Known limitation (inherited from `context_engineering_pipeline`, not introduced here)

For non-chromadb vector stores (pinecone/qdrant/faiss/s3vectors), a chunk's raw text is only
retrievable if the upstream `write_vector_store` step's `metadata_columns` explicitly included
the text column -- that step excludes it from metadata by default. chromadb always has the
text via its own `documents` field regardless of `metadata_columns`. If you're using
pinecone/qdrant/faiss/s3vectors and see `"text": null` in results, add the text column
(`chunk_text` by default) to `write_vector_store`'s `metadata_columns`.

## Wiring it into agentic_pipeline

Same shape as `dagster_instance_tools`/`dagster_workflow_tools`: `tool_use_loop` /
`mcp_call` / `agent_call` get tools **only from MCP servers**, so `component.py` is
itself a stdio MCP server. **Must be invoked with `python -m`, not a bare
`python component.py`**.

```yaml
- id: answer
  op: tool_use_loop
  model: gpt-5.4-mini
  api_key_env_var: OPENAI_API_KEY
  prompt_template: "Answer the question using search_knowledge: {{ question }}"
  mcp_servers:
    - name: knowledge_search
      type: stdio
      command: [python, -m, dagster_community_components.assets.ai.knowledge_search_server.component]
      env:
        KNOWLEDGE_SEARCH_COLLECTION_NAME: context_engineering_kb
        KNOWLEDGE_SEARCH_PROVIDER: chromadb
        KNOWLEDGE_SEARCH_CONNECTION_STRING: ./chroma_db
```

Server env vars: `KNOWLEDGE_SEARCH_COLLECTION_NAME` (required), `KNOWLEDGE_SEARCH_PROVIDER`
(default `chromadb`), `KNOWLEDGE_SEARCH_CONNECTION_STRING`,
`KNOWLEDGE_SEARCH_API_KEY_ENV_VAR`, `KNOWLEDGE_SEARCH_EMBED_PROVIDER` (default
`sentence_transformers`), `KNOWLEDGE_SEARCH_EMBED_MODEL`,
`KNOWLEDGE_SEARCH_EMBED_API_KEY_ENV_VAR`, `KNOWLEDGE_SEARCH_TEXT_METADATA_KEY` (default
`chunk_text`).

## Referencing it by key (`mcp_server_resource_key`)

The YAML above works, but it repeats the `KNOWLEDGE_SEARCH_*` env vars by hand in every
`mcp_servers:` entry. Set `mcp_server_resource_key` on the component instead, and it
registers a second, [`MCPServerResource`](../../../resources/mcp_server_resource)-shaped
resource under that key -- built from this component's own settings:

```yaml
type: dagster_community_components.KnowledgeSearchServerComponent
attributes:
  collection_name: context_engineering_kb
  mcp_server_resource_key: knowledge_search_mcp
```

Then, in any `mcp_servers`-aware component:

```yaml
mcp_servers:
  - server_resource_key: knowledge_search_mcp
```

## As a Dagster resource (in-process)

```yaml
type: dagster_community_components.KnowledgeSearchServerComponent
attributes:
  collection_name: context_engineering_kb
```
`context.resources.knowledge_search.search("what is your return policy?", top_k=5)`.

## Closed-loop receipts (`receipts_db_path`)

Without this, a knowledge base built with `context_engineering_pipeline`'s `receipts:`
policy learns nothing when agents reach it through this search server -- only the generated
FastMCP gateway (`resources/context_receipt_store/examples/fastmcp_gateway.py`) and
`rag_pipeline` ever called `record_retrieval`.

Set `receipts_db_path` to a SQLite file path and:
- `search_knowledge` records a retrieval receipt per call (chunk ids and scores only -- never
  the query text or chunk text) and returns `receipt_id`.
- Quarantined chunks (`feedback_quarantined` in their metadata, the same field
  `write_vector_store`'s receipts policy stamps) are dropped before they're ever returned --
  honoring quarantine the same way the FastMCP gateway's own `KnowledgeSearch.search()` does.
  This happens whether or not `receipts_db_path` is set.
- A new `record_feedback(receipt_id, signal, user_id?)` tool is exposed. `signal` is one of
  `thumbs_up`, `thumbs_down`, `accepted`, `edited`, `escalated`, `reopened`, `closed_won`,
  `closed_lost`, `reformulated` (same vocabulary as `ContextReceiptStoreComponent`'s own
  `OUTCOME_SIGNALS`). `user_id`, if given, becomes the outcome's `outcome_ref`: a later call
  with the same `user_id` for the same `receipt_id` supersedes the earlier one, so a user
  changing their mind isn't double-counted.
- The inspection asset reports `retrievals_recorded`/`outcomes_recorded` counts.
- Each receipt's `dagster_run_id` column is stamped from `run_id_template` (default `{run_id}`,
  set via the `KNOWLEDGE_SEARCH_RUN_ID` env var when launched through `mcp_server_resource_key`
  -- the calling agent's own generic `{run_id}` substitution resolves it before the subprocess
  is spawned). This is what lets a downstream asset (e.g. `slack_reply`) look up which receipts
  its own run produced, without parsing anything out of the agent's answer text. Set
  `run_id_template: null` to skip stamping it.

**Why a plain file path, not a `receipts_resource_key`** (the shape every other
receipt-integrated component in this repo uses, e.g. `rag_pipeline`'s `receipts.resource_key`):
`search_knowledge`/`record_feedback` run inside this server's own stdio MCP subprocess
(`python -m <this module>`, launched from plain environment variables -- see `main()`), which
has no Dagster `context.resources` to resolve a resource key from at all. `receipts_db_path`
is read directly by the subprocess (via `KNOWLEDGE_SEARCH_RECEIPTS_DB_PATH` when launched
through `mcp_server_resource_key`) using a small, self-contained SQLite writer -- not the full
multi-backend `ContextReceiptStore` (no bigquery/sql backends, no usage sensor, no rerank
priors here). Point a REAL `ContextReceiptStoreComponent(backend="sqlite",
database_path=<same path>)` resource at the SAME file elsewhere in your project, and its own
sensors/asset checks/`context_receipt_bigquery_sync` see receipts recorded from this server
too, since both write the same canonical receipt tables.

Outcomes recorded via `record_feedback` are real-time, in-session feedback. For outcomes that
arrive later from an external system (a support ticket's resolution, a CSV export, a warehouse
query), use `receipt_outcome_ingestion` instead -- the two are complementary, not alternatives.

## Per-user scoping (personal context)

One knowledge base can hold everyone's shared knowledge plus each person's own context (notes, priorities, past
decisions), with each person only ever getting their own. Tag each chunk with who may see it, then tell the server
who is asking:

```yaml
# the pipeline that builds the index carries an owner column onto every chunk
type: dagster_community_components.ContextEngineeringPipelineComponent
attributes:
  metadata_columns: [owner]          # e.g. ann@acme.com, or "everyone", or empty for shared knowledge
---
type: dagster_community_components.KnowledgeSearchServerComponent
attributes:
  provider: pgvector
  collection_name: public.context_chunks
  mcp_server_resource_key: context_search_mcp
  scope_metadata_key: owner
  scope_user_template: "{tag.requester_email}"   # set on the run by the Slack / web / API trigger
  scope_shared_values: [everyone]
```

- A search returns the caller's chunks, `scope_shared_values` chunks and chunks with no owner (`scope_include_unscoped: false` makes every chunk opt-in).
- **The agent can't choose the user.** `search_knowledge` has no user argument. The identity comes from `KNOWLEDGE_SEARCH_SCOPE_USER`, fixed when the server is spawned (from `scope_user_template`), or from `search(..., scope_user=...)` in your own code.
- **It fails closed.** With no identity, or a template whose tag the run doesn't have, a search returns shared chunks only.
- **Filtered in the store where it can be.** pgvector, lancedb, qdrant and pinecone filter inside the query, so a person with few chunks in a big collection still gets a full `top_k`. faiss, s3vectors and chromadb (with unowned chunks included) filter after a larger fetch, so a small partition can come back short there. Every hit is checked again after the query on every provider.
- Owners are compared lowercased; store them lowercase (emails) so the in-store filter matches too.

## Personal notes (`remember` / `forget` / `my_notes`)

With per-user scoping on, set `remember_sql_url_env_var` and the MCP server also offers:

- **`remember(note)`** saves the note to `remember_table` (default `personal_notes`: `id, owner, note, created_at, run_id`, created if missing) with `owner` = the caller. The caller comes from the server (`scope_user_template`), or on a remote server from each request (see "A remote MCP server"), never from the agent.
- **`forget(note_id)`** deletes one of the caller's own notes. Another person's `note_id` deletes nothing.
- **`my_notes()`** lists the caller's own notes, newest first, with the `note_id` to pass to `forget` or `share`. It never returns another person's notes. A note whose share was approved belongs to its audience and no longer appears.
- **`my_shares()`** (when `share_audiences` is set) lists the caller's own share requests and whether each is pending, approved or rejected.
- **No identity means nothing is saved or listed.** The tool says it doesn't know who is asking.

Notes reach search through your own pipeline, like every other source: read the table (e.g. a SQL query asset), then
`context_engineering_pipeline` with `id_column: id`, `text_column: note`, `metadata_columns: [owner]`, into the same
store this server searches with `scope_metadata_key: owner`. So a note shows up after the next ingestion run, and only
for its owner.

### Promotion: sharing a note with a team or everyone (`share`)

```yaml
share_audiences: ["team:exec|Exec team", "everyone|Everyone"]   # what a note may be shared with
share_approvers: ["@acme.com"]                                     # who may approve, on the review site
share_requests_table: public.hitl_requests                         # the review site's tables (static_site site_type: hitl)
share_events_table: public.hitl_events
scope_shared_values: [everyone]                                    # so a note shared with everyone reaches everyone
scope_groups_query: "SELECT 'team:' || team FROM team_members WHERE lower(email) = :user"
```

1. The owner asks: **`share(note_id, audience)`** files a request on the review site with the note, who asked and the
   audience. Nothing changes yet. Only the note's owner can ask, and only for a listed audience.
2. A reviewer approves or rejects it on the site, next to every other approval.
3. The component's sensor (`<resource_key>_note_shares`, every minute) applies the decision once. On approval, the note's
   `owner` becomes the audience value, but only if the person who asked still owns it, and never on their own approval
   (that counts as a rejection). The next ingestion run re-indexes the note, and it reaches its new audience.

Every step is in the events table: requested, the votes, applied (and what changed).

**Teams:** `scope_groups_query` gives a caller their groups. `:user` is bound to the caller, lowercased, and the first
column of each row is a group value they may see, so a note shared with `team:exec` reaches that team's members. The
query runs on `scope_groups_sql_url_env_var` (default: the remember URL). If the lookup fails, the caller gets no groups:
their own and shared chunks only, never everyone's.

From the web chat: a signed-in `static_site` chat tags each run with `chat/user`, so set
`scope_user_template: "{tag.chat/user}"`.

## A remote MCP server (personal memory for any agent)

The same module serves over streamable HTTP, so an agent outside Dagster (Claude Desktop, Claude Code, a web chat, a
gateway) can search with and write to one person's context. Dagster still builds and refreshes the index; this server
only reads it, and `remember` writes notes that the next ingestion run picks up.

```bash
KNOWLEDGE_SEARCH_TRANSPORT=streamable-http KNOWLEDGE_SEARCH_HOST=0.0.0.0 KNOWLEDGE_SEARCH_PORT=8000 \
KNOWLEDGE_SEARCH_COLLECTION_NAME=... KNOWLEDGE_SEARCH_SCOPE_KEY=owner \
KNOWLEDGE_SEARCH_IDENTITY=jwt KNOWLEDGE_SEARCH_JWT_JWKS_URL=https://<your-idp>/.well-known/jwks.json \
KNOWLEDGE_SEARCH_JWT_AUDIENCE=knowledge-search \
python -m <dotted.path.to>.knowledge_search_server.component      # serves http://<host>:8000/mcp (stateless)
```

A remote server answers many people, so **who is asking comes from each request** (`KNOWLEDGE_SEARCH_IDENTITY`):

| Mode | Who is asking | Use it when |
|---|---|---|
| `jwt` | The `email` claim (`KNOWLEDGE_SEARCH_JWT_CLAIM`) of a signed `Authorization: Bearer` token, verified with the issuer's keys (`KNOWLEDGE_SEARCH_JWT_JWKS_URL`) or a shared HS256 secret (`KNOWLEDGE_SEARCH_JWT_SECRET_ENV_VAR`). The audience is required, `exp` must be present, and `KNOWLEDGE_SEARCH_JWT_ISSUER` is checked when set. | Clients sign in with your identity provider (OAuth), or your own app mints short-lived tokens for its users. |
| `gateway_header` | A header (`KNOWLEDGE_SEARCH_IDENTITY_HEADER`, default `x-user-email`) set by a gateway in front of the server. It's trusted only when the request also carries the gateway's shared secret (`KNOWLEDGE_SEARCH_GATEWAY_SECRET_HEADER`, default `x-gateway-secret`, checked against `KNOWLEDGE_SEARCH_GATEWAY_SECRET_ENV_VAR`). | An MCP gateway signs people in and forwards who they are. |
| `dagster_plus_token` | A Dagster+ user token sent as `Authorization: Bearer <token>`. The server asks Dagster+ who the token belongs to (`identity { viewer { email } }` on `KNOWLEDGE_SEARCH_DAGSTER_PLUS_URL`, like `https://acme.dagster.cloud/prod/graphql`) and uses that email. Answers are cached for 5 minutes, refusals for 30 seconds. | People already signed in to Dagster+: their own token is their identity in any MCP client, with no separate sign-in to build. |
| `fixed` (default) | `KNOWLEDGE_SEARCH_SCOPE_USER`, one person for the whole server. | stdio, or a server only you can reach. Over HTTP it refuses to start with a scope user unless `KNOWLEDGE_SEARCH_ALLOW_FIXED_IDENTITY_OVER_HTTP=1`, because everyone who reaches it would get that person's notes. |

**It fails closed.** A missing, expired, forged or wrong-audience token, or a missing gateway secret, means no identity:
search returns shared chunks only and `remember`/`forget` save and delete nothing. The tools never take a user argument,
so an agent can't ask as someone else. The server also refuses to start with `jwt` or `gateway_header` over stdio (there
are no headers), with a `KNOWLEDGE_SEARCH_SCOPE_USER` next to a per-request mode, or with a `jwt` mode that has no audience.

Where to run it: anywhere that runs a Python process and keeps it up (Cloud Run, a container, a VM, or a managed MCP
host or gateway). It uses `$PORT` when `KNOWLEDGE_SEARCH_PORT` is unset, and stateless HTTP, so it needs no sticky
sessions. `jwt` needs `pip install 'pyjwt[crypto]'`.

Locally, the stdio server with `scope_user_template` (or `KNOWLEDGE_SEARCH_SCOPE_USER`) set to you is already a personal
memory MCP for Claude Desktop or Claude Code: no hosting needed.

## Catalog visibility: the inspection asset

Resources have no tag mechanism of their own (confirmed via direct
`ResourceDefinition`/`ConfigurableResource` introspection), so this component always
emits one small inspection asset (`inspection_asset_name`, default
`knowledge_search_tools`) tagged `dagster-community/knowledge-search` (value:
`knowledge_base` if set, else `resource_key`), reporting the configured
provider/collection/embed settings as metadata when materialized -- the same
catalog-visibility role `openapi_tool_server`'s own `mode="mcp_server"` inspection asset
plays.

## Reranking (`rerank_model`)

Set `rerank_model` and `search_knowledge` re-ranks the nearest chunks by how well they answer the query before returning the top `top_k`. A passage the embedding ranked fifth can come back first. Each returned
chunk's `score` then becomes the reranker's relevance score (higher is better), not the store's similarity or
distance, so don't compare scores across servers with and without a reranker. It costs one rerank call per
search, over at most `top_k * 4` candidates. Quarantined chunks are dropped before they reach the reranker.

- **Dedicated reranker (best):** `cohere/rerank-english-v3.0` with `COHERE_API_KEY`, or `voyage/rerank-2` with
  `VOYAGE_API_KEY` (Voyage names come from litellm's list and aren't covered by this repo's tests). Set
  `rerank_api_key_env_var` to the matching variable; litellm must be installed in the code location.
- **Only an OpenAI or Anthropic key:** `llm/gpt-5.4-mini` or `llm/anthropic/claude-haiku-5-5` has a chat model
  score each passage 0 to 1 in one call. Set `rerank_api_key_env_var` to `OPENAI_API_KEY` or
  `ANTHROPIC_API_KEY`. A reply that isn't a JSON array with one number per passage raises instead of silently
  keeping the old order, and scores are clamped to 0-1. Prefer a small model.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `collection_name` | `str` | Collection/index name the knowledge base was written to (write_vector_store's own collection_name). pgvector: several tables, comma-separated (one per source, same embedding model), are searched as one knowledge base. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | `"knowledge_search"` | Dagster resource key the in-process KnowledgeSearchResource is registered under. |
| `connection_string` | `str` | — | chromadb: local path (default './chroma_db'). qdrant: server URL (default 'localhost'). faiss: local .faiss index path (default './{collection_name}.faiss'). s3vectors demo_mode: local JSON demo-file path. pgvector: unus… _(full docs in schema.json + component README)_ |
| `api_key_env_var` | `str` | — | Env var holding the vector store's credential: the API key (pinecone/qdrant), or the Postgres connection URL (pgvector; default DATABASE_URL). |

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
| `mcp_server_resource_key` | `str` | — | If set, ALSO registers a stdio MCP-server-shaped resource (same name/type/command/env shape as MCPServerResource) under this key, built from this component's own settings -- python -m this module, with the KNOWLEDGE_SEAR… _(full docs in schema.json + component README)_ |
| `knowledge_base` | `str` | — | Optional UI-linking label only -- the asset name of the context_engineering_pipeline step that built this index (its dagster-community/knowledge-base-name tag value). This component does not read that asset's config from… _(full docs in schema.json + component README)_ |
| `provider` | `Literal['chromadb', 'pinecone', 'qdrant', 'faiss', 's3vecto…` | `"chromadb"` | Vector store the knowledge base lives in. |
| `vector_bucket_name` | `str` | — | S3 Vectors bucket name. Required when provider='s3vectors'. Ignored by every other provider. |
| `aws_region` | `str` | — | AWS region for the s3vectors client. Required when provider='s3vectors' and demo_mode=false. Ignored by every other provider. |
| `demo_mode` | `bool` | `false` | Only affects provider='s3vectors' -- when true, query a local JSON-file-backed fake (written by VectorStoreWriterComponent's own demo_mode) instead of a real AWS account. Defaults to false here (unlike vector_store_write… _(full docs in schema.json + component README)_ |
| `lancedb_storage_options` | `Dict[str, Any]` | — | provider='lancedb' only -- passed through unmodified to lancedb.connect(storage_options=...) (e.g. S3/GCS/Azure credentials for a remote URI). Ignored by every other provider. Not forwarded to the stdio MCP server spawne… _(full docs in schema.json + component README)_ |
| `embed_provider` | `Literal['sentence_transformers', 'openai', 'cohere', 'litel…` | `"sentence_transformers"` | Must match the embed provider the knowledge base was built with (the embed step's own provider). |
| `embed_model` | `str` | — | Must match the embed model the knowledge base was built with (the embed step's own model). |
| `embed_api_key_env_var` | `str` | — | Env var holding the embed provider's API key (openai/cohere/litellm). |
| `embed_api_base` | `str` | — | Address of the embed provider (openai/litellm), for a proxy or a self-hosted model. Leave empty for the provider's own. |
| `vector_store_resource_key` | `str` | — | Name (resource_key) of the vector store connection to use, set up once in this project: Chroma, Pinecone, Qdrant, or Postgres for pgvector. Must match `provider`, and is used instead of connection_string and api_key_env_var. |
| `embedding_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Used to turn questions into embeddings. Its key and address are used instead of embed_api_key_env_var and embed_api_base. |
| `rerank_model` | `str` | — | Any litellm-supported rerank model (e.g. 'cohere/rerank-english-v3.0'), or 'llm/<chat model>' (e.g. 'llm/gpt-5.4-mini', 'llm/anthropic/claude-haiku-5-5') to have a chat model score the passages when you have no rerank API… _(full docs in schema.json + component README)_ |
| `rerank_api_key_env_var` | `str` | `"COHERE_API_KEY"` | Only used when rerank_model is set: env var holding the rerank provider's API key. |
| `text_metadata_key` | `str` | `"chunk_text"` | Metadata key holding chunk text for non-chromadb stores. Must match write_vector_store's own text_column if it was customized -- and that column must have been included in metadata_columns, since write_vector_store exclu… _(full docs in schema.json + component README)_ |
| `receipts_db_path` | `str` | — | SQLite file path. When set, search_knowledge records a retrieval receipt per search (chunk ids and scores only, never the query or chunk text) and a new record_feedback(receipt_id, signal, user_id?) tool is exposed so an… _(full docs in schema.json + component README)_ |
| `receipts_sql_url_env_var` | `str` | — | Env var holding a SQLAlchemy URL -- an alternative to receipts_db_path for Dagster+ Hybrid (a local sqlite file is lost on every redeploy, since agent runs/sensors/the pipeline run in different pods). Configure at most o… _(full docs in schema.json + component README)_ |
| `receipts_sql_connection` | `Dict[str, Any]` | — | Connect with the vendor's own Python connector, no SQLAlchemy URL needed -- a second alternative to receipts_db_path, needed for Snowflake key-pair auth (a SQLAlchemy URL cannot carry connect_args). Configure at most one… _(full docs in schema.json + component README)_ |
| `receipts_sql_schema` | `str` | — | receipts_sql_url_env_var/receipts_sql_connection only -- namespace holding the five receipt tables. Must already exist (this writer never issues CREATE SCHEMA). |
| `receipts_sql_table_prefix` | `str` | — | receipts_sql_url_env_var/receipts_sql_connection only -- prefix for the five receipt table names. |
| `scope_metadata_key` | `str` | — | Per-user scoping: the chunk metadata field naming who may see a chunk (e.g. 'owner'; carry it onto chunks with context_engineering_pipeline's metadata_columns). Searches then return only the caller's chunks, scope_shared… _(full docs in schema.json + component README)_ |
| `scope_user_template` | `str` | — | Per-user scoping on the stdio MCP server: template for KNOWLEDGE_SEARCH_SCOPE_USER, resolved by the calling agent's {tag.*} substitution when the server is spawned, e.g. '{tag.requester_email}' from a Slack- or web-trigg… _(full docs in schema.json + component README)_ |
| `scope_shared_values` | `List[str]` | `list()` | Per-user scoping: values of scope_metadata_key everyone may see (e.g. ['everyone']). |
| `scope_include_unscoped` | `bool` | `true` | Per-user scoping: also return chunks with no scope_metadata_key (shared knowledge indexed without an owner). |
| `remember_sql_url_env_var` | `str` | — | Personal notes: env var holding a SQLAlchemy URL. Set (needs scope_metadata_key), the MCP server also offers remember(note) and forget(note_id). A note is saved to remember_table with owner = the caller (scope_user_templ… _(full docs in schema.json + component README)_ |
| `remember_table` | `str` | `"personal_notes"` | Personal notes: table (or schema.table) for remember(); created if missing. |
| `scope_groups_sql_url_env_var` | `str` | — | Per-user scoping: env var with a SQLAlchemy URL for scope_groups_query (defaults to remember_sql_url_env_var). |
| `scope_groups_query` | `str` | — | Per-user scoping: SQL returning the caller's groups (first column), :user bound to the caller, e.g. "SELECT 'team:' \|\| team FROM team_members WHERE lower(email) = :user". A note shared with team:exec then reaches that… _(full docs in schema.json + component README)_ |
| `share_audiences` | `List[str]` | `list()` | Promotion: audiences a note may be shared with, 'value' or 'value\|Label' (e.g. ['team:exec\|Exec team', 'everyone\|Everyone']). Set (needs remember_sql_url_env_var), the MCP server offers share(note_id, audience), which… _(full docs in schema.json + component README)_ |
| `share_requests_table` | `str` | `"hitl_requests"` | Promotion: the review site's requests table (static_site hitl.requests_table). |
| `share_events_table` | `str` | `"hitl_events"` | Promotion: the review site's events table (static_site hitl.events_table). |
| `share_approvers` | `List[str]` | `list()` | Promotion: who may approve a share (emails or '@domain'); the person asking never can. |
| `run_id_template` | `str` | `"{run_id}"` | Template for the KNOWLEDGE_SEARCH_RUN_ID env var set on the stdio MCP server (only when mcp_server_resource_key is also set) -- the calling agent component's own generic {run_id}/{tag.*} substitution resolves it to the r… _(full docs in schema.json + component README)_ |
| `inspection_asset_name` | `str` | `"knowledge_search_tools"` | Asset key for the inspection asset reporting this server's configured settings. null for none, when only agents use this server. |

[//]: # (FIELDS:END)

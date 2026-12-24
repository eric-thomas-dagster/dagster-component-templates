# Vector Store Query Asset

> **🔑 API key required.** This component calls an LLM provider. Set `OPENAI_API_KEY` for OpenAI (default), or configure an alternate provider (Anthropic / Azure OpenAI / Ollama / etc.) via the component's `provider`, `model`, and `api_key_env_var` fields. See the schema for the exact field names this component exposes.

Query vector databases for semantic search using embeddings. Returns most relevant documents based on similarity. Works seamlessly with Dagster's IO manager pattern - connect query embedding assets and automatically search!

## Purpose

Perform semantic search across your vector database. Perfect for RAG systems, document search, and similarity finding.

## AWS S3 Vectors (`provider: s3vectors`)

Native vector storage in S3 (GA since December 2025). Requires `vector_bucket_name` and `aws_region` (both required only for this provider). `filter_metadata` (a JSON string, e.g. `'{"species": "canine"}'`) maps directly onto S3 Vectors' own `filter` parameter and genuinely restricts results for this provider.

`demo_mode` (default `true`) queries a local JSON file instead of a real AWS account -- point `connection_string` at the same path [`VectorStoreWriterComponent`](../vector_store_writer)'s demo mode wrote to (with `demo_mode: true` on both sides) to query what it wrote, with a real brute-force cosine ranking over that file. Set `demo_mode: false` for a real bucket.

## Shared connections (`chroma_resource_key` / `qdrant_resource_key`)

For `provider: chromadb` or `provider: qdrant`, set `chroma_resource_key` (or `qdrant_resource_key`) to the `resource_key` of a registered [`ChromaResourceComponent`](../../../resources/chroma_resource) (or [`QdrantResourceComponent`](../../../resources/qdrant_resource)) to query through that shared connection instead of `connection_string`/`api_key` -- the same resource `vector_store_writer` (or any other component) already points at. Precedence, not an exclusivity rule: set it and it wins, leave it unset and `connection_string`/`api_key` keep working exactly as before. Also honored by `track_retrieval_count`'s write-back. Ignored for every other provider.

## LanceDB (`provider: lancedb`)

Embedded by default -- no account, server, or API key needed for a local `connection_string`. `connection_string` is passed straight through to `lancedb.connect()` unmodified, and lancedb's own backend genuinely supports an `s3://bucket/prefix` URI there -- the recommended pattern for a real vector store on Dagster+ Hybrid with zero extra infrastructure, since a local-path LanceDB directory does not survive separate pods (agent runs, tool subprocesses, and sensors each run in their own pod) but an S3 prefix is shared and durable across all of them.

Set `lancedb_storage_options` for explicit AWS region/credentials/custom-endpoint overrides (confirmed real keys from lancedb's own installed `connect()` docstring and https://docs.lancedb.com/storage/ -- without this field an S3 connection relies entirely on ambient AWS credentials in the process environment):

```yaml
type: dagster_community_components.VectorStoreQueryComponent
attributes:
  asset_name: search_results
  provider: lancedb
  collection_name: documents
  connection_string: s3://my-bucket/lancedb
  lancedb_storage_options:
    aws_region: us-east-1
    aws_access_key_id: ${AWS_ACCESS_KEY_ID}
    aws_secret_access_key: ${AWS_SECRET_ACCESS_KEY}
```

Use the same `connection_string`/`lancedb_storage_options` as [`VectorStoreWriterComponent`](../vector_store_writer) to read from (and, with `track_retrieval_count`, write back to) the same S3-backed table.

**Compatible with:**
- Embedding Generator (producing query embeddings as array or list)
- Any asset producing embedding array/list
- Can also accept direct query text (will generate embeddings internally)

## Features

- **Multiple Providers**: ChromaDB, Pinecone, Qdrant, FAISS, AWS S3 Vectors
- **Configurable Results**: Control number of results (top_k)
- **Metadata Filtering**: Filter results by metadata
- **Distance/Similarity Scores**: Include similarity metrics
- **DataFrame Output**: Results in pandas DataFrame
- **IO Manager Compatible**: Works with upstream embedding assets via visual connections

## Configuration

### Required
- **asset_name** (string), **provider** (string), **collection_name** (string)

### Optional
- **query_text** (string) - Query text (alternative to embedding)
- **top_k** (integer) - Number of results (default: `10`)
- **connection_string** (string), **api_key** (string) - `${API_KEY}`
- **include_distances** (boolean) - default: `true`

## Input & Output

### Input Requirements
Accepts query embeddings from upstream assets via IO manager:
- **Array**: NumPy array of query embedding
- **List**: Python list of query embedding values
- **Alternative**: Can use `query_text` parameter instead of upstream input (will generate embeddings internally)

### Output Format
Returns a Pandas DataFrame with search results containing:
- `id`: Document identifier
- `score`: Similarity score
- `text`: Document text content
- `metadata`: Additional metadata columns (if available)

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset |
| `provider` | `str` | Provider: 'pinecone', 'chromadb', 'faiss', 'qdrant', 's3vectors', 'lancedb' |
| `collection_name` | `str` | Collection/index name |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `connection_string` | `str` | — | Connection string |
| `api_key` | `str` | — | API key (use ${VAR_NAME} for environment variable) |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description |
| `group_name` | `str` | — | Asset group |
| `owners` | `List[str]` | — | Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com'] |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'} |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog, e.g. ['snowflake', 'python']. Auto-inferred from component name if not set. |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage mapping: output column name → list of upstream column names it was derived from, e.g. {'revenue': ['price', 'quantity']} |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. 'single_run' materializes an entire backfill range in ONE run: the component processes each partition key in the range in turn (filtering upstream rows by partition_da… _(full docs in schema.json + component README)_ |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys (no data passed at runtime). |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am). |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', or None for unpartitioned |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_date_column` | `Union[str, int]` | — | Column used to filter upstream DataFrame to the current date partition key. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b,customer_c'. |
| `partition_static_dim` | `str` | — | Dimension name for the static axis in multi-partitioning, e.g. 'customer' or 'region'. |
| `partition_static_column` | `Union[str, int]` | — | Column used to filter upstream DataFrame to the current static partition dimension (e.g. 'customer_id'). |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `filter_metadata` | `str` | — | JSON filter for metadata |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `query_text` | `str` | — | Direct query text (alternative to embedding) |
| `top_k` | `int` | `10` | Number of results |
| `pinecone_resource_key` | `str` | — | Name (resource_key) of the Pinecone connection to use, set up once in this project. Used when provider is 'pinecone', instead of api_key. |
| `chroma_resource_key` | `str` | — | Optional key of a registered ChromaResourceComponent (resources/chroma_resource). Only used when provider='chromadb'. When set, the client comes from that resource's get_client() instead of building a fresh chromadb.Pers… _(full docs in schema.json + component README)_ |
| `qdrant_resource_key` | `str` | — | Optional key of a registered QdrantResourceComponent (resources/qdrant_resource). Only used when provider='qdrant'. When set, the client comes from that resource's get_client() instead of building a fresh QdrantClient fr… _(full docs in schema.json + component README)_ |
| `include_distances` | `bool` | `true` | Include similarity distances |
| `embedding_column` | `Union[str, int]` | `"embedding"` | Column name containing query embeddings in the upstream DataFrame |
| `query_text_column` | `Union[str, int]` | — | Column with query text to copy into output rows (helps downstream rerankers correlate query+document) |
| `search_mode` | `Literal['vector', 'full_text', 'hybrid']` | `"vector"` | 'vector' (default): today's behavior, ranked purely by embedding similarity. 'full_text': fetches top_k * oversample_factor candidates by vector similarity, then re-ranks them by real BM25 (rank_bm25) relevance to query_… _(full docs in schema.json + component README)_ |
| `oversample_factor` | `int` | `5` | Only used when search_mode is 'full_text' or 'hybrid': fetches top_k * oversample_factor candidates before re-ranking down to top_k. Ignored for search_mode='vector'. |
| `rerank_model` | `str` | — | Any litellm-supported rerank model (e.g. Cohere's 'rerank-english-v3.0'). When set, re-ranks the final candidate set (after search_mode's own ranking) by relevance to query_text via litellm.rerank(), replacing 'distance'… _(full docs in schema.json + component README)_ |
| `rerank_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of rerank_api_key_env_var, when rerank_model is set. |
| `rerank_api_key_env_var` | `str` | `"COHERE_API_KEY"` | Only used when rerank_model is set: env var holding the rerank provider's API key. |
| `text_metadata_key` | `str` | `"text"` | Only used when search_mode is 'full_text'/'hybrid', or rerank_model is set: the metadata/payload key holding each candidate's text content, for providers that don't return document text natively (pinecone/qdrant/faiss/s3… _(full docs in schema.json + component README)_ |
| `score_threshold` | `float` | — | Drops hits past this threshold, applied last (after search_mode and rerank_model). When rerank_model is set: drops hits whose relevance_score is BELOW this value (higher is better). Otherwise, auto-detected from whicheve… _(full docs in schema.json + component README)_ |
| `review_margin` | `float` | — | Requires score_threshold to also be set. Samples every retrieval candidate within this margin of score_threshold (in the metric's own raw units -- relevance_score/score/distance, whichever the run actually produced) into… _(full docs in schema.json + component README)_ |
| `review_output_path` | `str` | — | JSONL file path for review_margin's calibration log (append mode, parent dirs created automatically). Required when review_margin is set; ignored otherwise. |
| `exclude_disabled` | `bool` | `false` | Drop hits whose 'enabled' metadata key is explicitly false -- the write side of this pairing is vector_store_writer's enabled_column (or its override_enabled run-config override). A hit with no 'enabled' key at all (vect… _(full docs in schema.json + component README)_ |
| `track_retrieval_count` | `bool` | `false` | Opt-in write side-effect on an otherwise read-only component: after each query, increments a 'retrieval_count' metadata field on every returned hit's own vector in the store (starting from 0 if absent), persisted via eac… _(full docs in schema.json + component README)_ |
| `vector_bucket_name` | `str` | — | S3 Vectors bucket name. Required when provider='s3vectors'. Ignored by every other provider. |
| `aws_region` | `str` | — | AWS region for the s3vectors client. Required when provider='s3vectors'. Ignored by every other provider. |
| `demo_mode` | `bool` | `true` | Only affects provider='s3vectors' -- queries a local JSON-file-backed fake instead of a real AWS account (no effect on chromadb/pinecone/qdrant/faiss). Set false for a real S3 Vectors bucket. Point `connection_string` at… _(full docs in schema.json + component README)_ |
| `lancedb_storage_options` | `Dict[str, str]` | — | Only affects provider='lancedb'. Passed through unmodified to `lancedb.connect(connection_string, storage_options=...)` -- confirmed live against the installed lancedb 0.41.0 `connect()` signature, which genuinely accept… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `include_preview_metadata` | `bool` | `true` | Include a sample of hits (first preview_rows rows, or a random sample for a large result set) in run metadata as 'sample_hits', alongside the always-present queries_count/hits_count/avg_distance/min_distance/max_distance… _(full docs in schema.json + component README)_ |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata. For long DataFrames (>10x preview_rows), a random sample is used; otherwise head(). |
| `upstream_asset_key` | `Union[str, List[str]]` | — | Upstream asset key providing a DataFrame with query embeddings (and/or per-row query text via query_text_column). Optional when query_text is set (as a static field, or per-run via VectorStoreQueryRunConfig) -- an ad-hoc… _(full docs in schema.json + component README)_ |
| `embed_provider` | `str` | — | Embeds query_text/query_text_column with this provider ('sentence_transformers', 'openai', 'cohere', 'litellm') when no embedding_column is present on upstream (or there is no upstream at all) -- e.g. for an ad-hoc retri… _(full docs in schema.json + component README)_ |
| `embed_model` | `str` | — | Model name for embed_provider (e.g. 'all-MiniLM-L6-v2', 'text-embedding-3-small'). Each provider has its own sane default if unset. |
| `embedding_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of embed_api_key_env_var, when embed_provider is openai or litellm. |
| `embed_api_key_env_var` | `str` | — | Env var holding embed_provider's API key (openai/cohere/litellm only; sentence_transformers needs none). |
| `knowledge_asset_key` | `str` | — | Infers embed_model from this asset's own last materialization metadata (the `embedding_model` key context_engineering_pipeline/vector_store_writer already promote to top-level metadata), so an ad-hoc retrieval test doesn… _(full docs in schema.json + component README)_ |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |

[//]: # (FIELDS:END)

## Example Pipeline

### Query Embedding → Vector Search

```yaml
# 1. Generate query embedding
- type: EmbeddingGeneratorComponent
  attributes:
    asset_name: query_embedding
    provider: openai
    model: text-embedding-3-small
    text_input: "How do I deploy to production?"
    api_key: ${OPENAI_API_KEY}
    output_format: array

# 2. Search vector store
- type: VectorStoreQueryComponent
  attributes:
    asset_name: search_results
    provider: chromadb
    collection_name: my_docs
    connection_string: ./chroma_db
    top_k: 5
```

**Visual Connections:**
```
query_embedding → search_results
```

## Standalone Examples

### Basic Query with Direct Text
```yaml
type: dagster_community_components.VectorStoreQueryComponent
attributes:
  asset_name: search_results
  provider: chromadb
  collection_name: documents
  query_text: "How do I deploy to production?"
  top_k: 5
```

### With Pinecone
```yaml
type: dagster_community_components.VectorStoreQueryComponent
attributes:
  asset_name: pinecone_results
  provider: pinecone
  collection_name: my-index
  query_text: "${USER_QUERY}"
  api_key: ${PINECONE_API_KEY}
  top_k: 10
```

### With AWS S3 Vectors
```yaml
type: dagster_community_components.VectorStoreQueryComponent
attributes:
  asset_name: s3_vector_results
  provider: s3vectors
  collection_name: my-index
  vector_bucket_name: my-vector-bucket
  aws_region: us-east-2
  top_k: 10
  filter_metadata: '{"category": "support"}'
  demo_mode: true  # query the same local JSON file the writer's demo mode wrote to
```

### From Upstream Embedding
```yaml
# Generate embedding for query
- type: EmbeddingGeneratorComponent
  attributes:
    asset_name: user_query_embedding
    provider: openai
    model: text-embedding-3-small
    text_input: "${USER_QUERY}"
    api_key: ${OPENAI_API_KEY}
    output_format: list

# Search with embedding
- type: VectorStoreQueryComponent
  attributes:
    asset_name: relevant_docs
    provider: chromadb
    collection_name: documents
    top_k: 10
    include_distances: true
```

## Calibrating `score_threshold`

`score_threshold` is an uncalibrated cutoff by default -- there's no built-in way to know whether it's actually keeping relevant results and dropping irrelevant ones without human judgment on real near-miss retrievals. `review_margin` + `review_output_path` sample exactly those near-miss candidates (both near-miss kept and near-miss dropped, not just whichever side of the cutoff won) into a JSONL log for a human to label `relevant`/`not_relevant`/`cant_tell`:

```yaml
type: dagster_community_components.VectorStoreQueryComponent
attributes:
  asset_name: support_search_results
  provider: chromadb
  collection_name: support_docs
  score_threshold: 0.35
  review_margin: 0.05
  review_output_path: /tmp/support_search_review.jsonl
```

Point `RetrievalRelevanceCalibrationCheckComponent` (`assets/ai/retrieval_relevance_calibration_check`) at a labeled copy of that file to get precision/recall/F1 at the threshold actually used, plus a threshold-sweep recommendation. `score_threshold` is direction-dependent on what the provider/rerank setup actually returns -- `relevance_score`/`score` are higher-is-better, `distance` is lower-is-better -- and both the review log and the calibration component handle this per-record rather than assuming one direction. See that component's own README for the full workflow.

## Requirements
- chromadb >= 0.4.0, pinecone-client >= 3.0.0
- qdrant-client >= 1.7.0, faiss-cpu >= 1.7.4
- lancedb >= 0.41.0 (embedded/local by default, no account needed; also supports a real `s3://` connection_string -- see `lancedb_storage_options`)
- pandas >= 2.0.0

## Asset Dependencies & Lineage

This component supports a `deps` field for declaring upstream Dagster asset dependencies:

```yaml
attributes:
  # ... other fields ...
  deps:
    - raw_orders              # simple asset key
    - raw/schema/orders       # asset key with path prefix
```

`deps` draws lineage edges in the Dagster asset graph without loading data at runtime. Use it to express that this asset depends on upstream tables or assets produced by other components.

Dependencies can also be wired externally via `map_resolved_asset_specs()` in `definitions.py` — the same approach used by [Dagster Designer](https://github.com/eric-thomas-dagster/dagster_designer).

## License
MIT License

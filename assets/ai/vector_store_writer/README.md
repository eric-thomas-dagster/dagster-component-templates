# Vector Store Writer Asset

> **🔑 API key required.** This component calls an LLM provider. Set `OPENAI_API_KEY` for OpenAI (default), or configure an alternate provider (Anthropic / Azure OpenAI / Ollama / etc.) via the component's `provider`, `model`, and `api_key_env_var` fields. See the schema for the exact field names this component exposes.

Write embeddings to vector databases (Pinecone, ChromaDB, Qdrant, FAISS, AWS S3 Vectors, LanceDB) with metadata and batch operations. Works seamlessly with Dagster's IO manager pattern - connect embedding assets and automatically store vectors!

## Purpose

Store vector embeddings for semantic search and RAG systems. Supports ChromaDB (local), Pinecone (cloud), Qdrant, FAISS, AWS S3 Vectors, and LanceDB (local by default, or S3-backed for a real, zero-extra-infrastructure knowledge base on Dagster+ Hybrid).

## AWS S3 Vectors (`provider: s3vectors`)

Native vector storage in S3 (GA since December 2025) -- no separate vector database to run or pay for if you're already on AWS. Requires `vector_bucket_name` and `aws_region` (both required only for this provider). The vector bucket and index are created automatically on first write if they don't already exist, with `dataType: float32` and `distanceMetric: cosine` (hardcoded, matching how the existing Qdrant branch also hardcodes cosine distance rather than exposing a config field). Writes batch at a hard AWS limit of 500 vectors per call regardless of `batch_size`.

`demo_mode` (default `true`) is specific to this provider -- it writes to a local JSON file instead of a real AWS account, so you can build and test a pipeline before paying for anything. Point [`VectorStoreQueryComponent`](../vector_store_query)'s `connection_string` at the same path (and set its `demo_mode: true` too) to query what this component wrote in demo mode. Set `demo_mode: false` for a real bucket.

## LanceDB (`provider: lancedb`)

Embedded by default -- no account, server, or API key needed for a local `connection_string`, same tier as FAISS. `connection_string` is a local directory (default `./lancedb_data`); `collection_name` is the table name, created on first write via `db.create_table` and upserted into on every later write via `merge_insert("chunk_id").when_matched_update_all().when_not_matched_insert_all()` -- a real, confirmed `lancedb` 0.41.0 API, matching the same upsert pattern [`context_engineering_pipeline`](../context_engineering_pipeline)'s own `write_vector_store` op already uses for this provider. The id column is always stored as `chunk_id` and the embedding as `vector` (lancedb's own vector-column convention) -- this is also exactly the shape [`VectorStoreQueryComponent`](../vector_store_query)'s `provider: lancedb` already expects to read, so the two components interoperate directly. `prune_missing_sources` is supported (via `tbl.delete(...)`, same as chromadb/pinecone/qdrant).

### A real knowledge base on Dagster+ Hybrid: S3-backed LanceDB

LanceDB is not only embedded/local -- `connection_string` is passed straight through to `lancedb.connect()` unmodified, and lancedb's own backend genuinely supports an `s3://bucket/prefix` URI there. This is the recommended pattern for a real vector store on Dagster+ Hybrid with zero extra infrastructure: a local-path LanceDB directory does not survive separate pods (agent runs, tool subprocesses, and sensors each run in their own pod), but an S3 prefix is shared and durable across all of them.

Set `lancedb_storage_options` for explicit AWS region/credentials/custom-endpoint overrides (confirmed real keys from lancedb's own installed `connect()` docstring and https://docs.lancedb.com/storage/ -- without this field an S3 connection relies entirely on ambient AWS credentials in the process environment):

```yaml
type: dagster_community_components.VectorStoreWriterComponent
attributes:
  asset_name: vector_store_index
  provider: lancedb
  collection_name: documents
  connection_string: s3://my-bucket/lancedb
  lancedb_storage_options:
    aws_region: us-east-1
    aws_access_key_id: ${AWS_ACCESS_KEY_ID}
    aws_secret_access_key: ${AWS_SECRET_ACCESS_KEY}
```

Set the matching `connection_string`/`lancedb_storage_options` on [`VectorStoreQueryComponent`](../vector_store_query) to read from the same S3-backed table.

### Bucket/index creation is idempotent

The `create_vector_bucket`/`create_index` calls are safe to re-run: AWS's `ConflictException` (bucket or index name already exists -- whether created by hand or by an earlier run) is caught and treated as success, never surfaced as a run failure.

### Bringing your own bucket and index (`manage_bucket_and_index: false`)

By default this component needs `s3vectors:CreateVectorBucket`/`CreateIndex` permission in addition to the write/read permissions below. If your IAM policy doesn't grant those -- for example a least-privilege policy scoped to just:

```json
{
  "Effect": "Allow",
  "Action": ["s3vectors:PutVectors", "s3vectors:QueryVectors", "s3vectors:GetVectors", "s3vectors:ListVectors"],
  "Resource": "arn:aws:s3vectors:<region>:<account-id>:bucket/<vector_bucket_name>/index/<collection_name>"
}
```

set `manage_bucket_and_index: false`, and create the bucket and index yourself (console, CLI, or IaC) before the first run. With this set, the component skips both create calls entirely and writes straight to the existing bucket/index.

### Filterable metadata's 2 KB limit (`nonfilterable_metadata_keys`)

S3 Vectors caps **filterable** metadata at 2 KB per vector (40 KB total per vector across filterable + non-filterable) -- a write with a filterable value over that limit is rejected outright. Chunk text commonly exceeds 2 KB, so by default (`nonfilterable_metadata_keys` left unset) this component declares `text_column` non-filterable when it creates the index, which lifts it to the 40 KB total cap instead. A non-filterable key is still returned with every query result -- it just can't be used in a query's metadata filter.

This is permanent: AWS's `CreateIndex` does not allow changing an index's non-filterable keys after creation, so this field only has an effect the first time an index is created (and has no effect at all when `manage_bucket_and_index: false`, since no `CreateIndex` call happens). Set `nonfilterable_metadata_keys: []` to keep `text_column` filterable instead (only safe if your chunks are reliably short), or list your own keys (max 10, AWS's own limit).

## Shared connections (`chroma_resource_key` / `qdrant_resource_key`)

For `provider: chromadb` or `provider: qdrant`, you can point this writer at a shared connection instead of repeating `connection_string`/`api_key` here: set `chroma_resource_key` (or `qdrant_resource_key`) to the `resource_key` of a registered [`ChromaResourceComponent`](../../../resources/chroma_resource) (or [`QdrantResourceComponent`](../../../resources/qdrant_resource)), and that resource's own client is used instead of building a fresh one. This is precedence, not an exclusivity rule -- set the resource key and it wins; leave it unset and `connection_string`/`api_key` keep working exactly as before. Ignored for every other provider.

## Stable ids and pruning deleted sources (`id_column` / `prune_missing_sources`)

By default every vector gets a positional id (`doc_{i}`), derived from the row's position in the
DataFrame -- fine for a one-shot write, but not idempotent: if row order ever changes between runs,
a later run can silently overwrite a *different* document's vector at the same position, or leave
an old document's vector behind forever once it's no longer produced upstream. Set `id_column` to a
column holding a stable per-row id (a document or chunk id) and every provider derives the vector's
id from that value instead, so re-running with the same source data updates the same vectors.

With `id_column` set, `prune_missing_sources: true` also deletes any vector already in the
collection whose id is **not** present in this run's data -- treating this run as the full current
source catalog, not an incremental batch (the same contract as
[`knowledge_graph_builder`](../knowledge_graph_builder)'s own `prune_missing_sources`). Supported on
`chromadb`, `pinecone` and `qdrant` (each can list and delete by id). Not supported on `faiss` (no
delete API -- would need a full index rebuild) or `s3vectors` (not yet implemented here); either
raises a clear error at component-construction time rather than silently no-oping. Qdrant requires
point ids to be an unsigned integer or a UUID, so a non-numeric, non-UUID `id_column` value is
mapped to a deterministic UUID5 (same input always maps to the same id).

## Vector-Metadata Contract (`embedding_model` / `embedding_model_column`)

[`document_chunker`](../document_chunker#vector-metadata-contract) and
[`text_chunker`](../text_chunker#vector-metadata-contract)'s own `stamp_chunk_contract` (and
[`context_engineering_pipeline`'s `stamp_provenance`](../context_engineering_pipeline#receipt-ready-context))
stamp `document_id`/`source_uri`/`page_start`/`page_end`/`section`/`chunk_index`/`chunk_id`/
`content_hash`/`extractor_version` onto every chunk upstream of this component. This component
completes that contract end-to-end:

- Any of those columns present on the upstream DataFrame are carried into every vector's own
  metadata automatically -- the same auto-include mechanism `enabled_column` already uses below --
  so you don't have to repeat every field's name in `metadata_columns` to keep the contract alive
  through this last step.
- `id_column`, left unset, falls back to an upstream `chunk_id` column when present (instead of the
  positional `doc_{i}` default) for idempotent vector ids with nothing to configure. This fallback
  does **not** satisfy `prune_missing_sources`'s own stricter requirement that `id_column` be set
  explicitly.
- Fields that are `null` by design (`page_start`/`page_end`/`source_uri`/`section`, when their
  source column was never set upstream) are dropped from a vector's metadata rather than written as
  `None` -- some providers don't accept non-str/int/float/bool metadata values.
- `embedding_model` (and the per-row `embedding_model_column` override) stamps the one contract
  field a chunker can't: `document_chunker`/`text_chunker` run *before* embedding, so they have no
  model name to stamp themselves. Set here, it's also promoted to this asset's own run metadata --
  the exact `embedding_model` key `vector_store_query`'s `knowledge_asset_key` already reads back
  via `_infer_embed_model_from_asset` (previously a real gap: this component never actually wrote
  that key, despite `vector_store_query`'s own docs describing it as already promoted).

## Ingestion

Two ways to get embeddings in, set exactly one:

- **`upstream_asset_key`**: the usual Dagster way -- point at any asset producing a DataFrame with `embedding_column`.
- **`source: {kind: warehouse_query, resource_key: ..., sql: ...}`**: pull rows directly via SQL -- e.g. embeddings already computed and stored in a warehouse table, indexed without an intermediate Dagster asset. Works out of the box with `duckdb_resource` and any resource exposing `.get_engine()` (SQLAlchemy) or `.get_connection()` (DB-API).

This mirrors `context_engineering_pipeline`'s dual-ingestion design, so this component can be used standalone (asset-by-asset, for finer-grained lineage/control) with the same source flexibility as the bundled pipeline.

**Compatible with:**
- Embedding Generator (with `output_format: dataframe`)
- Any asset producing DataFrame with embedding column
- DataFrame Transformer (operating on embedding DataFrames)

## Features

- **Multiple Providers**: Pinecone, ChromaDB, Qdrant, FAISS, AWS S3 Vectors
- **Batch Writing**: Efficient batch operations
- **Metadata Support**: Store text and custom metadata with vectors
- **Upsert Support**: Update existing vectors
- **IO Manager Compatible**: Works with upstream embedding assets via visual connections

## Configuration

### Required
- **asset_name** (string), **provider** (string), **collection_name** (string)

### Optional
- **embedding_column** (string) - default: `"embedding"`
- **text_column** (string) - default: `"text"`
- **metadata_columns** (list) - Additional metadata columns
- **connection_string** (string) - Connection string/path
- **api_key** (string) - API key (`${API_KEY}`)
- **batch_size** (integer) - default: `100`
- **upsert** (boolean) - default: `true`
- **id_column** (string) - stable per-row source id, instead of positional ids
- **prune_missing_sources** (boolean) - default: `false` - delete vectors whose source is gone (requires `id_column`; chromadb/pinecone/qdrant only)

## Input & Output

### Input Requirements
Accepts embeddings DataFrame from upstream assets via IO manager:
- **DataFrame**: Must have an `embedding` column (configurable via `embedding_column` parameter)
- **Optional columns**: `text` column (configurable via `text_column`) and any metadata columns

### Output Format
Returns a dictionary with status information:
- `status`: Success/failure indicator
- `vectors_written`: Number of vectors stored
- `collection_name`: Name of the collection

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
| `connection_string` | `str` | — | Connection string or path |
| `api_key` | `str` | — | API key (use ${VAR_NAME} for environment variable) |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `batch_size` | `int` | `100` | Batch size |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description |
| `group_name` | `str` | — | Asset group |
| `owners` | `List[str]` | — | Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com'] |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'} |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog, e.g. ['snowflake', 'python']. Auto-inferred from component name if not set. |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage mapping: output column name → list of upstream column names it was derived from, e.g. {'revenue': ['price', 'quantity']} |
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

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `embedding_column` | `Union[str, int]` | `"embedding"` | Column with embeddings |
| `text_column` | `Union[str, int]` | `"text"` | Column with text |
| `metadata_columns` | `List[str]` | — | Additional metadata columns |
| `enabled_column` | `str` | — | Column (bool-like) marking each row enabled/disabled. Written into every vector's own metadata as 'enabled' -- re-running the writer with a changed value updates it in place (upsert), no delete needed. A missing/NaN valu… _(full docs in schema.json + component README)_ |
| `pinecone_resource_key` | `str` | — | Name (resource_key) of the Pinecone connection to use, set up once in this project. Used when provider is 'pinecone', instead of api_key. |
| `chroma_resource_key` | `str` | — | Optional key of a registered ChromaResourceComponent (resources/chroma_resource). Only used when provider='chromadb'. When set, the client comes from that resource's get_client() instead of building a fresh chromadb.Pers… _(full docs in schema.json + component README)_ |
| `qdrant_resource_key` | `str` | — | Optional key of a registered QdrantResourceComponent (resources/qdrant_resource). Only used when provider='qdrant'. When set, the client comes from that resource's get_client() instead of building a fresh QdrantClient fr… _(full docs in schema.json + component README)_ |
| `id_column` | `str` | — | Column with a stable per-row source id (e.g. a document or chunk id). When set, vector ids are derived from this column's value instead of the row's position in the DataFrame, so upserts are idempotent across runs (today… _(full docs in schema.json + component README)_ |
| `embedding_model` | `str` | — | Model name stamped as `embedding_model` metadata on every vector (e.g. 'text-embedding-3-small', 'all-MiniLM-L6-v2'), and promoted to this asset's own run metadata -- completing the vector-metadata contract that document… _(full docs in schema.json + component README)_ |
| `embedding_model_column` | `str` | — | Column already holding a per-row embedding model name (e.g. when different rows were embedded by different models/providers), stamped as `embedding_model` metadata per vector instead of the static `embedding_model` field… _(full docs in schema.json + component README)_ |
| `prune_missing_sources` | `bool` | `false` | After writing, delete every vector in the collection whose id_column value is not present in this run's data -- treats this run as the FULL current source catalog, not an incremental batch (the same contract as knowledge… _(full docs in schema.json + component README)_ |
| `upsert` | `bool` | `true` | Upsert if exists |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `include_preview_metadata` | `bool` | `true` | Include a sample of written rows (text/metadata columns, not the raw embedding vectors) in run metadata. |
| `preview_rows` | `int` | `20` | Rows to include in the sample preview when `include_preview_metadata` is True. For long DataFrames (>10x preview_rows), a random sample is used so the preview reflects the data distribution; otherwise head() is used. |
| `upstream_asset_key` | `Union[str, List[str]]` | — | Upstream asset key providing a DataFrame with embeddings to write. Mutually exclusive with `source` -- set exactly one. |
| `source` | `Dict[str, Any]` | — | Pull rows directly via SQL instead of from an upstream asset -- e.g. embeddings already computed and stored in a warehouse table: {kind: warehouse_query, resource_key: <registered resource>, sql: <query>}. resource_key m… _(full docs in schema.json + component README)_ |
| `vector_bucket_name` | `str` | — | S3 Vectors bucket name. Required when provider='s3vectors'. Ignored by every other provider. |
| `aws_region` | `str` | — | AWS region for the s3vectors client. Required when provider='s3vectors'. Ignored by every other provider. |
| `demo_mode` | `bool` | `true` | Only affects provider='s3vectors' -- writes to a local JSON-file-backed fake instead of a real AWS account (no effect on chromadb/pinecone/qdrant/faiss, which have no demo concept and always hit the real/local service th… _(full docs in schema.json + component README)_ |
| `lancedb_storage_options` | `Dict[str, str]` | — | Only affects provider='lancedb'. Passed through unmodified to `lancedb.connect(connection_string, storage_options=...)` -- confirmed live against the installed lancedb 0.41.0 `connect()` signature, which genuinely accept… _(full docs in schema.json + component README)_ |
| `manage_bucket_and_index` | `bool` | `true` | Only affects provider='s3vectors'. When true (default), creates the vector bucket and index on first write if they don't already exist -- idempotently, so a conflict from a bucket/index that already exists (created by ha… _(full docs in schema.json + component README)_ |
| `nonfilterable_metadata_keys` | `List[str]` | — | Only affects provider='s3vectors', and only takes effect the first time an index is created (manage_bucket_and_index=true) -- AWS's CreateIndex does not allow changing an index's non-filterable metadata keys afterward. F… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Example Pipeline

### Complete RAG Indexing Pipeline

```yaml
# 1. Extract text from documents
- type: DocumentTextExtractorComponent
  attributes:
    asset_name: docs_text
    file_path: /path/to/docs/

# 2. Chunk documents
- type: TextChunkerComponent
  attributes:
    asset_name: doc_chunks
    chunking_strategy: fixed_tokens
    chunk_size: 512
    output_format: dataframe

# 3. Generate embeddings
- type: EmbeddingGeneratorComponent
  attributes:
    asset_name: embeddings
    provider: openai
    model: text-embedding-3-small
    api_key: ${OPENAI_API_KEY}
    output_format: dataframe

# 4. Write to vector store
- type: VectorStoreWriterComponent
  attributes:
    asset_name: vector_index
    provider: chromadb
    collection_name: my_docs
    connection_string: ./chroma_db
```

**Visual Connections:**
```
docs_text → doc_chunks → embeddings → vector_index
```

## Standalone Examples

### ChromaDB (Local)
```yaml
type: dagster_community_components.VectorStoreWriterComponent
attributes:
  asset_name: vector_index
  provider: chromadb
  collection_name: documents
  connection_string: ./chroma_db
```

### Pinecone (Cloud)
```yaml
type: dagster_community_components.VectorStoreWriterComponent
attributes:
  asset_name: pinecone_index
  provider: pinecone
  collection_name: my-index
  api_key: ${PINECONE_API_KEY}
```

### AWS S3 Vectors
```yaml
type: dagster_community_components.VectorStoreWriterComponent
attributes:
  asset_name: s3_vector_index
  provider: s3vectors
  collection_name: my-index
  vector_bucket_name: my-vector-bucket
  aws_region: us-east-2
  demo_mode: true  # local JSON file -- set false for a real bucket
  # manage_bucket_and_index: false  # bring your own bucket/index + least-privilege IAM
  # nonfilterable_metadata_keys: []  # keep text_column filterable (default excludes it)
```

### With Custom Metadata Columns
```yaml
# Upstream: Embedding Generator with DataFrame output
- type: EmbeddingGeneratorComponent
  attributes:
    asset_name: doc_embeddings
    provider: openai
    output_format: dataframe

# Write with metadata
- type: VectorStoreWriterComponent
  attributes:
    asset_name: indexed_docs
    provider: chromadb
    collection_name: documents
    embedding_column: embedding
    text_column: text
    metadata_columns: ["title", "author", "date", "category"]
```

## Requirements
- chromadb >= 0.4.0, pinecone-client >= 3.0.0
- qdrant-client >= 1.7.0, faiss-cpu >= 1.7.4
- boto3 >= 1.43 (s3vectors; demo_mode needs no AWS dependency at all)
- lancedb >= 0.41.0 (embedded/local by default, no account needed; also supports a real `s3://` connection_string -- see `lancedb_storage_options`)
- pandas >= 2.0.0, numpy >= 1.24.0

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

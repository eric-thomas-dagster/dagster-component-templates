# Embeddings Generator Component

> **🔑 API key required.** This component calls an LLM provider. Set `OPENAI_API_KEY` for OpenAI (default), or configure an alternate provider (Anthropic / Azure OpenAI / Ollama / etc.) via the component's `provider`, `model`, and `api_key_env_var` fields. See the schema for the exact field names this component exposes.

Generate vector embeddings for text using OpenAI, Cohere, Sentence Transformers, Hugging Face, or litellm. Supports batch processing, dimension reduction, similarity computation, and cost tracking.

## Purpose

The Embeddings Generator Component creates dense vector representations of text that capture semantic meaning. These embeddings are essential for RAG systems, semantic search, clustering, and recommendation engines.

## `provider: litellm`

A universal gateway across every provider litellm supports (Azure, Bedrock, Vertex, Ollama, VoyageAI, Mistral, and more) instead of a separate SDK integration per provider -- useful when you need a provider not covered by the dedicated openai/cohere branches, or want one consistent interface across all of them. `model` follows litellm's own `"<provider>/<model>"` naming, e.g. `"azure/my-embed-deployment"`, `"ollama/nomic-embed-text"`, `"bedrock/amazon.titan-embed-text-v2:0"`.

## Ingestion

Two ways to get the source text in, set exactly one:

- **`upstream_asset_key`**: the usual Dagster way -- point at any asset producing a DataFrame with `input_column`.
- **`source: {kind: warehouse_query, resource_key: ..., sql: ...}`**: pull rows directly via SQL, no upstream asset required. Works out of the box with `duckdb_resource` and any resource exposing `.get_engine()` (SQLAlchemy) or `.get_connection()` (DB-API).

Both additions mirror `context_engineering_pipeline`'s design, so this component can be used standalone (asset-by-asset, for finer-grained lineage/control) with the same capabilities as the bundled pipeline.

## Features

- **Multiple Providers**: OpenAI, Cohere, Sentence Transformers (local), Hugging Face, litellm
- **Batch Processing**: Efficient processing of large datasets
- **Dimension Reduction**: PCA and UMAP for smaller embeddings
- **Cosine Similarity**: Compute pairwise similarities
- **Normalization**: Unit-length embeddings for cosine similarity
- **Caching**: Cache embeddings to avoid recomputation
- **Cost Tracking**: Monitor API costs
- **Local Models**: No API required with Sentence Transformers

## Use Cases

1. **RAG Pipelines**: Embed document chunks for retrieval
2. **Semantic Search**: Find similar content based on meaning
3. **Clustering**: Group similar documents
4. **Duplicate Detection**: Find near-duplicate content
5. **Recommendation Systems**: Content-based recommendations
6. **Classification**: Use embeddings as features

## Prerequisites

- **Python Packages**: Based on provider
  - OpenAI: `openai>=1.0.0`
  - Cohere: `cohere>=4.0.0`
  - Sentence Transformers: `sentence-transformers>=2.0.0`
  - Hugging Face: `huggingface-hub>=0.16.0`
- **API Keys**: For OpenAI/Cohere (not needed for local models)

## Configuration

### OpenAI Embeddings

```yaml
type: dagster_community_components.EmbeddingsGeneratorComponent
attributes:
  asset_name: openai_embeddings
  provider: openai
  model: text-embedding-3-small
  api_key: "${OPENAI_API_KEY}"
  input_column: chunk
  output_column: embedding
  batch_size: 100
  normalize_embeddings: true
  track_costs: true
```

### Local Sentence Transformers (No API)

```yaml
type: dagster_community_components.EmbeddingsGeneratorComponent
attributes:
  asset_name: local_embeddings
  provider: sentence_transformers
  model: all-MiniLM-L6-v2  # or all-mpnet-base-v2
  input_column: text
  output_column: embedding
  batch_size: 32
  normalize_embeddings: true
```

### Cohere Embeddings

```yaml
type: dagster_community_components.EmbeddingsGeneratorComponent
attributes:
  asset_name: cohere_embeddings
  provider: cohere
  model: embed-english-v3.0
  api_key: "${COHERE_API_KEY}"
  input_column: text
  output_column: embedding
  batch_size: 96
```

### With Dimension Reduction

Reduce embedding dimensions to save storage:

```yaml
type: dagster_community_components.EmbeddingsGeneratorComponent
attributes:
  asset_name: reduced_embeddings
  provider: openai
  model: text-embedding-3-large  # 3072 dimensions
  api_key: "${OPENAI_API_KEY}"
  input_column: text
  output_column: embedding

  # Reduce from 3072 to 512 dimensions
  dimension_reduction: pca  # or umap
  target_dimensions: 512

  normalize_embeddings: true
```

### With Similarity Computation

Compute pairwise similarities:

```yaml
type: dagster_community_components.EmbeddingsGeneratorComponent
attributes:
  asset_name: embeddings_with_similarity
  provider: sentence_transformers
  model: all-mpnet-base-v2
  input_column: text
  output_column: embedding

  # Compute similarities
  compute_similarity: true
  similarity_threshold: 0.7  # Only store similarities > 0.7
```

### With Caching

Cache embeddings to disk:

```yaml
type: dagster_community_components.EmbeddingsGeneratorComponent
attributes:
  asset_name: cached_embeddings
  provider: openai
  model: text-embedding-3-small
  api_key: "${OPENAI_API_KEY}"
  input_column: chunk
  output_column: embedding

  # Enable caching
  cache_embeddings: true
  cache_path: "data/embeddings_cache.parquet"
```

## Model Recommendations

### OpenAI Models

| Model | Dimensions | Cost (per 1M tokens) | Best For |
|-------|-----------|---------------------|----------|
| text-embedding-3-small | 1536 | $0.02 | General purpose, cost-effective |
| text-embedding-3-large | 3072 | $0.13 | High quality, best performance |
| text-embedding-ada-002 | 1536 | $0.10 | Legacy, still good |

### Cohere Models

| Model | Dimensions | Best For |
|-------|-----------|----------|
| embed-english-v3.0 | 1024 | English text |
| embed-multilingual-v3.0 | 1024 | Multiple languages |

### Sentence Transformers (Local)

| Model | Dimensions | Speed | Best For |
|-------|-----------|-------|----------|
| all-MiniLM-L6-v2 | 384 | Fast | General purpose, resource-constrained |
| all-mpnet-base-v2 | 768 | Medium | Best quality local model |
| all-MiniLM-L12-v2 | 384 | Fast | Balance of speed and quality |

## Configuration Options

### Required Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `asset_name` | string | Name of output asset |
| `provider` | string | Provider: openai, cohere, sentence_transformers, huggingface |
| `model` | string | Model name |

### Input/Output

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `api_key` | string | `None` | API key (use `${VAR}`) |
| `input_column` | string | `text` | Column with text |
| `output_column` | string | `embedding` | Column for embeddings |

### Performance

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `batch_size` | int | `100` | Batch size for API calls |
| `rate_limit_delay` | float | `0.0` | Delay between batches (seconds) |
| `normalize_embeddings` | bool | `true` | Normalize to unit length |

### Advanced Features

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `dimension_reduction` | string | `None` | Reduction method: pca, umap |
| `target_dimensions` | int | `None` | Target dimensions after reduction |
| `compute_similarity` | bool | `false` | Compute pairwise similarities |
| `similarity_threshold` | float | `None` | Min similarity to store |
| `cache_embeddings` | bool | `false` | Cache to file |
| `cache_path` | string | `None` | Cache file path |
| `track_costs` | bool | `true` | Track API costs |

## Cost Optimization

### 1. Use Cheaper Models

- OpenAI: `text-embedding-3-small` ($0.02/1M tokens) vs `text-embedding-3-large` ($0.13/1M)
- Consider local models (Sentence Transformers) for no API costs

### 2. Enable Caching

Cache embeddings to avoid recomputing:

```yaml
cache_embeddings: true
cache_path: "embeddings_cache.parquet"
```

### 3. Reduce Dimensions

Smaller embeddings = less storage:

```yaml
dimension_reduction: pca
target_dimensions: 512  # From 1536 or 3072
```

### 4. Batch Processing

Larger batches = fewer API calls:

```yaml
batch_size: 100  # Max for OpenAI
```

### Approximate Costs (OpenAI)

- 1,000 chunks × 100 tokens each = 100K tokens
- With `text-embedding-3-small`: $0.002
- With `text-embedding-3-large`: $0.013

## Integration with Other Components

### Upstream Components

Works with any component producing text:
- **Document Chunker**: Embed chunks
- **CSV File Ingestion**: Embed rows
- **Database Query**: Embed query results
- **OpenAI/Anthropic LLM**: Embed LLM outputs

### Downstream Components

Use embeddings with:
- **Vector Store Writer**: Store in Pinecone, Weaviate, Qdrant
- **Similarity Computation**: Find similar items
- **Clustering**: Group similar content
- **Classification**: Use as features

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset that will hold the embeddings |
| `provider` | `str` | Embedding provider: openai, cohere, sentence_transformers, huggingface, litellm |
| `model` | `str` | Model name (e.g., 'text-embedding-3-small', 'embed-english-v3.0', 'all-MiniLM-L6-v2') |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `api_key` | `str` | — | API key for OpenAI/Cohere. Use ${API_KEY_NAME} for env vars. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `batch_size` | `int` | `100` | Batch size for API calls (larger = faster but more memory) |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description |
| `group_name` | `str` | `"embeddings"` | Asset group for organization |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. 'single_run' filters and processes an entire backfill range in ONE run (the upstream DataFrame is filtered to the union of every partition key in the range, then proce… _(full docs in schema.json + component README)_ |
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

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `input_column` | `Union[str, int]` | `"text"` | Column name containing text to embed |
| `output_column` | `Union[str, int]` | `"embedding"` | Column name for embeddings (list of floats) |
| `target_dimensions` | `int` | — | Target dimensions after reduction (e.g., 256) |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `llm_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here. |
| `normalize_embeddings` | `bool` | `true` | Normalize embeddings to unit length (recommended for cosine similarity) |
| `dimension_reduction` | `str` | — | Reduce dimensions: 'pca', 'umap', or None |
| `compute_similarity` | `bool` | `false` | Compute pairwise cosine similarity matrix |
| `similarity_threshold` | `float` | — | If set, only store similarities above this threshold |
| `cache_embeddings` | `bool` | `false` | Cache embeddings to file for reuse |
| `cache_path` | `str` | — | Path to cache embeddings (parquet format) |
| `rate_limit_delay` | `float` | `0.0` | Delay between batches in seconds (for API rate limits) |
| `track_costs` | `bool` | `true` | Track API costs (OpenAI, Cohere) |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `include_preview_metadata` | `bool` | `true` | Include sample data preview in metadata |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata when `include_preview_metadata` is True. For long DataFrames (>10x preview_rows), a random sample is used so the preview reflects the data distribution; otherwise head() is used. |
| `upstream_asset_key` | `Union[str, List[str]]` | — | Upstream asset key providing a DataFrame with text to embed. Mutually exclusive with `source` -- set exactly one. |
| `source` | `Dict[str, Any]` | — | Pull rows directly via SQL instead of from an upstream asset: {kind: warehouse_query, resource_key: <registered resource>, sql: <query>}. resource_key must point at a resource exposing .get_engine() (SQLAlchemy) or .get_… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Example Pipelines

### Complete RAG Pipeline

```yaml
# 1. Load documents
- type: dagster_community_components.CSVFileIngestionComponent
  attributes:
    asset_name: documents
    file_path: "data/docs.csv"

# 2. Chunk documents
- type: dagster_community_components.DocumentChunkerComponent
  attributes:
    asset_name: chunks
    strategy: recursive
    chunk_size: 1000
    chunk_overlap: 200
    source_column: text

# 3. Generate embeddings
- type: dagster_community_components.EmbeddingsGeneratorComponent
  attributes:
    asset_name: embeddings
    provider: openai
    model: text-embedding-3-small
    api_key: "${OPENAI_API_KEY}"
    input_column: chunk
    output_column: embedding

# 4. Store in vector database
- type: dagster_community_components.VectorStoreWriterComponent
  attributes:
    asset_name: vector_store
    provider: pinecone
    index_name: documents
```

### Duplicate Detection

```yaml
# 1. Load content
- type: dagster_community_components.DatabaseQueryComponent
  attributes:
    asset_name: articles
    query: "SELECT id, title, content FROM articles"

# 2. Generate embeddings with similarity
- type: dagster_community_components.EmbeddingsGeneratorComponent
  attributes:
    asset_name: article_embeddings
    provider: sentence_transformers
    model: all-mpnet-base-v2
    input_column: content
    output_column: embedding
    compute_similarity: true
    similarity_threshold: 0.9  # High similarity = likely duplicate
```

## Best Practices

1. **Choose Right Model**: Balance cost, quality, and speed
2. **Normalize Embeddings**: Always normalize for cosine similarity
3. **Enable Caching**: Cache for iterative development
4. **Batch Process**: Use appropriate batch sizes for your provider
5. **Monitor Costs**: Enable cost tracking for paid APIs
6. **Test Locally First**: Use Sentence Transformers for prototyping
7. **Reduce Dimensions**: Consider PCA/UMAP for large-scale systems

## Troubleshooting

### High Costs

- Switch to `text-embedding-3-small` or local models
- Enable caching
- Reduce number of embeddings (filter data first)

### Out of Memory

- Decrease `batch_size`
- Process data in chunks
- Use dimension reduction

### Slow Processing

- Increase `batch_size`
- Use local models (Sentence Transformers)
- Enable GPU for local models

### Rate Limits

- Increase `rate_limit_delay`
- Decrease `batch_size`
- Upgrade API tier

## Metadata

The component provides:

- `provider`: Provider used
- `model`: Model name
- `num_embeddings`: Number of embeddings generated
- `embedding_dimension`: Embedding dimensions
- `normalized`: Whether embeddings are normalized
- `total_tokens`: Token count (if applicable)
- `estimated_cost_usd`: Estimated cost
- `dimension_reduction`: Reduction method (if used)
- `similarity_computed`: Whether similarity was computed

## Support

For issues or questions:
- OpenAI Documentation: https://platform.openai.com/docs/guides/embeddings
- Sentence Transformers: https://www.sbert.net/
- Cohere Documentation: https://docs.cohere.com/
- Dagster Documentation: https://docs.dagster.io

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

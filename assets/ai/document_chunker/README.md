# Document Chunker Component

Split documents into chunks for RAG (Retrieval Augmented Generation) and embeddings. Supports multiple strategies: fixed-size, semantic, recursive, sentence-based, and token-aware chunking.

## Purpose

The Document Chunker Component prepares long documents for vector embeddings and retrieval by splitting them into appropriately-sized chunks. It preserves metadata and provides multiple chunking strategies optimized for different use cases.

## Ingestion

Two ways to get the raw documents in, set exactly one:

- **`upstream_asset_key`**: the usual Dagster way -- point at any asset producing a DataFrame with `source_column`.
- **`source: {kind: warehouse_query, resource_key: ..., sql: ...}`**: pull rows directly via SQL, no upstream asset required. Works out of the box with `duckdb_resource` and any resource exposing `.get_engine()` (SQLAlchemy) or `.get_connection()` (DB-API) -- `postgres_resource`, `snowflake_resource`, `bigquery_resource`, etc.

This mirrors `context_engineering_pipeline`'s dual-ingestion design, so this component can be used standalone (asset-by-asset, for finer-grained lineage/control) with the same source flexibility as the bundled pipeline.

## Features

- **Multiple Strategies**: Fixed, recursive, semantic, sentence-based, token-aware
- **Configurable Size & Overlap**: Control chunk size and overlap between chunks
- **Metadata Preservation**: Keep document IDs, titles, and custom metadata
- **Token-Aware Chunking**: Respect LLM token limits (GPT, Claude, etc.)
- **Sentence Boundary Detection**: Avoid splitting sentences mid-chunk
- **Small Chunk Merging**: Automatically merge chunks below minimum size
- **Batch Processing**: Process multiple documents efficiently
- **Chunk Statistics**: Track chunk sizes, counts, and distribution

## Use Cases

1. **RAG Pipelines**: Prepare documents for retrieval augmented generation
2. **Vector Embeddings**: Split documents before generating embeddings
3. **Knowledge Base Indexing**: Index long documents for search
4. **Document Q&A**: Enable question-answering over large documents
5. **Semantic Search**: Create searchable document chunks

## Prerequisites

- **Python Packages**: `pandas>=1.5.0`, `tiktoken>=0.5.0` (for token-aware chunking)
- Optional: `nltk` (for advanced sentence splitting), `spacy` (for semantic analysis)

## Configuration

### Basic Configuration

```yaml
type: dagster_community_components.DocumentChunkerComponent
attributes:
  asset_name: document_chunks
  strategy: recursive
  chunk_size: 1000
  chunk_overlap: 200
  source_column: document_text
  metadata_columns: "doc_id,title"
```

### Chunking Strategies

#### 1. Recursive (Recommended)

Best general-purpose strategy. Splits by separators hierarchically:

```yaml
type: dagster_community_components.DocumentChunkerComponent
attributes:
  asset_name: document_chunks
  strategy: recursive
  chunk_size: 1000
  chunk_overlap: 200
  source_column: text
  separators: "\\n\\n,\\n,. , "  # Try paragraphs, then sentences, then words
```

#### 2. Token-Aware (For LLMs)

Ensures chunks fit within LLM token limits:

```yaml
type: dagster_community_components.DocumentChunkerComponent
attributes:
  asset_name: llm_ready_chunks
  strategy: token_aware
  chunk_size: 1000  # Token count, not characters
  chunk_overlap: 100
  tokenizer_model: "gpt-3.5-turbo"  # or cl100k_base
  source_column: document_text
  preserve_sentences: true
```

#### 3. Semantic (Paragraph-Based)

Keeps semantic units (paragraphs) together:

```yaml
type: dagster_community_components.DocumentChunkerComponent
attributes:
  asset_name: semantic_chunks
  strategy: semantic
  chunk_size: 1500
  chunk_overlap: 100
  source_column: article_text
```

#### 4. Sentence-Based

Splits at sentence boundaries:

```yaml
type: dagster_community_components.DocumentChunkerComponent
attributes:
  asset_name: sentence_chunks
  strategy: sentence
  chunk_size: 800
  chunk_overlap: 100
  sentence_tokenizer: nltk  # or simple, spacy
  source_column: text
```

#### 5. Fixed-Size

Simple character-based splitting:

```yaml
type: dagster_community_components.DocumentChunkerComponent
attributes:
  asset_name: fixed_chunks
  strategy: fixed
  chunk_size: 1000
  chunk_overlap: 200
  preserve_sentences: true
  source_column: text
```

### With Metadata Preservation

Preserve document metadata across chunks:

```yaml
type: dagster_community_components.DocumentChunkerComponent
attributes:
  asset_name: knowledge_base_chunks
  strategy: recursive
  chunk_size: 1200
  chunk_overlap: 200

  source_column: content
  output_column: chunk_text

  # Preserve these columns in each chunk
  metadata_columns: "doc_id,title,author,source,page_number,section"

  # Add chunk position metadata
  add_chunk_metadata: true

  # Quality control
  min_chunk_size: 150
  merge_small_chunks: true
  preserve_sentences: true
```

Output will include:
- Original metadata columns (doc_id, title, etc.)
- `chunk_index`: Position of chunk in document
- `total_chunks`: Total chunks from this document
- `chunk_size`: Size of this chunk
- `chunk_tokens`: Token count (if token_aware)

## Configuration Options

### Required Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `asset_name` | string | Name of the output asset |

### Chunking Configuration

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `strategy` | string | `recursive` | Chunking strategy: fixed, recursive, sentence, token_aware, semantic |
| `chunk_size` | int | `1000` | Target chunk size (characters or tokens) |
| `chunk_overlap` | int | `200` | Overlap between consecutive chunks |
| `min_chunk_size` | int | `100` | Minimum chunk size (merge smaller chunks) |

### Input/Output

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `source_column` | string | `text` | Column containing document text |
| `output_column` | string | `chunk` | Column name for chunk text |
| `metadata_columns` | string | `None` | Comma-separated columns to preserve |
| `add_chunk_metadata` | bool | `true` | Add chunk position/size metadata |

### Advanced Options

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `separators` | string | `None` | Custom separators (recursive only) |
| `sentence_tokenizer` | string | `simple` | Tokenizer: simple, nltk, spacy |
| `tokenizer_model` | string | `None` | Model for token counting (required for token_aware) |
| `preserve_sentences` | bool | `true` | Avoid splitting sentences |
| `merge_small_chunks` | bool | `true` | Merge chunks below min_chunk_size |

## Choosing a Strategy

| Strategy | Best For | Pros | Cons |
|----------|----------|------|------|
| **recursive** | General purpose | Respects structure, flexible | May split paragraphs |
| **token_aware** | LLM inputs | Respects token limits | Requires tokenizer |
| **semantic** | Coherent units | Keeps paragraphs intact | Variable chunk sizes |
| **sentence** | Clean boundaries | Never splits sentences | May be too small/large |
| **fixed** | Simple uniformity | Predictable sizes | May split mid-sentence |

## Chunk Size Guidelines

### For Embeddings

- **OpenAI text-embedding-3**: 8191 tokens max
- **Cohere embed-english-v3.0**: 512 tokens max
- **Sentence-transformers**: 256-512 tokens typical
- **Recommended**: 500-1000 characters (100-200 tokens)

### For RAG Context

- **GPT-3.5**: Max 4096 tokens, use chunks of 1000-2000 chars
- **GPT-4**: Max 8192-128K tokens, use chunks of 2000-4000 chars
- **Claude**: Max 200K tokens, use chunks of 3000-5000 chars
- **Recommended**: Size chunks to fit 3-5 chunks in context window

### For Search

- **Smaller chunks (500-1000 chars)**: Better precision, more specific matches
- **Larger chunks (2000-3000 chars)**: More context, better for complex queries

## Overlap Guidelines

- **High overlap (300-500)**: Better retrieval, more redundancy
- **Medium overlap (100-200)**: Balanced (recommended)
- **Low overlap (0-50)**: Less redundancy, more chunks

## Vector-Metadata Contract

`stamp_chunk_contract` (default on) stamps a fixed set of fields onto every chunk -- `document_id`,
`source_uri`, `page_start`/`page_end`, `section`, `chunk_index`, `chunk_id`, `content_hash` and
`extractor_version` -- so this chunker and a vector store agree on the shape of a chunk's metadata
without either side guessing column names. Same field names and `content_hash` (sha256) approach as
[`context_engineering_pipeline`'s `stamp_provenance`](../context_engineering_pipeline#receipt-ready-context)
-- see that component's README for the full rationale -- adapted here for a plain chunker that has
no pipeline-step/recipe concept of its own:

- `document_id` / `source_uri` / `page_start` / `page_end` come from `document_id_column` /
  `source_uri_column` / `page_column` when set, and from the input row's own index / `null`
  otherwise -- never fabricated. This component splits plain text with no inherent page concept, so
  `page_start`/`page_end` stay `null` unless an upstream extractor already attached page numbers to
  the input.
- `section` is the last markdown-style header (`#` .. `######`) found in or before each chunk,
  carried forward until the next header -- derived from whatever real structure the source text
  happens to have, for every strategy (not only a dedicated "markdown" one, which this component
  doesn't have), and left `null` for documents with no headers rather than fabricated.
- `chunk_id`/`content_hash` are idempotent: re-running on unchanged content reproduces the same
  values, and editing one document's text only changes that document's own chunks' hashes.
- `extractor_version` defaults to a fingerprint of this component's own chunking configuration
  (`strategy`/`chunk_size`/`chunk_overlap`/etc) -- set it explicitly (e.g. a git SHA) to use
  something else instead.
- `embedding_model` is deliberately **not** stamped here -- this component runs before embedding, so
  there's no model name yet. See
  [`vector_store_writer`'s own `embedding_model` field](../vector_store_writer#vector-metadata-contract-embedding_model--embedding_model_column),
  which stamps it once embeddings exist and completes the contract end-to-end.

Set `stamp_chunk_contract: false` to turn all of this off and keep exactly the columns this
component produced before.

## Integration with Other Components

### Upstream Components

The Document Chunker requires a DataFrame with text:
- Document Text Extractor
- CSV File Ingestion
- Database Query
- API Ingestion components

### Downstream Components

Process chunks with:
- **Embeddings Generator**: Generate embeddings for each chunk
- **Vector Store Writer**: Store chunks in vector database
- **OpenAI/Anthropic LLM**: Process chunks individually
- **DataFrame Transformer**: Filter or transform chunks

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset that will hold the chunked data |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `chunk_size` | `int` | `1000` | Target chunk size in characters (or tokens for token_aware strategy) |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description |
| `group_name` | `str` | `"document_processing"` | Asset group for organization |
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
| `source_column` | `Union[str, int]` | `"text"` | Column name containing document text |
| `output_column` | `Union[str, int]` | `"chunk"` | Column name for chunk text |
| `source_uri_column` | `Union[str, int]` | — | Column holding each document's source URI (e.g. 's3://bucket/key', 'https://...', 'file:///path'), stamped as source_uri on every chunk. Null when unset or the column is missing -- never fabricated from the asset key (a… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `strategy` | `str` | `"recursive"` | Chunking strategy: fixed, semantic, recursive, sentence, token_aware, qa. 'qa': not a text-splitting strategy at all -- produces question/answer pairs indexed by question (see qa_source/qa_question_column/qa_answer_colum… _(full docs in schema.json + component README)_ |
| `qa_source` | `Literal['column', 'llm']` | `"column"` | Only used when strategy='qa'. 'column': qa_question_column/qa_answer_column already hold the question/answer pairs (one row in, one row out -- no actual splitting). 'llm': generates qa_num_pairs question/answer pairs per… _(full docs in schema.json + component README)_ |
| `qa_question_column` | `str` | — | Required when strategy='qa' and qa_source='column': column already holding each row's question text. |
| `qa_answer_column` | `str` | — | Required when strategy='qa' and qa_source='column': column already holding each row's answer text. |
| `qa_model` | `str` | — | Required when strategy='qa' and qa_source='llm': any litellm-supported model name, e.g. 'gpt-5.4-mini'. |
| `qa_num_pairs` | `int` | `5` | Only used when strategy='qa' and qa_source='llm': how many question/answer pairs to generate per document. |
| `llm_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here. |
| `qa_api_key_env_var` | `str` | `"OPENAI_API_KEY"` | Only used when strategy='qa' and qa_source='llm': env var holding the LLM API key. |
| `qa_prompt_prefix` | `str` | — | Only used when strategy='qa' and qa_source='llm': extra instructions prepended to the generation prompt (e.g. domain context). |
| `chunk_overlap` | `int` | `200` | Number of characters (or tokens) to overlap between chunks |
| `parent_chunk_size` | `int` | — | Parent-child (small-to-big) chunking: when set, each document is first split into larger parent passages of this size (using the same `strategy`), then each parent is split again into the regular, smaller `chunk_size` ch… _(full docs in schema.json + component README)_ |
| `parent_chunk_overlap` | `int` | `0` | Overlap between parent passages, in the same units as parent_chunk_size. Only used when parent_chunk_size is set. |
| `metadata_columns` | `Union[str, int]` | — | Comma-separated list of columns to preserve as metadata (e.g., 'doc_id,title,author') |
| `add_chunk_metadata` | `bool` | `true` | Add chunk metadata (chunk_index, total_chunks, start_char, end_char) |
| `stamp_chunk_contract` | `bool` | `true` | Stamp the shared vector-metadata contract onto every chunk: document_id, source_uri, page_start/page_end, section, chunk_index, chunk_id, content_hash and extractor_version. Same contract and field names as context_engin… _(full docs in schema.json + component README)_ |
| `document_id_column` | `Union[str, int]` | — | Column holding a stable per-document identifier, stamped as document_id on every chunk from that row (e.g. doc_id, url, file path). Falls back to the input DataFrame's row index (as a string) when unset or the column is… _(full docs in schema.json + component README)_ |
| `page_column` | `Union[str, int]` | — | Column already holding a page number for each row (e.g. carried forward from an upstream PDF extractor that preserved page boundaries), stamped as page_start AND page_end on every chunk from that row. This component spli… _(full docs in schema.json + component README)_ |
| `extractor_version` | `str` | — | Version string stamped as extractor_version on every chunk (e.g. a git SHA or a build tag), so a vector store can tell which version of this chunking configuration produced a given chunk -- the same role context_engineer… _(full docs in schema.json + component README)_ |
| `separators` | `str` | — | Custom separators for recursive strategy (comma-separated). Default: '\n\n,\n, ,' |
| `sentence_tokenizer` | `str` | `"simple"` | Sentence tokenizer: simple (regex), nltk, spacy |
| `tokenizer_model` | `str` | — | Model for token counting (e.g., 'gpt-3.5-turbo', 'cl100k_base'). Required for token_aware strategy. |
| `min_chunk_size` | `int` | `100` | Minimum chunk size to avoid very small chunks |
| `merge_small_chunks` | `bool` | `true` | Merge chunks smaller than min_chunk_size with adjacent chunks |
| `preserve_sentences` | `bool` | `true` | Avoid splitting sentences when possible (for fixed and token_aware) |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `include_preview_metadata` | `bool` | `true` | Include sample data preview in metadata |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata when `include_preview_metadata` is True. For long DataFrames (>10x preview_rows), a random sample is used so the preview reflects the data distribution; otherwise head() is used. |
| `upstream_asset_key` | `Union[str, List[str]]` | — | Upstream asset key providing a DataFrame with document text to chunk. Mutually exclusive with `source` -- set exactly one. |
| `source` | `Dict[str, Any]` | — | Pull rows directly via SQL instead of from an upstream asset: {kind: warehouse_query, resource_key: <registered resource>, sql: <query>}. resource_key must point at a resource exposing .get_engine() (SQLAlchemy) or .get_… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Example Pipelines

### RAG Pipeline

```yaml
# 1. Extract text from PDFs
- type: dagster_community_components.DocumentTextExtractorComponent
  attributes:
    asset_name: extracted_documents
    file_path_column: pdf_path

# 2. Chunk documents
- type: dagster_community_components.DocumentChunkerComponent
  attributes:
    asset_name: document_chunks
    strategy: recursive
    chunk_size: 1000
    chunk_overlap: 200
    source_column: text
    metadata_columns: "file_name,page_number"
    add_chunk_metadata: true

# 3. Generate embeddings
- type: dagster_community_components.EmbeddingsGeneratorComponent
  attributes:
    asset_name: chunk_embeddings
    provider: openai
    model: text-embedding-3-small
    input_column: chunk

# 4. Store in vector database
- type: dagster_community_components.VectorStoreWriterComponent
  attributes:
    asset_name: vector_store
    provider: pinecone
    index_name: documents
```

### Long Document Q&A

```yaml
# 1. Load research papers
- type: dagster_community_components.CSVFileIngestionComponent
  attributes:
    asset_name: research_papers
    file_path: "data/papers.csv"

# 2. Chunk with token awareness
- type: dagster_community_components.DocumentChunkerComponent
  attributes:
    asset_name: paper_chunks
    strategy: token_aware
    chunk_size: 2000  # Tokens
    chunk_overlap: 200
    tokenizer_model: gpt-4-turbo
    source_column: paper_text
    metadata_columns: "paper_id,title,authors,year"

# 3. Analyze each chunk
- type: dagster_community_components.OpenAILLMComponent
  attributes:
    asset_name: paper_analysis
    model: gpt-4-turbo
    system_prompt: "Analyze this research paper section."
    input_column: chunk
    output_column: analysis
```

## Best Practices

1. **Test Strategies**: Try different strategies on sample data to find best fit
2. **Optimize Chunk Size**: Balance between context (larger) and precision (smaller)
3. **Use Overlap**: Overlap prevents losing context at boundaries (20-30% recommended)
4. **Preserve Metadata**: Always preserve document IDs for traceability
5. **Token-Aware for LLMs**: Use token_aware strategy when feeding to LLMs
6. **Monitor Statistics**: Check chunk size distribution in metadata
7. **Merge Small Chunks**: Enable merge_small_chunks to avoid tiny fragments

## Troubleshooting

### Chunks Too Large

- Decrease `chunk_size`
- Reduce `chunk_overlap`
- Check if documents have proper paragraph breaks

### Chunks Too Small

- Increase `chunk_size`
- Enable `merge_small_chunks`
- Check `min_chunk_size` setting

### Sentences Split

- Enable `preserve_sentences: true`
- Use `sentence` or `semantic` strategy
- Increase `chunk_size` to fit more sentences

### Too Many/Few Chunks

- Adjust `chunk_size` to control chunk count
- Check `min_chunk_size` if getting too many small chunks
- Review overlap setting (high overlap = more chunks)

### Token Count Issues

- Install tiktoken: `pip install tiktoken`
- Verify `tokenizer_model` matches your LLM
- Use `token_aware` strategy for accurate token counting

## Metadata

The component provides rich metadata:

- `strategy`: Chunking strategy used
- `total_chunks`: Total number of chunks created
- `source_documents`: Number of input documents
- `avg_chunks_per_doc`: Average chunks per document
- `avg_chunk_size`: Average chunk size
- `min_chunk_size`: Smallest chunk size
- `max_chunk_size`: Largest chunk size
- `target_chunk_size`: Configured target size
- `chunk_overlap`: Configured overlap

## Support

For issues or questions:
- Tiktoken Documentation: https://github.com/openai/tiktoken
- Dagster Documentation: https://docs.dagster.io
- Component Issues: File an issue in the component repository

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

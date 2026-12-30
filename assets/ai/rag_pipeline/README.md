# RAG Pipeline

> **🔑 API keys required.** LLM (`OPENAI_API_KEY` / `ANTHROPIC_API_KEY` / etc. — LiteLLM-backed) and any vector store / reranker (`VOYAGE_API_KEY`, `COHERE_API_KEY`, `PINECONE_API_KEY`, `PGVECTOR_URL`, ...).

**One YAML. Whole RAG pipeline.** Family sibling of `agentic_pipeline` / `ml_pipeline` / `polars_pipeline`. Decomposes RAG into named ops: `retrieve` / `hybrid_search` / `rerank` / `expand_query` / `generate`.

## Why Dagster (not just a job runner)

Every step's cost / latency / token usage rolls up into first-class asset metadata. Click the asset, see every past materialization: which docs the retriever picked, reranker scores, generator tokens + cost + cache-hit rate — no log-grepping.

**Metadata emitted per materialization** (all present by default):

| Field | Type | What Dagster does with it |
|---|---|---|
| `total_cost_usd` | Float | Promote to a Dagster+ Insights custom metric via the UI; dashboards + alerts follow. |
| `total_latency_ms` | Int | Same — plot over time / alert on regressions. |
| `total_tokens` | Int | Same — set token budget alerts. |
| `cache_read_tokens` | Int | Anthropic cache-hit tokens (when `prompt_caching: true`). Ratio to `total_tokens` = cache-hit rate. |
| `cache_creation_tokens` | Int | Anthropic cache-warm-up tokens on first call. |
| `n_steps`, `step_ids` | Int / Text | Which ops ran, in order. |
| `dagster/row_count`, `dagster/column_schema` | Row + column shape. |

## Quick example

```yaml
type: dagster_community_components.RAGPipelineComponent
attributes:
  asset_name: docs_qa
  upstream_asset_key: user_questions      # DataFrame with a `query` column
  query_column: query
  answer_column: answer
  sources_column: sources

  personas:
    fast_gen:
      provider: openai
      model: gpt-5.4-mini
      api_key_env_var: OPENAI_API_KEY
      temperature: 0.0
      max_tokens: 1024

  retrievers:
    docs_vs:
      kind: chromadb
      collection_name: product_docs
      path: ./chroma_db
      embedding:
        provider: voyage                    # SOTA MTEB retrieval
        model: voyage-3-large
        input_type: query                   # asymmetric — pair with input_type=document at indexing
        api_key_env_var: VOYAGE_API_KEY

  rerankers:
    voyage_rr:
      provider: voyage
      model: rerank-2.5
      api_key_env_var: VOYAGE_API_KEY

  steps:
    - id: retrieved
      op: retrieve
      retriever: docs_vs
      top_k: 20                              # wide recall

    - id: reranked
      op: rerank
      source: retrieved
      reranker: voyage_rr
      top_k: 5                               # narrow to top-5 for the LLM

    - id: answered
      op: generate
      source: reranked
      persona: fast_gen
      system_prompt: >
        You are a helpful product docs assistant. Answer using ONLY the
        provided context. If the answer isn't in the context, say so.
```

## Op menu

| op | What it does | Config |
|---|---|---|
| `retrieve` | Vector search against a named retriever. Embeds the query using the retriever's declared embedding provider (openai / voyage / cohere / sentence_transformers), then hits the vector store. | `retriever: <name>`, `top_k` |
| `hybrid_search` | BM25 + vector combined via Reciprocal Rank Fusion (RRF). BM25 corpus comes from a prior step (`bm25_corpus_source`) OR falls back to the vector hits. Big precision lift on keyword-heavy queries. | `retriever: <name>`, `top_k`, `bm25_corpus_source`, `rrf_k` |
| `rerank` | Reranks docs from a prior step with Voyage `rerank-2.5` or Cohere `rerank-3.5`. Overwrites `score` on each doc. Ideal shape: retrieve wide (top_20) → rerank narrow (top_5). | `reranker: <name>`, `source`, `top_k` |
| `expand_query` | HyDE — LLM writes a hypothetical answer to the query; downstream `retrieve` embeds that instead of the raw query. Improves retrieval on short/underspecified queries. | `persona`, `system_prompt`, `prompt_template` |
| `generate` | Final answer using retrieved/reranked docs as `{context}` in the prompt. LiteLLM-backed; supports `reasoning_effort` (o1/o3, Gemini 2.5+) + `thinking_budget` (Gemini native / Anthropic thinking) + `prompt_caching` (Anthropic ephemeral cache). | `persona`, `system_prompt`, `prompt_template`, `source` |

**Wiring:** any step reads docs from a prior step via `source: <step_id>` and query text via `query_source: <step_id>` (or falls back to the row's query). Omit both to consume the most recent step.

## Reusable blocks

### `personas:` — reusable LLM sub-configs

Declare once, reference by name from any `generate` / `expand_query` step. Fields (all optional; merged into the referencing step, explicit inline fields win):

```
provider, model, api_key_env_var, api_base_env_var,
system_prompt, temperature, max_tokens,
reasoning_effort, thinking_budget, prompt_caching
```

Same shape as `AgenticPipelineComponent.personas`, so `reasoning_effort: low|medium|high` (OpenAI o1/o3 + Gemini 2.5+), `thinking_budget: <int>` (Gemini native / Anthropic thinking mode), and `prompt_caching: true` (Anthropic — wraps system prompt with `cache_control: {type: ephemeral}`) all just work. Provider-family-filtered so a persona can be reused across mixed-provider steps.

### `retrievers:` — reusable vector-store configs

| kind | Required fields | Optional |
|---|---|---|
| `chromadb` | `collection_name` | `path` (default `./chroma_db`) |
| `pinecone` | `index_name` | `namespace`, `api_key_env_var` (default `PINECONE_API_KEY`) |
| `qdrant` | `collection_name` + (`url` or `url_env_var` or `path`) | `api_key_env_var` (default `QDRANT_API_KEY`) |
| `pgvector` | `table`, `connection_env_var` (default `PGVECTOR_URL`) | `embedding_column` (default `embedding`), `content_column` (default `content`), `metadata_column` |
| `weaviate` | `collection_name`, `url_env_var` (default `WEAVIATE_URL`) | `content_property` (default `text`) |

Every retriever declares its **embedding provider** — that's what runs on query text at retrieval time:

```yaml
retrievers:
  docs_vs:
    kind: chromadb
    collection_name: docs
    path: ./chroma_db
    embedding:
      provider: voyage                # or 'openai' | 'cohere' | 'sentence_transformers'
      model: voyage-3-large
      input_type: query               # Voyage asymmetric — 'query' at retrieval, 'document' when indexing
      api_key_env_var: VOYAGE_API_KEY
```

### `rerankers:` — reusable reranker configs

```yaml
rerankers:
  voyage_rr:
    provider: voyage
    model: rerank-2.5                # Voyage SOTA reranker
    api_key_env_var: VOYAGE_API_KEY

  cohere_rr:
    provider: cohere
    model: rerank-3.5
    api_key_env_var: COHERE_API_KEY
```

## Composition patterns

### Hybrid search + rerank

```yaml
steps:
  - id: hybrid_hits
    op: hybrid_search
    retriever: docs_vs
    top_k: 30

  - id: reranked
    op: rerank
    source: hybrid_hits
    reranker: voyage_rr
    top_k: 5

  - id: answered
    op: generate
    source: reranked
    persona: fast_gen
```

### HyDE query expansion

```yaml
steps:
  - id: hyde
    op: expand_query
    persona: fast_gen                  # cheap LLM writes a hypothetical answer

  - id: retrieved
    op: retrieve
    query_source: hyde                 # embed the HyDE output, not the raw query
    retriever: docs_vs
    top_k: 10

  - id: answered
    op: generate
    source: retrieved
    persona: fast_gen
```

### Reasoning-model generation with prompt caching

```yaml
personas:
  thinking_gen:
    provider: anthropic
    model: claude-sonnet-4-6
    api_key_env_var: ANTHROPIC_API_KEY
    thinking_budget: 4096              # Claude thinking mode — reasoning trace
    prompt_caching: true               # ~90% cheaper on cached system prompt

steps:
  - id: retrieved
    op: retrieve
    retriever: docs_vs
    top_k: 5

  - id: answered
    op: generate
    source: retrieved
    persona: thinking_gen
    system_prompt: |
      <long system prompt — hits the cache on subsequent runs>
```

## Context receipts: a closed loop that improves every run

Optional `receipts:` block (omit it and nothing changes). It records one receipt per query row and, if you ask, reranks
retrieval with item priors learned from past outcomes. Needs a `ContextReceiptStoreComponent` resource in the project
(its `resource_key` is what you reference here) and an index built by `context_engineering_pipeline` (which stamps the
provenance the receipt records).

```yaml
type: dagster_community_components.RAGPipelineComponent
attributes:
  asset_name: support_answers
  upstream_asset_key: user_questions
  retrievers:
    kb: {kind: chromadb, path: ./kb, collection_name: support_kb, embedding: {provider: openai, model: text-embedding-3-small}}
  steps:
    - {id: found, op: retrieve, retriever: kb, top_k: 5}
    - {id: answer, op: generate, source: found, model: gpt-5.4-mini}
  receipts:
    resource_key: context_receipts      # required: a registered ContextReceiptStoreComponent resource
    caller_id: support-bot
    purpose: answer_ticket
    rerank: {prior_weight: 0.2, explore_fraction: 0.1, fetch_multiplier: 3}   # omit = record only
```

**What it records.** In `receipts.context_name` (default: the asset name): a SHA-256 of the query (never the text),
the Dagster run id and asset key, `caller_id` / `purpose` / `policy_version`, the number of candidates the retrieval saw
(`eligible_count`), and for each chunk the final step consumed: `chunk_id` (the item id), `source_asset_key`,
`source_version`, `source_partition`, `source_code_version` (all read from the chunk metadata the build side stamped), 1-based
rank, score and `selection`. `context_version` is set when all chunks come from the same build. Chunks with no `chunk_id`
metadata cannot be tracked and are left out of the receipt. Both `retrieve` and `hybrid_search` are covered; the receipt
describes the docs that reach the last step, so it reflects any later `rerank` step too.

**Where the id goes.** A `receipt_id` column on the output (null if the store failed) and the `receipt_ids`,
`receipts_recorded`, `receipts_failed` materialization metadata. Hand the id to whatever consumes the answer.

**How rerank learns.** With `rerank:` set, the retrieval ops over-fetch `top_k * fetch_multiplier` candidates, read each
chunk's learned prior with `store.get_item_scores`, and reorder by `score + prior_weight * prior`. With probability
`explore_fraction` the last slot is given to a candidate from outside the top_k and marked `selection: explore`, so
chunks that were never shown can still earn evidence. The reorder is an inlined copy of the store's `rerank` (parity-tested).
Priors move only when outcomes arrive: attach them from your app and refresh (the receipt store's usage sensor does the
refresh for you when enabled):

```python
store.record_outcome(receipt_id, signal="thumbs_down", value=-1, outcome_ref="user-42")
store.refresh_item_scores()      # next identical query ranks the blamed chunks lower
```

You can likewise call `store.attach_output(receipt_id, ...)` and `store.add_evidence(receipt_id, ...)` with the id.

**Failure handling.** A receipt-store error logs a warning and the query carries on (plain top_k, null `receipt_id`).
Set `receipts.fail_on_error: true` to fail the run instead. Unknown keys under `receipts` raise at load time.
With `rerank`, `docs` entries gain `item_id`, `adjusted_score` and `selection` keys.

### Trying a candidate recipe on a fraction of live queries (`receipts.shadow`)

Rebuild the index with a different recipe (chunk size, embedding model, filters) into a **second collection**, declare it as
another entry under `retrievers`, and serve a slice of queries from it. Judge it by real outcomes before replacing the live one.

```yaml
  retrievers:
    kb:      {kind: chromadb, path: ./kb, collection_name: support_kb,    embedding: {provider: openai, model: text-embedding-3-small}}
    kb_next: {kind: chromadb, path: ./kb, collection_name: support_kb_v2, embedding: {provider: openai, model: text-embedding-3-large}}
  receipts:
    resource_key: context_receipts
    shadow:
      retriever: kb_next            # the candidate; must differ from the live retriever the steps use
      fraction: 0.1                 # in (0, 1]: share of queries served by the candidate
      seed: 42                      # optional: with a seed the split is a pure function of (seed, query), so a query is always on the same side
      label: large-embeddings       # optional (default: the retriever name) -> receipt purpose "shadow:large-embeddings"
      # replaces: kb                # needed only if the steps use several retrievers: which one the candidate stands in for
      # code_version_override: exp-A  # only if the candidate chunks carry the SAME source_code_version as the live ones (see below)
      live_code_version: recipe-7       # name both to add the `shadow_vs_live` asset check
      candidate_code_version: recipe-8
      source_asset_key: support_kb      # the index asset whose chunks carry those code versions
      min_outcomes: 10                  # per side, before any verdict
      margin: 0.05                      # smallest mean-outcome difference worth acting on
      confidence: 0.95                  # bootstrap interval level (default 0.95)
      resamples: 2000                   # bootstrap draws (default 2000, min 100)
      max_samples: 20000                # per side; more outcomes than this are subsampled (seeded, no replacement) for the interval only (default 20000, min 100)
      bootstrap_seed: 0                 # RNG seed: same outcomes -> same interval (default 0)
      # promote_when: {confidence: 0.99, min_outcomes: 30}   # only sets the reported `ready_to_promote`; nothing is ever promoted automatically
```

- **Which queries.** For each row, with probability `fraction` (or deterministically from `seed` + the query) every `retrieve` /
  `hybrid_search` step that uses the live retriever is served from the candidate, with the candidate's own embedding config.
  Steps that use a different retriever are untouched. Recorded `purpose` is `shadow:<label>` (the configured `purpose` is replaced for those receipts).
- **How the two recipes separate.** Items take `source_asset_key` / `source_code_version` from the **chunk metadata**, so if the
  candidate index was built by `context_engineering_pipeline` with a different `code_version` for the same asset, `store.outcomes_by_code_version("support_kb")`
  splits live and candidate with no extra work. If both builds carry the same code version, set `code_version_override` so shadow receipts are stamped with a distinct one.
- **Never fails the query.** A candidate that errors (collection missing, embedder down) logs a warning and that query is served, and recorded, from the live retriever. The materialization metadata has `shadow_served` and `shadow_fallbacks`.
- **Verdict.** With `live_code_version` + `candidate_code_version` + `source_asset_key`, the WARN check `shadow_vs_live` reads
  `store.outcome_samples_by_code_version` (one effective outcome per answered receipt, per code version) over `window_days`
  (default 30) and applies `compare_recipes(samples, live, candidate, ...)`:
  - `insufficient_evidence`: fewer than `min_outcomes` answered receipts on either side.
  - Otherwise a percentile bootstrap (`resamples` draws, each side resampled independently, seeded by `bootstrap_seed`, pure python)
    gives a `confidence` interval `[ci_low, ci_high]` for `diff = mean(candidate) - mean(live)`.
  - `candidate_better`: `ci_low > 0` **and** `diff > margin`. `live_better`: `ci_high < 0` **and** `diff < -margin`. Else `inconclusive`.
    So the interval says the gap is distinguishable from noise and `margin` says it is big enough to matter; both are required.
  - Zero-variance samples give a degenerate interval `[diff, diff]`; read that as "no observed noise", not proof. With tiny
    `min_outcomes` the percentile bootstrap is optimistic, so keep it at 30+ for real decisions.
  The check fails (WARN) only on `live_better`. Metadata: `verdict`, `live_mean`, `candidate_mean`, `n_live`, `n_candidate`, `diff`,
  `ci_low`, `ci_high`, `p_candidate_better` (share of resamples where the candidate mean beats live), `confidence`, `resamples`, `ready_to_promote`, `subsampled`, `max_samples`, `n_live_used`, `n_candidate_used`.
  The bootstrap costs `resamples * (n_live + n_candidate)` pure-python draws, so a side with more than `max_samples` outcomes is subsampled deterministically (seeded by `bootstrap_seed`, without replacement) before the interval is computed; `diff`, the means and `n_*` stay exact over all outcomes.
  `promote_when: {confidence, min_outcomes}` makes `ready_to_promote` true when the same rule, at that confidence and per-side count,
  says `candidate_better`; it is a reported boolean only, never an action. If the receipt store predates
  `outcome_samples_by_code_version` the check reports `insufficient_evidence` with a `reason` instead of a verdict.
- **Caveats.** With `rerank`, learned priors are keyed by `chunk_id`: if live and candidate chunks share ids they also share priors (give the candidate distinct ids for a clean comparison). A `bm25_corpus_source` from an earlier live step still feeds BM25 in a shadow `hybrid_search`.

### Partitions and backfills

- The upstream is read per partition (a partitioned upstream with the same partitions yields that partition's rows). For an unpartitioned upstream set `partition_date_column` (matched against the partition's time window) and/or `partition_static_column` (+ `partition_static_dim` for multi-dimensional keys) to keep only the partition's rows.
- `query_prompt_template` may use `{partition_key}` / `{partition.<name>}`; they resolve from the run's single partition.
- `backfill_policy: multi_run` (optionally `backfill_policy_max_partitions_per_run`) or `single_run` (one run answers the whole range; needs an IO manager that can store a multi-partition output: `FilesystemIOManager` and the S3/GCS/ADLS pickle managers (anything built on `UPathIOManager`) cannot, and the run fails at its start with a message naming `backfill_policy` and the IO manager; the in-memory manager and custom/warehouse managers that accept a multi-partition output work). Rows are independent, so both are fine, **except** with a partition placeholder in `query_prompt_template`, where any run that can cover several partitions is rejected at load time.
- A receipt records the chunk's `source_partition` (the index's partition); it does not record which partition of *this* asset asked: use `dagster_run_id` / the `receipt_id` column.


[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Output asset name |
| `upstream_asset_key` | `Union[str, List[str]]` | Upstream asset key providing a DataFrame with query text |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description |
| `group_name` | `str` | — | Asset group |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. 'multi_run' launches one run per partition (optionally capped via backfill_policy_max_partitions_per_run). 'single_run' answers a whole backfill range in one run (rows… _(full docs in schema.json + component README)_ |
| `owners` | `List[str]` | — | Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com'] |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'} |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog, e.g. ['snowflake', 'python']. Auto-inferred from component name if not set. |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or th… _(full docs in schema.json + component README)_ |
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
| `include_sources` | `bool` | `true` | Emit the retrieved docs list as `sources_column` on each output row. |
| `include_reasoning` | `bool` | `false` | Reasoning models (Qwen3, DeepSeek-R1, ...) inline <think>...</think>. The thinking is always stripped from answers and from HyDE expanded queries; when true it is also written to an extra '<answer_column>_reasoning' colu… _(full docs in schema.json + component README)_ |
| `query_column` | `Union[str, int]` | `"query"` | Column name containing query text |
| `answer_column` | `Union[str, int]` | `"answer"` | Column name for generated answers |
| `sources_column` | `Union[str, int]` | `"sources"` | Column name for retrieved source documents |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `include_preview_metadata` | `bool` | `false` | Include a preview of the output data in metadata (first 25 rows or a sample) for builder UIs. |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata. For long DataFrames (>10x preview_rows), a random sample is used; otherwise head(). |
| `personas` | `Dict[str, Dict[str, Any]]` | — | Named reusable LLM sub-configs (ops mode only). Each persona bundles `{provider, model, api_key_env_var, api_base_env_var, system_prompt, temperature, max_tokens, reasoning_effort, thinking_budget, prompt_caching}`. Refe… _(full docs in schema.json + component README)_ |
| `vector_store_resource_key` | `str` | — | Name (resource_key) of the vector store connection to use, set up once in this project: Chroma, Pinecone, Qdrant, Weaviate, or Postgres for pgvector. Used by every retriever that has no resource_key of its own, instead o… _(full docs in schema.json + component README)_ |
| `llm_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Used to write the answers and expand the questions. Its key and address are used instead of api_key_env_var. |
| `embedding_resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Used to turn questions into embeddings. Its key and address are used instead of api_key_env_var. |
| `retrievers` | `Dict[str, Dict[str, Any]]` | — | Named reusable vector-store configs (ops mode only). Each entry declares `{kind: chromadb\|pinecone\|qdrant\|pgvector\|weaviate\|bigquery\|snowflake, collection_name / index_name, resource_key (a connection set up once i… _(full docs in schema.json + component README)_ |
| `rerankers` | `Dict[str, Dict[str, Any]]` | — | Named reusable reranker configs (ops mode only). Each entry: `{provider: voyage\|cohere, model, api_key_env_var}`. Reference from a `rerank` step via `reranker: <name>`. |
| `steps` | `List[Dict[str, Any]]` | — | Ordered ops chain (opt-in — unlocks the ops-based mode). Each entry: `{id, op, ...op-specific}`. Supported ops: `retrieve` (vector search across a named retriever), `hybrid_search` (BM25 + vector combined via RRF), `rera… _(full docs in schema.json + component README)_ |
| `query_prompt_template` | `str` | — | Ops mode only. Template applied to `query_column` values before they're fed into the first step. Placeholders: `{query}` (raw query text), `{partition_key}`, `{partition.<name>}`. Leave unset (default) to pass queries through unchanged. |
| `receipts` | `Dict[str, Any]` | — | Optional closed-loop context receipts (ops mode). `{resource_key (required: a registered ContextReceiptStoreComponent resource), context_name (default: asset_name), caller_id, purpose, policy_version, fail_on_error (defa… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Model support

**Generation** — any LiteLLM-backed provider:

```yaml
provider: openai    → model: gpt-4o, gpt-5.4-mini, o1-mini, o3
provider: anthropic → model: claude-opus-4-7, claude-sonnet-4-6, claude-haiku-4-5-20251001
provider: gemini    → model: gemini/gemini-3.8-flash, gemini/gemini-4-carbon
provider: groq      → model: groq/llama-3.3-70b-versatile
provider: bedrock   → model: bedrock/anthropic.claude-3-5-sonnet-…
provider: ollama    → model: ollama/llama3.2
```

**Embeddings** (declared per retriever) — `openai` / `voyage` / `cohere` / `sentence_transformers`.

**Rerankers** — `voyage` (rerank-2.5) / `cohere` (rerank-3.5).

## When to reach for this vs `AgenticPipelineComponent`

- **`rag_pipeline`** — the pipeline shape IS retrieval → generation. Every row of upstream is a query; output is an answer. Batteries-included for RAG (retrievers, rerankers, HyDE, hybrid search).
- **`agentic_pipeline`** — general multi-step LLM workflow: debate, critique loops, tool use, sub-pipelines. Use if you want to compose RAG as one step of a larger agent workflow.

## Reasoning models (Qwen3, DeepSeek-R1, ...)

Reasoning models inline their chain of thought as `<think>...</think>`. The component strips it from the model's reply *before* parsing/storing, so the output is the clean answer (non-reasoning models are unaffected). Set `include_reasoning: true` to keep the thinking: adds an `<answer_column>_reasoning` column holding the final step's thinking (null when none). The thinking is stripped from `expand_query` (HyDE) output too, so it is never embedded for retrieval.

Opt-in Insights metrics: add insights_custom_metrics_sync with presets: auto (this component tags its asset(s) `insights/metrics`).

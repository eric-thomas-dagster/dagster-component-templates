# LlamaParse Document Extractor

Parse documents via **LlamaParse** (LlamaIndex's hosted document-parsing API) into a DataFrame batch -- the same `file_path`/`text` output contract [`document_text_extractor`](../document_text_extractor) produces, so this is a drop-in alternative, not a replacement.

## Why this exists alongside document_text_extractor / structured_document_extractor

Both of those read PDFs via `pdfplumber`, which only pulls **embedded** text -- confirmed directly from their own source (`structured_document_extractor`'s `_extract_file_content` explicitly raises on a PDF with no extractable text, "likely a scanned/image-based PDF"). Neither handles a scanned/photographed PDF in one call; today's workaround is manually converting pages to images and routing them through a vision-LLM extractor. LlamaParse is purpose-built for exactly that case: OCR + layout-aware parsing of a whole document in one hosted call, no manual per-page image conversion.

This component is for customers who have already standardized on LlamaParse -- it's one more valid upstream for [`context_engineering_pipeline`](../context_engineering_pipeline) (which only ever accepts `source: {kind: warehouse_query}` or `upstream_asset_key` -- it never reads raw files itself), same tier as the other extraction options already in this registry, not a claim that it's better than what's here.

## Real SDK, verified against the installed package (not the docs alone)

Uses `llama-cloud` (**not** the deprecated `llama-parse` package) -- `from llama_cloud import LlamaCloud`. `client.parsing.parse(upload_file=...)` is synchronous: it submits the job and polls internally until it reaches a terminal state, so this component never runs its own polling loop. An earlier docs-only read incorrectly suggested the client takes no `api_key` constructor argument; the installed package's own `LlamaCloud.__init__` signature confirms `api_key` is a real, explicit kwarg, used here via the normal `api_key_env_var` + lazy `os.environ.get(...)` convention (never resolved at component-load time).

## Tiers

`tier` picks LlamaParse's own parsing tier, cheapest to most capable:

| Tier | Notes |
|---|---|
| `fast` (default) | Cheapest. Still far better than Tesseract-style OCR for most scanned documents. **Rejects `custom_prompt`** -- validated at component load, not left to fail at the API. |
| `cost_effective` | A step up in quality over `fast`. |
| `agentic` | Vision-model-assisted parsing -- dense tables, complex multi-column layouts. |
| `agentic_plus` | Most capable, highest cost. |

`custom_prompt` steers parsing (e.g. `"This is a dense financial table -- preserve row/column structure exactly."`) -- a hint, not a guaranteed shape (LlamaParse's own docs: "steers; it does not guarantee a shape"). Requires `tier != 'fast'`.

## Output shape

**Document mode (default, `emit_per_page: false`)** -- one row per input document:

| Column | Description |
|---|---|
| `file_path` | The source file's path (as read from the upstream row). |
| `text` | Every page's markdown/text, concatenated. |
| `page_count` | Number of pages LlamaParse parsed. |
| `confidence` | Mean of per-page confidence scores, when LlamaParse returns them; `None` otherwise. |
| `tier_used` | The tier LlamaParse's own job record reports (falls back to the configured `tier` if the API doesn't echo it). |
| `job_id` | LlamaParse's own job id -- useful for support/debugging. |
| `parse_error` | `None` on success; the job's error message when the whole document failed to parse (see below). |

**Page mode (`emit_per_page: true`)** -- one row per page: `file_path`, `page_number`, `text`, `confidence`, `tier_used`, `job_id`, `parse_error`.

## Error handling -- two different failure classes, handled differently on purpose

- **Environment/auth/rate-limit/timeout errors** (a missing or bad API key, `llama_cloud.RateLimitError`, `llama_cloud.PollingTimeoutError`, `llama_cloud.APIStatusError`, ...) raise directly and are **never caught per-row** -- these are environment errors, not data errors, and Dagster's own `retry_policy` is the right recovery path, not a silent per-row skip.
- **A whole document's parse job coming back `FAILED`** (one bad document in a batch of many) is a **soft, per-row failure**: that row gets empty `text` + `parse_error` set, logged as a warning, and the rest of the batch still processes -- same convention `structured_document_extractor`'s own per-row try/except uses for a single bad document. This is unconditional; there's no toggle to make it raise instead, since one truly malformed document in a large batch shouldn't crash everyone else's output.
- **A single failed *page* within an otherwise-successful document** is logged as a warning (empty text for that page) by default. Set `fail_on_page_error: true` to raise instead -- a deliberate, explicit per-page strict mode, distinct from the always-soft whole-document case above.

## Input: `upstream_asset_key` or `path`

Same dual-mode convention as `structured_document_extractor`: set exactly one. `upstream_asset_key` reads an existing DataFrame with a `path`/`local_path` column (e.g. [`file_lister`](../../source/file_lister)'s own output); `path` lists files directly (a glob/fsspec URI), with no separate listing asset needed.

Either way, this component prefers `local_path` (a real local filesystem path) over `path` (which may be a remote fsspec URI like `s3://...`) when reading a file -- `client.parsing.parse`'s `upload_file` needs a real local path, bytes, or file handle, not a remote URI string. If a row has only a remote `path` and no `local_path`, this raises a clear error telling you to set `download: true` upstream rather than silently trying (and confusingly failing) to upload a URI LlamaParse can't read.

## See also

- [`document_text_extractor`](../document_text_extractor) -- the local, free (pypdf/pdfplumber/pytesseract) alternative; same `file_path`/`text` output shape, weaker on scanned/no-embedded-text PDFs.
- [`structured_document_extractor`](../structured_document_extractor) -- LLM-driven structured *field* extraction (not full-document parsing) from any document type.
- [`file_lister`](../../source/file_lister) -- the typical upstream when using `upstream_asset_key`.
- [`context_engineering_pipeline`](../context_engineering_pipeline) -- the typical downstream: `source: {kind: upstream_asset_key, upstream_asset_key: <this component's asset_name>}`.
- **`llamaparse_extract`** (planned, not yet built) -- LlamaParse's separate Extract product: JSON-Schema-driven structured field extraction with per-field citations and confidence scores, something none of this registry's existing extractors return today.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Output Dagster asset name. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a LlamaParse login in this project (a service_login_resource component). It fills in whichever of these are left empty: api_key_env_var. |
| `api_key_env_var` | `str` | `"LLAMA_CLOUD_API_KEY"` | Env var holding the LlamaParse (llama-cloud) API key. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description shown in the Dagster catalog. |
| `group_name` | `str` | — | Dagster asset group name. |
| `owners` | `List[str]` | — | Asset owners -- team names or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset. |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Auto-inferred if not set. |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys (no data passed at runtime). |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage mapping: output column name -> list of upstream column names it was derived from. |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'cron', 'dynamic', or None for unpartitioned. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying partitions definition. 0 (default): only COMPLETED windows. 1: include the current, in-progress window. |
| `partition_timezone` | `str` | — | IANA timezone for the underlying partitions definition (defaults to UTC). |
| `partition_start` | `str` | — | Partition start date in ISO format. Required for time-based partition types. |
| `partition_date_column` | `Union[str, int]` | — | Column used to filter upstream DataFrame to the current date partition key. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec. Overrides flat fields when set. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning. |
| `partition_static_dim` | `str` | — | Dimension name for the static axis in multi-partitioning. |
| `partition_static_column` | `Union[str, int]` | — | Column used to filter upstream DataFrame to the current static partition dimension. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `output_mode` | `Literal['markdown', 'text']` | `"markdown"` | 'markdown' (default): structure-preserving markdown per page. 'text': plain text per page. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `upstream_asset_key` | `Union[str, List[str]]` | — | Upstream asset key providing a DataFrame with a 'path'/'local_path' column (e.g. file_lister's own output). Mutually exclusive with `path` -- set exactly one. |
| `path` | `str` | — | Glob pattern or fsspec URI to list documents from directly (s3://, gs://, abfss:// / abfs:// / az://, or a local path), e.g. 's3://my-bucket/invoices/**/*.pdf'. Mutually exclusive with `upstream_asset_key` -- set exactly… _(full docs in schema.json + component README)_ |
| `download` | `bool` | `true` | When using `path`: download each matched file to a local cache directory first. Ignored when using `upstream_asset_key`. |
| `download_dir` | `str` | — | When using `path` with download=true: local cache directory. Auto-generated under the system temp dir if unset. |
| `max_files` | `int` | — | When using `path`: safety cap on how many matched files to process in one materialize. |
| `tier` | `Literal['fast', 'cost_effective', 'agentic', 'agentic_plus']` | `"fast"` | LlamaParse parsing tier, cheapest to most capable: 'fast' (default -- cheapest, still far better than Tesseract-style OCR for most scanned documents, but rejects `custom_prompt`), 'cost_effective', 'agentic', 'agentic_pl… _(full docs in schema.json + component README)_ |
| `version` | `str` | `"latest"` | LlamaParse API version pin. 'latest' (default) tracks LlamaIndex's current release. |
| `custom_prompt` | `str` | — | Passed as agentic_options={'custom_prompt': ...} -- steers parsing (e.g. 'this is a dense financial table, preserve row/column structure exactly'). A steering hint, not a guaranteed shape (LlamaParse's own docs: 'steers… _(full docs in schema.json + component README)_ |
| `emit_per_page` | `bool` | `false` | False (default): one output row per document, with every page's markdown/text concatenated and a mean `confidence` across pages -- the same contract document_text_extractor uses (file_path/text columns), a drop-in altern… _(full docs in schema.json + component README)_ |
| `fail_on_page_error` | `bool` | `false` | A single failed page (LlamaParse couldn't parse that one page of an otherwise-successful document) is logged as a warning and that page's text is empty, by default. Set true to raise instead. A whole-DOCUMENT failure (th… _(full docs in schema.json + component README)_ |
| `include_preview_metadata` | `bool` | `false` | Include a preview of the output data in metadata (first N rows as a markdown table). |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata when include_preview_metadata is True. |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'). |

[//]: # (FIELDS:END)

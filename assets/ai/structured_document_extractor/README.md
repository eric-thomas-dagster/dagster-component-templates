# Structured Document Extractor

Extract structured fields from any document type using an LLM — one component, `document_type` picks the preset instead of picking a whole separate component per document type.

## Why this exists

Diffed directly against the source: `invoice_extractor`, `receipt_extractor`, `bank_statement_extractor`, `expense_report_extractor`, `purchase_order_extractor`, `shipping_label_extractor`, `contract_extractor`, `legal_document_extractor`, `insurance_claim_extractor`, `medical_record_extractor`, `resume_extractor`, `job_posting_extractor`, and `scientific_paper_extractor` are the same component — identical `upstream_asset_key` / `input_column` / `model` / `api_key_env_var` / `output_fields` / `batch_size` fields, identical LLM-call logic. The only real difference between any two of them is the *default value* of `output_fields` and a docstring. Those 13 components are kept for backward compatibility (existing YAML referencing them keeps working), but new usage should prefer this one.

## How file content actually gets read (`input_type: file`)

Fixed from an earlier version that opened every file in TEXT mode with
`errors="replace"` regardless of extension — meaning a real PDF or image
got read as raw-bytes-decoded-as-UTF-8 garbage and fed straight into the
prompt, silently not extracting anything real. It now branches by
extension:

- **Images** (`.png` / `.jpg` / `.jpeg` / `.gif` / `.webp` / `.bmp` /
  `.tiff`) — base64-encoded into a vision content block, so this only
  works with a vision-capable model (`gpt-5.4-mini`, `claude-3-5-sonnet`,
  `gemini-3.8-flash`, etc.).
- **PDFs** — text extracted via `pdfplumber`. Works for digitally-
  generated PDFs (text embedded in the file); a scanned/photographed PDF
  has no embedded text and that row fails cleanly (see below) rather than
  silently sending empty content. Route those through `ocr_extractor` or
  `document_ai_extractor` first, or convert pages to images and use
  `path` mode here.
- **Anything else** (`.txt`, `.md`, ...) — read as plain text, as before.

**Failure visibility:** a row that fails for any reason (unreadable file,
no extractable PDF text, malformed LLM JSON, a non-object JSON response)
gets all-`None` fields — same as before — but is now also counted in the
`extraction_failures` output metadata and logged with the specific
reason, instead of failing silently. The LLM call itself retries up to
`llm_max_retries` times (default 2, forwarded to litellm's `num_retries`)
on transient errors before that row is counted as failed.

## Field locations (`field_regions`) -- optional, images only

```yaml
field_regions:
  invoice_number: {x: 0.6, y: 0.05, width: 0.3, height: 0.08}   # fractional 0-1 coords
```

Marks approximately where a field appears on the document. Each region
gets cropped and sent to the LLM as a labeled close-up alongside the full
image -- a hint, not a hard constraint, since a region is drawn against
ONE sample document and a real batch's exact layout can shift. Only
meaningful for image documents; silently ignored for PDF/text (there's no
fixed pixel geometry to crop against there). Dagster Designer's
`DocumentExtractorConfigStep` has a draw-a-box UI (`DocumentAnnotator`)
that produces this config directly -- hand-writing the fractions is the
fallback, not the primary way to set this.

## Two input modes

Exactly one of `upstream_asset_key` or `path` -- mirrors `file_ingestion`'s own `file_path` / `from_upstream` split:

```yaml
# 1. Read from an existing asset (e.g. file_lister, or anything else
#    that already produces a DataFrame of document content/paths)
type: dagster_community_components.StructuredDocumentExtractorComponent
attributes:
  asset_name: invoice_fields
  upstream_asset_key: incoming_invoices
  document_type: invoice
  input_column: local_path
  input_type: file
  model: gpt-5.4-mini
  api_key_env_var: OPENAI_API_KEY
```

```yaml
# 2. List documents itself, directly -- no separate file_lister asset
#    needed. Use this for a one-off extraction over a bucket/folder;
#    use `upstream_asset_key` (mode 1) when you want a shared, reusable
#    listing asset multiple extractors read from.
type: dagster_community_components.StructuredDocumentExtractorComponent
attributes:
  asset_name: invoice_fields
  path: s3://my-bucket/invoices/**/*.pdf   # or gs://, abfss://, or a local path
  document_type: invoice
  model: gpt-5.4-mini
  api_key_env_var: OPENAI_API_KEY
  # download: true                         # default -- caches files locally first
  # download_dir: /data/cache/invoice_fields
  # max_files: 500                         # safety cap for a broad glob
  post_process: move                       # or 'delete' -- 'none' (default) reprocesses
  post_process_dir: s3://my-bucket/invoices/_processed/  # required for 'move'
```

Without `post_process`, `path` mode reprocesses the same files on every materialize (there's no listing checkpoint), so set it to `move` or `delete` so a run only ever sees new files. Works in `upstream_asset_key` mode too, acting on whichever file each row actually came from (the upstream's own `path` column when it has one, e.g. file_lister's output, else `input_column`). Only ever applied to rows that extracted successfully; a failed row's file is left in place so the next run retries it.

Switch document types by changing one field — no new component to find or install:

```yaml
document_type: resume
document_type: medical_record
document_type: scientific_paper
```

## Presets

| `document_type` | Default `output_fields` |
|---|---|
| `invoice` | invoice_number, date, vendor, total_amount, line_items, tax, currency |
| `receipt` | merchant_name, merchant_address, date, time, items, subtotal, tax, total, payment_method, card_last_four, receipt_number |
| `bank_statement` | account_number, account_holder, bank_name, statement_period, opening_balance, closing_balance, transactions, total_credits, total_debits |
| `expense_report` | employee_name, employee_id, department, report_date, period_start, period_end, line_items, total_amount, currency, approver, status |
| `purchase_order` | po_number, vendor, buyer, issue_date, delivery_date, line_items, subtotal, tax, total, payment_terms, shipping_address, billing_address |
| `shipping_label` | tracking_number, carrier, service_type, sender_name, sender_address, recipient_name, recipient_address, weight, dimensions, ship_date, estimated_delivery |
| `contract` | contract_type, parties, effective_date, expiration_date, governing_law, payment_terms, termination_clause, liability_cap, signatures |
| `legal_document` | document_type, jurisdiction, court, case_number, parties, filing_date, key_dates, relief_sought, defined_terms, obligations, penalties |
| `insurance_claim` | claim_id, policy_number, insurer, claimant_name, claimant_contact, incident_date, incident_description, damage_type, claimed_amount, adjuster, status |
| `medical_record` | patient_name, dob, provider, visit_date, chief_complaint, diagnoses, icd_codes, medications, procedures, cpt_codes, follow_up |
| `resume` | name, email, phone, location, summary, skills, experience, education, certifications, languages |
| `job_posting` | job_title, company, location, remote_policy, employment_type, salary_range, required_skills, preferred_skills, experience_required, education_required, responsibilities, benefits, application_deadline |
| `scientific_paper` | title, authors, journal, publication_date, doi, abstract, keywords, methodology, key_findings, limitations, citations_count, data_availability |
| `custom` | none — you must set `output_fields` yourself |

Setting `output_fields` explicitly always overrides the preset, even when `document_type` is one of the presets above — start from a preset and tweak it:

```yaml
document_type: invoice
output_fields: [invoice_number, vendor, total_amount, po_reference]  # your own list, not the invoice preset
```

## Extraction-quality controls

Three controls, all opt-in and off by default:

### `additional_prompt` -- domain/document steering

```yaml
additional_prompt: "preserve signed amounts exactly as written (do not drop minus signs)"
```

Appended to every document's prompt as extra context -- steering, not a hard constraint; the model can still
omit a field it genuinely can't find.

### `detect_selections` -- checkbox / radio / handwritten mark detection

```yaml
detect_selections: true
```

Also asks the model to identify checkboxes, radio buttons, and handwritten selection marks, returned as an
extra `selection_marks` output column: `[{"label": "...", "checked": true/false}]`.

Selection-mark detection is a **visual** signal -- it only runs for rows that actually resolve to an image
(`input_type: file` with an image extension). A text-layer PDF or raw-text row has nothing to detect against,
so that row gets `selection_marks: None` -- not attempted -- with a logged warning, rather than an empty list
(which would mean "attempted, found none"). Rendering PDF pages to images so this can run against them is not
done here.

### `refine` -- one corrective second pass

```yaml
refine: true
refine_model: gpt-5.4-mini          # optional -- defaults to `model` for both passes
```

After a document's first-pass extraction succeeds, makes ONE additional LLM call: shown the SAME original
content (reused, not re-read from disk) plus the first pass's own JSON, asked to correct OCR/text-reading
mistakes, wrong table structure, and number/currency formatting, and returns the corrected result in place of
the first pass's.

This is a single corrective pass, not a multi-mode (tables/text/formatting/layout) review pipeline -- a
deliberate, honestly-scoped improvement, not a stand-in for a bigger one. It doubles the LLM calls (and
cost/latency) for every document, so it's off by default.

## Pairs with

`file_lister` — when you want a SHARED, reusable listing asset multiple extractors read from: install it, then point `upstream_asset_key` at it and `input_column: local_path`. For a one-off extraction over a bucket/folder, `path` mode above skips the separate asset entirely.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Output Dagster asset name |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here. |
| `api_key_env_var` | `str` | `"OPENAI_API_KEY"` | Environment variable name holding the API key |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `batch_size` | `int` | `5` | Number of documents per LLM batch |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name |
| `owners` | `List[str]` | — | Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com'] |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'} |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog, e.g. ['snowflake', 'python']. Auto-inferred from component name if not set. |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage mapping: output column name → list of upstream column names it was derived from, e.g. {'revenue': ['price', 'quantity']} |
| `description` | `str` | — | Asset description shown in the Dagster catalog. |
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
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `input_column` | `Union[str, int]` | `"local_path"` | Column with document content (text or file path) -- 'local_path' pairs directly with file_lister's output. |
| `input_type` | `str` | `"file"` | Input type: 'text' (raw document text already in the column) or 'file' (read the file at that path). |
| `model` | `str` | `"gpt-5.4-mini"` | LLM model name (litellm format) |
| `output_fields` | `List[str]` | — | Fields to extract from each document. Overrides the document_type preset when set. Required when document_type='custom'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `upstream_asset_key` | `Union[str, List[str]]` | — | Upstream asset key providing a DataFrame with document content. Mutually exclusive with `path` -- set exactly one. Use this when another asset (e.g. file_lister) already lists/produces the documents; use `path` when this… _(full docs in schema.json + component README)_ |
| `path` | `str` | — | Glob pattern or fsspec URI to list documents from directly (s3://, gs://, abfss:// / abfs:// / az://, or a local path), e.g. 's3://my-bucket/invoices/**/*.pdf'. Mutually exclusive with `upstream_asset_key` -- set exactly… _(full docs in schema.json + component README)_ |
| `download` | `bool` | `true` | When using `path`: download each matched file to a local cache directory first. Ignored when using `upstream_asset_key`. |
| `download_dir` | `str` | — | When using `path` with download=true: local cache directory. Auto-generated under the system temp dir if unset. |
| `max_files` | `int` | — | When using `path`: safety cap on how many matched files to process in one materialize. |
| `document_type` | `str` | `"custom"` | `'Picks a default output_fields preset: ' + ', '.join(sorted(_PRESET_FIELDS.keys())) + ", or 'custom' (requires output_fields to be set explicitly)."` |
| `api_base_env_var` | `str` | — | Optional environment variable holding an API base URL, for a self-hosted or local OpenAI-compatible model (Ollama, LM Studio, vLLM...), e.g. OLLAMA_API_BASE=http://localhost:11434 with model 'ollama/llava'. Unset = the p… _(full docs in schema.json + component README)_ |
| `llm_max_retries` | `int` | `2` | Retry a document's LLM call up to this many times on transient errors (rate limits, timeouts) before giving up on that row -- forwarded to litellm's own num_retries. |
| `max_content_chars` | `int` | `20000` | Truncate extracted document text to this many characters before prompting the LLM -- guards against blowing the model's context window or racking up cost on unusually large text-PDF/text-input rows. Doesn't apply to imag… _(full docs in schema.json + component README)_ |
| `field_regions` | `Dict[str, Dict[str, float]]` | — | Optional per-field bounding boxes (fractional 0-1 coordinates: x, y, width, height) marking approximately where each field appears on the document, e.g. {'invoice_number': {'x': 0.6, 'y': 0.05, 'width': 0.3, 'height': 0… _(full docs in schema.json + component README)_ |
| `additional_prompt` | `str` | — | Extra domain/document context appended to every document's prompt, e.g. 'preserve signed amounts' or 'this is a redacted legal filing'. Steering, not a hard constraint -- the model can still omit a field it genuinely can't find. |
| `detect_selections` | `bool` | `false` | Also ask the model to identify checkboxes, radio buttons, and handwritten selection marks, returned as an extra 'selection_marks' output column: [{'label': str, 'checked': bool}]. Selection-mark detection is a VISUAL sig… _(full docs in schema.json + component README)_ |
| `refine` | `bool` | `false` | After a document's first-pass extraction succeeds, make ONE additional LLM call that reviews the first pass against the SAME original content (reused, not re-read) for OCR/text-reading mistakes, wrong table structure, an… _(full docs in schema.json + component README)_ |
| `refine_model` | `str` | — | Model used for the refine pass only (litellm format). Unset = reuse `model` for both passes. Only used when refine=true. |
| `post_process` | `str` | `"none"` | What to do with each SOURCE file (not the LLM output) once it's been successfully extracted: 'none' (leave in place -- the same files get reprocessed on every materialize, so `path` mode with 'none' is only really safe f… _(full docs in schema.json + component README)_ |
| `post_process_dir` | `str` | — | Destination directory when post_process='move'. Same fsspec scheme as the source file (local, s3://, gs://, ...). Required when post_process='move'. |
| `validation` | `Dict[str, Any]` | — | Flag documents that need a person to look at them, and emit one asset check (`extraction_quality`) on the share that passed. `{required_fields: [...], reconcile: {total_field, items_field, item_amount_key: amount, add_fi… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `include_preview_metadata` | `bool` | `false` | Include a preview of the output data in metadata (first 5 rows as a markdown table). Used by builder UIs to render asset shape without warehouse access. |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata when include_preview_metadata is True. |

[//]: # (FIELDS:END)

## Requirements

`litellm` is a hard dependency. Works with any litellm-compatible model (OpenAI, Anthropic, etc.) — set `model` + `api_key_env_var` to match. For a local model, use a litellm `ollama/...` (or other self-hosted) model name and, if the server isn't at litellm's default address, `api_base_env_var`.

### Calling it from Python

`extract_one(path, output_fields=[...], model=...)` in `component.py` extracts from a single document and returns `(fields, raw_model_reply)`; `build_extraction_messages` returns the exact prompt. The asset uses these, so a builder UI previewing a sample sends what production sends.

## Validation

`validation.level: code` — verified end-to-end against a real Dagster materialization (with litellm's `completion` call mocked to avoid real API spend during testing), both input modes: `upstream_asset_key` mode (file_lister → this component) and `path` mode (this component listing files directly, no separate asset). Preset resolution, the `custom` + no `output_fields` error path, the unknown-`document_type` error path, and the both-modes/neither-mode-set error path all behave as documented. Also verified against REAL files (not just mocked content): a real PNG is base64-encoded correctly into a vision content block (decoded bytes checked against the real PNG header), a real digitally-generated PDF has its actual embedded text (via `pdfplumber`) reach the prompt instead of raw PDF bytes, a PDF with no extractable text fails that row cleanly with a clear reason instead of sending empty/garbage content, `llm_max_retries` is forwarded to litellm's `num_retries`, a non-object or malformed LLM JSON response is handled as a clean per-row failure rather than a crash, and `max_content_chars` truncates oversized text content before it reaches the prompt (verified it does not apply to image rows, which go through the vision content block instead). Also verified `field_regions`: a region crop was checked pixel-by-pixel (a red/blue split test image) to confirm the CORRECT area is cropped, sent as an extra labeled content block alongside the full image, with no field_regions set producing exactly the prior (unchanged) message shape. Has NOT been run against a real LLM API call yet — live-test that before trusting it in production, and flip `validation.level` to `live` once confirmed.

## Validation and review

Set `validation` to make an unattended run safe to leave alone. Each output row gets `_validation_status` (`ok` / `needs_review`) and `_validation_issues`, and the asset gets one warning-level check, `extraction_quality`, that fails when fewer than `min_pass_rate` of the documents passed. The check's metadata lists the documents to review (up to 50, with the reasons). Unset, nothing changes: no extra columns, no check.

```yaml
validation:
  required_fields: [invoice_number, vendor, total_amount]   # must come back non-empty
  reconcile:                                                # line items must add up to the total
    total_field: total_amount
    items_field: line_items
    item_amount_key: amount        # default
    add_fields: [tax]              # added to the items' sum before comparing to the total
    tolerance: 0.01                # default
  min_pass_rate: 0.9               # default
```

Issues: `extraction_failed` (the model call or its JSON failed), `missing:<field>`, and `totals_mismatch:items+adjustments=<x>,total=<y>`. A document whose total or line items can't be read as numbers is not flagged for the mismatch (a missing required field catches the absence); money formatting like `$1,250.50` is understood.

Downstream assets can keep only the good rows with `df[df["_validation_status"] == "ok"]`.


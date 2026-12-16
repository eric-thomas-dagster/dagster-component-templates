# context_improvement_report

The ready-made report for the "context that learns" loop: **what got better, what got worse, what it cost, and whether the
A/B change won.** It reads the receipts and outcomes the rest of the loop already writes and compares the last `window_days`
with the `window_days` before them.

| Loop piece | What it does | This report reads |
|---|---|---|
| [`context_engineering_pipeline`](../context_engineering_pipeline/README.md) | builds the knowledge base, stamps chunk provenance, quarantines bad chunks | `receipts_feedback.quarantined_ids` from its latest materialization (`knowledge_asset_keys`) |
| [`rag_pipeline`](../rag_pipeline/README.md) / a gateway | records one receipt per answer (`record_retrieval`), optionally a shadow split | receipts, items, exclusions, `purpose: shadow:<label>` |
| [`receipt_outcome_ingestion`](../receipt_outcome_ingestion/README.md) | turns thumbs, CSAT, reopens and checkpoint verdicts into outcomes | outcome events |
| [`context_receipt_store`](../../../resources/context_receipt_store/README.md) | the store (SQLite, `backend: sql`, `backend: bigquery`) | everything, through `store_resource_key` |
| [`ab_test_analysis`](../../analytics/ab_test_analysis/README.md) / [`ab_treatments`](../../analytics/ab_treatments/README.md) | significance test / user assignment | the same test and assignment code, inlined verbatim |

```yaml
type: dagster_community_components.ContextImprovementReportComponent
attributes:
  asset_name: context_improvement_report
  store_resource_key: context_receipts
  window_days: 7
  knowledge_asset_keys: [support_kb]
  summary_asset_name: context_improvement_summary
  cron_schedule: "0 7 * * 1"
```

## Where the data comes from

Receipts and outcomes are read through the registered **`context_receipt_store` resource** (`store_resource_key`), so the report
uses whatever backend and connection settings that resource has: a SQLite file, Postgres / MySQL / Snowflake / Databricks / DuckDB
(`backend: sql`, SQLAlchemy URL or vendor connector) or BigQuery. No connection fields are repeated here. It calls the store's
public `read_since` tail, the same call `context_receipt_sync` uses:

- SQL and BigQuery stores page by timestamp, so only the last `2 x window_days` are read.
- The SQLite store pages by row position, so it reads the whole file once per run and filters in Python (fine for hundreds of
  thousands of receipts).
- Receipts already copied to a warehouse by `context_receipt_sync` have the same tables: register a second `context_receipt_store`
  (`backend: sql` / `bigquery`, same `sql_schema` / `bigquery_dataset` and prefix as the sync) and point `store_resource_key` at it.

Only ids, versions, counts and outcome values are read. Receipts never hold query, chunk or answer text.

## How it counts

- **An answer is a receipt**, placed in a window by `created_at`: current = `[as_of - window_days, as_of)`, previous = the
  `window_days` before that. `as_of` defaults to now.
- **Effective outcome** of a receipt: the outcome events up to `as_of`, folded exactly as the store folds them (the store's
  `_fold_outcome_event`, inlined verbatim and drift-tested): a later outcome with the same `outcome_ref` supersedes, a `pending`
  outcome does not count until approved, a retracted one drops out. With several refs it is their mean.
- **Positive / negative**: effective outcome `> positive_above` / `< negative_below` (both 0 by default). `rated` counts answers
  with an effective outcome; rates are over rated answers. Unrated answers still count as `answers`.
- **Levels** (`levels`): `source` (`source_asset_key`), `document` and `chunk` (`item_id`). The document id is the chunk id minus its
  last `_...` segment, which is how `context_engineering_pipeline` builds ids (`{prefix}{source_id}_{n}`); change `document_id_regex`
  (named group `document`) for other id schemes. An answer counts once per source / document even when it used several of its chunks.
- **Trend label**: `new` (no answers before), `no_longer_used` (none now), `insufficient_data` (fewer than `min_rated` rated answers in
  either window), else `improved` / `worsened` / `unchanged` by `trend_metric` (positive_rate by default; `negative_rate` counts a
  drop as an improvement) moving at least `min_change`.
- **Status**: a chunk is `quarantined` when a `knowledge_asset_keys` asset's latest `receipts_feedback` metadata lists it (that
  metadata carries the first 50 quarantined ids), `at_risk` when it meets `context_engineering_pipeline`'s quarantine rule in the
  current window (`quarantine_min_retrievals` answers, `quarantine_min_outcomes` rated, mean outcome `<= quarantine_mean_outcome_below`;
  same defaults 5 / 3 / -0.3), else `ok`. Documents and sources show `contains_quarantined` / `contains_at_risk` and the counts.
  `excluded` / `exclusion_reasons` count how often the gateway withheld the item in the current window (pii, stale, policy ...).
- `cited` counts answers with cited / verified / counterfactual evidence that applies to the item (as `item_feedback` does).

## Cost

**Receipts do not record cost or tokens.** `attach_output` stores `model` and `model_version` only, and `rag_pipeline` reports cost
as run totals in its metadata, not per receipt. So the cost columns come from one of:

1. `cost_asset_key`: an upstream DataFrame with one or more rows per answer (`cost_receipt_id_column`, `cost_column`, optional
   `tokens_column`), e.g. your LLM call log keyed by the receipt id; rows of one receipt are summed.
2. `model_cost_per_answer_usd`: a flat estimate per model (`{"claude-...": 0.006, "*": 0.004}`) for answers without a cost row,
   reported separately as `cost_estimated_answers`.

Without either, cost columns are empty (NaN, never $0) and the summary says cost is not recorded; answer counts and quality per
model and prompt version are still reported. `cost_by_model` groups by the receipt's model / model_version (from its latest
`output_attached` event; `(unknown)` when no output was attached) and by `prompt_version_column` (default `policy_version`, what
`rag_pipeline`'s `receipts.policy_version` stamps), with `cost_per_answer_usd`, `cost_per_positive_answer_usd` (cost of the group
divided by its positive answers), `cost_coverage`, tokens and the previous window's cost per answer. The last row, `ALL`, is the total.

## A/B summary

Set `ab_arm_source` when the receipts carry an arm:

| `ab_arm_source` | Arm of a receipt | Use with |
|---|---|---|
| `shadow` | `purpose` when it is `shadow:<label>`, else `live` (the control) | `rag_pipeline` `receipts.shadow` |
| `column` | the value of `ab_arm_column` (`policy_version`, `context_version`, `purpose`, `model`, ...) | prompt or recipe versions stamped on receipts |
| `hash` | `ab_treatments`' assignment of `ab_user_column` (default `caller_id`) under `ab_experiment_id` / `ab_variants` / `ab_weights` | users split by `ab_treatments` |

`ab_treatments` does not write anything onto receipts, so `hash` recomputes its assignment (the same md5 split, behavior-tested
against the component). With `pseudonymize_callers` on the store the caller id is a pseudonym: assign on the same value, or use
`column`. Each treatment is compared with the control (`ab_control_arm`, else control / A / baseline / live as `ab_test_analysis`
picks it) using **`ab_test_analysis`'s two-proportion z-test, inlined verbatim** (`ab_proportion_test`, drift-tested): a conversion
is a rated answer with a positive outcome, unrated answers are not part of the test. The p-value is that component's closed-form
approximation. `ab_minimum_sample_size` (rated answers per arm, default 100) and `ab_minimum_detectable_effect` gate the
recommendation. The current window only.

## Output

- **Asset value**: the per-source / document / chunk DataFrame (columns in `schema.json`), every row stamped with `window_end`.
- **Metadata**: headline numbers (`answers`, `positive_rate`, `previous_positive_rate`, `positive_rate_change`, `mean_outcome`,
  `cost_per_answer_usd`, `cost_per_positive_answer_usd`, `improved_documents`, `worsened_documents`, `quarantined_chunks`,
  `at_risk_chunks`, `ab_*` ...), markdown tables `top_improved`, `top_worsened` (at `highlight_level`), `cost_by_model`,
  `quality_trend` (by `trend_grain` day or week) and `ab_summary`, and `markdown_summary` (`include_markdown_summary`).
- **`summary_asset_name`** (optional): a second asset, one row with `title`, `date`, `summary`, `body` (headings and bullet lists only,
  no tables, so it renders in a static_site post and in Slack) plus the headline numbers.
- **`output_*table`** (optional): writes the improvement, cost, trend and A/B tables with pandas `to_sql` to the database in
  `output_connection_string_env_var` (`replace` or `append`; every row has `window_end`, so `append` keeps history).

### Publish it

static_site reads asset values, not metadata, so wire the summary asset or the report itself:

```yaml
# a weekly post with the markdown summary (blog rows: title, date, summary, body)
type: dagster_community_components.StaticSiteComponent
attributes:
  asset_name: context_report_site
  site_type: blog
  output_dir: out/context_report
  upstream_asset_key: context_improvement_summary
  keep_posts: 52
---
# the per-document table as a searchable directory
type: dagster_community_components.StaticSiteComponent
attributes:
  asset_name: context_report_directory
  site_type: directory
  output_dir: out/context_report_docs
  upstream_asset_key: context_improvement_report
  columns: {title: document_id, subtitle: trend, score: positive_rate_change}
  filters: [level, trend, status]
---
# the summary in Slack
type: dagster_community_components.SlackMessageSendComponent
attributes:
  asset_name: context_report_slack
  upstream_asset_key: context_improvement_summary
  resource_key: slack_resource
  mode: per_row
  channel_template: "#ai-quality"
  message_template: "*{title}*\n{body}"
```

Tested against real receipt stores: the SQLite `ContextReceiptStore` and `SqlContextReceiptStore` on a sqlite file (same report),
written with the store's own API and `receipt_outcome_ingestion`'s `ingest_feedback`
(`python -m pytest assets/ai/context_improvement_report/tests -q`). BigQuery and the other SQL databases go through the same
`read_since` call but were not run here.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `asset_name` | `str` | `"context_improvement_report"` | Asset key of the report (the per-source / document / chunk improvement DataFrame). |
| `group_name` | `str` | `"context_receipts"` | Asset group |
| `description` | `str` | — | Asset description |
| `owners` | `List[str]` | — | Asset owners (team:name or emails) |
| `kinds` | `List[str]` | — | Asset kinds for the catalog (default: ['python', 'report']) |
| `asset_tags` | `Dict[str, str]` | — | Tags added to the asset |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys (e.g. receipt_outcome_ingestion, so the report runs after new outcomes land). |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am). |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"exponential"` | Backoff strategy: 'fixed', 'linear' or 'exponential'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `model_cost_per_answer_usd` | `Dict[str, float]` | — | Flat estimated cost per answer by model (the model on the receipt's output_attached event; '*' for any other), used for answers with no cost_asset_key row. Reported separately as cost_estimated_answers. |
| `read_batch_size` | `int` | `5000` | Receipts / events per read_since page. |
| `output_connection_string_env_var` | `str` | — | Env var holding a SQLAlchemy URL to write the report tables to (needs SQLAlchemy and that database's driver). Required when any output_*table is set. |
| `output_schema` | `str` | — | Schema for the written tables (connection default when empty). |
| `output_table` | `str` | — | Write the per-source / document / chunk improvement table here. |
| `output_cost_table` | `str` | — | Write the cost_by_model table here. |
| `output_trend_table` | `str` | — | Write the quality_trend table here. |
| `output_ab_table` | `str` | — | Write the ab_summary table here. |
| `output_if_exists` | `str` | `"replace"` | replace (keep only the latest report) or append (keep history; every row carries window_end). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `store_resource_key` | `str` | `"context_receipts"` | Resource key of the ContextReceiptStore to read (the context_receipt_store component's resource_key). Its backend -- sqlite, sql (Postgres, MySQL, Snowflake, Databricks, DuckDB) or bigquery -- and connection settings are used as-is. |
| `window_days` | `float` | `7.0` | Length of the current window in days, ending at as_of; it is compared with the window_days just before it. |
| `as_of` | `str` | — | End of the current window (ISO-8601, UTC when no offset). Empty means now. |
| `levels` | `List[str]` | `['source', 'document', 'chunk']` | Granularities in the report: any of source (source_asset_key), document (chunk id minus its last segment, see document_id_regex) and chunk (item_id). |
| `document_id_regex` | `str` | `DEFAULT_DOCUMENT_ID_REGEX` | Regex turning a chunk id into its document id: the named group 'document' (or group 1). The default drops the last '_...' segment, which matches context_engineering_pipeline ids ({prefix}{source_id}_{n}). A chunk id that… _(full docs in schema.json + component README)_ |
| `positive_above` | `float` | `0.0` | A rated answer whose effective outcome is above this counts as positive. |
| `negative_below` | `float` | `0.0` | A rated answer whose effective outcome is below this counts as negative. |
| `trend_metric` | `str` | `"positive_rate"` | Metric behind the trend label: positive_rate, mean_outcome or negative_rate (lower is better). |
| `min_rated` | `int` | `5` | Rated answers needed in BOTH windows before a row is labeled improved / worsened / unchanged (otherwise insufficient_data). |
| `min_change` | `float` | `0.05` | Smallest change of trend_metric labeled improved or worsened (0.05 = 5 points of positive rate). |
| `trend_grain` | `str` | `"day"` | Bucket of the quality_trend table: day or week (weeks start on Monday). |
| `knowledge_asset_keys` | `List[str]` | — | context_engineering_pipeline assets whose latest receipts_feedback metadata lists the quarantined chunk ids (its first 50); those chunks get status quarantined. Added as lineage deps. |
| `quarantine_mean_outcome_below` | `float` | `-0.3` | A chunk with at least quarantine_min_retrievals answers and quarantine_min_outcomes rated ones in the current window, whose mean outcome is at or below this, gets status at_risk (context_engineering_pipeline's quarantine rule and defaults). |
| `quarantine_min_retrievals` | `int` | `5` | Answers needed before a chunk can be at_risk. |
| `quarantine_min_outcomes` | `int` | `3` | Rated answers needed before a chunk can be at_risk. |
| `prompt_version_column` | `str` | `"policy_version"` | Receipt column reported as the prompt version in cost_by_model: policy_version (what rag_pipeline's receipts.policy_version stamps), context_version, purpose, context_name, ... or model. |
| `cost_asset_key` | `str` | — | Optional upstream DataFrame with per-answer cost, joined on the receipt id (receipts themselves record no cost or tokens). Several rows for one receipt are summed. |
| `cost_receipt_id_column` | `str` | `"receipt_id"` | cost_asset_key: column holding the receipt id. |
| `cost_column` | `str` | `"cost_usd"` | cost_asset_key: column holding the answer's cost in USD. |
| `tokens_column` | `str` | `"tokens_total"` | cost_asset_key: optional column holding the answer's total tokens (ignored when absent). |
| `ab_arm_source` | `str` | — | Where a receipt's A/B arm comes from: shadow (rag_pipeline receipts.shadow: purpose 'shadow:<label>' vs live), column (the value of ab_arm_column) or hash (ab_treatments' assignment of ab_user_column under ab_experiment_… _(full docs in schema.json + component README)_ |
| `ab_arm_column` | `str` | — | ab_arm_source column: receipt column holding the arm, e.g. policy_version, context_version, purpose, or model / model_version. |
| `ab_control_arm` | `str` | — | Label of the control arm. Empty: the first of control, A, baseline, live present (as ab_test_analysis picks it), else the first alphabetically. |
| `ab_experiment_id` | `str` | — | ab_arm_source hash: the experiment_id the ab_treatments component used. |
| `ab_variants` | `List[str]` | `['control', 'treatment']` | ab_arm_source hash: ab_treatments' variants, in the same order. |
| `ab_weights` | `List[float]` | — | ab_arm_source hash: ab_treatments' weights (equal split when empty). |
| `ab_user_column` | `str` | `"caller_id"` | ab_arm_source hash: receipt column holding the user id ab_treatments hashed (with pseudonymize_callers on the store the caller id is a pseudonym, so assign on the same pseudonym or use ab_arm_source column). |
| `ab_confidence_level` | `float` | `0.95` | Confidence level of the A/B test (0.90, 0.95 or 0.99, as ab_test_analysis). |
| `ab_minimum_sample_size` | `int` | `100` | Rated answers needed per arm before the A/B test may recommend a winner. |
| `ab_minimum_detectable_effect` | `float` | `0.05` | Minimum relative lift (0.05 = 5%) a significant A/B result needs to name a winner. |
| `include_markdown_summary` | `bool` | `true` | Add the markdown_summary metadata entry (headings and bullet lists). |
| `summary_asset_name` | `str` | — | Also emit this asset: a one-row DataFrame (title, date, summary, body, headline numbers) that static_site (site_type: blog, upstream_asset_key) and slack_message_send (message_template: '{body}') consume as-is. |
| `top_n` | `int` | `10` | Rows in the top-improved / top-worsened metadata tables and the markdown summary lists. |
| `highlight_level` | `str` | `"document"` | Level used for the top-improved / top-worsened lists: source, document or chunk. |
| `include_preview_metadata` | `bool` | `false` | Include a preview of the output DataFrame in metadata (for builder UIs). |
| `preview_rows` | `int` | `25` | Rows in the preview when include_preview_metadata=True. |
| `cron_schedule` | `str` | — | Optional cron expression; when set, a schedule materializes the report (e.g. '0 7 * * 1'). |

[//]: # (FIELDS:END)

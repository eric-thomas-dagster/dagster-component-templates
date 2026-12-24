# Notion Documents

Extract full Notion page **body text** (not just page metadata) for RAG pipelines, ready to feed into `document_chunker`.

> **Note:** `notion_ingestion` (a separate, pre-existing component in this repo) syncs Notion database rows/page *metadata* via dlt's verified `notion` source -- it does NOT fetch a page's body content. This component's whole purpose is the opposite: it walks a page's actual block tree (`GET /v1/blocks/{block_id}/children`, recursively for any block with `has_children: true`) and renders it to markdown, so a RAG pipeline has real page text to chunk/embed.

Verified against Notion's own API reference (https://developers.notion.com/reference): `Authorization: Bearer <NOTION_API_KEY>` + a required `Notion-Version` header (current value `2026-03-11`); `GET /v1/blocks/{block_id}/children` (paginated via `start_cursor`/`has_more`/`next_cursor`); `POST /v1/databases/{database_id}/query` (same pagination shape, returns full Page objects); `GET /v1/pages/{page_id}` for single-page metadata. There is no documented "list all descendant pages" endpoint -- page-tree walking recursively follows `child_page` blocks discovered while walking content, the one real confirmed mechanism for that.

Set `database_id` to extract every page in a Notion database, `root_page_ids` (comma-separated) to walk one or more page trees, or `search_shared: true` to read every page shared with the integration (share a page or database with it in Notion and the next run picks it up, no IDs in the YAML). Exactly one of the three is required. `include_child_databases` (default `false`) additionally recurses into any `child_database` block found during a page-tree walk.

This connector is hand-written with a plain `@dlt.resource` generator (same approach as `firecrawl_ingestion` -- recursive block-walking isn't a declarative REST-pagination shape dlt's `rest_api_source` fits), so destination flexibility, `hash_columns`, `on_schema_change`, `exclude_columns`, and `max_rows_per_resource` all still work identically to every other ingestion component. There is no multi-table concept here -- one run produces a flat set of page-body rows -- so there is no `asset_shape`/multi_asset option.

By default, runs an in-memory DuckDB pipeline and returns a pandas DataFrame. Set `destination` to persist directly to any dlt-supported destination. See `../DESTINATIONS.md`.

## Configuration

| Field | Required | Description |
|---|---|---|
| `asset_name` | required | Name of the asset that will hold the data |
| `api_key_env_var` | optional (default `NOTION_API_KEY`) | Env var holding your Notion integration token. |
| `database_id` | optional | Notion database ID to query. |
| `root_page_ids` | optional | Comma-separated Notion page IDs to walk as page trees. |
| `search_shared` | optional | `true` reads every page shared with the integration (POST /v1/search), including pages in shared databases. Works with the incremental cache. |
| `include_child_databases` | optional (default `false`) | Page-tree mode only: also recurse into `child_database` blocks found while walking. |
| `rate_limit_delay` | optional (default `0.34`) | Seconds to sleep after each top-level document (page or database row) is processed. |

Exactly one of `database_id` / `root_page_ids` / `search_shared` is required -- enforced at config-resolution time, not just at runtime.

## Output shape

One row per extracted Notion page, following the document-source contract shared by every document-source ingestion component in this repo: `doc_id`, `content` (markdown, rendered from the walked blocks), `title`, `url`, `source_type` (`"notion"`), `updated_at` (`last_edited_time`), `content_hash` (sha256 of `content`). Point `document_chunker`'s `upstream_asset_key` at this asset, `source_column` at `content`, and (optionally) `metadata_columns` at `url,title,updated_at`.

## Re-running without duplicating rows

`write_disposition` (default `"replace"`) controls what a rerun does to the destination table: `"replace"` (default) makes each run fully replace the table -- the right default here, since dlt's own default (`"append"`) has no notion of a previous run's pages becoming stale and keeps adding another full copy of every page on top of the last. `"merge"` upserts keyed on `doc_id` (the Notion page id) instead, so pages from a prior run that this run didn't revisit are kept rather than dropped. `"append"` is the old behavior, kept as an explicit opt-in for a deliberate historical log of every extraction.

As a safety net independent of `write_disposition`, the returned DataFrame is always deduplicated by `doc_id`, keeping the row with the latest `updated_at` -- this catches stale rows regardless of mode (including `"append"`'s intentional destination-level accumulation, which the DataFrame output never shows). Run metadata reports `write_disposition`, `load_id`, `pages_extracted` (pages this run fetched), `rows_returned` (the deduplicated row count), and `duplicate_rows_removed` (how many the safety net dropped -- nonzero with `"append"`, or if the same page is reachable from more than one root/database).

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset that will hold the data |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a Notion connection in this project (a notion_resource component). It fills in whichever of these are left empty: api_key_env_var. |
| `api_key_env_var` | `str` | `"NOTION_API_KEY"` | Env var holding your Notion integration token, sent as 'Authorization: Bearer <key>'. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description |
| `group_name` | `str` | `"notion_documents"` | Asset group for organization |
| `owners` | `List[str]` | — | Asset owners -- list of team names or email addresses, e.g. ['team:analytics', 'user@company.com'] |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset, e.g. {'domain': 'docs', 'tier': 'gold'} |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Auto-inferred from destination and asset name if not set. |
| `deps` | `List[str]` | — | Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset']) |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. 'single_run' materializes an entire backfill range in one run. 'multi_run' launches one run per partition (optionally capped via backfill_policy_max_partitions_per_run… _(full docs in schema.json + component README)_ |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'chunk_text': ['content']}. The upstream asset is `upstream_asset_key`, or the only… _(full docs in schema.json + component README)_ |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None for unpartitioned. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'docs,wiki,handbook'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set. |
| `partition_date_column` | `Union[str, int]` | — | Column used to filter the returned DataFrame to the current date partition (time partitions). |
| `partition_static_column` | `Union[str, int]` | — | Column used to filter the returned DataFrame to the current static/dynamic partition key. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `write_disposition` | `Literal['replace', 'append', 'merge']` | `"replace"` | dlt write disposition for the destination table. 'replace' (default): each run fully replaces the table. dlt's own default is 'append', which has no notion of a previous run's pages becoming stale -- every re-run keeps a… _(full docs in schema.json + component README)_ |
| `bucket_url` | `str` | — | Bucket/path URL for filesystem-shaped storage (e.g. 's3://my-bucket/path', 'gs://my-bucket/path', 'az://my-container/path', or 'file:///local/path'). Required when destination='filesystem' (the final write target). Also… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `database_id` | `str` | — | Notion database ID to query (POST /v1/databases/{id}/query) -- every page in the database becomes one output row. Set exactly one of database_id, root_page_ids or search_shared. |
| `root_page_ids` | `str` | — | Comma-separated Notion page IDs to walk as page trees: each root page becomes a row, and any child_page block discovered while walking its content is recursively walked and emitted as its own row too. Set exactly one of… _(full docs in schema.json + component README)_ |
| `search_shared` | `bool` | `false` | Read every page shared with the integration (POST /v1/search filtered to pages), including pages in shared databases: share pages or databases with the integration in Notion and they are picked up on the next run, with n… _(full docs in schema.json + component README)_ |
| `include_child_databases` | `bool` | `false` | Page-tree mode only. When a child_database block is discovered while walking a page's content, also query that database (same as database_id mode) and walk every one of its pages too, recursively. Default False: a safe d… _(full docs in schema.json + component README)_ |
| `incremental_cache_url_env_var` | `str` | — | Turns on incremental mode (database_id mode only): name of an env var holding a SQLAlchemy URL (e.g. postgresql://..., sqlite:///notion.db) for a table of already-read pages. Each run then lists the database's pages (che… _(full docs in schema.json + component README)_ |
| `incremental_cache_table` | `str` | — | Table for the incremental page cache, optionally schema-qualified (e.g. 'public.notion_page_cache'). Default: '<asset_name>_page_cache'. Created if missing. Drop it to force a full re-read. |
| `rate_limit_delay` | `float` | `0.34` | Seconds to sleep after fully processing each top-level document (page or database row) -- same pattern as google_docs_extractor's rate_limit_delay. Default ~3 requests/second, a conservative value for Notion's per-integration rate limit. |
| `hash_columns` | `List[str]` | — | Column names to pseudonymize (salted SHA-256, hex-encoded) before the data reaches the destination -- same deterministic-hashing pattern dlt's own docs recommend for PII (https://dlthub.com/docs/general-usage/customising… _(full docs in schema.json + component README)_ |
| `hash_salt` | `str` | — | Salt for hash_columns. Required (this or hash_salt_env_var) when hash_columns is set -- a hardcoded/shared salt would let the hash be reversed by dictionary attack on common values. Use "{{ env.VAR_NAME }}" for the inlin… _(full docs in schema.json + component README)_ |
| `hash_salt_env_var` | `str` | — | Alternative to hash_salt: name of an env var holding the salt. Resolved at run-time. |
| `on_schema_change` | `Literal['allow_all', 'allow_new_columns', 'block_all']` | `"allow_all"` | What to do when incoming data's shape differs from the destination table's established schema (new columns, or a column's data type changing). 'allow_all' (default, today's behavior): accept any change. 'allow_new_column… _(full docs in schema.json + component README)_ |
| `exclude_columns` | `List[str]` | — | Column names to drop from every row before it reaches the destination. Applied before hash_columns (so a column in both ends up excluded, not hashed-then-excluded). A column missing from a given row is skipped, not an er… _(full docs in schema.json + component README)_ |
| `max_rows_per_resource` | `int` | — | Caps how many page-body rows load into the destination. Unset (default): no cap. This still loads real rows into the real destination -- it is not a dry run or a preview -- meant for a first run to check a connection and… _(full docs in schema.json + component README)_ |
| `destination` | `str` | — | dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', 'redshift', 'filesystem', 'duckdb', 'databricks', 'athena', 'clickhouse', 'mssql', 'motherduck'). Leave empty for in-memory DuckDB -> DataFrame mode. |
| `dataset_name` | `str` | — | Target dataset/schema in the destination. Defaults to the asset name. |
| `persist_only` | `bool` | `false` | If True with destination set: emit a MaterializeResult and skip DataFrame return. If False: query the destination back into a DataFrame (only meaningful for SQL destinations -- non-SQL destinations always emit MaterializeResult). |
| `destination_credentials_url` | `str` | — | Inline connection string passed to dlt's destination factory. Useful when one Dagster project ingests into multiple accounts of the same destination type. If unset, dlt resolves credentials from env vars -- see ../DESTINATIONS.md. |
| `destination_credentials_env_var` | `str` | — | Alternative to destination_credentials_url: name of an env var holding the connection string. Resolved at run-time. |
| `destination_file_format` | `str` | — | File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' (parquet needs the pyarrow package). Files are then written uncompressed, one folder per table, so they open directly. Leave empty for dlt's d… _(full docs in schema.json + component README)_ |
| `athena_query_result_bucket` | `str` | — | Optional S3 path where Athena writes query results (e.g. 's3://my-bucket/results/'). Only used when destination='athena'. May be omitted to use Athena-managed query results instead. |
| `include_preview_metadata` | `bool` | `true` | Include sample data preview in metadata |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata when `include_preview_metadata` is True. For long DataFrames (>10x preview_rows), a random sample is used so the preview reflects the data distribution; otherwise head() is used. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'workspaces'. |
| `pool` | `str` | — | Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here. |

[//]: # (FIELDS:END)

## Example
```yaml
type: dagster_community_components.NotionDocumentsComponent
attributes:
  asset_name: notion_documents
  database_id: "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4"
```

To walk one or more page trees instead of a database:
```yaml
type: dagster_community_components.NotionDocumentsComponent
attributes:
  asset_name: notion_wiki
  root_page_ids: "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4,b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5"
  include_child_databases: true
```

## Incremental mode

Reading every block of every page is slow on a large workspace: Notion allows about 3 requests per second, and a
page takes one request per block that has nested blocks. With `database_id`, set `incremental_cache_url_env_var` to
the name of an env var holding a SQLAlchemy URL (Postgres, SQLite, ...):

```yaml
database_id: "9cf8..."
incremental_cache_url_env_var: NOTION_CACHE_DB_URL      # e.g. postgresql://...
incremental_cache_table: public.notion_page_cache       # optional; default <asset_name>_page_cache
```

Each run lists the database's pages (one request per 100 pages), reads blocks only for pages that are new or whose
`last_edited_time` changed, takes the rest from the cache table, and drops pages that left the database. The output
still holds every current page, so downstream assets don't change. The first run reads everything and saves every
25 pages, so a failed run keeps its progress. Pages edited within two minutes of being read are read again next run,
because Notion's timestamps are rounded to the minute. Drop the cache table to force a full re-read.

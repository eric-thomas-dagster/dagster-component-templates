# Cloud Documents

Extract document file **content** (real text extraction) from cloud storage / file-sharing providers, for RAG pipelines. One component, dispatched by `provider`, spanning two genuinely different access patterns:

1. **Generic bucket storage** (`s3` / `gcs` / `azure_blob` / `webdav`): walks `source_path` via `fsspec`, the same pattern `document_ingestion` already uses in this repo -- real `.pdf`/`.docx`/`.html` extraction via pdfplumber/python-docx/BeautifulSoup, `.txt`/`.md` read as plain text, `.doc` skipped (no extraction library available). `webdav` rides on fsspec's own built-in knowledge of the `webdav://` protocol (confirmed via `fsspec.get_filesystem_class('webdav')` -> "Install webdav4 to access WebDAV", not an unknown-protocol error), but the `webdav4` package is NOT installed in this repo's environment, so this path is **best-effort / unverified end-to-end** -- install `webdav4` and test against your own server before relying on it in production.

2. **OAuth-protected vendor APIs** (`onedrive` / `sharepoint` / `box` / `dropbox`): mirrors this repo's own `onedrive_ingestion`/`sharepoint_ingestion`/`box_ingestion`/`dropbox_ingestion` components' own verified auth + listing calls (same token endpoints, same field names where they carry over), then adds the one thing those components don't do -- fetch each file's raw bytes and run them through the same extraction dispatch as (1). Each branch lists ROOT CHILDREN ONLY (no recursion into subfolders), matching the scope of its sibling ingestion component.

This component has no multi-table concept -- one flat set of document rows regardless of provider -- so there is no `asset_shape`/multi_asset option here.

By default, runs an in-memory DuckDB pipeline and returns a pandas DataFrame. Set `destination` to persist directly to any dlt-supported destination (snowflake, bigquery, postgres, filesystem, etc.) -- completely separate from the SOURCE cloud location being read from. See `../DESTINATIONS.md`.

## Document source contract

Every row, every provider, carries the same columns so `document_chunker` and other RAG components can treat every source identically:

| Column | Meaning |
|---|---|
| `doc_id` | Stable per-provider identifier (fsspec URI for bucket storage; the vendor's own file ID for onedrive/sharepoint/box; file ID or path for dropbox). |
| `content` | Real extracted text. |
| `title` | Filename, without extension. |
| `url` | Whatever the provider actually gives: the fsspec URI (bucket storage), Graph's `webUrl` (onedrive/sharepoint), a constructed Box web-viewer URL (`https://app.box.com/file/{id}` -- box), or the file's `path_display` (dropbox -- NOT a clickable share link; a real one needs a separate per-file API call, not made here). |
| `source_type` | The literal provider name, e.g. `"s3"`, `"onedrive"`. |
| `updated_at` | The file's last-modified time, from whichever field that provider's own listing response actually has (fsspec `.modified()`; Graph `lastModifiedDateTime`; Box `modified_at`; Dropbox `server_modified`). |
| `content_hash` | sha256 of `content`. |

## Provider-specific fields

| Provider | Required fields |
|---|---|
| `s3` / `gcs` / `azure_blob` | `source_path` (an `s3://`/`gs://`/`az://` URI). Install the matching fsspec backend (`s3fs`/`gcsfs`/`adlfs`); credentials come from that backend's own standard environment variables. |
| `webdav` | `webdav_base_url`, plus `source_path` (relative path, default `/`) and optionally `webdav_username`+`webdav_password_env_var` or `webdav_token_env_var`. Best-effort/unverified -- see above. |
| `onedrive` | `tenant_id`, `client_id`, `client_secret`, `drive_id`. |
| `sharepoint` | `tenant_id`, `client_id`, `client_secret`, `site_hostname`, `site_path`. |
| `box` | `client_id`, `client_secret`, `box_subject_type`, `box_subject_id`, optional `folder_id` (default root). |
| `dropbox` | `client_id`, `client_secret`, `refresh_token`, optional `folder_path`/`recursive`. |

`onedrive` and `sharepoint` share one `tenant_id`/`client_id`/`client_secret` field set (same Microsoft Graph app-only auth); `client_id`/`client_secret` are also shared with `box` and `dropbox` (each a different vendor's OAuth app, but all 4 already use plain, non-`_env_var` fields in their own standalone ingestion components in this repo). Which fields matter is determined entirely by `provider` -- validated at config-resolution time, not just at runtime.

## Re-running without duplicating rows

`write_disposition` (default `"replace"`) controls what a rerun does to the destination table: `"replace"` (default) makes each run fully replace the table -- the right default, since dlt's own default (`"append"`) has no notion of a previous run's rows going stale and keeps adding another full copy of every document on top of the last. `"merge"` upserts keyed on `doc_id` instead, so documents from a prior run that this run didn't re-list are kept rather than dropped. `"append"` is the old behavior, kept as an explicit opt-in for a deliberate historical log of every run.

As a safety net independent of `write_disposition`, the returned DataFrame is always deduplicated by `doc_id`, keeping the row with the latest `updated_at` -- this catches stale rows regardless of mode (including `"append"`'s intentional destination-level accumulation, which the DataFrame output never shows). Run metadata reports `write_disposition`, `load_id`, `documents_extracted`, `rows_returned` (the deduplicated row count), and `duplicate_rows_removed` (how many the safety net dropped -- nonzero with `"append"`, or after a listing surfaces the same document twice).

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset that will hold the data |
| `provider` | `Literal['s3', 'gcs', 'azure_blob', 'webdav', 'onedrive', 's…` | Which cloud storage / file-sharing provider to read from. 's3'/'gcs'/'azure_blob'/'webdav' walk a bucket/share via fsspec (source_path); 'onedrive'/'sharepoint'/'box'/'dropbox' authenticate to that vendor's own API, mirr… _(full docs in schema.json + component README)_ |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `client_id` | `str` | — | Required for provider='onedrive'/'sharepoint'/'box'/'dropbox': the OAuth app's client ID. Shared across these 4 branches (each is a different vendor's app registration, but all 4 already name this field `client_id` in on… _(full docs in schema.json + component README)_ |
| `client_secret` | `str` | — | Required alongside client_id for onedrive/sharepoint/box/dropbox -- the matching OAuth app client secret. |
| `client_secret_env_var` | `str` | — | Env var holding the OAuth client secret; read at run time. Alternative to client_secret, so the secret never appears in YAML. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description |
| `group_name` | `str` | `"cloud_documents"` | Asset group for organization |
| `owners` | `List[str]` | — | Asset owners -- list of team names or email addresses, e.g. ['team:analytics', 'user@company.com'] |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset, e.g. {'domain': 'knowledge_base', 'tier': 'gold'} |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Defaults to [provider, 'rag', 'documents'] (plus the destination's kind if destination is set) when unset. |
| `deps` | `List[str]` | — | Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset']) |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill strategy for a partitioned asset. 'single_run' materializes a whole backfill range in one run (rows are filtered to the whole range); 'multi_run' launches one run per partition, optionally capped by backfill_pol… _(full docs in schema.json + component README)_ |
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
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'. |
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
| `source_path` | `str` | — | Required for provider='s3'/'gcs'/'azure_blob': an fsspec URI to walk recursively (e.g. 's3://bucket/docs/', 'gs://bucket/docs/', 'az://container/docs/') -- install the matching backend (s3fs / gcsfs / adlfs). Credentials… _(full docs in schema.json + component README)_ |
| `write_disposition` | `Literal['replace', 'append', 'merge']` | `"replace"` | dlt write disposition for the destination table. 'replace' (default): each run fully replaces the table. dlt's own default is 'append', which has no notion of a previous run's rows becoming stale -- every re-run keeps ad… _(full docs in schema.json + component README)_ |
| `bucket_url` | `str` | — | Bucket/path URL for filesystem-shaped DESTINATION storage (e.g. 's3://my-bucket/path', 'gs://my-bucket/path', 'az://my-container/path', or 'file:///local/path'). Required when destination='filesystem' (the final write ta… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `storage_options_env_vars` | `Dict[str, str]` | — | Only used for provider='s3'/'gcs'/'azure_blob'. Maps an fsspec storage_option key to the env var name holding its value, e.g. {'endpoint_url': 'S3_ENDPOINT_URL'} for an S3-compatible endpoint (Cloudflare R2, MinIO, Rustf… _(full docs in schema.json + component README)_ |
| `webdav_base_url` | `str` | — | Required when provider='webdav': the WebDAV server/share root, e.g. 'https://dav.example.com/remote.php/dav/files/user/'. Routes through fsspec's 'webdav' protocol, which this environment's fsspec already knows how to re… _(full docs in schema.json + component README)_ |
| `webdav_username` | `str` | — | WebDAV basic-auth username. Pairs with webdav_password_env_var. Optional if your WebDAV server allows anonymous/token-only access. |
| `webdav_password_env_var` | `str` | — | Env var holding the WebDAV basic-auth password, resolved via dagster.EnvVar. Pairs with webdav_username. |
| `webdav_token_env_var` | `str` | — | Alternative to username/password: env var holding a bearer token, sent as 'Authorization: Bearer <token>', for WebDAV servers that support token auth. |
| `tenant_id` | `str` | — | Required for provider='onedrive'/'sharepoint': Azure AD (Entra ID) tenant ID. Mirrors onedrive_ingestion's own `tenant_id` field name. |
| `drive_id` | `str` | — | Required for provider='onedrive': target drive ID (a user's OneDrive or a SharePoint document library's drive ID). Mirrors onedrive_ingestion's own `drive_id` field exactly. |
| `site_hostname` | `str` | — | Required for provider='sharepoint': SharePoint site collection hostname, e.g. 'contoso.sharepoint.com'. Mirrors sharepoint_ingestion's own field name. |
| `site_path` | `str` | — | Required for provider='sharepoint': server-relative path to the site, e.g. '/sites/TeamSite'. Combined with site_hostname to resolve the site, then its default document library drive, via two Graph calls (GET /sites/{hos… _(full docs in schema.json + component README)_ |
| `box_subject_type` | `str` | — | Required for provider='box': Box CCG subject type, 'enterprise' or 'user'. Mirrors box_ingestion's own field name. |
| `box_subject_id` | `str` | — | Required for provider='box': Box enterprise ID (if subject_type=enterprise) or user ID (if subject_type=user). Mirrors box_ingestion's own field name. |
| `folder_id` | `str` | — | provider='box' only: Box folder ID to list children of. Defaults to '0' (root) if unset. Root children only -- no recursion into subfolders. |
| `refresh_token` | `str` | — | Required for provider='dropbox': OAuth2 refresh token obtained once via Dropbox's OAuth consent flow (token_access_type=offline) -- Dropbox deprecated long-lived static access tokens. Mirrors dropbox_ingestion's own field name. |
| `refresh_token_env_var` | `str` | — | Env var holding the OAuth refresh token; read at run time. Alternative to refresh_token, so the secret never appears in YAML. |
| `folder_path` | `str` | — | provider='dropbox' only: Dropbox folder path to list, e.g. '/Reports'. Empty string (default) lists the root. |
| `recursive` | `bool` | `true` | provider='dropbox' only: list all nested subfolders' contents too (Dropbox's own `recursive` list_folder parameter), not just the immediate folder. Unlike onedrive/sharepoint/box, Dropbox's list_folder API supports this natively. |
| `hash_columns` | `List[str]` | — | Column names to pseudonymize (salted SHA-256, hex-encoded) before the data reaches the destination -- same deterministic-hashing pattern dlt's own docs recommend for PII (https://dlthub.com/docs/general-usage/customising… _(full docs in schema.json + component README)_ |
| `hash_salt` | `str` | — | Salt for hash_columns. Required (this or hash_salt_env_var) when hash_columns is set -- a hardcoded/shared salt would let the hash be reversed by dictionary attack on common values. Use "{{ env.VAR_NAME }}" for the inlin… _(full docs in schema.json + component README)_ |
| `hash_salt_env_var` | `str` | — | Alternative to hash_salt: name of an env var holding the salt. Resolved at run-time. |
| `on_schema_change` | `Literal['allow_all', 'allow_new_columns', 'block_all']` | `"allow_all"` | What to do when incoming data's shape differs from the destination table's established schema (new columns, or a column's data type changing). 'allow_all' (default, today's behavior): accept any change. 'allow_new_column… _(full docs in schema.json + component README)_ |
| `exclude_columns` | `List[str]` | — | Column names to drop from every row before it reaches the destination. Applied before hash_columns (so a column in both ends up excluded, not hashed-then-excluded). A column missing from a given row is skipped, not an er… _(full docs in schema.json + component README)_ |
| `max_rows_per_resource` | `int` | — | Caps how many document rows load into the destination. Unset (default): no cap. This still loads real rows into the real destination -- it is not a dry run or a preview -- meant for a first run to check a connection and… _(full docs in schema.json + component README)_ |
| `destination` | `str` | — | dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', 'redshift', 'filesystem', 'duckdb', 'databricks', 'athena', 'clickhouse', 'mssql', 'motherduck'). Leave empty for in-memory DuckDB -> DataFrame mode… _(full docs in schema.json + component README)_ |
| `dataset_name` | `str` | — | Target dataset/schema in the destination. Defaults to the asset name. |
| `persist_only` | `bool` | `false` | If True with destination set: emit a MaterializeResult and skip DataFrame return. If False: query the destination back into a DataFrame (only meaningful for SQL destinations -- non-SQL destinations always emit MaterializeResult). |
| `destination_credentials_url` | `str` | — | Inline connection string passed to dlt's destination factory. Useful when one Dagster project ingests into multiple accounts of the same destination type. If unset, dlt resolves credentials from env vars -- see ../DESTINATIONS.md. |
| `destination_credentials_env_var` | `str` | — | Alternative to destination_credentials_url: name of an env var holding the connection string. Resolved at run-time. |
| `destination_file_format` | `str` | — | File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' (parquet needs the pyarrow package). Files are then written uncompressed, one folder per table, so they open directly. Leave empty for dlt's d… _(full docs in schema.json + component README)_ |
| `athena_query_result_bucket` | `str` | — | Optional S3 path where Athena writes query results (e.g. 's3://my-bucket/results/'). Only used when destination='athena'. May be omitted to use Athena-managed query results instead. |
| `include_preview_metadata` | `bool` | `true` | Include sample data preview in metadata |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata when `include_preview_metadata` is True. For long DataFrames (>10x preview_rows), a random sample is used so the preview reflects the data distribution; otherwise head() is used. |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run (default 1). |
| `pool` | `str` | — | Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here. |

[//]: # (FIELDS:END)

## Example
```yaml
type: dagster_community_components.CloudDocumentsComponent
attributes:
  asset_name: s3_documents
  provider: s3
  source_path: "s3://my-bucket/docs/"
```

Or an OAuth-protected provider:
```yaml
type: dagster_community_components.CloudDocumentsComponent
attributes:
  asset_name: onedrive_documents
  provider: onedrive
  tenant_id: "${AZURE_TENANT_ID}"
  client_id: "${AZURE_CLIENT_ID}"
  client_secret: "${AZURE_CLIENT_SECRET}"
  drive_id: "b!abc123..."
```

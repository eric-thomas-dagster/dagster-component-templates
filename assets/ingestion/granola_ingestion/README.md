# Granola Ingestion

Ingest meeting notes and transcripts from [Granola](https://granola.ai), the AI meeting notetaker, using dlt's generic REST API source.

Granola has no official dlt-maintained verified-source package; this component wraps its real public REST API directly, the same pattern this repo already uses for `eclinicalworks_ingestion` and `auth0_management_ingestion`.

> **API maturity note:** Granola's public API is young and has already changed shape once (v1.1.0 added a `folder_id` filter to List Notes per Granola's own changelog) -- re-check `docs.granola.ai/api-reference` before relying on anything not stated here. The page-size query-param name for List Notes/Get Transcript is **not confirmed** (conflicting third-party claims of `page_size` vs `limit`, neither verifiable against Granola's own spec at build time) -- deliberately left unexposed as a field here rather than guessed; the API's own default page size is used.

> **Auth:** a "Personal API" key (beta), prefixed `grn_`, sent as `Authorization: Bearer <key>`. Created in-app under **Settings > Connectors > API keys** -- requires a Business/Enterprise plan, and a workspace admin must first enable "Allow personal API keys" org-wide before the key-creation UI is even available. This is distinct from Granola's separate Enterprise API (workspace-wide compliance/audit export) -- out of scope here; this component is scoped to notes the key's own user can read.

> **Resources:** `notes` (`GET /v1/notes`, optionally scoped to one folder + its children via `folder_id`) and `transcripts` (`GET /v1/notes/{note_id}/transcript`, fanned out per note via dlt's `resolve` parameter binding -- selecting `transcripts` implicitly also syncs `notes`, since the transcript endpoint needs each note's id). Both are cursor-paginated (`cursor`/`hasMore`).

> **Explicitly out of scope** (not silently dropped): `GET /v1/notes/{note_id}` (single-note detail beyond what List Notes already carries), `POST /v1/notes/search` and the transcript-search endpoint (their cursors expire after 15 minutes -- a materially different pagination contract), and List Folders / List Spaces (organizational metadata, not note content).

By default, runs an in-memory DuckDB pipeline and returns a pandas DataFrame. Set `destination` to persist directly to any dlt-supported destination (Snowflake, BigQuery, Postgres, filesystem, etc.). See `../DESTINATIONS.md` for the full configuration reference.

A good source for [`context_engineering_pipeline`](../../ai/context_engineering_pipeline/README.md): meeting notes/transcripts are exactly the kind of unstructured "knowledge" that pipeline is built to chunk and index.

## Configuration

| Field | Required | Description |
|---|---|---|
| `asset_name` | required | Name of the asset that will hold the data |
| `api_key_env_var` | required | Env var holding the Granola Personal API key (prefixed `grn_`). |
| `folder_id` | optional | Scope the notes resource to one Granola folder + its children. |
| `resources` | optional | Comma-separated resources to sync. Default: `notes,transcripts` |
| `exclude_columns` / `hash_columns` (+ `hash_salt` or `hash_salt_env_var`) | optional | Drop or pseudonymize (salted SHA-256) columns on every resource before they reach the destination. |
| `max_rows_per_resource` | optional | Cap the rows each resource loads (still a real load, meant for a first connection check). |
| `write_disposition` | optional | Override the dlt write disposition (`append` / `replace` / `merge`) for every table. Unset keeps each resource's own. |
| `partition_date_column` / `partition_static_column` | optional | Filter the returned rows to the run's partition (see Partitions below). |
| `partition_window_params` / `partition_window_resources` | optional | Push the partition's time window into the request params (see Partitions below). |
| `backfill_policy` / `backfill_policy_max_partitions_per_run` | optional | Opt-in `single_run` / `multi_run` backfills for a partitioned asset. |
| `column_lineage` | optional | `dagster/column_lineage` metadata, `{output column: [upstream columns]}`; needs an upstream asset in `deps`. |
| `pool` | optional | Dagster concurrency pool name shared by every asset this component builds. |

### Partitions

When `partition_type` is set, set `partition_date_column` (time partitions, e.g. a note's `created_at`) or `partition_static_column` (static/dynamic/multi partitions) and each run returns only the rows in its partition; a backfill run covers its whole range. By default the full extract is still fetched and loaded, so the partition only scopes what downstream assets receive. To fetch only the partition's slice, set `partition_window_params` to the API's own time-filter query params, `{start_param: ..., end_param: ..., format: iso | date | epoch | epoch_ms}`. This component does not confirm any date-range param name for Granola's List Notes endpoint (see the API maturity note above), so take the names from `docs.granola.ai/api-reference`. Set `partition_window_resources: [notes]` so the window is only sent to `GET /v1/notes`; `transcripts` fans out over the notes returned, so it follows the same window without its own params.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the asset that will hold the data |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a Granola login in this project (a service_login_resource component). It fills in whichever of these are left empty: api_key_env_var. |
| `api_key_env_var` | `str` | — | Env var holding the Granola Personal API key (prefixed 'grn_'). Create one under Settings > Connectors > API keys in the Granola app -- a workspace admin must first enable 'Allow personal API keys' org-wide; requires a B… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Asset description |
| `group_name` | `str` | `"granola_ingestion"` | Asset group for organization |
| `owners` | `List[str]` | — | Asset owners -- team names or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags to apply to the asset. |
| `kinds` | `List[str]` | — | Asset kinds for the Dagster catalog. Auto-inferred from destination and asset name if not set. |
| `deps` | `List[str]` | — | Upstream asset keys this asset depends on. |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill strategy for a partitioned asset. 'single_run' materializes a whole backfill range in one run (rows are filtered to the whole range); 'multi_run' launches one run per partition, optionally capped by backfill_pol… _(full docs in schema.json + component README)_ |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or th… _(full docs in schema.json + component README)_ |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying partitions definition. |
| `partition_timezone` | `str` | — | IANA timezone for the underlying partitions definition. |
| `partition_start` | `str` | — | Partition start date in ISO format. Required for time-based partition types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec. Overrides flat fields when set. |
| `partition_date_column` | `Union[str, int]` | — | Column used to filter the returned DataFrame to the current date partition (time partitions). |
| `partition_static_column` | `Union[str, int]` | — | Column used to filter the returned DataFrame to the current static/dynamic partition key. |
| `partition_window_params` | `Dict[str, str]` | — | Push the partition's time window into the API requests so each partition fetches only its own slice, instead of the full extract: {start_param: <request param for the window start>, end_param: <request param for the wind… _(full docs in schema.json + component README)_ |
| `partition_window_resources` | `List[str]` | — | Resources that take partition_window_params (default: all of them). List only the resources whose endpoint filters by time. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `bucket_url` | `str` | — | Bucket/path URL for filesystem-shaped storage. Required when destination='filesystem'. Also used as the staging area for destination='databricks'/'athena'. |
| `write_disposition` | `Literal['append', 'replace', 'merge']` | — | Override the dlt write disposition for every table this component loads. Unset (default): each resource keeps the disposition its source gives it. 'merge' needs a primary key on the resource. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `folder_id` | `str` | — | Optional Granola folder id to scope the notes resource to that folder + its children (List Notes' own folder_id filter, added in API v1.1.0). Folder ids are case-insensitive. Leave unset to list every note the key can read. |
| `resources` | `str` | `"notes,transcripts"` | Comma-separated resources to sync: 'notes' (GET /v1/notes) and/or 'transcripts' (GET /v1/notes/{note_id}/transcript, one call per note returned by the notes resource). |
| `asset_shape` | `Literal['single', 'multi_asset']` | `"single"` | Whether everything goes into one table or each kind of data gets its own. 'single': one table, with a column (`_resource_type`) saying which kind of data each row is. 'multi_asset': a separate table for each kind of data… _(full docs in schema.json + component README)_ |
| `on_schema_change` | `Literal['allow_all', 'allow_new_columns', 'block_all']` | `"allow_all"` | What to do when incoming data's shape differs from the destination table's established schema. 'allow_all' (default): accept any change. 'allow_new_columns': accept new columns, reject a column's data type changing. 'blo… _(full docs in schema.json + component README)_ |
| `hash_columns` | `List[str]` | — | Column names to pseudonymize (salted SHA-256, hex-encoded) before the data reaches the destination -- same deterministic-hashing pattern dlt's own docs recommend for PII (https://dlthub.com/docs/general-usage/customising… _(full docs in schema.json + component README)_ |
| `hash_salt` | `str` | — | Salt for hash_columns. Required (this or hash_salt_env_var) when hash_columns is set -- a hardcoded/shared salt would let the hash be reversed by dictionary attack on common values. Use "{{ env.VAR_NAME }}" for the inlin… _(full docs in schema.json + component README)_ |
| `hash_salt_env_var` | `str` | — | Alternative to hash_salt: name of an env var holding the salt. Resolved at run-time. |
| `exclude_columns` | `List[str]` | — | Column names to drop from every row before it reaches the destination. Applied before hash_columns (so a column in both ends up excluded, not hashed-then-excluded). A column missing from a given resource's rows is skippe… _(full docs in schema.json + component README)_ |
| `max_rows_per_resource` | `int` | — | Caps how many rows each resource loads. Unset (default): no cap. This still loads real rows into the real destination -- it is not a dry run or a preview -- meant for a first run to check a connection and the shape of th… _(full docs in schema.json + component README)_ |
| `destination` | `str` | — | dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', 'redshift', 'filesystem', 'duckdb', 'databricks', 'athena'). Leave empty for in-memory DuckDB -> DataFrame mode. |
| `dataset_name` | `str` | — | Target dataset/schema in the destination. Defaults to the asset name. |
| `persist_only` | `bool` | `false` | If True with destination set: emit a MaterializeResult and skip DataFrame return. If False: query the destination back into a DataFrame (SQL destinations only). |
| `destination_credentials_url` | `str` | — | Inline connection string passed to dlt's destination factory. If unset, dlt resolves credentials from env vars -- see ../DESTINATIONS.md. |
| `destination_credentials_env_var` | `str` | — | Alternative to destination_credentials_url: name of an env var holding the connection string. |
| `destination_file_format` | `str` | — | File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' (parquet needs the pyarrow package). Files are then written uncompressed, one folder per table, so they open directly. Leave empty for dlt's d… _(full docs in schema.json + component README)_ |
| `athena_query_result_bucket` | `str` | — | Optional S3 path where Athena writes query results. Only used when destination='athena'. |
| `include_preview_metadata` | `bool` | `true` | Include sample data preview in metadata |
| `preview_rows` | `int` | `25` | Rows to include in the preview metadata when include_preview_metadata is True. |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'). |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run (default 1). |
| `pool` | `str` | — | Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here. |

[//]: # (FIELDS:END)

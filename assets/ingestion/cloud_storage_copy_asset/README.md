# cloud_storage_copy_asset

A generic "Copy activity" stand-in: moves data from one cloud-storage (or local) path to another, or into a warehouse table -- the same shape as Azure Data Factory's Copy activity's most common pairs (file-to-file across blob/ADLS/S3/GCS, and file-to-database), without being tied to one specific cloud or one specific sink.

## Two modes

- **`copy_mode: binary`** (default) -- a raw byte-stream copy, no parsing at all. Matches ADF's default `Binary` dataset type, which is how most real file-to-file Copy activities actually run: preserve the bytes exactly, no schema, works for any file type. Fast and format-agnostic.
- **`copy_mode: dataframe`** -- reads the source into a DataFrame (same read-side format dispatch as [`file_ingestion`](../file_ingestion): pandas/pyarrow resolve `s3://`/`gs://`/`abfss://`/local paths internally; only Avro needs an explicit `fsspec.open()`) and either writes it back out in a (possibly different) file format, or loads it into a warehouse table via `sink_table`. Use this when the sink format differs from the source, or the sink is a database table.

## Wildcard / recursive copies

Set `wildcard` (e.g. `*.csv`) to copy every file under `source_path` (now treated as a directory) matching the pattern to the same relative path under `sink_path` -- the common "copy everything matching *.csv in this folder" same-format file copy, across blob/ADLS/S3/local. Set `recursive: true` to also match files in subdirectories. Requires `copy_mode: binary` and a `sink_path` (not `sink_table` -- a wildcard copy doesn't parse rows, so there's nothing to load into a table).

More wildcard options (all optional; leaving them unset copies exactly as before):

- `wildcard_folder` -- a glob for the folders under `source_path` whose files are copied (ADF's `wildcardFolderPath`), e.g. `2026-*` or `region=*/day=*`. Files inside matching folders are matched by `wildcard`, which defaults to `*` when only `wildcard_folder` is set.
- `copy_behavior` -- `preserve` (default) keeps each file's relative path; `flatten` writes every file directly into `sink_path`'s root under its own name (fails if two matched files share a name); `merge` concatenates every matched file's bytes, in path order, into the one file `sink_path`. Merge is a plain byte concatenation, so CSVs with header rows keep each file's header -- set `merge_skip_header_rows: true` to keep only the first file's header (the first line of every later file is dropped, and a newline is inserted between files that don't end with one).
- `modified_after` (inclusive) / `modified_before` (exclusive) -- copy only files last modified in that window (ADF's `modifiedDatetimeStart`/`modifiedDatetimeEnd`). ISO-8601 date or datetime; no timezone means UTC. Metadata reports `files_skipped_by_modified`.
- `delete_source_after_copy` -- delete each copied source file once every file was copied (ADF's `deleteFilesAfterCompletion`). Files the filters left out are kept. Also works for a single-file copy, binary or dataframe.

```yaml
source_path: abfss://raw@acct.dfs.core.windows.net/exports
wildcard_folder: "2026-*"
wildcard: "*.csv"
copy_behavior: flatten
modified_after: "2026-12-01"
delete_source_after_copy: true
sink_path: s3://landing/exports
```

## Reading CSV in dataframe mode

For a `csv`/`tsv` source with `copy_mode: dataframe`: `csv_delimiter`, `csv_quotechar`, `csv_escapechar`, `header_row` (0-indexed; `null` for no header row), `encoding`, `null_value` (cell text read as null, e.g. `\N`) and `read_as_text` (every column as text, so `001` keeps its leading zeros). `encoding` and `read_as_text` apply to `json`/`jsonl` sources too. They only affect reading; the sink is written with pandas' defaults. Same names as [`adls_to_database_asset`](../adls_to_database_asset).

## Avro and ORC sinks

`sink_format: avro` writes with fastavro, using a schema inferred from the DataFrame (integers as long, floats as double, booleans, timestamps as timestamp-micros, everything else as string; every field nullable). `sink_compression` is the Avro codec (`deflate`, `snappy`). `sink_format: orc` writes with pyarrow; `sink_compression` is the ORC codec (`zstd`, `snappy`, ...). Install `fastavro` or `pyarrow` for these.

## Source and sink are both plain fsspec URIs

`source_path` / `sink_path` accept anything fsspec resolves: `s3://`, `gs://`, `abfss://...`, or a local/plain path. `{partition_key}` in either is replaced with the running partition at materialization time (same convention as [`adls_to_database_asset`](../adls_to_database_asset)'s `blob_name`/`table_name` templating). For a `MultiPartitionsDefinition`, each dimension is ALSO substituted by name -- e.g. `{site}`/`{date}` for a `<site>/<date>/` layout -- since the combined key (`2024-01-02|dc_01`) never matches a bare `{site}` value on its own:

```yaml
source_path: s3://vision-images-bucket/{site}/{date}
sink_path: abfss://landing@acct.dfs.core.windows.net/vision/{site}/{date}
partition_dimensions:
  - { name: date, type: daily, start: "2024-01-01" }
  - { name: site, type: static, values: "dc_01,dc_02,dc_03" }
```

## Post-copy integrity (`verify_manifest`)

For a file transfer, the obvious check is "everything in the sender's manifest arrived with the same hash" -- `verify_manifest` adds it as a blocking/non-blocking `AssetCheckResult`:

```yaml
verify_manifest:
  path: s3://vision-images-bucket/{site}/{date}/manifest.json   # templated the same as source_path/sink_path
  hash_field: md5           # required -- the manifest entry's hash column
  file_field: file           # default; the manifest entry's path column
  hash_algorithm: md5        # default; any hashlib algorithm
  blocking: true              # default
```

The manifest is a JSON list of `{<file_field>: ..., <hash_field>: ...}` objects. In wildcard mode, `file_field` is relative to `sink_path`'s own directory; in single-file mode there's only one real sink file, so a manifest entry naming anything else is reported `missing` (not silently checked against the wrong file). The check fails if any manifest entry's file never landed, or its computed hash doesn't match. Requires `sink_path` (not `sink_table`).

## Azure credentials

`azure_account_name_env_var` / `azure_account_key_env_var` / `azure_connection_string_env_var` / `azure_sas_token_env_var`, and a service principal (`azure_tenant_id_env_var` + `azure_client_id_env_var` + `azure_client_secret_env_var`, all three together), are only consulted when `source_path` or `sink_path` uses an `abfs://`/`abfss://`/`az://` scheme (and only to build `storage_options` for that call -- an S3/GCS path on the other side of the same copy still uses its own ambient credential discovery). Leave them unset and Azure falls back to `adlfs`'s own ambient credential discovery too, same as the non-Azure schemes.

For `s3://` paths, `s3_access_key_id_env_var` / `s3_secret_access_key_env_var` (and optionally `s3_session_token_env_var`) pass an access key to s3fs; unset, s3fs uses the usual AWS credential chain.

## `sink_table`

Identical sink shape and behavior to [`rest_api_ingestion`](../rest_api_ingestion)'s own `sinks: [{kind: table, ...}]` -- `resource_key`, `table`, `schema`, `if_exists: append|replace`, `mode: upsert_on_match` (partition-rewrite idempotent DELETE-then-INSERT keyed by `match`). Auto-detects a DuckDB connection's `.register()` fast path; falls back to SQLAlchemy `to_sql` for Postgres/Snowflake/BigQuery/MySQL/MSSQL/etc. Requires `copy_mode: dataframe` (a binary copy has no rows to load into a table).

Exactly one of `sink_path` / `sink_table` must be set.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_key` | `str` | Dagster asset key (e.g. 'copy/orders_to_adls'). |
| `source_path` | `str` | Source fsspec URI (s3://, gs://, abfss://..., or a local/plain path). '{partition_key}' is replaced with the running partition. When `wildcard` is set, this is treated as a DIRECTORY (not a single file) that `wildcard` is matched under. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"ingestion"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for lineage. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. Auto-includes 'cloud-storage' if empty. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | — |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. e.g. '0 0 * * 1-5' for weekdays only. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | 0 (default): a time-based partition set only ever holds COMPLETED windows. 1: include the current, in-progress window. |
| `partition_timezone` | `str` | — | IANA timezone for the underlying partitions definition (defaults to UTC). |
| `partition_start` | `str` | — | — |
| `partition_values` | `Any` | — | — |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | — |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `source_format` | `Literal['auto', 'csv', 'tsv', 'json', 'jsonl', 'parquet', '…` | `"auto"` | copy_mode='dataframe' only. 'auto' detects from source_path's extension. |
| `read_as_text` | `bool` | `false` | copy_mode='dataframe', csv/tsv/json/jsonl source only. Read every column as text (no type inference), so values like '001' keep their leading zeros and 'NA' stays the string 'NA' (null_value still becomes null). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `wildcard` | `str` | — | Glob pattern (e.g. '*.csv') matched under source_path, which is then treated as a directory. Every matching file is binary-copied to the same relative path under sink_path -- the common 'copy everything matching *.csv in… _(full docs in schema.json + component README)_ |
| `recursive` | `bool` | `false` | wildcard only. Match files in subdirectories under source_path too (equivalent to a '**/' prefix on wildcard). |
| `wildcard_folder` | `str` | — | Glob pattern for the FOLDERS under source_path whose files are copied (e.g. '2026-*' or 'region=*/day=*'), ADF's wildcardFolderPath. Files inside matching folders are matched by `wildcard` (default '*' when only wildcard… _(full docs in schema.json + component README)_ |
| `copy_behavior` | `Literal['preserve', 'flatten', 'merge']` | `"preserve"` | wildcard mode only. 'preserve' (default): each file lands at the same relative path under sink_path. 'flatten': every file lands directly in sink_path's root under its own file name (fails if two matched files share a na… _(full docs in schema.json + component README)_ |
| `merge_skip_header_rows` | `bool` | `false` | copy_behavior='merge' only. True: header-aware merge for CSV-like text files -- keep the first file's header row, drop the first line of every later file, and insert a newline between files when a file doesn't end with o… _(full docs in schema.json + component README)_ |
| `modified_after` | `str` | — | wildcard mode only. Copy only files last modified at or after this ISO-8601 date/datetime (naive = UTC), ADF's modifiedDatetimeStart. |
| `modified_before` | `str` | — | wildcard mode only. Copy only files last modified before this ISO-8601 date/datetime (naive = UTC, exclusive), ADF's modifiedDatetimeEnd. |
| `delete_source_after_copy` | `bool` | `false` | Delete the source file(s) once the copy succeeded (ADF's deleteFilesAfterCompletion). In wildcard mode every copied file is deleted after ALL of them were copied; files filtered out are kept. |
| `copy_mode` | `Literal['binary', 'dataframe']` | `"binary"` | 'binary' (default): a raw byte-stream copy, no parsing -- matches ADF's default Binary dataset type, the shape most real file-to-file Copy activities actually use. 'dataframe': read the source into a DataFrame and either… _(full docs in schema.json + component README)_ |
| `sink_path` | `str` | — | File sink: fsspec URI ('{partition_key}' templated). Exactly one of sink_path / sink_table must be set. |
| `sink_format` | `Literal['csv', 'jsonl', 'json', 'parquet', 'avro', 'orc']` | — | copy_mode='dataframe' + sink_path only (required then). Ignored for copy_mode='binary' -- bytes are written verbatim, no re-serialization. 'avro' needs fastavro (schema inferred from the DataFrame, every field nullable)… _(full docs in schema.json + component README)_ |
| `sink_compression` | `str` | — | copy_mode='dataframe' + sink_path only. e.g. 'gzip', 'snappy' (parquet), 'deflate'/'snappy' (avro codec), 'zstd'/'snappy' (orc). |
| `csv_delimiter` | `str` | — | copy_mode='dataframe', csv/tsv source only. Column delimiter (default ',' for csv, tab for tsv). |
| `csv_quotechar` | `str` | — | copy_mode='dataframe', csv/tsv source only. Quote character (pandas default '"' when unset). |
| `csv_escapechar` | `str` | — | copy_mode='dataframe', csv/tsv source only. Escape character for quote/delimiter characters inside a field. |
| `header_row` | `int` | `0` | copy_mode='dataframe', csv/tsv source only. Row number holding the column names (0-indexed, default 0); null for no header row (columns come out named 0, 1, 2, ...). Same name/semantics as adls_to_database_asset's header_row. |
| `encoding` | `str` | — | copy_mode='dataframe', csv/tsv/json/jsonl source only. Text encoding of the source file, e.g. 'utf-8', 'latin-1', 'cp1252' (pandas default utf-8 when unset). |
| `null_value` | `str` | — | copy_mode='dataframe', csv/tsv source only. Cell text read as null (e.g. '\N' or 'NULL'), ADF's nullValue. |
| `sink_table` | `Dict[str, Any]` | — | Warehouse-table sink (requires copy_mode='dataframe'). Keys: resource_key (required), table (required), schema, if_exists: append\|replace (default append), mode: upsert_on_match (partition-rewrite idempotent DELETE-then… _(full docs in schema.json + component README)_ |
| `azure_account_name_env_var` | `str` | — | Only used when source_path or sink_path is an abfs://.../abfss://... URI. |
| `azure_account_key_env_var` | `str` | — | Only used when source_path or sink_path is an abfs://.../abfss://... URI (ignored if azure_connection_string_env_var is also set). |
| `azure_connection_string_env_var` | `str` | — | Only used when source_path or sink_path is an abfs://.../abfss://... URI. Takes precedence over azure_account_key_env_var. |
| `azure_sas_token_env_var` | `str` | — | Env var holding an Azure SAS token (with or without the leading '?'). Only used for abfs://.../abfss://.../az://... URIs; pair with azure_account_name_env_var. |
| `azure_tenant_id_env_var` | `str` | — | Service principal: env var holding the Entra ID (Azure AD) tenant id. Set together with azure_client_id_env_var and azure_client_secret_env_var; only used for abfs://.../abfss://.../az://... URIs. |
| `azure_client_id_env_var` | `str` | — | Service principal: env var holding the application (client) id. Set together with azure_tenant_id_env_var and azure_client_secret_env_var. |
| `azure_client_secret_env_var` | `str` | — | Service principal: env var holding the client secret. Set together with azure_tenant_id_env_var and azure_client_id_env_var. |
| `s3_access_key_id_env_var` | `str` | — | Env var holding an AWS access key id, used for s3:// URIs (ambient AWS credentials apply when unset). |
| `s3_secret_access_key_env_var` | `str` | — | Env var holding the AWS secret access key, used for s3:// URIs. |
| `s3_session_token_env_var` | `str` | — | Optional env var holding an AWS session token (temporary credentials), used for s3:// URIs. |
| `verify_manifest` | `Dict[str, Any]` | — | Optional post-copy integrity check, run as a blocking/non-blocking AssetCheckResult: a manifest file (fsspec URI; '{partition_key}' and MultiPartitionKey dimension placeholders templated the same as source_path/sink_path… _(full docs in schema.json + component README)_ |
| `dry_run` | `bool` | `false` | Log what would be copied and skip touching source/sink entirely. |
| `dynamic_partition_name` | `str` | — | — |
| `pool` | `str` | — | Dagster's native named concurrency pool -- a cap on concurrent copies sharing the same pool name. |

[//]: # (FIELDS:END)

## See also

- [`file_ingestion`](../file_ingestion) -- the same generic multi-format file read, without a sink (for when you just need the DataFrame as this asset's own output)
- [`rest_api_ingestion`](../rest_api_ingestion) -- a REST API as the source instead of a file; shares this component's exact `sinks: [{kind: table, ...}]` shape
- [`adls_to_database_asset`](../adls_to_database_asset) -- an ADLS-specific predecessor of this component's file-to-table path

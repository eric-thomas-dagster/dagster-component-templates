# ObjectStoreCopyAsset

The library's one component for moving files. It copies, uploads, syncs or converts files between any two [fsspec](https://filesystem-spec.readthedocs.io/) URLs: the same store or two different ones (`s3://`, `gs://`, `az://`/`abfs://`, `sftp://`, `ftp://`, `file://`/a plain local path, or a read-only `https://` source). It can also load the files into a database table.

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: archive_report_to_gcs
  source_url: "s3://my-bucket/inbox/report.csv"
  dest_url: "gs://my-other-bucket/archive/report.csv"
```

## Pick the job, then the fields

Every option defaults to a plain byte copy. Each group of fields below only matters for its own job, and the
field descriptions start with the job they belong to (for example "dest_table only." or "wildcard mode only.").

| Job | Set | Fields that matter |
|---|---|---|
| Copy one file | `source_url`, `dest_url` | `overwrite`, `compression`, `dest_write_options`, `after_transfer` |
| Copy many files | add `wildcard` and/or `wildcard_folder` | `recursive`, `wildcard_question_mark`, `modified_after` / `modified_before`, `copy_behavior` (`preserve` / `flatten` / `merge`), `flatten_name_conflict`, `merge_skip_header_rows` |
| Keep a mirror | add `mode: sync` | `delete_extra`, `overwrite` |
| Convert the format | add `dest_format` | `source_format` and the read options (`csv_*`, `header_row`, `encoding`, `null_value`, `read_as_text`, `row_delimiter`, `dtype_mapping`, `source_compression`, `json_orient`, `json_lines`, `json_native_types`, `json_path_mappings`, `sheet_name`), the write options (`dest_csv_*`, `dest_json_*`, `dest_encoding`, `dest_null_value`, `dest_file_naming`) |
| Load into a table | `dest_table` instead of `dest_url` | `table_resource_key` or `table_url_env_var`, `table_schema`, `table_if_exists`, `table_upsert_keys`, `table_column_mapping`, `table_pre_sql`, `table_load_method` (`redshift_copy`), plus the read options |
| Create a folder | `operation: create_directory`, `dest_url` | `fail_if_directory_exists` |

Shared by every job: credentials (`*_storage_options`, `*_storage_options_env_vars`, `sftp_known_hosts`),
`template_vars`, partitions and `backfill_policy`, the file a sensor names in the run config, `after_transfer`,
`dry_run`, `pre_command` / `post_command`, `verify_manifest` (file destinations), `column_lineage`, run windows,
retries, `pool`, `resource_gate` and `timeout_seconds`. When the files are read (`dest_format` / `dest_table`):
`partition_date_column` and `include_preview_metadata` / `preview_rows`.

### Plain copy

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: pull_partner_files
  source_url: "sftp://partner.example.com/outbound"
  source_storage_options: {username: svc_partner, port: 22}
  source_storage_options_env_vars: {password: PARTNER_SFTP_PASSWORD}
  dest_url: "s3://landing/partner"
  wildcard: "*.csv"
  after_transfer: delete          # move instead of copy
```

### Sync (mirror a folder)

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: mirror_exports
  source_url: "gs://exports/daily/"
  dest_url: "s3://backup/exports/daily/"
  wildcard: "*"
  recursive: true
  mode: sync                      # skip identical files, delete files gone from the source
  delete_extra: true              # false: add and update only
```

### Flatten, merge and filter

`wildcard_folder` picks the folders, `wildcard` the files inside them. `copy_behavior: flatten` drops the folder
structure: every file lands directly in `dest_url`. Two files with the same name fail the run, unless
`flatten_name_conflict: rename` gives them stable unique names (`data_1a2b3c4d.csv`). `copy_behavior: merge`
concatenates every matched file into the one file `dest_url`. With `merge_skip_header_rows: true`, only the first
file's header row is kept.

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: collect_region_extracts
  source_url: "abfss://raw@acct.dfs.core.windows.net/extracts"
  dest_url: "s3://landing/extracts/today"
  wildcard_folder: "region=*"
  wildcard: "orders_*.csv"
  modified_after: "{ds}"          # only files changed since the run's date
  template_vars: true
  copy_behavior: flatten
  flatten_name_conflict: rename
```

### Convert the format

`dest_format` reads each file (`source_format: auto` detects it from the extension, and decompresses `.gz`, `.bz2`
and `.xz`) and writes it in another format. In wildcard mode each output is renamed to the new extension
(`dest_file_naming`). With `copy_behavior: merge`, all the rows go into one file. For parquet, avro and orc,
`compression` is the format's own codec.

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: orders_to_parquet
  source_url: "s3://raw/orders/"
  dest_url: "s3://curated/orders/"
  wildcard: "*.csv.gz"
  csv_delimiter: ";"
  read_as_text: true              # keep leading zeros
  dest_format: parquet
  compression: snappy
```

### Load files into a table

Set `dest_table` instead of `dest_url`. The files are read with the same read options. In wildcard mode, every
matched file's rows go into the table in one load. The database is a registered resource (`table_resource_key`),
using its `get_engine()`, else an engine on its `connection_string`, else its `get_connection()`, so
`postgres_resource`, `sql_url_resource` and `duckdb_resource` all work. You can also give a SQLAlchemy URL in an
env var (`table_url_env_var`). DuckDB connections load through a registered view; other databases go through
`pandas.to_sql`.

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: load_daily_orders
  source_url: "s3://landing/orders/{partition_date}/"
  wildcard: "*.csv"
  template_vars: true
  partition_type: daily
  partition_start: "2026-01-01"
  dest_table: orders
  table_schema: raw
  table_resource_key: postgres_resource
  table_if_exists: upsert         # append (default) | replace | fail | upsert
  table_upsert_keys: [order_id]   # an idempotent reload of the day
  table_column_mapping: {OrderID: order_id}
  after_transfer: archive
  archive_url: "s3://landing/orders/_loaded"
```

`table_pre_sql` runs one SQL script right before the load (for example `TRUNCATE TABLE raw.orders_staging`). `dry_run`
lists the files it would load, and does not open a database connection.

When the files are read: `partition_date_column` keeps only the rows whose date falls in the run's partition window,
`include_preview_metadata: true` adds a `preview` table of the rows (`preview_rows`, default 25), and every load
records `dagster/row_count`. `column_lineage` (`{output column: [upstream columns]}`, upstream asset = the only entry
of `deps`) is recorded as `dagster/column_lineage`.

#### Redshift COPY

`table_load_method: redshift_copy` lets Amazon Redshift load the `s3://` files itself (nothing is downloaded): one
`COPY ... FROM 's3://...' IAM_ROLE '<redshift_iam_role>'` per file. The format comes from `source_format` or each
file's extension (csv, tsv, json/jsonl as `JSON 'auto'`, parquet); a csv/tsv `header_row` becomes `IGNOREHEADER`;
`.gz` / `.bz2` / `.zst` files are decompressed. `table_if_exists: replace` truncates first, `upsert` COPYs into a temp
staging table and then deletes the matching rows and inserts, in one transaction. The connection must be a SQLAlchemy
engine (`table_url_env_var`, or a resource with `get_engine()` / `connection_string`).

```yaml
  source_url: "s3://landing/orders/"
  wildcard: "*.csv.gz"
  dest_table: orders
  table_schema: raw
  table_url_env_var: REDSHIFT_URL
  table_load_method: redshift_copy
  redshift_iam_role: arn:aws:iam::123456789012:role/redshift-copy
  redshift_copy_options: "TIMEFORMAT 'auto'"
  table_if_exists: upsert
  table_upsert_keys: [order_id]
```

### Files named by a storage monitor sensor

A run launched by `s3_monitor`, `adls_monitor` or `sftp_monitor` names the new file in its run config, and the asset
uses that file: its bucket/container and path replace those of `source_url` (the scheme, account host, port, user and
storage options stay). In wildcard mode the file replaces the listing (no `modified_*` filter, and `mode: sync` deletes
nothing); without `wildcard`, `dest_url` is the destination file as usual. The run config goes under
`ops.<op name>.config`, where the op name is `asset_name` with `/` replaced by `__`.

| Sensor | Set on the sensor | Run config the asset reads |
|---|---|---|
| `s3_monitor` | `op_name: <op name>` | `{bucket, key}` (`size`, `etag`, ... are accepted); `partition_mode: business_key_batch` sends `{files: [...]}` |
| `adls_monitor` | `target_op_name: <op name>` | `{container_name, blob_name}`; or `run_config_template` with `source_url` |
| `sftp_monitor` | `op_name: <op name>` | `{remote_path}` (the full path) |
| `gcs_monitor` | `partition_mode: dynamic_partition`, `dynamic_partitions_name: gcs_files`, `partition_key_template: "{name}"` | none (its run config always goes to an op named `config`, which an asset never is), so the object name arrives as the partition key: `partition_type: dynamic`, `dynamic_partition_name: gcs_files`, `source_url: "gs://bucket/{partition_key}"`, `template_vars: true` |

Any run can also pass `source_url` (a full URL) in the run config, and `dest_url` to replace the destination for that
run: `{source_url: /data/out/a.csv, dest_url: "sftp://loader@files.example.com:22/in/a.csv"}`. Credentials still come from
the component's storage options, and `sftp_known_hosts` still applies.

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: load_s3_orders
  source_url: "s3://landing/orders/"     # the sensor's file replaces bucket and key
  dest_table: orders
  table_resource_key: postgres_resource
---
type: dagster_community_components.S3MonitorSensorComponent
attributes:
  sensor_name: orders_landed
  bucket_name: landing
  prefix: orders/
  job_name: load_s3_orders_job           # a job selecting the asset above
  op_name: load_s3_orders
```

### Create a directory

`operation: create_directory` creates the folder `dest_url` with its parents and copies nothing (leave `source_url`
unset). An existing folder is used unless `fail_if_directory_exists: true`. On object stores without real folders
(S3, GCS, flat Blob storage) nothing is written. To delete a folder or empty it, use `fsspec_delete_asset`.

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: make_landing_folder
  operation: create_directory
  dest_url: "sftp://partner.example.com/inbound/{ds_nodash}"
  template_vars: true
```

### Backfills in one run

`backfill_policy: single_run` makes a backfill one run over the whole range. With `template_vars`, each partition's
paths are rendered; a table destination gets every partition's rows in one load (one load per table when `dest_table`
differs by partition, e.g. `orders_{partition_key}`). `multi_run` runs `backfill_policy_max_partitions_per_run`
partitions per run.

### Partitions and integrity check

`partition_type` (`daily`, `weekly`, `monthly`, `hourly`, `cron`, `static`, `dynamic`) or `partition_dimensions`
partition the asset. Put the partition into the paths with `template_vars: true`: `{partition_key}`,
`{partition_date}`, or `{partition_<dimension>}` for one dimension of a multi-partition.

`verify_manifest` adds an asset check that compares the copied files with a manifest written by the sender (a JSON
list of `{file, md5}` objects):

```yaml
  verify_manifest: {path: "s3://landing/partner/manifest.json", hash_field: md5, blocking: true}
```

### Migrating from `cloud_storage_copy_asset`

| cloud_storage_copy_asset | object_store_copy_asset |
|---|---|
| `asset_key`, `source_path`, `sink_path` | `asset_name`, `source_url`, `dest_url` |
| `{partition_key}` / `{<dimension>}` in paths | `template_vars: true` with `{partition_key}` / `{partition_<dimension>}` |
| `copy_mode: move` / `delete_source_after_copy: true` | `after_transfer: delete` |
| `copy_mode: dataframe` + `sink_format` | `dest_format` (the read options keep their names) |
| `sink_csv_*`, `sink_json_*`, `sink_encoding`, `sink_null_value`, `sink_compression`, `sink_file_naming` | `dest_csv_*`, `dest_json_*`, `dest_encoding`, `dest_null_value`, `compression`, `dest_file_naming` (`sink_format_extension` is now `format_extension`) |
| `sink_table: {resource_key, table, schema, if_exists, mode: upsert_on_match, match}` | `dest_table`, `table_resource_key`, `table_schema`, `table_if_exists` (`upsert`), `table_upsert_keys` |
| `if_exists: fail` | `overwrite: false` |
| `if_exists: skip` | `mode: sync`, `overwrite: false`, `delete_extra: false` |
| `azure_*_env_var`, `s3_*_env_var` | `source_storage_options_env_vars` / `dest_storage_options_env_vars`, e.g. `{account_name: AZ_ACCOUNT, account_key: AZ_KEY}` or `{key: AWS_ACCESS_KEY_ID, secret: AWS_SECRET_ACCESS_KEY, token: AWS_SESSION_TOKEN}` |
| `wildcard`, `recursive`, `wildcard_folder`, `wildcard_question_mark`, `copy_behavior`, `flatten_name_conflict`, `merge_skip_header_rows`, `modified_after`, `modified_before`, `verify_manifest`, `json_path_mappings`, `collection_reference`, partitions | same names |
| `file_operation: create_directory` (+ `fail_if_directory_exists`) on `source_path` | `operation: create_directory` (+ `fail_if_directory_exists`) on `dest_url` |
| `file_operation: delete_directory` / `delete_directory_contents` | `fsspec_delete_asset` (`recursive: true`, `remove_empty_folders`, `remove_root_folder_if_empty`) |

### Migrating from `s3_to_database_asset`, `adls_to_database_asset`, `gcs_to_database_asset`, `sftp_to_database_asset`

| *_to_database_asset | object_store_copy_asset |
|---|---|
| `s3_bucket` + `s3_key` / `container_name` + `blob_name` / bucket + object / `remote_path` | `source_url` (`s3://bucket/key`, `abfss://container@account.dfs.core.windows.net/path`, `gs://bucket/path`, `sftp://host/path`) |
| the run config from a monitor sensor | the same sensor, with `op_name` / `target_op_name` set to the asset's op (see "Files named by a storage monitor sensor") |
| `table_name`, `schema_name`, `if_exists` | `dest_table`, `table_schema`, `table_if_exists` |
| `resource_key` / `database_url_env_var` | `table_resource_key` / `table_url_env_var` (a literal `database_url`: put it in an env var) |
| `column_mapping` | `table_column_mapping` |
| `pre_copy_script` | `table_pre_sql` |
| `file_format` | `source_format` (`excel` and `auto` keep their meaning) |
| `compression` (read) | `source_compression` (unset detects it from the extension) |
| `dtype_mapping`, `json_orient`, `json_lines`, `json_native_types`, `sheet_name`, `row_delimiter`, `csv_*`, `header_row`, `encoding`, `null_value`, `read_as_text`, `json_path_mappings`, `collection_reference` | same names |
| `load_mode: redshift_copy`, `redshift_iam_role`, `copy_options`, `upsert_keys` | `table_load_method: redshift_copy`, `redshift_iam_role`, `redshift_copy_options`, `table_if_exists: upsert` + `table_upsert_keys` |
| `include_preview_metadata`, `preview_rows`, `column_lineage`, `partition_date_column`, `backfill_policy` | same names |
| `{partition_key}` / `{partition_date}` in paths and `table_name` | `template_vars: true` |
| credentials (`aws_region`, `azure_*_env_var`, `credentials_env_var`, SFTP env vars, `known_hosts_path`) | `source_storage_options` / `source_storage_options_env_vars` / `sftp_known_hosts`: see each component's "Deprecated" section |

Streams in `chunk_size_bytes`-sized chunks between the two filesystems — never buffers the whole object in memory, regardless of size. `source_storage_options`/`dest_storage_options` pass through to each side's own `fsspec.core.url_to_fs(url, **options)` call (credentials, `endpoint_url`, nested `client_kwargs` — e.g. a MinIO-style S3-compatible override); a bare `region_name` on either side is mapped into `client_kwargs.region_name` automatically, since s3fs otherwise silently discards a top-level one.

A local-filesystem destination's parent directory is created automatically if it doesn't exist yet (a real object store has no actual directories, so this is a no-op there).

## File transfer: SFTP, FTP, wildcards and post-transfer actions

fsspec ships `sftp://` and `ftp://` filesystems, so this component is also an SFTP/FTP get/put. Credentials go in `source_storage_options` / `dest_storage_options`:

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: pull_partner_files
  source_url: "sftp://partner.example.com/outbound"
  source_storage_options:
    username: "{{ env.PARTNER_SFTP_USER }}"
    password: "{{ env.PARTNER_SFTP_PASSWORD }}"   # or key_filename: /path/to/id_rsa
    port: 22
  dest_url: "s3://landing/partner"
  wildcard: "*.csv"
  after_transfer: archive
  archive_url: "sftp://partner.example.com/outbound/archive"
```

- `wildcard` (with optional `recursive`) makes `source_url` and `dest_url` directories and copies every matching file to the same relative path (mget/mput). Without it, one object is copied, as before.
- `after_transfer` acts on each source file once EVERY file was copied (a failed copy leaves all sources in place): `delete`, `rename` (appends `after_transfer_suffix`, default `.done`), or `archive` (moves it under `archive_url`, on the source filesystem with the source storage options). Default `none`.
- `dry_run: true` lists what would be copied, as metadata and in the log, and writes, deletes and renames nothing (with `mode: sync` it still compares files to report what would change).
- FTPS: `ftp://` with `source_storage_options: {tls: true}` (or `dest_storage_options`). Plain FTP needs no extra package; `sftp://` needs `paramiko`.
- Host keys: by default fsspec accepts any SFTP host key. `sftp_known_hosts: system` (`~/.ssh/known_hosts`) or a path to a known_hosts file refuses a server whose key is not in that file (needs an fsspec release whose SFTP filesystem takes `host_key_policy`).

## Single objects, uploads and sync

- One object: leave `wildcard` unset; `source_url` and `dest_url` are the two objects.
- Upload a local file: a plain local path (or `file://...`) as `source_url`. `overwrite: false` fails instead of replacing an existing destination.
- `mode: sync` makes the destination match the source. A destination file with the same size and MD5 is skipped (the MD5 comes from the store's listing where it has one, such as a GCS `md5Hash` or a single-part S3 ETag; otherwise the file is read). With `wildcard`, destination files matching the same pattern that have no source file are deleted, unless `delete_extra: false` (an additive sync). With `overwrite: false`, an existing destination file that differs is left alone instead of failing the run.

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: mirror_exports
  source_url: "gs://exports/daily/"
  dest_url: "s3://backup/exports/daily/"
  wildcard: "*"
  recursive: true
  mode: sync            # skip identical files, delete files gone from the source
```

## S3 / GCS write settings and compression

`dest_write_options` is passed to the destination filesystem's `open(path, "wb", **options)`, so per-object settings work without a provider-specific component. On S3 (s3fs) that is a canned ACL (`acl`) or any PutObject parameter; on GCS (gcsfs) `content_type` and `metadata`. To apply S3 settings to every request, put them in `dest_storage_options` as `s3_additional_kwargs` instead. `compression: gzip` (or `bz2`, `xz`) compresses each file as it is written; the destination name is used as written.

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: upload_orders
  source_url: "/data/exports/orders.csv"
  dest_url: "s3://landing/orders/orders.csv.gz"
  overwrite: false
  compression: gzip
  dest_write_options:
    acl: bucket-owner-full-control
    ServerSideEncryption: "aws:kms"
    SSEKMSKeyId: "{{ env.ORDERS_KMS_KEY_ID }}"
    ContentType: text/csv
```

## Credentials from env vars: `source_storage_options_env_vars` / `dest_storage_options_env_vars`

Keep passwords and keys out of YAML: map an fsspec storage-option key to the **name** of the env var
holding its value (same shape as `cloud_documents`' `storage_options_env_vars`). The values are read
when the step runs, never when the code location loads; an unset variable fails the run with the
variable's name (never its value). They are merged over `source_storage_options` /
`dest_storage_options`, so non-secret options (port, endpoint) can stay inline.

```yaml
source_url: "sftp://transfer.example.com/outbound/gl_{ds_nodash}.csv"
source_storage_options: {username: svc_transfer, port: 22}
source_storage_options_env_vars: {password: SFTP_PASSWORD}
dest_url: "s3://landing/gl/{ds}/gl.csv"
dest_storage_options_env_vars: {key: AWS_ACCESS_KEY_ID, secret: AWS_SECRET_ACCESS_KEY}
template_vars: true
```

## `template_vars` — dated file names

`template_vars: true` substitutes run-time values written as `{name}` into `source_url`, `dest_url`,
`wildcard`, `archive_url`, `pre_command` and `post_command`, with the same names and rules as
`shell_command_asset`'s `template_vars` (`{ds}`, `{ds_nodash}`, `{ts}`, `{ts_nodash}`,
`{logical_date}`, `{data_interval_start}` / `{data_interval_end}`, `{prev_ds}` / `{next_ds}` (+
`_nodash`), `{partition_key}`, `{partition_date}`, `{partition_start}` / `{partition_end}`,
`{partition_<dimension>}`, `{run_id}`, and `{name:strftime}`). An unpartitioned run's `ds` is its
schedule tick (else now, UTC). Default `false`: everything is used as written.

`{ts@America/New_York:%Y-%m-%d}` reads the moment in a time zone first, for a run started by hand (whose time is UTC) or a schedule in another zone; it combines with an offset: `{ts@America/New_York:-1d:%Y%m%d}`.

Also: `{try_number}` / `{retry_number}`, day/hour/week offsets such as `{ds:-3d}` or `{ts:-2h:%H}`, and the
run tags `template_vars/logical_date` (pin the logical date of an unpartitioned run) and
`template_vars/interval_cron` / `template_vars/interval_timezone` (Airflow 2 data interval from the
schedule's cron); see shell_command_asset's README for the full table.

## `pre_command` / `post_command`

Shell commands run **on the machine running the Dagster step** (the code location / run worker),
not on the source or destination server, through the platform shell (`sh` on Linux/macOS, `cmd` on
Windows). `pre_command` runs before anything is copied; `post_command` runs after every file was
copied and `after_transfer` was applied. A non-zero exit fails the run (a failing `pre_command`
means nothing is copied; a failed copy means `post_command` does not run). Both see
`OBJECT_STORE_COPY_SOURCE` / `OBJECT_STORE_COPY_DEST` (the rendered URLs) in their environment.
`dry_run` logs them without running them. To delete, rename or archive the remote source file, use
`after_transfer` instead.

## `text_mode` / `newline` — ASCII transfers

`text_mode: true` converts line endings while streaming: every CRLF, LF or lone CR in the source
becomes `newline` (`lf`, the default, or `crlf`) in the destination — FTP's ASCII transfer type. A
CRLF split across two chunks is still treated as one line ending. Meant for ASCII / UTF-8 text (it
works on bytes, so UTF-16 text is not converted correctly). Default `false`: a binary copy.

## Run window and freshness

`run_window`, `run_window_only_on`, `run_window_exclude_dates`, `run_window_holidays`,
`run_window_holiday_calendar` and `on_window_closed` are the same fields as on
`shell_command_asset`. Outside the window nothing is copied (and no command runs);
`on_window_closed: skip_downstream` (default) leaves the asset unmaterialized so its downstream
assets skip, `continue` materializes it with metadata `skipped: true`, `skip_reason: window_closed`
so they run. With no window configured the output stays required, as before.
`freshness_max_lag_minutes` / `freshness_cron` put a freshness policy on the asset.

## Which fsspec driver do you need?

Only the scheme(s) you actually use need their driver installed:

| Scheme | Driver |
|---|---|
| `s3://` | `pip install s3fs` |
| `gs://` | `pip install gcsfs` |
| `az://` / `abfs://` | `pip install adlfs` |
| `file://` / a plain path | none — built into fsspec |
| `https://` (source only) | none — built into fsspec |
| `sftp://` | `pip install paramiko` |
| `ftp://` (FTPS with `tls: true`) | none — built into fsspec |

## Concurrency, retries, and timeouts

- `pool: <name>` — Dagster's native named concurrency pool, sharing a fixed number of slots across every asset/op using the same pool name. The slot count is configured at the deployment level (`dagster.yaml`'s `concurrency: pools:`, or the Dagster+ UI).
- `retry_policy_max_retries`/`retry_policy_delay_seconds`/`retry_policy_backoff` — a `RetryPolicy` for transient network errors.
- `timeout_seconds` — bounds how long this step waits, via a background-thread wrapper. The underlying copy may continue running past the deadline (Python threads can't be forcibly killed); this bounds the step's wait, not the call itself.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Dagster asset key. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `timeout_seconds` | `float` | — | Kill the wait and fail the run if the copy hasn't finished after this many seconds. Enforced via a background-thread wrapper -- the underlying copy may continue running past the deadline (Python threads can't be forcibly… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage, emitted as dagster/column_lineage metadata on every materialization: {output column: [upstream columns]}. The upstream asset is the only entry of deps; with several deps, name each column '<asset_ke… _(full docs in schema.json + component README)_ |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Partitioned asset only. 'single_run': a backfill is one run over the whole range; with template_vars each partition's paths are rendered, and a table destination gets every partition's rows in one load (one load per tabl… _(full docs in schema.json + component README)_ |
| `group_name` | `str` | `"infrastructure"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for lineage. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_date_column` | `str` | — | dest_format / dest_table, time-partitioned asset. Keep only the rows whose date in this column falls in the run's partition time window (a backfill range keeps the whole range). Ignored when the files are copied without being read. |
| `partition_type` | `str` | — | Partition the asset: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static' or 'dynamic'. Put the partition in the paths with template_vars: true ({partition_key}, {partition_date}, {partition_<dimension>}). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_values` | `Any` | — | partition_type='static' only: the partition keys, as a list or a comma-separated string. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partitions: a list of {name, type, start, values, dynamic_partition_name, cron_schedule} dicts. Not with partition_type. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. e.g. '0 0 * * 1-5' for weekdays only. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | 0 (default): a time-based partition set only holds COMPLETED windows. 1: include the current, in-progress window. |
| `partition_timezone` | `str` | — | IANA timezone for the time-based partitions (default UTC). |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `source_url` | `str` | — | Source as any fsspec URL, e.g. 's3://bucket/key', 'gs://bucket/key', 'az://container/key', 'https://host/path', or a plain local path. Required unless operation='create_directory'. A run launched by a storage monitor sen… _(full docs in schema.json + component README)_ |
| `bucket_resource_key` | `str` | — | Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. source_url or dest_url is a bucket of that kind. The storage options go bef… _(full docs in schema.json + component README)_ |
| `source_storage_options` | `Dict[str, Any]` | — | Extra fsspec storage_options for the SOURCE url (credentials, endpoint_url, nested client_kwargs -- e.g. a MinIO-style S3-compatible override). A bare region_name is mapped into client_kwargs.region_name automatically. |
| `source_storage_options_env_vars` | `Dict[str, str]` | — | Credentials for the SOURCE without putting them in YAML: maps an fsspec storage_option key to the NAME of the env var holding its value, e.g. {'password': 'SFTP_PASSWORD'} or {'key': 'AWS_ACCESS_KEY_ID', 'secret': 'AWS_S… _(full docs in schema.json + component README)_ |
| `mode` | `Literal['copy', 'sync']` | `"copy"` | 'copy' (default): copy every matched file, as before. 'sync': make the destination match the source -- a destination file that already has the same size and MD5 checksum is skipped (the checksum comes from the store's li… _(full docs in schema.json + component README)_ |
| `source_format` | `Literal['auto', 'csv', 'tsv', 'json', 'jsonl', 'parquet', '…` | `"auto"` | dest_format / dest_table only. Format of the source files; 'auto' (default) detects it from each file's extension (.csv, .tsv, .json, .jsonl/.ndjson, .parquet, .xlsx, .avro, .orc, .feather; a .gz/.bz2/.xz suffix is decompressed). |
| `read_as_text` | `bool` | `false` | dest_format / dest_table, csv/tsv/json/jsonl/excel source only. Read every column as text (no type inference), so '001' keeps its leading zeros and 'NA' stays the string 'NA' (null_value still becomes null). |
| `source_compression` | `Literal['gzip', 'bz2', 'xz', 'zip', 'zstd']` | — | dest_format / dest_table only. Compression of the source files: 'gzip', 'bz2', 'xz', 'zip' or 'zstd'. Unset (default): detected from the file extension (.gz, .bz2, .xz, ...). Set it for compressed files without such an extension. |
| `table_schema` | `str` | — | dest_table only. Schema of the table (default: the connection's default schema). |
| `table_resource_key` | `str` | — | dest_table only. Key of a registered database resource to load into, e.g. a postgres_resource, duckdb_resource or sql_url_resource: its get_engine(), else an engine on its connection_string, else its get_connection() is… _(full docs in schema.json + component README)_ |
| `table_url_env_var` | `str` | — | dest_table only. Name of the env var holding the SQLAlchemy URL of the database (e.g. postgresql://..., sqlite:///..., duckdb:///...), read at run time. Set this OR table_resource_key. |
| `table_if_exists` | `Literal['append', 'replace', 'fail', 'upsert']` | `"append"` | dest_table only. 'append' (default): add the rows (the table is created if missing). 'replace': drop and recreate the table from these rows. 'fail': fail if the table already exists. 'upsert': delete the table's rows who… _(full docs in schema.json + component README)_ |
| `table_upsert_keys` | `List[str]` | — | table_if_exists='upsert' only (required then). Columns identifying a row, e.g. ['order_id']. |
| `table_column_mapping` | `Dict[str, str]` | — | dest_table only. Rename columns before loading: {file column: table column}. Other columns keep their names. |
| `table_extra_columns` | `Dict[str, Any]` | — | dest_table only. Columns to add with the same value in every row, e.g. {load_date: '{ds}', source: 'shop'} with template_vars on. |
| `table_pre_sql` | `str` | — | dest_table only. SQL run on the database right before the load, e.g. 'DELETE FROM staging.orders' or 'TRUNCATE TABLE staging.orders'. |
| `table_load_method` | `Literal['insert', 'redshift_copy']` | `"insert"` | dest_table only. 'insert' (default): read the files and insert their rows (pandas.to_sql, or a registered view on DuckDB). 'redshift_copy': Amazon Redshift loads the s3:// files itself with COPY ... IAM_ROLE (nothing is… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `operation` | `Literal['copy', 'create_directory']` | `"copy"` | 'copy' (default): copy, sync, convert or load files from source_url. 'create_directory': create the folder dest_url, with its parents, and copy nothing (leave source_url and the copy options unset). An existing folder is… _(full docs in schema.json + component README)_ |
| `fail_if_directory_exists` | `bool` | `false` | operation='create_directory' only. Fail when dest_url already exists (default: use the existing folder). |
| `dest_url` | `str` | — | Destination as any fsspec URL (a file; a directory in wildcard mode; the one merged file with copy_behavior='merge'). The destination filesystem must support writing (an http(s):// destination will fail at copy time -- f… _(full docs in schema.json + component README)_ |
| `sftp_resource_key` | `str` | — | Name (resource_key) of an SFTP connection in this project (an sftp_resource component) for the sftp:// addresses. The address may leave its server out: sftp:///files/a.csv. Default: the login in the address and the storage options. |
| `dest_storage_options` | `Dict[str, Any]` | — | Extra fsspec storage_options for the DESTINATION url. Same shape/normalization as source_storage_options -- set independently since source and destination are commonly different providers/accounts. |
| `dest_storage_options_env_vars` | `Dict[str, str]` | — | Same as source_storage_options_env_vars, for the DESTINATION url (merged over dest_storage_options). |
| `template_vars` | `bool` | `false` | Opt-in: substitute run-time values written as `{name}` (the same names as shell_command_asset's template_vars: {ds}, {ds_nodash}, {ts}, {ts_nodash}, {logical_date}, {data_interval_start}, {data_interval_end}, {prev_ds}… _(full docs in schema.json + component README)_ |
| `pre_command` | `str` | — | Shell command run BEFORE the transfer, on the machine running the Dagster step (the code location / run worker), not on the source or destination server -- e.g. to stage a file locally. Runs through the platform shell (s… _(full docs in schema.json + component README)_ |
| `post_command` | `str` | — | Shell command run AFTER every file was copied and after_transfer was applied, on the machine running the Dagster step (not on a remote server) -- e.g. a local rm / chmod / rename. Same shell, env vars and failure rule as… _(full docs in schema.json + component README)_ |
| `text_mode` | `bool` | `false` | ASCII transfer: convert line endings while copying -- every CRLF, LF or lone CR in the source becomes `newline` in the destination (still streamed chunk by chunk). For ASCII / UTF-8 text; other bytes pass through unchang… _(full docs in schema.json + component README)_ |
| `newline` | `Literal['lf', 'crlf']` | `"lf"` | text_mode only: the destination line ending -- 'lf' (Unix, default) or 'crlf' (Windows). |
| `wildcard` | `str` | — | Glob pattern (e.g. '*.csv'). When set, source_url and dest_url are DIRECTORIES: every file under source_url matching the pattern is copied to the same relative path under dest_url (an mget/mput). Leave unset for the defa… _(full docs in schema.json + component README)_ |
| `recursive` | `bool` | `false` | wildcard only. Match files in subdirectories of source_url too (a '**/' prefix on wildcard). |
| `after_transfer` | `Literal['none', 'delete', 'rename', 'archive']` | `"none"` | What to do with each source file once EVERY file was copied: 'none' (default) leaves it, 'delete' removes it, 'rename' renames it in place by appending after_transfer_suffix, 'archive' moves it under archive_url (same re… _(full docs in schema.json + component README)_ |
| `after_transfer_suffix` | `str` | `".done"` | after_transfer='rename' only. Suffix appended to each source file name. |
| `archive_url` | `str` | — | after_transfer='archive' only (required then). Directory URL on the SOURCE filesystem the copied source files are moved into, e.g. 'sftp://host/outbound/archive'. |
| `dry_run` | `bool` | `false` | List what would be copied (and the after_transfer action) without writing, deleting or renaming anything. With mode='sync' it still compares source and destination files, to report what it would copy, skip and delete. |
| `overwrite` | `bool` | `true` | mode='copy': if false, the asset fails rather than overwriting an existing object already at dest_url (checked via the destination filesystem's own .exists(), before any bytes are read from the source). mode='sync': if f… _(full docs in schema.json + component README)_ |
| `delete_extra` | `bool` | `true` | mode='sync' with wildcard only. True (default): delete destination files that match wildcard (and recursive) under dest_url but have no source file -- a full mirror. False: keep them -- an additive sync that only adds and updates files. |
| `compression` | `str` | — | Compress each file while writing it to the destination: 'gzip', 'bz2' or 'xz'. The destination name is used as written (in wildcard mode each file keeps its relative name), so put the extension in dest_url yourself. On S… _(full docs in schema.json + component README)_ |
| `dest_write_options` | `Dict[str, Any]` | — | Extra keyword arguments for opening each destination file for writing (the destination filesystem's open(path, 'wb', **options)). Per-object settings go here: on S3 (s3fs) a canned ACL ({acl: bucket-owner-full-control})… _(full docs in schema.json + component README)_ |
| `chunk_size_bytes` | `int` | `8 * 1024 * 1024` | Streaming copy chunk size (default 8 MiB). The whole object is never buffered in memory regardless of its size. |
| `wildcard_folder` | `str` | — | Glob for the FOLDERS under source_url whose files are copied, e.g. '2026-*' or 'region=*/day=*'. Files inside matching folders are matched by wildcard ('*' when only wildcard_folder is set) and keep their path relative t… _(full docs in schema.json + component README)_ |
| `wildcard_question_mark` | `Literal['exactly_one', 'zero_or_one']` | `"exactly_one"` | wildcard / wildcard_folder only. What '?' matches: 'exactly_one' (default, glob's meaning) or 'zero_or_one', so 'file?.csv' also matches file.csv (Azure Data Factory's wildcard meaning). |
| `modified_after` | `str` | — | wildcard mode only. Copy only files last modified at or after this ISO-8601 date/datetime (naive = UTC). With template_vars it may hold run-time values, e.g. '{ds}'. |
| `modified_before` | `str` | — | wildcard mode only. Copy only files last modified before this ISO-8601 date/datetime (naive = UTC, exclusive). |
| `copy_behavior` | `Literal['preserve', 'flatten', 'merge']` | `"preserve"` | wildcard mode only. 'preserve' (default): each file lands at its relative path under dest_url. 'flatten': every file lands directly in dest_url under its own file name (two files sharing a name fail, unless flatten_name_… _(full docs in schema.json + component README)_ |
| `flatten_name_conflict` | `Literal['fail', 'rename']` | `"fail"` | copy_behavior='flatten' only. 'fail' (default): fail when two matched files share a file name. 'rename': each file sharing a name becomes '<stem>_<8 hex chars of a hash of its relative path><ext>', stable across reruns… _(full docs in schema.json + component README)_ |
| `merge_skip_header_rows` | `bool` | `false` | copy_behavior='merge' without dest_format only. True: a header-aware merge of CSV-like text -- keep the first file's first line, drop the first line of every later file, and add a newline between files when one doesn't e… _(full docs in schema.json + component README)_ |
| `dest_format` | `Literal['csv', 'jsonl', 'json', 'parquet', 'avro', 'orc']` | — | Convert while copying: read each source file (source_format and the read options) and write it to dest_url in this format. 'avro' needs fastavro, 'parquet' / 'orc' need pyarrow. Unset (default): bytes are copied unchange… _(full docs in schema.json + component README)_ |
| `csv_delimiter` | `str` | — | dest_format / dest_table, csv/tsv source only. Column delimiter (default ',' for csv, tab for tsv). |
| `csv_quotechar` | `str` | — | dest_format / dest_table, csv/tsv source only. Quote character (default '"'). |
| `csv_escapechar` | `str` | — | dest_format / dest_table, csv/tsv source only. Escape character for quote/delimiter characters inside a field. |
| `header_row` | `int` | `0` | dest_format / dest_table, csv/tsv source only. Row holding the column names (0-indexed, default 0); null for no header row (columns named 0, 1, 2, ... or per headerless_column_prefix). |
| `headerless_column_prefix` | `str` | — | dest_format / dest_table, csv/tsv source with header_row: null only. Name the columns '<prefix>0', '<prefix>1', ...; 'Prop_' gives Azure Data Factory's names for a headerless file. |
| `encoding` | `str` | — | dest_format / dest_table, csv/tsv/json/jsonl source only. Text encoding of the source files, e.g. 'utf-8', 'latin-1', 'cp1252' (default utf-8). |
| `null_value` | `str` | — | dest_format / dest_table, csv/tsv/excel source only. Cell text read as null, e.g. '\N' or 'NULL'. |
| `row_delimiter` | `str` | — | dest_format / dest_table, csv/tsv source only. Row terminator, one character, e.g. '\r' for old Mac files. Unset (default): '\n', '\r\n' and '\r' are all line breaks. |
| `dtype_mapping` | `Dict[str, str]` | — | dest_format / dest_table, csv/tsv/json/jsonl/excel source only. Column types as {column: pandas dtype}, e.g. {id: int64, zip: str}; a JSON string of the same mapping is accepted. Ignored with read_as_text. |
| `json_orient` | `Literal['records', 'split', 'index', 'columns', 'values', '…` | — | dest_format / dest_table, json source only. pandas read_json orient, e.g. 'records' for a list of row objects. Unset (default): pandas' default. |
| `json_lines` | `Union[bool, Literal['auto']]` | `false` | dest_format / dest_table, json source only. true: a .json file is JSON Lines (one object per line), as with source_format jsonl. 'auto': decided per file -- a file starting with '[' is one array, a file holding one JSON… _(full docs in schema.json + component README)_ |
| `json_native_types` | `bool` | `false` | dest_format / dest_table, json/jsonl source only. Keep JSON's own types instead of pandas' inference: a string stays a string ('001' stays '001'), an integer stays an integer when other rows have null (nullable Int64), n… _(full docs in schema.json + component README)_ |
| `sheet_name` | `Union[str, int]` | — | dest_format / dest_table, excel source only. Worksheet by name ('Orders') or 0-based position (default: the first sheet). |
| `include_preview_metadata` | `bool` | `false` | dest_format / dest_table only. Add a 'preview' metadata table of the rows written: the first preview_rows rows, or a random sample of a large batch. |
| `preview_rows` | `int` | `25` | include_preview_metadata only. Rows in the preview (default 25). |
| `json_path_mappings` | `List[Dict[str, str]]` | — | dest_format / dest_table, json/jsonl source only: per-column JSON paths, [{path, column}, ...]. Only the mapped columns are read, in this order. A path starting with '$' ("$['Contact']['Email']", '$.id') is read from the… _(full docs in schema.json + component README)_ |
| `collection_reference` | `str` | — | With json_path_mappings: the array iterated for rows, e.g. "$['orders']" -- one row per element. Unset: one row per document (a file holding a top-level array is one document per element). |
| `dest_file_naming` | `str` | `"format_extension"` | dest_format in wildcard mode (preserve / flatten) only: how each output file is named. 'format_extension' (default): the source name with its extension (and any compression extension) replaced by dest_format's, e.g. orde… _(full docs in schema.json + component README)_ |
| `dest_csv_delimiter` | `str` | — | dest_format='csv' only. Column delimiter written (default ','). |
| `dest_csv_quotechar` | `str` | — | dest_format='csv' only. Quote character written (default '"'). |
| `dest_csv_escapechar` | `str` | — | dest_format='csv' only. Escape character written before quote/delimiter characters inside a field (default: quotes are doubled). |
| `dest_csv_quote_all` | `bool` | `false` | dest_format='csv' only. Quote every field, not just the ones that need it. |
| `dest_csv_header` | `bool` | `true` | dest_format='csv' only. Write the header row (default true). |
| `dest_csv_line_terminator` | `str` | — | dest_format='csv' only. Row separator: 'lf', 'crlf' or 'cr', or the literal characters. Unset: the OS default. |
| `dest_null_value` | `str` | — | dest_format='csv' only. Text written for null cells (default: empty). |
| `dest_encoding` | `str` | — | dest_format='csv' only. Text encoding of the written file, e.g. 'utf-8', 'utf-8-sig', 'latin-1' (default utf-8). |
| `dest_json_date_format` | `Literal['epoch', 'iso']` | — | dest_format json/jsonl only. Datetimes as 'epoch' (milliseconds) or 'iso' (ISO-8601 text). Unset: pandas' default. |
| `dest_json_force_ascii` | `bool` | `true` | dest_format json/jsonl only. True (default): non-ASCII characters are written as \u escapes. False: written as UTF-8 text. |
| `dest_json_escape_slashes` | `bool` | `true` | dest_format json/jsonl only. True (default): '/' is written as '\/' (pandas' behaviour). False: '/' is written as-is. |
| `dest_table` | `str` | — | Table destination: load the source file(s) into this database table instead of copying them to dest_url. Each file is read with source_format and the read options; in wildcard mode every matched file's rows go in one loa… _(full docs in schema.json + component README)_ |
| `redshift_iam_role` | `str` | — | table_load_method='redshift_copy' only (required then). ARN of the IAM role attached to the Redshift cluster, used as COPY's IAM_ROLE. |
| `redshift_copy_options` | `str` | — | table_load_method='redshift_copy' only. Extra COPY options appended as written, e.g. "TIMEFORMAT 'auto' MAXERROR 10". |
| `sftp_known_hosts` | `str` | — | sftp:// URLs only. Check the server's host key against a known_hosts file: a path, or 'system' for ~/.ssh/known_hosts. A host missing from the file, or with a different key, fails the run. Unset (default): any host key i… _(full docs in schema.json + component README)_ |
| `verify_manifest` | `Dict[str, Any]` | — | File destinations only. Adds an asset check comparing the copied files with a manifest the sender wrote: a JSON list of {<file_field>: path, <hash_field>: hash} objects. Keys: path (required, the manifest's URL; read wit… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | partition_type='dynamic' only: the DynamicPartitionsDefinition name. |
| `backfill_policy_max_partitions_per_run` | `int` | — | backfill_policy='multi_run' only. Partitions per run (default 1). |
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of running or failing -- nothing is copied, and real downstream dependents sk… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `run_window_only_on` | `List[str]` | — | Calendar days the asset may run on at all: the date (in run_window's timezone) must match at least one entry, else the run skips (not fails). Same vocabulary as run_window_exclude_dates: 'month_start', 'month_end', 'firs… _(full docs in schema.json + component README)_ |
| `run_window_holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with run_window_holiday_calendar's dates they make 'business_day', 'first_business_day' and 'last_business_day' skip holidays, and are what the 'holi… _(full docs in schema.json + component README)_ |
| `run_window_holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |
| `on_window_closed` | `Literal['skip_downstream', 'continue']` | `"skip_downstream"` | What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does to the assets after this one. 'skip_downstream' (default): the asset is not materialized, so Dagster skips every asset that depen… _(full docs in schema.json + component README)_ |
| `resource_gate` | `Dict[str, Any]` | — | Hold units of named counters and shared/exclusive locks of a resource_gate_resource while this step runs (several units, several resources, shared vs exclusive -- what `pool` can't express). {resource_key: resource_gate… _(full docs in schema.json + component README)_ |
| `pool` | `str` | — | Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name). The pool's own slot count is configured at the deployment level (dagster.yaml's concurrency: pools… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## `resource_gate`: several units, several resources, shared or exclusive (opt-in)

`pool` gives a step one slot in one pool. `resource_gate` holds units of named counters and shared /
exclusive locks of a [`resource_gate_resource`](../../../resources/resource_gate_resource/README.md) for
as long as the step runs (Control-M quantitative and control resources). The step waits until everything
it asks for is free, then takes it all at once. A dry run, or a closed run window, takes nothing.

```yaml
  resource_gate:
    resource_key: resource_gate      # default; a ResourceGateResourceComponent with this key
    counters: {db_connections: 3}    # units of declared counters
    locks: {gl_ledger: exclusive}    # shared | exclusive
    timeout_seconds: 3600            # unset: wait forever; past it the step fails
```

## Requirements

```
dagster
fsspec
```

Only for `dest_format` / `dest_table`: `pandas`; `sqlalchemy` (a table via `table_url_env_var` or a resource's
`connection_string`); `pyarrow` (parquet / orc); `fastavro` (avro); `openpyxl` (excel sources).

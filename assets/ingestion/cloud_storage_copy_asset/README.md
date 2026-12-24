# cloud_storage_copy_asset

## Deprecated

Use [`object_store_copy_asset`](../../infrastructure/object_store_copy_asset). It now does everything this component
does for copies: binary copies and moves, `wildcard` / `wildcard_folder` / `recursive` / `wildcard_question_mark`,
`modified_after` / `modified_before`, `copy_behavior` (preserve / flatten / merge, with `flatten_name_conflict` and
`merge_skip_header_rows`), format conversion with the same read and write options, loading a table (append /
replace / fail / upsert), `verify_manifest`, and partitions. It also adds sync, SFTP/FTP, run windows and more.
Existing `cloud_storage_copy_asset` definitions keep working and log a `DeprecationWarning`.

The directory operations are replaced too, and also log the warning:

| cloud_storage_copy_asset | Replacement |
|---|---|
| `file_operation: create_directory`, `source_path`, `fail_if_directory_exists` | object_store_copy_asset: `operation: create_directory`, `dest_url`, `fail_if_directory_exists` |
| `file_operation: delete_directory`, `source_path` | [`fsspec_delete_asset`](../../infrastructure/fsspec_delete_asset): `path`, `recursive: true`, `remove_empty_folders: true`, `remove_root_folder_if_empty: true`, `fail_if_missing: true` |
| `file_operation: delete_directory_contents`, `source_path` | fsspec_delete_asset: `path`, `recursive: true`, `remove_empty_folders: true`, `fail_if_missing: true` (the folder itself is kept) |
| `azure_*_env_var`, `s3_*_env_var` | object_store_copy_asset: `dest_storage_options_env_vars`; fsspec_delete_asset: its own `azure_*_env_var` / `s3_*_env_var` fields |
| `{partition_key}` in `source_path` | object_store_copy_asset: `template_vars: true` |

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: make_landing_folder
  operation: create_directory
  dest_url: abfss://raw@acct.dfs.core.windows.net/landing/today
  fail_if_directory_exists: false
  dest_storage_options_env_vars: {account_name: AZ_ACCOUNT, account_key: AZ_KEY}
```

fsspec_delete_asset deletes the files and then the folders the delete left empty. A folder that held only empty
subfolders (no file) is kept, and on object stores without real folders (S3, GCS, flat Blob storage) a folder
disappears with its last file anyway.

This definition:

```yaml
type: dagster_community_components.CloudStorageCopyAssetComponent
attributes:
  asset_key: copy/orders
  source_path: abfss://raw@acct.dfs.core.windows.net/orders/{partition_key}
  wildcard: "*.csv"
  copy_mode: dataframe
  csv_delimiter: ";"
  sink_table: {resource_key: duckdb, table: orders, schema: raw, mode: upsert_on_match, match: [order_id]}
  delete_source_after_copy: true
  azure_account_name_env_var: AZ_ACCOUNT
  azure_account_key_env_var: AZ_KEY
  partition_type: daily
  partition_start: "2026-01-01"
```

becomes:

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: copy/orders
  source_url: abfss://raw@acct.dfs.core.windows.net/orders/{partition_key}
  template_vars: true                 # {partition_key} is rendered only with template_vars
  wildcard: "*.csv"
  csv_delimiter: ";"
  dest_table: orders
  table_schema: raw
  table_resource_key: duckdb
  table_if_exists: upsert
  table_upsert_keys: [order_id]
  after_transfer: delete
  source_storage_options_env_vars: {account_name: AZ_ACCOUNT, account_key: AZ_KEY}
  partition_type: daily
  partition_start: "2026-01-01"
```

Field-by-field mapping: see "Migrating from `cloud_storage_copy_asset`" in object_store_copy_asset's README. In
short: `sink_path` becomes `dest_url`, `copy_mode: dataframe` + `sink_format` becomes `dest_format`, `sink_*`
becomes `dest_*`, `sink_table` becomes the `dest_table` / `table_*` fields, `copy_mode: move` and
`delete_source_after_copy` become `after_transfer: delete`, `if_exists: fail` becomes `overwrite: false`, and
`if_exists: skip` becomes `mode: sync` with `overwrite: false` and `delete_extra: false`. A
multi-partition dimension written `{site}` becomes `{partition_site}`. The default `group_name` is
`infrastructure`, not `ingestion`; set `group_name` to keep the old one.


A generic "Copy activity" stand-in: moves data from one cloud-storage (or local) path to another, or into a warehouse table -- the same shape as Azure Data Factory's Copy activity's most common pairs (file-to-file across blob/ADLS/S3/GCS, and file-to-database), without being tied to one specific cloud or one specific sink.


## Two modes

- **`copy_mode: binary`** (default) -- a raw byte-stream copy, no parsing at all. Matches ADF's default `Binary` dataset type, which is how most real file-to-file Copy activities actually run: preserve the bytes exactly, no schema, works for any file type. Fast and format-agnostic.
- **`copy_mode: dataframe`** -- reads the source into a DataFrame (same read-side format dispatch as [`file_ingestion`](../file_ingestion): pandas/pyarrow resolve `s3://`/`gs://`/`abfss://`/local paths internally; only Avro needs an explicit `fsspec.open()`) and either writes it back out in a (possibly different) file format, or loads it into a warehouse table via `sink_table`. Use this when the sink format differs from the source, or the sink is a database table.

## Wildcard / recursive copies

Set `wildcard` (e.g. `*.csv`) to copy every file under `source_path` (now treated as a directory) matching the pattern to the same relative path under `sink_path` -- the common "copy everything matching *.csv in this folder" same-format file copy, across blob/ADLS/S3/local. Set `recursive: true` to also match files in subdirectories. With `copy_mode: binary` (the default) this needs a `sink_path`; for format conversion of many files, see [Wildcard in dataframe mode](#wildcard-in-dataframe-mode).

More wildcard options (all optional; leaving them unset copies exactly as before):

- `wildcard_folder` -- a glob for the folders under `source_path` whose files are copied (ADF's `wildcardFolderPath`), e.g. `2026-*` or `region=*/day=*`. Files inside matching folders are matched by `wildcard`, which defaults to `*` when only `wildcard_folder` is set.
- `copy_behavior` -- `preserve` (default) keeps each file's relative path; `flatten` writes every file directly into `sink_path`'s root under its own name (fails if two matched files share a name, unless `flatten_name_conflict: rename`); `merge` concatenates every matched file's bytes, in path order, into the one file `sink_path`. Merge is a plain byte concatenation, so CSVs with header rows keep each file's header -- set `merge_skip_header_rows: true` to keep only the first file's header (the first line of every later file is dropped, and a newline is inserted between files that don't end with one).
- `flatten_name_conflict` -- `fail` (default) or `rename`. With `rename`, every flattened file whose name another matched file shares gets an ADF-style generated unique name, `<stem>_<8 hex chars>.<ext>` (e.g. `data_1a2b3c4d.csv`, `data_9f8e7d6c.csv.gz`). The hex part is a hash of the file's relative path, so reruns produce the same names. Files with a unique name keep it. (ADF itself generates a name for every flattened file; this keeps readable names where it can.)
- `wildcard_question_mark` -- `?` in `wildcard` / `wildcard_folder` matches exactly one character (glob, the default). ADF's `?` matches zero or one, so `file?.csv` also matches `file.csv`; set `wildcard_question_mark: zero_or_one` to get ADF's meaning. `*`, `**` and `[...]` mean the same either way.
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

## Wildcard in dataframe mode

`wildcard` / `wildcard_folder` also work with `copy_mode: dataframe`: every matching file is read (format detected per file when `source_format: auto`) and written in `sink_format`.

- `copy_behavior: preserve` (default) / `flatten` -- one output file per input, at its relative path or in `sink_path`'s root. `sink_file_naming` names each output: `sink_format_extension` (default) swaps the extension, so `orders.csv.gz` becomes `orders.parquet`; `source_name` keeps the source file's name unchanged, as ADF does when the sink dataset names no file; an extension such as `.json` swaps in that extension instead of `sink_format`'s, so `sink_format: jsonl` output is named `orders.json` as ADF names JSON Lines files.
- `copy_behavior: merge` -- every file's rows are concatenated (in path order) and written once to the file `sink_path`, with one header.
- `sink_table` -- every file's rows are loaded into the table in one write (`copy_behavior` must stay `preserve`).

`modified_after` / `modified_before`, `delete_source_after_copy`, `flatten_name_conflict` and `wildcard_question_mark` work as in binary mode. Metadata adds `num_rows` and `outputs` (source -> sink per file, first 500).

```yaml
source_path: abfss://raw@acct.dfs.core.windows.net/exports
wildcard: "*.csv"
recursive: true
copy_mode: dataframe
sink_format: parquet
sink_path: s3://landing/exports      # exports/a/x.csv -> s3://landing/exports/a/x.parquet
```

## Reading CSV in dataframe mode

For a `csv`/`tsv` source with `copy_mode: dataframe`: `csv_delimiter`, `csv_quotechar`, `csv_escapechar`, `header_row` (0-indexed; `null` for no header row), `encoding`, `null_value` (cell text read as null, e.g. `\N`) and `read_as_text` (every column as text, so `001` keeps its leading zeros). `encoding` and `read_as_text` apply to `json`/`jsonl` sources too. Same names as [`adls_to_database_asset`](../adls_to_database_asset).

A file with no header row (`header_row: null`) gets columns named `0, 1, 2, ...`. ADF names them `Prop_0, Prop_1, ...`: set `headerless_column_prefix: Prop_` to get the same names.

## Writing CSV and JSON in dataframe mode

The sink is written with pandas' defaults unless these are set (all optional; unset writes exactly as before):

- `sink_format: csv` -- `sink_csv_delimiter`, `sink_csv_quotechar`, `sink_csv_escapechar`, `sink_csv_quote_all` (quote every field, ADF's `quoteAllText`), `sink_csv_header` (default `true`; ADF's `firstRowAsHeader`), `sink_csv_line_terminator` (`lf`, `crlf` or `cr` -- names that survive YAML; unset is the OS default), `sink_null_value` (text written for null cells, ADF's `nullValue`) and `sink_encoding` (e.g. `utf-8-sig`, `latin-1`).
- `sink_format: json` / `jsonl` -- `sink_json_date_format` (`epoch` milliseconds or `iso`), `sink_json_force_ascii` (default `true`: non-ASCII as `\u` escapes; `false` writes UTF-8 text as ADF does) and `sink_json_escape_slashes` (default `true`: pandas writes `/` as `\/`; `false` writes it as-is, as ADF does).

```yaml
copy_mode: dataframe
source_path: abfss://raw@acct.dfs.core.windows.net/in/orders.txt
source_format: csv
header_row: null
headerless_column_prefix: Prop_
sink_path: abfss://curated@acct.dfs.core.windows.net/out/orders.csv
sink_format: csv
sink_csv_delimiter: "|"
sink_csv_quote_all: true
sink_csv_line_terminator: crlf
sink_null_value: NULL
```

## JSON path mappings (`json_path_mappings`, `collection_reference`)

`copy_mode: dataframe` with a JSON / JSON Lines source: per-column JSON paths, as ADF's Copy activity TabularTranslator maps a JSON source: only the
mapped columns are read, in the order given. `collection_reference` names the array iterated for
rows (one row per element; a document whose array is missing or empty gives no row). A path
starting with `$` is read from the document root; any other path from the current element.
Without `collection_reference` there is one row per document, and a file holding a top-level
array is one document per element. Paths may be written `$['a']['b']`, `$.a.b`, `['a']`, `a.b`
or with an index (`$.items[0].sku`). Objects and arrays are written as their JSON text;
`read_as_text` makes every value text; integers with nulls stay integers (nullable Int64).
Quote each path in YAML (`"['sku']"`): unquoted, YAML itself reads `['sku']` as a list. A quoted
bracket path is safe even though Dagster renders every string attribute as a Jinja native template
(which turns the text `['sku']` into a Python list, `[0]` into `[0]`, `"123"` into `123`): the
component turns those back into the path text before using them.

```yaml
  copy_mode: dataframe
  sink_format: parquet
  json_path_mappings:
    - {path: "$['customer']['id']", column: customer_id}
    - {path: "$['customer']['Contact']['Email']", column: email}
    - {path: "['sku']", column: sku}
    - {path: "['qty']", column: qty}
  collection_reference: "$['orders']"
```

## Move, and directory operations

`copy_mode: move` is a binary copy followed by deleting the source file(s): the same as
`copy_mode: binary` with `delete_source_after_copy: true` (SSIS MoveFile; with `wildcard`,
every matched file is moved once all of them were copied).

### When the destination already exists

`if_exists` (SSIS File System Task `OverwriteDestination`) decides what a file copy or move does
when a destination file is already there:

- `overwrite` (default, unchanged behaviour): replace it.
- `fail`: raise a `FileExistsError` naming the existing destination(s) before writing anything.
  With `wildcard`, every destination is checked first, so one clash means nothing is copied, and
  a move deletes no source file. (`OverwriteDestination: false`.)
- `skip`: leave an existing destination alone (and, for a move, keep its source file), copy the
  rest, and list the skipped destinations in the `skipped_existing` metadata.

`dry_run` with `fail` / `skip` checks the destinations (read-only) and reports them in
`would_fail_existing` / `would_skip_existing` (plus `would_fail`) instead of failing. Applies to
binary copies and moves (single file or wildcard, any `copy_behavior`) and to a single-file
`copy_mode: dataframe` copy to `sink_path`.

```yaml
type: dagster_community_components.CloudStorageCopyAssetComponent
attributes:
  asset_key: files/move_inbound
  source_path: C:\data\inbound
  wildcard: "*.csv"
  sink_path: C:\data\processed
  copy_mode: move
  if_exists: fail
```

`file_operation` acts on the directory `source_path` alone (no sink, no wildcard), as the SSIS
File System Task's directory operations do:

- `create_directory`: creates it with its parents; an existing directory is used unless
  `fail_if_directory_exists: true`.
- `delete_directory`: removes it with everything in it.
- `delete_directory_contents`: empties it and keeps it.

A delete of a missing directory fails. `dry_run` logs the operation and does nothing. Local
paths work as written, Windows ones included (`C:\data\archive`; tested), and so does any
fsspec URI. A UNC path (`\\server\share\in`) goes to fsspec's local filesystem as well; it has
not been run against a real share.

```yaml
type: dagster_community_components.CloudStorageCopyAssetComponent
attributes:
  asset_key: files/archive_dir
  source_path: 'D:\exports\archive\{partition_key}'
  file_operation: create_directory
```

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
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `source_format` | `Literal['auto', 'csv', 'tsv', 'json', 'jsonl', 'parquet', '…` | `"auto"` | copy_mode='dataframe' only. 'auto' detects from source_path's extension. |
| `read_as_text` | `bool` | `false` | copy_mode='dataframe', csv/tsv/json/jsonl source only. Read every column as text (no type inference), so values like '001' keep their leading zeros and 'NA' stays the string 'NA' (null_value still becomes null). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `wildcard` | `str` | — | Glob pattern (e.g. '*.csv') matched under source_path, which is then treated as a directory. copy_mode='binary': every matching file is binary-copied to the same relative path under sink_path -- the common 'copy everythi… _(full docs in schema.json + component README)_ |
| `recursive` | `bool` | `false` | wildcard only. Match files in subdirectories under source_path too (equivalent to a '**/' prefix on wildcard). |
| `wildcard_folder` | `str` | — | Glob pattern for the FOLDERS under source_path whose files are copied (e.g. '2026-*' or 'region=*/day=*'), ADF's wildcardFolderPath. Files inside matching folders are matched by `wildcard` (default '*' when only wildcard… _(full docs in schema.json + component README)_ |
| `wildcard_question_mark` | `Literal['exactly_one', 'zero_or_one']` | `"exactly_one"` | wildcard / wildcard_folder only. What '?' matches: 'exactly_one' (default, glob's meaning) or 'zero_or_one' -- ADF's wildcard meaning, so 'file?.csv' matches file.csv as well as file1.csv. |
| `copy_behavior` | `Literal['preserve', 'flatten', 'merge']` | `"preserve"` | wildcard mode only. 'preserve' (default): each file lands at the same relative path under sink_path. 'flatten': every file lands directly in sink_path's root under its own file name (two matched files sharing a name fail… _(full docs in schema.json + component README)_ |
| `flatten_name_conflict` | `Literal['fail', 'rename']` | `"fail"` | copy_behavior='flatten' only. 'fail' (default): fail when two matched files share a file name. 'rename': every file sharing a name gets an ADF-style generated unique name, '<stem>_<8 hex chars of a hash of its relative p… _(full docs in schema.json + component README)_ |
| `merge_skip_header_rows` | `bool` | `false` | copy_behavior='merge' only. True: header-aware merge for CSV-like text files -- keep the first file's header row, drop the first line of every later file, and insert a newline between files when a file doesn't end with o… _(full docs in schema.json + component README)_ |
| `modified_after` | `str` | — | wildcard mode only. Copy only files last modified at or after this ISO-8601 date/datetime (naive = UTC), ADF's modifiedDatetimeStart. |
| `modified_before` | `str` | — | wildcard mode only. Copy only files last modified before this ISO-8601 date/datetime (naive = UTC, exclusive), ADF's modifiedDatetimeEnd. |
| `if_exists` | `Literal['overwrite', 'fail', 'skip']` | `"overwrite"` | What a file copy / move does when a destination file already exists (SSIS File System Task OverwriteDestination). 'overwrite' (default, as before): replace it. 'fail': raise an error naming the existi… _(full docs in schema.json + component README)_ |
| `delete_source_after_copy` | `bool` | `false` | Delete the source file(s) once the copy succeeded (ADF's deleteFilesAfterCompletion). In wildcard mode every copied file is deleted after ALL of them were copied; files filtered out are kept. |
| `file_operation` | `Literal['copy', 'create_directory', 'delete_directory', 'de…` | `"copy"` | 'copy' (default): copy (or move) source_path to the sink, as before. The other operations act on the directory source_path alone and need no sink (SSIS File System Task): 'create_directory' creates it with its parents (a… _(full docs in schema.json + component README)_ |
| `fail_if_directory_exists` | `bool` | `false` | file_operation='create_directory' only: fail when the directory already exists (SSIS UseDirectoryIfExists=false). |
| `json_path_mappings` | `List[Dict[str, str]]` | — | copy_mode='dataframe', JSON / JSON Lines sources only: per-column JSON paths, [{path, column}, ...] (ADF's TabularTranslator mappings). Only the mapped columns are read, in this order. A path starting with '$' ("$['Conta… _(full docs in schema.json + component README)_ |
| `collection_reference` | `str` | — | With json_path_mappings: the array iterated for rows (ADF's collectionReference, e.g. "$['orders']"): one row per element, a document whose array is missing or empty gives no row. Unset: one row per document (a file hold… _(full docs in schema.json + component README)_ |
| `copy_mode` | `Literal['binary', 'dataframe', 'move']` | `"binary"` | 'move': a binary copy, then the source file(s) are deleted (the same as copy_mode='binary' with delete_source_after_copy=true; SSIS MoveFile). 'binary' (default): a raw byte-stream copy, no parsing -- matches ADF's defau… _(full docs in schema.json + component README)_ |
| `sink_path` | `str` | — | File sink: fsspec URI ('{partition_key}' templated). Exactly one of sink_path / sink_table must be set. |
| `sink_format` | `Literal['csv', 'jsonl', 'json', 'parquet', 'avro', 'orc']` | — | copy_mode='dataframe' + sink_path only (required then). Ignored for copy_mode='binary' -- bytes are written verbatim, no re-serialization. 'avro' needs fastavro (schema inferred from the DataFrame, every field nullable)… _(full docs in schema.json + component README)_ |
| `sink_compression` | `str` | — | copy_mode='dataframe' + sink_path only. e.g. 'gzip', 'snappy' (parquet), 'deflate'/'snappy' (avro codec), 'zstd'/'snappy' (orc). |
| `sink_file_naming` | `str` | `"sink_format_extension"` | copy_mode='dataframe' + wildcard (preserve / flatten) only: how each output file is named. 'sink_format_extension' (default): the source file's name with its extension (and any compression extension) replaced by sink_for… _(full docs in schema.json + component README)_ |
| `sink_csv_delimiter` | `str` | — | copy_mode='dataframe', sink_format='csv' only. Column delimiter written (default ','). |
| `sink_csv_quotechar` | `str` | — | copy_mode='dataframe', sink_format='csv' only. Quote character written (default '"'). |
| `sink_csv_escapechar` | `str` | — | copy_mode='dataframe', sink_format='csv' only. Escape character written before quote/delimiter characters inside a field (default: quotes are doubled). |
| `sink_csv_quote_all` | `bool` | `false` | copy_mode='dataframe', sink_format='csv' only. Quote every field, not just the ones that need it (ADF's quoteAllText). |
| `sink_csv_header` | `bool` | `true` | copy_mode='dataframe', sink_format='csv' only. Write the header row (ADF's firstRowAsHeader). Default true. |
| `sink_csv_line_terminator` | `str` | — | copy_mode='dataframe', sink_format='csv' only. Row separator: 'lf', 'crlf' or 'cr' (names that survive YAML), or the literal characters. Unset: the OS default, as before. |
| `sink_null_value` | `str` | — | copy_mode='dataframe', sink_format='csv' only. Text written for null cells (default: empty), ADF's nullValue. |
| `sink_encoding` | `str` | — | copy_mode='dataframe', sink_format='csv' only. Text encoding of the written file, e.g. 'utf-8', 'utf-8-sig', 'latin-1' (default utf-8). |
| `sink_json_date_format` | `Literal['epoch', 'iso']` | — | copy_mode='dataframe', sink_format json/jsonl only. How datetimes are written: 'epoch' (milliseconds) or 'iso' (ISO-8601 strings). Unset: pandas' default, as before. |
| `sink_json_force_ascii` | `bool` | `true` | copy_mode='dataframe', sink_format json/jsonl only. True (default, as before): non-ASCII characters are written as \u escapes. False: written as UTF-8 text, as ADF does. |
| `sink_json_escape_slashes` | `bool` | `true` | copy_mode='dataframe', sink_format json/jsonl only. True (default, as before): '/' is written as '\/' (pandas' behaviour). False: '/' is written as-is, as ADF does. |
| `csv_delimiter` | `str` | — | copy_mode='dataframe', csv/tsv source only. Column delimiter (default ',' for csv, tab for tsv). |
| `csv_quotechar` | `str` | — | copy_mode='dataframe', csv/tsv source only. Quote character (pandas default '"' when unset). |
| `csv_escapechar` | `str` | — | copy_mode='dataframe', csv/tsv source only. Escape character for quote/delimiter characters inside a field. |
| `header_row` | `int` | `0` | copy_mode='dataframe', csv/tsv source only. Row number holding the column names (0-indexed, default 0); null for no header row (columns come out named 0, 1, 2, ..., or per headerless_column_prefix). Same name/semantics a… _(full docs in schema.json + component README)_ |
| `headerless_column_prefix` | `str` | — | copy_mode='dataframe', csv/tsv source with header_row: null only. Name the columns '<prefix>0', '<prefix>1', ... instead of 0, 1, ...; 'Prop_' gives ADF's names for a headerless file (Prop_0, Prop_1, ...). |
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

# ObjectStoreCopyAsset

Copy, upload or sync files between any two [fsspec](https://filesystem-spec.readthedocs.io/) URLs as a Dagster asset — the same store or two different ones (`s3://`, `gs://`, `az://`/`abfs://`, `file://`/a plain local path, or a read-only `https://` source).

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: archive_report_to_gcs
  source_url: "s3://my-bucket/inbox/report.csv"
  dest_url: "gs://my-other-bucket/archive/report.csv"
```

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
| `source_url` | `str` | Source as any fsspec URL, e.g. 's3://bucket/key', 'gs://bucket/key', 'az://container/key', 'https://host/path', or a plain local path. |
| `dest_url` | `str` | Destination as any fsspec URL. The destination filesystem must support writing (an http(s):// destination will fail at copy time -- fsspec's HTTP filesystem is read-only). |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `timeout_seconds` | `float` | — | Kill the wait and fail the run if the copy hasn't finished after this many seconds. Enforced via a background-thread wrapper -- the underlying copy may continue running past the deadline (Python threads can't be forcibly… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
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

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `source_storage_options` | `Dict[str, Any]` | — | Extra fsspec storage_options for the SOURCE url (credentials, endpoint_url, nested client_kwargs -- e.g. a MinIO-style S3-compatible override). A bare region_name is mapped into client_kwargs.region_name automatically. |
| `source_storage_options_env_vars` | `Dict[str, str]` | — | Credentials for the SOURCE without putting them in YAML: maps an fsspec storage_option key to the NAME of the env var holding its value, e.g. {'password': 'SFTP_PASSWORD'} or {'key': 'AWS_ACCESS_KEY_ID', 'secret': 'AWS_S… _(full docs in schema.json + component README)_ |
| `mode` | `Literal['copy', 'sync']` | `"copy"` | 'copy' (default): copy every matched file, as before. 'sync': make the destination match the source -- a destination file that already has the same size and MD5 checksum is skipped (the checksum comes from the store's li… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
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
| `compression` | `Literal['gzip', 'bz2', 'xz']` | — | Compress each file while writing it to the destination: 'gzip', 'bz2' or 'xz'. The destination name is used as written (in wildcard mode each file keeps its relative name), so put the extension in dest_url yourself. On S… _(full docs in schema.json + component README)_ |
| `dest_write_options` | `Dict[str, Any]` | — | Extra keyword arguments for opening each destination file for writing (the destination filesystem's open(path, 'wb', **options)). Per-object settings go here: on S3 (s3fs) a canned ACL ({acl: bucket-owner-full-control})… _(full docs in schema.json + component README)_ |
| `chunk_size_bytes` | `int` | `8 * 1024 * 1024` | Streaming copy chunk size (default 8 MiB). The whole object is never buffered in memory regardless of its size. |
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

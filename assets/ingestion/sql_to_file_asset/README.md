# sql_to_file_asset

Run a SQL query against a registered warehouse/database resource (or a raw connection URL env
var) and write the result set to a file -- local path or an fsspec URI (`s3://`, `gs://`,
`abfss://...`/`abfs://...`/`az://...`). The reverse direction of
[`adls_to_database_asset`](../adls_to_database_asset) / [`cloud_storage_copy_asset`](../cloud_storage_copy_asset)'s
`sink_table`: a Copy activity whose **sink is a file, not a table**.

Nothing here is invented fresh -- three established conventions already in this repo, combined:

- **SQL source dispatch** (`resource_key` -- `.get_engine()`/`.get_connection()`/`.get_client()` --
  OR `database_url_env_var`) is the same shape as `transforms/data_masking`'s own
  `_ingest_warehouse_query` helper.
- **File-sink writing** (fsspec URI + Azure credential env vars) is the same shape as
  `cloud_storage_copy_asset`'s own `_write_dataframe`/`_azure_storage_options`.
- **`run_window` / `pool` / `dry_run` / retry policy / partitioning** are the same shape as
  `sql_asset`'s.

## Example

```yaml
type: dagster_community_components.SqlToFileAssetComponent
attributes:
  asset_key: exports/daily_orders
  resource_key: snowflake_resource
  query: "SELECT * FROM orders WHERE order_date = CURRENT_DATE - 1"
  sink_path: s3://exports-bucket/orders/{partition_key}.parquet
  sink_format: parquet
  partition_type: daily
  partition_start: "2024-01-01"
```

`sink_path` supports `{partition_key}` templating, same convention as every other partitioned
file sink in this repo. `sink_format` is one of `csv` / `jsonl` / `json` / `parquet`.

## Connection: `resource_key` vs `database_url_env_var`

Set exactly one (unless `dry_run` is true, which needs neither):

- `resource_key`: a registered resource exposing `.get_engine()` (SQLAlchemy engine),
  `.get_connection()` (DBAPI connection), or `.get_client()` (vendor client -- BigQuery's
  `.query(sql).to_dataframe()`, Redshift's `.execute_query(sql, fetch_results=True,
  cursor_factory=RealDictCursor)`). Covers `duckdb_resource`, `snowflake_resource`,
  `postgres_resource`, and any other resource already registered project-wide in this shape.
- `database_url_env_var`: env var holding a SQLAlchemy URL, read at run time via a bare
  `create_engine(url)` -- bypasses Dagster's resource system entirely, so this asset's
  definitions always load cleanly even if the resource isn't wired up yet.

## Azure credentials

`azure_account_name_env_var` / `azure_account_key_env_var` / `azure_connection_string_env_var`
are only consulted when `sink_path` uses an `abfs://`/`abfss://`/`az://` scheme. Leave them unset
and Azure falls back to `adlfs`'s own ambient credential discovery, same as S3/GCS already do via
their own SDKs' default credential chains.

Besides the account key / connection string, an Azure sink also takes a SAS token
(`azure_sas_token_env_var`) or a service principal (`azure_tenant_id_env_var` +
`azure_client_id_env_var` + `azure_client_secret_env_var`), passed to adlfs as storage options.

## File options, `query_params`, `column_mapping`

```yaml
query: "SELECT id, name, created FROM orders WHERE created >= :d"
query_params: {d: "2026-01-01"}          # SQLAlchemy text() binds, any driver
column_mapping: {id: order_id, name: customer}   # only mapped columns, renamed, in this order
sink_format: csv
csv_delimiter: "|"
csv_header: false
csv_null_value: "\\N"
csv_line_terminator: lf                 # lf | crlf | cr
nullable_integers: true                 # INT column with NULLs -> 5, not 5.0
```

CSV options (`csv_delimiter`, `csv_quotechar`, `csv_escapechar`, `csv_header`, `csv_encoding`,
`csv_line_terminator`, `csv_null_value`) map to pandas `to_csv`; unset keeps today's output.
`json_date_format: iso` writes ISO-8601 dates for `json` (ADF arrayOfObjects) and `jsonl`
(setOfObjects). `query_params` runs through SQLAlchemy `text()` for `database_url_env_var` and
`.get_engine()` resources; a `.get_connection()` resource gets them in the driver's own
paramstyle; `.get_client()` resources don't support them.

`csv_line_terminator` takes `lf`, `crlf` or `cr` in defs.yaml. A double-quoted `"\n"` is
whitespace to YAML, and Dagster resolves a whitespace-only string to null before the component sees
it, so the file got the OS separator. The escape text `'\r\n'` (single quotes) also works.

`nullable_integers: true` keeps an integer column that holds NULLs as integers (pandas nullable
`Int64`): CSV and JSON write `5`, not `5.0`, and Parquet gets an int64 column instead of a double.
Default `false` keeps `pandas.read_sql`'s float64.

`preserve_decimals: true` keeps DECIMAL/NUMERIC/MONEY values exactly as the database returns them:
`10.50` stays `10.50` in CSV, is written as the number literal `10.50` in JSON/JSON Lines, and becomes
a decimal column in Parquet. Default `false` keeps pandas' float conversion (`10.5`).

`csv_datetime_format: str` writes each datetime value on its own, as Python's `str(value)`:
`2024-01-02 03:04:05` stays `2024-01-02 03:04:05` next to `2024-01-02 03:04:05.500000`, as a
`csv.writer` copy writes them. Unset, pandas formats the whole column at its finest precision
(`03:04:05.000`, `03:04:05.500`). Any other value is a strftime pattern applied per value. NULLs
still get `csv_null_value`.

`json_force_ascii: false` writes non-ASCII characters as UTF-8 text, not `\u` escapes, and
`json_escape_slashes: false` writes `/` as-is, not `\/`. ADF writes JSON both ways. Both default to
`true`, which keeps pandas' output.

## `run_window` / `pool` / `dry_run`

Same conventions as `sql_asset`/`task_chain_asset`: `run_window` skips cleanly outside a
configured time window (e.g. don't run a heavy export during business hours), `pool` caps
concurrent exports via Dagster's named concurrency pools, and `dry_run` logs the query and
resolved `sink_path` without opening a connection or writing anything. To share one `run_window`
value across several assets instead of repeating the same literal string in each component
instance, see `task_chain_asset`'s README ("Sharing one `run_window` across several assets") for a
`template_vars_module` example.

For calendar days (month-end, last business day, holidays), use `run_window_only_on`, `run_window_holidays` and `run_window_holiday_calendar`. They work the same as in `task_chain_asset`; see its README section "Calendar rules: `run_window_only_on`, holidays, business days".

## `on_window_closed`: what a closed run window does to the assets after this one

By default (`on_window_closed: skip_downstream`) an asset whose run window is closed (`run_window`,
`run_window_only_on`, the exclude dates or holidays) does nothing and is **not materialized**, so
Dagster skips every asset that depends on it in the same run. `on_window_closed: continue` keeps the
chain going, as RunMyJobs does when a step's time window is closed: the asset still does no work,
but it **materializes**, with metadata `skipped: true`, `skip_reason: window_closed` and `run_window`
(plus `run_window_only_on` when set), so the assets after it run.

```yaml
attributes:
  run_window: "00:00-24:00 UTC"
  run_window_only_on: [month_end]
  on_window_closed: continue
```

Before 0.10.230 this component's closed-window path returned `None` from a plain asset, which Dagster records as a materialization (no metadata), so downstream assets ran even though `run_window` was documented to skip them. With a window configured the output is now optional, so `skip_downstream` (the default) really skips; set `continue` to keep the chain going, now with the `skipped` metadata.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_key` | `str` | Dagster asset key (e.g. 'exports/daily_orders'). |
| `query` | `str` | SQL query. Result set becomes the output file's rows. |
| `sink_path` | `str` | fsspec URI (s3://, gs://, abfss://..., or a local/plain path) to write the query result to. '{partition_key}' is templated when partitioned. |
| `sink_format` | `str` | File format: 'csv' \| 'jsonl' \| 'json' \| 'parquet'. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Key of a registered resource exposing .get_engine() (SQLAlchemy), .get_connection() (DBAPI), or .get_client() (vendor client, e.g. BigQuery/Redshift). Set this OR database_url_env_var (unless dry_run is True, which needs neither). |
| `database_url_env_var` | `str` | — | Env var with a SQLAlchemy database URL, read at run time. Set this OR resource_key (unless dry_run). |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"ingestion"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for lineage. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. Auto-includes 'sql' if empty. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'cron' / 'static' / 'dynamic' / None for unpartitioned. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. e.g. '0 0 * * 1-5' for weekdays only. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | 0 (default): a time-based partition set only ever holds COMPLETED windows. 1: include the current, in-progress window. |
| `partition_timezone` | `str` | — | IANA timezone for the underlying partitions definition (defaults to UTC). |
| `partition_start` | `str` | — | Partition start date in ISO format. Required for time-based partition types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static partitioning. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `sink_compression` | `str` | — | e.g. 'gzip', 'snappy' (parquet). |
| `azure_account_name_env_var` | `str` | — | Only used when sink_path is an abfs://.../abfss://... URI. |
| `azure_account_key_env_var` | `str` | — | Only used when sink_path is an abfs://.../abfss://... URI (ignored if azure_connection_string_env_var is also set). |
| `azure_connection_string_env_var` | `str` | — | Only used when sink_path is an abfs://.../abfss://... URI. Takes precedence over azure_account_key_env_var. |
| `azure_sas_token_env_var` | `str` | — | Env var holding an Azure Storage SAS token (with or without the leading '?'). Only used when sink_path is an abfs://.../abfss://.../az://... URI. |
| `azure_tenant_id_env_var` | `str` | — | Service-principal auth: env var holding the Azure AD tenant id. Use with azure_client_id_env_var + azure_client_secret_env_var. Only used for abfs://.../abfss://.../az://... URIs. |
| `azure_client_id_env_var` | `str` | — | Service-principal auth: env var holding the app (client) id. Only used for abfs://.../abfss://.../az://... URIs. |
| `azure_client_secret_env_var` | `str` | — | Service-principal auth: env var holding the client secret. Only used for abfs://.../abfss://.../az://... URIs. |
| `query_params` | `Dict[str, Any]` | — | Bind parameters for the query, e.g. {d: '2026-01-01'} with 'WHERE created >= :d'. With database_url_env_var or a .get_engine() resource the query runs through SQLAlchemy text(), so ':name' placeholders work on every driv… _(full docs in schema.json + component README)_ |
| `nullable_integers` | `bool` | `false` | Keep an integer column that holds NULLs as integers (pandas nullable Int64: CSV/JSON write 5, not 5.0; Parquet writes an int64 column) instead of pandas' float64. Applies to database_url_env_var, .get_engine(), .get_conn… _(full docs in schema.json + component README)_ |
| `column_mapping` | `Dict[str, str]` | — | ADF-style column mapping {source_column: sink_column}. Only mapped columns are written, in this order, renamed. A mapped source column missing from the result fails the run. Unset (default): every column written as-is. |
| `csv_delimiter` | `str` | — | sink_format 'csv' only: field delimiter (default ','). |
| `csv_quotechar` | `str` | — | sink_format 'csv' only: quote character (default '"'). |
| `csv_escapechar` | `str` | — | sink_format 'csv' only: escape character (default none). |
| `csv_header` | `bool` | `true` | sink_format 'csv' only: write the header row (default True). |
| `csv_encoding` | `str` | — | sink_format 'csv' only: file encoding, e.g. 'utf-8-sig', 'latin-1' (default utf-8). |
| `csv_line_terminator` | `str` | — | sink_format 'csv' only: line terminator. In defs.yaml use 'lf' (\n), 'crlf' (\r\n) or 'cr' (\r): a double-quoted "\n" in YAML is whitespace, which Dagster drops before the component sees it. The escape text '\n' / '\r\n'… _(full docs in schema.json + component README)_ |
| `csv_null_value` | `str` | — | sink_format 'csv' only: text written for nulls, e.g. '\N' (default empty string). |
| `csv_datetime_format` | `str` | — | sink_format 'csv' only: 'str' writes each datetime value as Python's str(value) ('03:04:05' stays '03:04:05' next to '03:04:05.500000'); any other text is a strftime pattern applied per value. Unset: pandas' column-wide format. |
| `json_date_format` | `str` | — | sink_format 'json'/'jsonl' only: 'iso' writes dates/timestamps as ISO-8601 strings; 'epoch' as epoch milliseconds (pandas' default, used when unset). sink_format 'json' is ADF's arrayOfObjects pattern, 'jsonl' its setOfObjects. |
| `json_force_ascii` | `bool` | `true` | sink_format 'json'/'jsonl' only. True (default, as before): non-ASCII characters are written as \u escapes. False: written as UTF-8 text, as ADF does. |
| `json_escape_slashes` | `bool` | `true` | sink_format 'json'/'jsonl' only. True (default, as before): '/' is written as '\/' (pandas' behaviour). False: '/' is written as-is, as ADF does. |
| `preserve_decimals` | `bool` | `false` | Keep DECIMAL/NUMERIC/MONEY values exactly as the database returns them (10.50 stays 10.50) instead of converting them to float (10.5). CSV writes the exact text, JSON/JSON Lines the exact number literal, Parquet a decima… _(full docs in schema.json + component README)_ |
| `dry_run` | `bool` | `false` | Log the query and resolved sink_path and skip actually running it -- no resource is looked up, no connection opened, nothing written. |
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of running or failing -- no query runs, no file is written, and real downstre… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `run_window_only_on` | `List[str]` | — | Calendar days the asset may run on at all: the date (in run_window's timezone) must match at least one entry, else the run skips (not fails). Same vocabulary as run_window_exclude_dates: 'month_start', 'month_end', 'firs… _(full docs in schema.json + component README)_ |
| `run_window_holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with run_window_holiday_calendar's dates they make 'business_day', 'first_business_day' and 'last_business_day' skip holidays, and are what the 'holi… _(full docs in schema.json + component README)_ |
| `run_window_holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |
| `pool` | `str` | — | Dagster's native named concurrency pool -- a cap on concurrent exports sharing the same pool name. The pool's own slot count is configured at the deployment level, not here. |
| `on_window_closed` | `Literal['skip_downstream', 'continue']` | `"skip_downstream"` | What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does to the assets after this one. 'skip_downstream' (default): the asset is not materialized, so Dagster skips every asset that depen… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition when partition_type='dynamic'. |

[//]: # (FIELDS:END)

## Requirements

```
dagster
pandas>=1.5.0
pydantic
sqlalchemy
```

Plus whichever `sink_path` scheme you actually use: `s3fs` (`s3://`), `gcsfs` (`gs://`), `adlfs`
(`abfs://`/`abfss://`/`az://`). `sink_format: parquet` additionally needs `pyarrow`.

## Companion components

- [`adls_to_database_asset`](../adls_to_database_asset) / [`cloud_storage_copy_asset`](../cloud_storage_copy_asset) -- the reverse direction: file (or table) into a cloud-storage file/table.
- [`sql_asset`](../../data-warehouse/sql_asset) -- run SQL with no result-set output (DDL, side-effecting statements).
- [`file_ingestion`](../file_ingestion) -- read a file into a DataFrame asset (no SQL source, no file sink).

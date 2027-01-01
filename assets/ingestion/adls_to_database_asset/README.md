# ADLS to Database

## Deprecated

Use [`object_store_copy_asset`](../../infrastructure/object_store_copy_asset). It reads the file with the same read
options and loads it into the table, and it takes the file a storage monitor sensor names in the run config.
Existing `adls_to_database_asset` definitions keep working and log a `DeprecationWarning`.

This definition:

```yaml
type: dagster_community_components.ADLSToDatabaseAssetComponent
attributes:
  asset_name: adls_orders_ingest
  azure_account_name_env_var: AZURE_STORAGE_ACCOUNT_NAME
  azure_sas_token_env_var: AZURE_STORAGE_SAS_TOKEN
  container_name: raw
  blob_name: orders
  wildcard: "*.json"
  database_url_env_var: DATABASE_URL
  table_name: raw_orders
  file_format: json
  json_lines: auto
  read_as_text: true
```

becomes:

```yaml
type: dagster_community_components.ObjectStoreCopyAssetComponent
attributes:
  asset_name: adls_orders_ingest
  source_url: "az://raw/orders"
  wildcard: "*.json"
  source_storage_options_env_vars: {account_name: AZURE_STORAGE_ACCOUNT_NAME, sas_token: AZURE_STORAGE_SAS_TOKEN}
  table_url_env_var: DATABASE_URL
  dest_table: raw_orders
  source_format: json
  json_lines: auto
  read_as_text: true
```

| adls_to_database_asset | object_store_copy_asset |
|---|---|
| `container_name` + `blob_name` | `source_url: az://<container>/<blob>` (account in the storage options) or `abfss://<container>@<account>.dfs.core.windows.net/<blob>` |
| `connection_string_env_var` | `source_storage_options_env_vars: {connection_string: <VAR>}` |
| `azure_account_name_env_var` + `azure_account_key_env_var` | `source_storage_options_env_vars: {account_name: <VAR>, account_key: <VAR>}` |
| `azure_account_name_env_var` + `azure_sas_token_env_var` | `source_storage_options_env_vars: {account_name: <VAR>, sas_token: <VAR>}` |
| `azure_account_url_env_var` (an account URL with a SAS token in its query string) | split it: the account name and the query string (the SAS token) in two env vars, mapped to `account_name` and `sas_token`; or one env var holding `BlobEndpoint=https://<account>.blob.core.windows.net/;SharedAccessSignature=<token>`, mapped to `connection_string` |
| `database_url` / `database_url_env_var` / `resource_key` | `table_url_env_var` / `table_url_env_var` / `table_resource_key` |
| `table_name` (with `{partition_key}`), `schema_name`, `if_exists` | `dest_table` (with `template_vars: true`), `table_schema`, `table_if_exists` |
| `file_format` | `source_format` |
| `compression` (`gzip`, ..., `infer`) | `source_compression` (unset detects it from the extension, like `infer`) |
| `column_mapping` | `table_column_mapping` |
| `pre_copy_script` | `table_pre_sql` |
| `json_lines`, `json_native_types`, `json_path_mappings`, `collection_reference`, `sheet_name`, `row_delimiter`, `read_as_text`, `null_value`, `encoding`, `dtype_mapping`, `csv_*`, `header_row` | same names (`dtype_mapping` also takes a mapping) |
| `partition_type: none` / `partition_start_date` | unset / `partition_start` |
| `partition_type: multi` + `partition_values` | `partition_dimensions` (a daily and a static dimension) |
| `dry_run`, `include_preview_metadata`, `preview_rows`, `column_lineage`, `backfill_policy`, partitions | same names |

Differences: with `file_format: auto`, a blob with an unknown extension was read as csv here; object_store_copy_asset
fails, so set `source_format`. The automatic restore of zero-padded columns after `null_value` is not there: use
`read_as_text` or pin the column in `dtype_mapping`. A wildcard `dry_run` lists the blobs (it needs storage access).
`partition_date_column` did nothing here; in object_store_copy_asset it keeps only the partition's rows.

**adls_monitor**: point the sensor's job at the new asset and set `target_op_name` to the asset's op name
(`asset_name`, with `/` as `__`). Its run config (`{container_name, blob_name, blob_size}`) names the file; the
container and path replace those of `source_url`, and the account stays. A `run_config_template` can also send
`{source_url: "abfss://{container}@{storage_account}.dfs.core.windows.net/{file_path}"}`.

Read a file from Azure Data Lake Storage and write it to a database table. Two ways to tell it which blob to read:

## Pattern 1 — triggered by a sensor, via `run_config`

```
adls_monitor  →  [Dagster job]  →  adls_to_database_asset
```
`adls_monitor` (or any other sensor) passes `container_name`/`blob_name` through `run_config`'s op config.

## Pattern 2 — static, no sensor needed

Set `container_name` and `blob_name` directly on the component. No `run_config` is required at all -- this is for a pipeline with a known, fixed source location (e.g. a converter-generated static Copy activity), not a file-arrival trigger. A `run_config` value, when one IS given, still takes precedence over the static fields -- they're a fallback, not a conflicting source, so Pattern 1 keeps working unchanged if you add static fields later.

### Wildcard -- copy every matching blob into one table

Set `wildcard` (e.g. `*.csv`) to treat `blob_name` as a directory prefix and load every blob under it matching the pattern into `table_name` (all matches go into the same table -- `table_name` isn't templated per-match). Set `recursive: true` to also match blobs in "subdirectories" (blob names containing `/`). Requires `container_name` and `blob_name` to both be set statically (wildcard mode has no run_config path).

## Authentication

Four options -- a full pre-authenticated account URL, a connection string, an account name + key pair, or an account name + SAS token pair:

```yaml
azure_account_url_env_var: AZURE_STORAGE_ACCOUNT_URL
```

```yaml
connection_string_env_var: AZURE_STORAGE_CONNECTION_STRING
```

```yaml
azure_account_name_env_var: AZURE_STORAGE_ACCOUNT_NAME
azure_account_key_env_var: AZURE_STORAGE_ACCOUNT_KEY
```

```yaml
azure_account_name_env_var: AZURE_STORAGE_ACCOUNT_NAME
azure_sas_token_env_var: AZURE_STORAGE_SAS_TOKEN
```

**Which to use:** `azure_account_url_env_var` is for a single, fully pre-authenticated URL -- the whole `https://<account>.blob.core.windows.net/?sv=...&sig=...` string (SAS token included in the query string), exactly what the Azure Portal's "Generate SAS" blade or `az storage account generate-sas` hands back, with nothing else to configure. `connection_string_env_var` is simplest when you already have one (e.g. from the Azure Portal's "Access keys" blade) and don't need to scope access down. `azure_account_key_env_var` grants full account access and never expires on its own -- prefer it only when the key is already how the rest of your infrastructure authenticates to this account. `azure_sas_token_env_var` is the better fit for least-privilege/time-boxed access (e.g. a token scoped to one container, with read-only permissions and an expiry) -- generate one in the Azure Portal or via `az storage container generate-sas` and hand this component only that token, never the account's full key.

Precedence when more than one resolves: `azure_account_url_env_var` > `connection_string_env_var` > `azure_sas_token_env_var` > `azure_account_key_env_var`. Exactly one shape must resolve -- `azure_account_url_env_var` alone, `connection_string_env_var` alone, or `azure_account_name_env_var` paired with either of the key/SAS-token fields.

**Not an fsspec/adlfs URI.** `azure_account_url_env_var` is built on `azure-storage-blob`'s own `BlobServiceClient(account_url=..., credential=None)`, which genuinely parses a SAS token straight out of the URL's query string (confirmed live against the installed SDK) -- it is NOT the `az://`/`abfs://` fsspec protocol that `adlfs` registers. Checked the installed `adlfs` package directly: its real fsspec URIs never carry credentials in the URL itself (`account_key`/`sas_token`/`connection_string` are always separate `storage_options`, not part of the URI), and this component doesn't use fsspec/adlfs at all -- so there is no `az://account:key@container/path`-shaped field here, because no such thing exists in either library.

## JSON Lines and Excel files

- `json_lines: true` with `file_format: json` reads JSON Lines (one object per line, `.jsonl`/`.ndjson`) instead of one JSON array.
- `json_lines: auto` decides per file from its content, as ADF reads setOfObjects and arrayOfObjects files alike: a file starting with `[` is one array, a file holding a single JSON object is one row, anything else is JSON Lines. Use it when a wildcard matches both kinds. Works with compression and `json_native_types`.
- `file_format: excel` (or `auto` with a `.xlsx`/`.xls` blob) reads a workbook; `sheet_name` picks the worksheet by name or 0-based position (default: the first sheet). `header_row`, `read_as_text`, `null_value` and `dtype_mapping` apply. Needs `openpyxl` for `.xlsx`.
  With `read_as_text`, Excel text such as `NA` or `null` stays text (`keep_default_na=False`, as for CSV); empty cells and `null_value` matches stay null.
- `json_native_types: true` with `file_format: json` keeps JSON's own types instead of `pandas.read_json`'s guesses: `"001"` stays text (not `1`), an integer stays an integer when other rows have null or lack the key (not `2.0`), floats stay floats. Nested objects become `parent.child` columns (as `json_normalize` does), lists are written as JSON text. With `read_as_text`, each value is the text JSON wrote (`3` -> `'3'`, not `'3.0'`). Default `false`: `pandas.read_json`, as before.

## JSON path mappings (`json_path_mappings`, `collection_reference`)

Per-column JSON paths, as ADF's Copy activity TabularTranslator maps a JSON source: only the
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
  file_format: json
  json_path_mappings:
    - {path: "$['customer']['id']", column: customer_id}
    - {path: "$['customer']['Contact']['Email']", column: email}
    - {path: "['sku']", column: sku}
    - {path: "['qty']", column: qty}
  collection_reference: "$['orders']"
```

## Reading text-heavy, oddly-encoded, or compressed files

- `read_as_text: true` -- read every column (CSV or JSON) as a plain string (pandas `dtype=str, keep_default_na=False`), so values like zip codes or account numbers that look numeric, and the literal text `NA`, survive unchanged instead of being coerced to a number or to null. Overrides `dtype_mapping`. `null_value` is still honored when this is set -- a cell matching it becomes null; every other cell stays plain text, unretyped.
- `null_value` -- CSV only. A string pandas should treat as null (`na_values`), on top of pandas' own defaults when `read_as_text` is false. Applies in both modes. **Fixed interaction:** without `read_as_text`, setting `null_value` could itself flip a column's inferred dtype as a side effect, not just substitute nulls -- a column like `001`/`002`/`MISSING` is kept as plain text by pandas' own default inference, because the non-numeric `MISSING` token blocks it from reading as fully numeric, but setting `null_value: MISSING` turns that token into `NaN`, removing the blocker, so pandas used to convert the rest of the column to float and `001` silently became `1.0`. This component now detects exactly that case at read time (re-reads the raw text and checks whether any cell pandas coerced to a number was actually zero-padded) and restores only the affected column(s) to their original text -- no `dtype_mapping` needed, and every genuinely numeric column (no zero-padding, e.g. a plain `123` id) still gets pandas' normal numeric inference, unaffected. `dtype_mapping` remains available to force a specific column's type regardless (e.g. `dtype_mapping: '{"id": "str"}'` to keep a column as text for reasons beyond zero-padding), and always wins over the automatic detection. Set `read_as_text` instead when *every* column needs text treatment.
- `row_delimiter` -- CSV only. The ROW/line terminator (as opposed to `csv_delimiter`, which separates columns within a row), for files using a non-standard line ending (e.g. a lone `\r`). Passed through to pandas' own `read_csv(lineterminator=...)`. Must be exactly one character -- confirmed live that pandas' `lineterminator` only supports length-1 terminators (anything longer raises `ValueError: Only length-1 line terminators supported`); this component raises that same restriction as a clear error at component-construction time. Leave unset for pandas' own default universal-newline handling.
- `encoding` -- CSV/JSON text encoding (e.g. `latin-1`, `utf-16`). Defaults to pandas' own default (utf-8) when unset.
- `compression` -- CSV/JSON only. `'gzip'`, `'bz2'`, `'zip'`, `'xz'`, `'zstd'`, or `'infer'` to detect the codec from `blob_name`'s extension (`.gz`/`.bz2`/`.zip`/`.xz`/`.zst`). Needed because the blob is downloaded into an in-memory buffer with no filename, so pandas' own `compression='infer'` (which only works against a real file path) can't detect it on its own -- this field does that detection from `blob_name` instead. Leave unset for an uncompressed file; ignored for parquet, which carries its own compression already.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Dagster asset name |
| `table_name` | `str` | Destination table name |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `connection_string_env_var` | `str` | — | Env var with an ADLS connection string. Set this OR azure_account_name_env_var paired with EITHER azure_account_key_env_var OR azure_sas_token_env_var. Ignored when azure_account_url_env_var is set; takes precedence over… _(full docs in schema.json + component README)_ |
| `database_url_env_var` | `str` | — | Env var with SQLAlchemy database URL. Set this OR database_url OR resource_key. |
| `resource_key` | `str` | — | Key of a registered SQL resource (e.g. postgres_resource) to use for the destination connection instead of database_url/database_url_env_var. The resource must expose a connection_string property (e.g. PostgresResource… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"ingestion"` | Asset group name |
| `description` | `str` | — | — |
| `deps` | `list[str]` | — | Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset']) |
| `owners` | `List[str]` | — | Asset owners — team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog (e.g. ['snowflake', 'python']). Auto-inferred from component name when unset. |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or th… _(full docs in schema.json + component README)_ |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. 'single_run' materializes an entire backfill range in one run (downloads and writes each partition's own blob/table independently -- blob_name and table_name can both… _(full docs in schema.json + component README)_ |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. Builds a FreshnessPolicy when set. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays 9am). |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | `"none"` | none, daily, weekly, monthly, hourly, static, multi, or dynamic |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start_date` | `str` | — | Partition start date YYYY-MM-DD (required if partition_type != none) |
| `partition_start` | `str` | — | Partition start date in ISO format (e.g. '2024-01-01'). Required for time-based partition types. |
| `partition_date_column` | `Union[str, int]` | — | Column used to filter the upstream DataFrame to the current date partition key. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'. |
| `partition_static_dim` | `str` | — | Dimension name for the static axis in multi-partitioning, e.g. 'customer'. |
| `partition_static_column` | `Union[str, int]` | — | Column used to filter the upstream DataFrame to the current static partition value. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `if_exists` | `str` | `"append"` | fail, replace, or append |
| `read_as_text` | `bool` | `false` | CSV/JSON/Excel: read every column as a plain string (pandas dtype=str, keep_default_na=False) so numeric-looking values (e.g. zip codes, account numbers) and the literal text 'NA' survive unchanged instead of being coerc… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `azure_account_url_env_var` | `str` | — | Env var with a full, already-authenticated Azure Blob service account URL -- 'https://<account>.blob.core.windows.net' with a SAS token appended as its query string (e.g. '...core.windows.net/?sv=2023-01-03&sp=rwdlacx&se… _(full docs in schema.json + component README)_ |
| `adls_resource_key` | `str` | — | Name (resource_key) of an Azure storage connection in this project. Its login is used instead of the connection settings here. |
| `azure_account_name_env_var` | `str` | — | Env var with the storage account name. Only used when connection_string_env_var is not set; must be paired with EITHER azure_account_key_env_var OR azure_sas_token_env_var. |
| `azure_account_key_env_var` | `str` | — | Env var with the storage account key. Only used when connection_string_env_var and azure_sas_token_env_var are both not set; must be paired with azure_account_name_env_var. |
| `azure_sas_token_env_var` | `str` | — | Env var with a SAS (Shared Access Signature) token. Alternative to azure_account_key_env_var for when the storage account's full key shouldn't be handed out -- set this instead of (not in addition to) azure_account_key_e… _(full docs in schema.json + component README)_ |
| `container_name` | `str` | — | Static container name, used when a materialization's run_config doesn't supply 'container_name' (e.g. when this asset isn't triggered by adls_monitor at all). A run_config value, when given, still takes precedence -- thi… _(full docs in schema.json + component README)_ |
| `blob_name` | `str` | — | Static blob name/path, used the same way as container_name -- a fallback for when run_config doesn't supply 'blob_name'. '{partition_key}' is replaced with the running partition, same as table_name. When `wildcard` is se… _(full docs in schema.json + component README)_ |
| `wildcard` | `str` | — | Glob pattern (e.g. '*.csv') matched against blob names under blob_name (treated as a directory prefix). Every matching blob is read and written to table_name (NOT templated per-match -- all matches are loaded into the sa… _(full docs in schema.json + component README)_ |
| `recursive` | `bool` | `false` | wildcard only. Match blobs in 'subdirectories' (blob names containing '/') under blob_name too. |
| `database_url` | `str` | — | SQLAlchemy database URL. Set this OR database_url_env_var OR resource_key. |
| `schema_name` | `str` | — | Destination schema name |
| `file_format` | `str` | `"auto"` | csv, json, parquet, excel, or auto (auto: .parquet -> parquet, .json -> json, .xlsx/.xls -> excel, anything else -> csv) |
| `json_lines` | `Union[bool, Literal['auto']]` | `false` | JSON only: the file is JSON Lines (one JSON object per line, .jsonl/.ndjson) rather than a single JSON array. Use with file_format: json. 'auto': decide per file from its content (ADF's setOfObjects / arrayOfObjects): a… _(full docs in schema.json + component README)_ |
| `json_native_types` | `bool` | `false` | JSON only: keep JSON's own types instead of pandas.read_json's inference. A string stays a string ('001' stays '001', not 1); an integer stays an integer when other rows have null or lack the key (nullable Int64, not 2.0… _(full docs in schema.json + component README)_ |
| `json_path_mappings` | `List[Dict[str, str]]` | — | JSON only: per-column JSON paths, [{path, column}, ...] (ADF's TabularTranslator mappings). Only the mapped columns are read, in this order. A path starting with '$' ("$['Contact']['Email']", '$.id') is read from the doc… _(full docs in schema.json + component README)_ |
| `collection_reference` | `str` | — | JSON only, with json_path_mappings: the array iterated for rows (ADF's collectionReference, e.g. "$['orders']"): one row per element, a document whose array is missing or empty gives no row. Unset: one row per document (… _(full docs in schema.json + component README)_ |
| `sheet_name` | `Union[str, int]` | — | Excel only: worksheet to read, by name ('Orders') or 0-based position (default: the first sheet). |
| `csv_delimiter` | `str` | `","` | CSV delimiter |
| `header_row` | `int` | `0` | CSV only: row number to use as column names (0-indexed, None for no header -- columns come out named 0, 1, 2, ...). Same field name/semantics as file_ingestion's header_row. |
| `csv_quotechar` | `str` | — | CSV only: quote character (pandas default '"' when unset). |
| `csv_escapechar` | `str` | — | CSV only: escape character for quote/delimiter characters inside a field. |
| `row_delimiter` | `str` | — | CSV only: the ROW/line terminator (as opposed to csv_delimiter, which separates COLUMNS within a row) -- for files using a non-standard line ending, e.g. a lone '\r' (old Mac-style) instead of '\n' or '\r\n'. Passed thro… _(full docs in schema.json + component README)_ |
| `null_value` | `str` | — | CSV only: string pandas should treat as null (passed as na_values), in addition to pandas' own defaults when read_as_text is false. Still honored when read_as_text is true -- cells matching null_value become null; every… _(full docs in schema.json + component README)_ |
| `encoding` | `str` | — | CSV/JSON: text encoding to decode the file with (e.g. 'latin-1', 'utf-16'). Defaults to pandas' own default (utf-8) when unset. |
| `compression` | `str` | — | CSV/JSON only: compression codec for the downloaded blob -- 'gzip', 'bz2', 'zip', 'xz', 'zstd', 'infer' (detect from blob_name's extension: .gz/.bz2/.zip/.xz/.zst), or unset/None for an uncompressed file. Passed through… _(full docs in schema.json + component README)_ |
| `dtype_mapping` | `str` | — | Typed columns: JSON string of {column: pandas dtype}, e.g. '{"id": "int64", "amount": "float64"}'. Applies to CSV and JSON reads (passed as pandas' own dtype= kwarg); has no effect on parquet, which already carries its o… _(full docs in schema.json + component README)_ |
| `pre_copy_script` | `str` | — | SQL executed against the destination database immediately before the FIRST write to each distinct destination table this asset run touches (e.g. 'TRUNCATE TABLE orders') -- matches Azure Data Factory Copy activity's Sink… _(full docs in schema.json + component README)_ |
| `dry_run` | `bool` | `false` | If true, validates config and logs the container/blob path(s) (or, in wildcard mode, the pattern) that WOULD be read and the destination table(s) they'd be written to, WITHOUT ever touching Azure -- no credentials are re… _(full docs in schema.json + component README)_ |
| `column_mapping` | `dict` | — | Rename columns: {old: new} |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `include_preview_metadata` | `bool` | `false` | Include a markdown preview of the written rows in the materialization metadata. |
| `preview_rows` | `int` | `25` | Max rows to include in the preview when include_preview_metadata is True. |

[//]: # (FIELDS:END)

## Example YAML
```yaml
type: dagster_community_components.ADLSToDatabaseAssetComponent
attributes:
  asset_name: adls_orders_ingest
  connection_string_env_var: AZURE_STORAGE_CONNECTION_STRING
  database_url_env_var: DATABASE_URL
  table_name: raw_orders
  file_format: parquet
  if_exists: append
```

## Destination

All components write via SQLAlchemy — compatible with PostgreSQL, MySQL, Snowflake (`snowflake-sqlalchemy`), BigQuery (`sqlalchemy-bigquery`), Redshift (`sqlalchemy-redshift`), DuckDB, and SQLite.

Set `if_exists` to:
- `append` — add rows (default)
- `replace` — drop and recreate the table
- `fail` — raise if table exists

## Dependencies

```
azure-storage-blob>=12.0.0
pandas>=1.3.0
sqlalchemy>=2.0.0
```

## Asset Dependencies & Lineage

This component supports a `deps` field for declaring upstream Dagster asset dependencies:

```yaml
attributes:
  # ... other fields ...
  deps:
    - raw_orders              # simple asset key
    - raw/schema/orders       # asset key with path prefix
```

`deps` draws lineage edges in the Dagster asset graph without loading data at runtime. Use it to express that this asset depends on upstream tables or assets produced by other components.

Dependencies can also be wired externally via `map_resolved_asset_specs()` in `definitions.py` — the same approach used by [Dagster Designer](https://github.com/eric-thomas-dagster/dagster_designer).

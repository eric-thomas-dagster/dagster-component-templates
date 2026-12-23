# Files From a List (`dataframe_from_file_list`)

Read every file listed in a column of an upstream DataFrame and union the rows into one DataFrame, or (with
`read_mode: blob`) return one row per file holding its raw bytes.

Each file is read with the reader its extension implies (`.csv`/`.txt`, `.tsv`, `.xlsx`/`.xlsm`/`.xls`,
`.parquet`, `.json`, `.jsonl`/`.ndjson`), or with `format` / a per-row `format_column`. Files are stacked with
columns aligned by name: a column one file lacks is null in its rows. `file_name_field` adds each row's source
file (`full_path`, `name` or `stem`).

Typical use: a `file_lister` asset finds the files, this component reads them. It covers what Alteryx's
Dynamic Input (read a list of files) and Blob Input tools do.

## Fields

| Field | Type | Default | Description |
|---|---|---|---|
| `asset_name` | `string` | required | Output Dagster asset name. |
| `upstream_asset_key` | `string` | required | Upstream asset whose DataFrame lists the files to read, one path per row (e.g. a file_lister asset). |
| `path_column` | `string` | `"path"` | Column of the upstream DataFrame holding each file's path or fsspec URL (default 'path', file_lister's column; use FullPath with its extended column set). Env vars are expanded; empty values are skipped. |
| `read_mode` | `union \| blob` | `"union"` | union (default): read each file as a table and stack them, columns aligned by name (a column missing from a file is null there). blob: one row per file with its raw bytes in blob_column and its path in file_name_field (default FileName). |
| `format` | `auto \| csv \| tsv \| excel \| parquet \| json \| jsonl` | `"auto"` | Reader for every file. auto (default) picks it from each file's extension: .csv/.txt csv, .tsv tsv, .xlsx/.xlsm/.xls excel, .parquet parquet, .json json, .jsonl/.ndjson jsonl. |
| `format_column` | `string` | `null` | Upstream column naming each file's format (csv, tsv, excel, parquet, json, jsonl or auto); overrides format per row. |
| `file_name_field` | `string` | `null` | Add a column with this name holding each row's source file (format set by file_name_format). read_mode union: default unset (no column). read_mode blob: default FileName. |
| `file_name_format` | `full_path \| name \| stem` | `"full_path"` | With file_name_field: full_path (default, absolute path), name (with extension) or stem (without extension). |
| `blob_column` | `string` | `"Blob"` | read_mode blob: name of the bytes column (default Blob). |
| `delimiter` | `string` | `","` | csv files: column delimiter (default ','). |
| `encoding` | `string` | `"utf-8"` | csv / tsv / json files: text encoding (default utf-8). |
| `has_header` | `boolean` | `true` | csv / tsv / excel files: the first row holds the column names (default true). false names columns Field_1..Field_n. |
| `keep_default_na` | `boolean` | `true` | csv / tsv files: true (default) turns '', 'NA', 'NULL'... into null; false keeps cells as written. |
| `sheet_name` | `string` | `0` | excel files: sheet name or 0-based position (default 0, the first sheet). |
| `on_missing_file` | `fail \| skip` | `"fail"` | A listed file that doesn't exist: fail (default) fails the run; skip logs a warning and leaves it out. |
| `storage_options` | `object` | `null` | Non-secret fsspec options for remote paths (endpoint_url, anon...). Credentials come from the ambient environment. |
| `include_preview_metadata` | `boolean` | `false` | Add a markdown preview of the output to the asset metadata. |
| `preview_rows` | `integer` | `25` | Rows in the preview metadata. |
| `group_name` | `string` | `null` | Dagster asset group name. |
| `description` | `string` | `null` | Asset description shown in the Dagster catalog. |
| `owners` | `array` | `null` | Asset owners, e.g. ['team:analytics', 'user@company.com']. |
| `asset_tags` | `string` | `null` | Extra asset tags. |
| `kinds` | `array` | `null` | Asset kinds for the Dagster catalog. Defaults to ['python']. |
| `deps` | `array` | `null` | Lineage-only upstream asset keys (no data passed at runtime). |
| `freshness_max_lag_minutes` | `integer` | `null` | FreshnessPolicy max lag in minutes. |
| `freshness_cron` | `string` | `null` | FreshnessPolicy deadline cron. |
| `retry_policy_max_retries` | `integer` | `null` | Max retries on asset failure. |
| `retry_policy_delay_seconds` | `integer` | `null` | Seconds between retries (default 1). |
| `retry_policy_backoff` | `string` | `fixed` | Backoff strategy: `fixed` (default), `linear`, or `exponential`. |

## Example YAML

```yaml
type: dagster_community_components.DataframeFromFileListComponent
attributes:
  asset_name: monthly_sales_all_files
  upstream_asset_key: monthly_sales_files   # e.g. a file_lister asset
  path_column: path
  file_name_field: SourceFile
  file_name_format: name
  on_missing_file: skip
  group_name: ingestion
  # format: csv            # default auto: by extension (csv, tsv, excel, parquet, json, jsonl)
  # format_column: fmt     # per-row format
  # read_mode: blob        # one row per file: FileName + Blob (raw bytes)
```

## Notes

- Excel files need `openpyxl`, Parquet files `pyarrow`, remote paths (s3://, gs://, abfs://) the matching fsspec driver.
- A listed file that does not exist fails the run unless `on_missing_file: skip`.
- `has_header: false` (csv, tsv, excel) names the columns Field_1..Field_n.

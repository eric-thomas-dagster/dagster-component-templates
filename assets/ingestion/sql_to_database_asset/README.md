# SQL to Database Asset

Reads rows from a source database table or custom SQL query and writes them to a destination database table via SQLAlchemy. Supports full-table copy, incremental watermark-based loads, and cross-database migrations.

Works with any SQLAlchemy-compatible database: Postgres, MySQL, MSSQL, SQLite, Snowflake, BigQuery, Redshift, DuckDB, and more.

Set `dry_run: true` to log what would be read/written (source query, destination table, watermark/
partition window) and skip the real database connections entirely -- same convention as the
SSIS/Synapse/SAP job-trigger components' own `dry_run` flag.

## Not covered: pattern-matched multi-table incremental scans

`source_table`/`source_query` + `watermark_column` is **single-table, single-asset, one
instance per table** -- confirmed by reading this component's own fields directly. There is
no table-PATTERN field (e.g. a `%`-style glob matched against the source database's own
catalog) and no per-table-discovered watermark column. A tool whose origin/source type scans
every table matching a pattern and tracks each one's own incremental cursor independently (for
example a JDBC Multitable Consumer-style origin) is **not** something this component does --
you'd need one `sql_to_database_asset` instance per table (or write a small `StateBackedComponent`
that discovers matching tables and emits one asset per table, following the same
discovery/`write_state_to_path` shape `ssis_workspace`/`warehouse_schema_assets` already use in
this repo). This is a real, intentional scope boundary, not an oversight -- pattern-discovery +
N-independent-watermarks is a meaningfully bigger feature than this component's current
one-table-per-instance design, so it's documented here rather than half-built in.

## Upsert (`if_exists: upsert`)

Writes to a staging table, then upserts into the destination by `upsert_key_columns` --
the exact SQL depends on the destination's SQLAlchemy dialect:

| Dialect | Mechanism |
|---|---|
| `postgresql`, `sqlite`, `duckdb` | `INSERT ... SELECT ... ON CONFLICT (keys) DO UPDATE SET ...` |
| `mysql`, `mariadb` | `INSERT ... SELECT ... ON DUPLICATE KEY UPDATE ...` |
| `mssql`, `oracle`, `snowflake` | `MERGE INTO ... USING ... ON ... WHEN MATCHED ... WHEN NOT MATCHED ...` |

`ON CONFLICT`/`ON DUPLICATE KEY UPDATE` both require a `UNIQUE` index on the key columns to
even parse -- on first write (when the destination doesn't exist yet), this component
creates one automatically right after creating the table, so later upsert runs work
without extra setup. `MERGE` dialects need no such index.

```yaml
if_exists: upsert
upsert_key_columns: [id]
```

A Redshift destination connected via a plain `postgresql://` URL is treated as Postgres
(`ON CONFLICT`), which Redshift does **not** support -- use
[`dataframe_to_redshift`](../../sinks/dataframe_to_redshift)'s own `if_exists: upsert`
(a real `MERGE INTO`) for a Redshift destination instead.

## Loading one day at a time (Airflow's database-to-database transfers)

`template_vars: true` fills in the run's own dates when it starts, written in single braces:
`{ds}`, `{next_ds}`, `{data_interval_start}` and the other names `sql_asset` takes. They work in
`source_query`, `pre_copy_script` and the values of `source_parameters`. A parameter can also be
what an earlier asset returned: `{upstream: staging/audit_run, field: audit_id}` takes one field of
its first row, and makes that asset run first.

```yaml
type: dagster_community_components.SQLToDatabaseAssetComponent
attributes:
  asset_name: staging/orders
  source_resource_key: shop_db
  destination_resource_key: warehouse
  source_query: |
    SELECT order_id, customer_id, :audit_id AS audit_id, :ds AS partition_dtm
    FROM orders WHERE created >= :ds AND created < :next_ds
  source_parameters:
    audit_id: {upstream: staging/audit_run, field: audit_id}
    ds: "{ds}"
    next_ds: "{next_ds}"
  template_vars: true
  pre_copy_script: DELETE FROM staging.orders WHERE partition_dtm = '{ds}'   # a rerun replaces its own day
  destination_schema: staging
  destination_table: orders
  add_partition_key_column: false   # the table already exists, without a _partition_key column
  partition_type: daily
  partition_start: "2026-01-01"
```

Rows go in by column name, so give every computed column the name it has in the table.

## Column mapping and pre_copy_script (ADF Copy activity parity)

`column_mapping: {old: new}` renames matching columns. `column_mapping_mode` controls what
happens to the rest of the source's columns:

```yaml
column_mapping: {CustName: customer_name, CustEmail: customer_email}
column_mapping_mode: mapped_only   # write ONLY customer_name/customer_email, drop every other source column
```

Default (`rename_and_keep_all`) renames those two columns and still writes every other
source column unchanged -- `mapped_only` is an explicit allow-list for an ADF Copy
activity mapping that doesn't pass every source column through.

`pre_copy_script` runs once per distinct destination table this run writes to, immediately
before that table's first write (e.g. `TRUNCATE TABLE raw_contacts`) -- the same
Azure Data Factory Copy activity Sink "Pre-copy script" semantics `adls_to_database_asset`
already supports. Skipped entirely when `dry_run: true`.

## Source parameters and destination options (SSIS OLE DB parity)

`source_parameters` binds named values to `:name` markers in `source_query`. A value is a literal,
`{env: NAME}` (read from the env var at run time) or `{run_config: KEY}` (read at launch from the
asset's run config `source_parameters`; add `default:` to make it optional). SSIS `?` markers are
positional: rename them to `:name` markers.

```yaml
source_query: "EXEC Integration.GetCityUpdates :last_cutoff, :new_cutoff"
source_parameters:
  last_cutoff: {run_config: last_cutoff, default: "2013-01-01"}
  new_cutoff: {env: ETL_NEW_CUTOFF}
destination_options:
  table_lock: true          # SQL Server WITH (TABLOCK); Postgres LOCK TABLE
  check_constraints: false  # SQL Server NOCHECK CONSTRAINT ALL for the load; SQLite ignore_check_constraints
  keep_identity: true       # SQL Server SET IDENTITY_INSERT ON, if the table has an identity column
  keep_nulls: false         # NULL columns left out of the INSERT so column defaults apply (append only)
  batch_size: 5000          # rows per INSERT batch
```

Run config for a `{run_config: KEY}` value:
`ops: {<asset>: {config: {source_parameters: {last_cutoff: "2024-01-01"}}}}`.

An option the destination dialect has no equivalent for is logged as a warning ("not
applicable") and the load still runs. With `if_exists: upsert` only `batch_size` applies.

## Required packages

```
pandas>=1.3.0
sqlalchemy>=2.0.0
# plus any database-specific driver (psycopg2, snowflake-sqlalchemy, etc.)
```

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Dagster asset name |
| `destination_table` | `str` | Destination table name |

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
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. 'single_run' materializes an entire backfill range in one run. For time-based partition types (daily/weekly/monthly/hourly) with a watermark_column set, this is ONE co… _(full docs in schema.json + component README)_ |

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
| `source_url_env_var` | `str` | — | Env var with source SQLAlchemy database URL. Set this OR source_resource_key. |
| `source_resource_key` | `str` | — | Key of a registered SQL resource to use for the source connection instead of source_url_env_var. The resource must expose a connection_string property (e.g. PostgresResource, MongoDBResource); not all resource types do. |
| `source_table` | `str` | — | Source table name (use source_table OR source_query) |
| `source_schema` | `str` | — | Source schema name |
| `source_query` | `str` | — | Custom SQL query (overrides source_table) |
| `source_parameters` | `Dict[str, Any]` | — | Named values bound to :name markers in source_query (SQLAlchemy text() binds, e.g. `EXEC Integration.GetCityUpdates :last_cutoff, :new_cutoff`). Each value is a literal, {env: NAME} (read from that env var at run time)… _(full docs in schema.json + component README)_ |
| `if_exists` | `Literal['fail', 'replace', 'append', 'upsert']` | `"append"` | fail, replace, append, or upsert (requires upsert_key_columns) |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `destination_url_env_var` | `str` | — | Env var with destination SQLAlchemy database URL. Set this OR destination_resource_key. |
| `destination_resource_key` | `str` | — | Key of a registered SQL resource to use for the destination connection instead of destination_url_env_var. The resource must expose a connection_string property (e.g. PostgresResource, MongoDBResource); not all resource types do. |
| `destination_options` | `Dict[str, Any]` | — | Fast-load options for the write (SSIS OLE DB destination). keep_identity: true (SQL Server: SET IDENTITY_INSERT ON around the insert, when the table has an identity column); keep_nulls: false (write a NULL as the column… _(full docs in schema.json + component README)_ |
| `destination_schema` | `str` | — | Destination schema name |
| `upsert_key_columns` | `List[str]` | — | Key columns identifying a row for if_exists='upsert' (ADF's SQL sink writeBehavior='upsert' + upsertSettings.keys). Writes to a staging table, then upserts by these keys using syntax chosen by the destination's SQLAlchem… _(full docs in schema.json + component README)_ |
| `delete_column` | `str` | — | Column whose truthy value (True, 1, 'true', 'yes', 'y', 'd', 'delete', 'deleted' -- case-insensitive) marks a row for DELETE by upsert_key_columns, instead of upsert -- true CDC apply (insert + update + delete), not just… _(full docs in schema.json + component README)_ |
| `watermark_column` | `Union[str, int]` | — | Incremental watermark column (e.g. updated_at, id) |
| `watermark_env_var` | `str` | — | Env var storing the last watermark value |
| `chunksize` | `int` | `10000` | Rows to read/write per chunk |
| `column_mapping` | `dict` | — | Rename columns: {old: new} |
| `column_mapping_mode` | `Literal['rename_and_keep_all', 'mapped_only']` | `"rename_and_keep_all"` | rename_and_keep_all (default) -- column_mapping renames matching columns, every other source column still passes through unchanged. mapped_only -- write ONLY the columns named in column_mapping (renamed), dropping every… _(full docs in schema.json + component README)_ |
| `pre_copy_script` | `str` | — | SQL executed against the destination database immediately before the FIRST write to each distinct destination table this asset run touches (e.g. 'TRUNCATE TABLE raw_contacts') -- matches Azure Data Factory Copy activity'… _(full docs in schema.json + component README)_ |
| `template_vars` | `bool` | `false` | Opt-in: substitute run-time values written as `{name}` into source_query, pre_copy_script and the text values of source_parameters when the run starts: {ds}, {next_ds}, {prev_ds}, {ts}, {data_interval_start}, {data_inter… _(full docs in schema.json + component README)_ |
| `add_partition_key_column` | `bool` | `true` | Add a _partition_key column holding the run's partition to the rows. Turn it off to load a table that already exists without that column. |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `include_preview_metadata` | `bool` | `false` | Include a markdown preview of the written rows in the materialization metadata. |
| `preview_rows` | `int` | `25` | Max rows to include in the preview when include_preview_metadata is True. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `pool` | `str` | — | Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name, e.g. a limit on connections to one database). The number of slots is set on the deployment. |
| `dry_run` | `bool` | `false` | Log what would be read/written (source query, destination table, watermark/partition window) and skip the real database connections entirely -- same convention as the SSIS/Synapse/SAP job-trigger components' own dry_run flag. |

[//]: # (FIELDS:END)

## Example YAML
```yaml
type: dagster_community_components.SQLToDatabaseAssetComponent
attributes:
  asset_name: crm_contacts_sync
  source_url_env_var: SOURCE_DB_URL
  destination_url_env_var: DESTINATION_DB_URL
  source_table: contacts
  source_schema: public
  destination_table: raw_contacts
  watermark_column: updated_at
  watermark_env_var: CONTACTS_WATERMARK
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

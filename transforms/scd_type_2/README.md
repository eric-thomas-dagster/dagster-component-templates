# ScdType2Component

Slowly Changing Dimension Type 2 — keep history. Detect changed rows, expire prior versions, insert new versions with effective_from / effective_to / is_current.

## SQL source

Instead of `upstream_asset_key`, set `source` to pull rows directly via SQL
-- no intermediate asset required:

```yaml
source:
  kind: warehouse_query
  resource_key: snowflake_resource   # or database_url_env_var: DATABASE_URL
  sql: "SELECT * FROM my_table"
```

Mutually exclusive with `upstream_asset_key` -- set exactly one. Works with
any resource exposing `.get_engine()` (SQLAlchemy), `.get_connection()`
(DBAPI -- Postgres/Snowflake/DuckDB/MySQL/Databricks SQL), or `.get_client()`
(BigQuery, Redshift).

## Warehouse pushdown (mode: warehouse_merge)

With `mode: warehouse_merge` nothing is pulled into pandas: the component runs two statements in the warehouse against `target_table`, reading the incoming rows from `source.sql`:

1. `MERGE INTO <target_table> t USING (<source.sql>) s ON <keys> AND t.is_current = TRUE WHEN MATCHED AND <a track column changed, NULL-safe> THEN UPDATE SET effective_to = <as_of>, is_current = FALSE`
2. `INSERT INTO <target_table> (...) SELECT ..., <as_of>, NULL, TRUE FROM (<source.sql>) s WHERE NOT EXISTS (a current row for the key)`

```yaml
attributes:
  asset_name: dim_customer
  mode: warehouse_merge
  target_table: analytics.dim_customer
  source: {kind: warehouse_query, resource_key: snowflake, sql: "SELECT id, name, tier FROM staging.customers"}
  business_key_columns: [id]
  track_columns: [tier]
```

The resource needs `.get_engine()` (SQLAlchemy) or `.get_connection()` (DB-API); `source.database_url_env_var` works too. Works on warehouses with `MERGE` and boolean TRUE/FALSE (Snowflake, Databricks, BigQuery, Postgres 15+, DuckDB). Rows are only expired and added, never deleted; re-running with the same input changes nothing. `as_of_timestamp` sets the version timestamp (default CURRENT_TIMESTAMP).

### Per-column attribute types (SSIS Slowly Changing Dimension)

In `mode: warehouse_merge` each column can have its own SCD type:

- `type2_columns` (same as `track_columns`): historical attributes. A change expires the current row and inserts a new version.
- `type1_columns`: changing attributes. A change is written in place. `type1_update_scope: current` (default) updates the current row; `all` updates every row of the key, history included.
- `fixed_columns`: fixed attributes. The run fails before anything is written when an incoming row differs from the key's current row.

The statements run in this order: fixed check (`SELECT COUNT(*)` must be 0), type 1 update, type 2 expire, insert.

By default the current row is found with `is_current_column = TRUE`. Two options replace that:

- `current_row_where`: a SQL predicate (SSIS `CurrentRowWhere`). Write `{t}` where the target table is referenced, e.g. `"{t}.end_date IS NULL"`.
- `end_date_is_null: true`: shorthand for `{t}.<effective_to_column> IS NULL`.

With either one, set `is_current_column: null` when the table has no flag column. Expiring a row sets `effective_to_column`, and `is_current_column` when it is set, so the predicate has to become false for the expired row.

`merge_syntax: update` writes the in-place changes as `UPDATE ... WHERE EXISTS` with correlated subqueries, for SQLite and MySQL, which have no `MERGE`. `as_of_timestamp` is then written as a plain literal.

```yaml
attributes:
  asset_name: dim_customer
  mode: warehouse_merge
  target_table: dim_customer
  source: {kind: warehouse_query, database_url_env_var: DW_URL, sql: "SELECT customer_id, email, tier, birth_date FROM stg_customer"}
  business_key_columns: [customer_id]
  type1_columns: [email]
  type2_columns: [tier]
  fixed_columns: [birth_date]
  end_date_is_null: true
  is_current_column: null
  effective_from_column: start_date
  effective_to_column: end_date
```

### End-date-only tables

Set `effective_from_column: null` for a dimension with no start-date column. No start date is written or read: a new version gets `effective_to_column` NULL (and `is_current_column` TRUE when set), and a changed row's current version is closed by setting only `effective_to_column`. Combine it with `end_date_is_null: true` and `is_current_column: null` when the end date is the only history column. The default (`effective_from`) is unchanged.

### Dry run

`dry_run: true` writes nothing and opens no connection. In `warehouse_merge` it logs the target table and the statements that would run, built from the declared key and attribute columns because the source query is not probed. `source.database_url_env_var` is never read. In `dataframe` mode the pandas comparison runs as usual, and a `source` query is logged but not run. The materialization records `dry_run: true`.

The materialization metadata adds `rows_type1_updated`, `type1_sql` and `fixed_check_sql` when they apply. In mode `dataframe`, only `type2_columns` is supported (as `track_columns`); the other fields need `warehouse_merge`.

## Dependencies
- `pandas`

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Dagster asset name |
| `business_key_columns` | `list` | Natural-key columns |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | — |
| `group_name` | `str` | `"transforms"` | — |
| `deps` | `list[str]` | — | — |
| `owners` | `list[str]` | — | — |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | — |
| `kinds` | `list[str]` | — | — |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'static' / 'dynamic' / None for unpartitioned. |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static partitioning, e.g. 'us,eu,asia'. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Useful for transient errors like network glitches or rate limits. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `mode` | `Literal['dataframe', 'warehouse_merge']` | `"dataframe"` | 'dataframe' (default): compare the incoming DataFrame with the target DataFrame in pandas and return the new dimension. 'warehouse_merge': push the work down to the warehouse -- a MERGE expires the changed current rows o… _(full docs in schema.json + component README)_ |
| `target_table` | `str` | — | Dimension table updated in place in mode 'warehouse_merge' (e.g. analytics.dim_customer). It must have the incoming query's columns plus effective_from_column, effective_to_column and is_current_column (boolean; TRUE/FALSE literals). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `upstream_asset_key` | `Union[str, List[str]]` | — | Upstream DataFrame asset key. Mutually exclusive with `source` -- set exactly one. |
| `source` | `Dict[str, Any]` | — | Pull rows directly via SQL instead of from an upstream asset: {kind: warehouse_query, resource_key: <registered resource> OR database_url_env_var: <env var>, sql: <query>}. Mutually exclusive with `upstream_asset_key` -- set exactly one. |
| `upstream_target_key` | `str` | — | Existing SCD2 dimension (target) asset key. Required in mode 'dataframe'; unused in 'warehouse_merge'. |
| `track_columns` | `list` | — | Columns whose changes trigger a new history row (type 2). Same as type2_columns; set one of them. |
| `type2_columns` | `List[str]` | — | Historical attributes (SSIS 'Historical attribute'): a change expires the current row and inserts a new version. Same as track_columns (this name wins when both are set). |
| `type1_columns` | `List[str]` | — | Changing attributes (SSIS 'Changing attribute', type 1): a change is written in place on the matching dimension row(s), no new version. Which rows: type1_update_scope. mode 'warehouse_merge' only. |
| `type1_update_scope` | `Literal['current', 'all']` | `"current"` | Rows a type1_columns change updates: 'current' (default) the key's current row only; 'all' every row of the key, history included (SSIS 'change all the matching records'). |
| `fixed_columns` | `List[str]` | — | Fixed attributes (SSIS 'Fixed attribute'): the run fails, before any write, when an incoming row's value differs from the key's current row. mode 'warehouse_merge' only. |
| `current_row_where` | `str` | — | SQL predicate that finds a key's current row in target_table, instead of is_current_column = TRUE (SSIS CurrentRowWhere), e.g. "{t}.end_date IS NULL". Write {t} where the target table is referenced; the component substit… _(full docs in schema.json + component README)_ |
| `end_date_is_null` | `bool` | `false` | Shorthand for current_row_where: "{t}.<effective_to_column> IS NULL" (the end-date rule). Combine with is_current_column: null when the table has no flag column. mode 'warehouse_merge' only. |
| `merge_syntax` | `Literal['merge', 'update']` | `"merge"` | SQL used in mode 'warehouse_merge' for in-place changes: 'merge' (default) MERGE INTO; 'update' UPDATE ... WHERE EXISTS with correlated subqueries, for databases without MERGE (SQLite, MySQL); as_of_timestamp is then wri… _(full docs in schema.json + component README)_ |
| `effective_from_column` | `Union[str, int]` | `"effective_from"` | Column for version start. Set null for an end-date-only table (no start date written or read; history tracked with `effective_to_column`, plus `is_current_column` when set). |
| `effective_to_column` | `Union[str, int]` | `"effective_to"` | Column for version end (NULL for current) |
| `is_current_column` | `Union[str, int]` | `"is_current"` | Boolean flag for the current row. Set null in mode 'warehouse_merge' with current_row_where / end_date_is_null when the table has no flag column. |
| `as_of_timestamp` | `str` | — | ISO timestamp for the new version's effective_from (default: now UTC) |
| `dry_run` | `bool` | `false` | Write nothing and open no connection. `warehouse_merge`: log the target and the statements that would run. `dataframe`: the comparison runs as usual and a `source` query is logged, not run. Records `dry_run: true` metadata. |
| `include_preview_metadata` | `bool` | `true` | — |
| `preview_rows` | `int` | `20` | — |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition when partition_type='dynamic'. |

[//]: # (FIELDS:END)

## See also
- [Schema](schema.json) · [Example](example.yaml)
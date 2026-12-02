# Database Replication

Move a table between two SQL databases without landing the rows in Python memory. Wraps [Sling](https://slingdata.io) under the hood via the official `dagster-sling` integration — you supply a small opinionated surface, the component builds the Sling replication spec and feeds it to `@sling_assets`.

## When to use this

| Scenario | Use |
|---|---|
| DataFrame already in memory, want to write to Snowflake | `dataframe_to_snowflake_bulk` |
| Source table fits in memory, transformations along the way | `sql_to_database_asset` |
| **Source table too big to fit in pandas / any-size SQL→SQL move** | **this component** |

Common cases:

- Oracle / Db2 → Snowflake warehouse migration
- Postgres operational DB → Redshift / BigQuery / Snowflake analytics warehouse
- MySQL → Databricks
- Snowflake → Snowflake (cross-account replication)

## Supported types

`postgres`, `mysql`, `mssql`, `oracle`, `db2`, `snowflake`, `bigquery`, `redshift`, `databricks`, `duckdb`, `clickhouse`, `mariadb`, `sqlite`

## Several tables in one component (`streams`)

Give `streams` instead of `source_table`/`target_table` to replicate several tables over one connection pair, one asset per table:

```yaml
type: dagster_community_components.DatabaseReplicationComponent
attributes:
  asset_name: shop
  source_connection_env_var: PG_URL
  source_type: postgres
  target_connection_env_var: SNOWFLAKE_URL
  target_type: snowflake
  streams:
    - source_table: public.orders
      target_table: RAW.ORDERS
    - source_table: public.refunds
      target_table: RAW.REFUNDS
      mode: incremental
      incremental_column: updated_at
      primary_key: [refund_id]
```

Each stream can override `mode`, `incremental_column`, `primary_key`, `select_columns`, `where_clause` and `partition_column` — anything left unset falls back to the component's own setting. Asset keys are `[asset_name, *target_table.split(".")]` (e.g. `shop/RAW/ORDERS`); a single `source_table`/`target_table` config keeps the plain `asset_name` key, unchanged from before.

## Partitioned replication

Set `partition_type` (`daily` / `hourly` / `weekly` / `monthly`) and `partition_start` to replicate one time window per partition, instead of reloading the whole table on every run. Each partition **replaces** exactly its own window in the target — re-running a partition after the source changed (updates, deletes) brings the target back in sync for that window only, leaving every other partition untouched:

```yaml
type: dagster_community_components.DatabaseReplicationComponent
attributes:
  asset_name: shop
  source_connection_env_var: PG_URL
  source_type: postgres
  target_connection_env_var: SNOWFLAKE_URL
  target_type: snowflake
  streams:
    - source_table: public.orders
      target_table: RAW.ORDERS
    - source_table: public.refunds
      target_table: RAW.REFUNDS
  partition_type: daily
  partition_start: "2024-01-01"
  partition_column: created_at
  primary_key: [order_id]   # required for partitioned replication
```

Notes:

- `partition_column` and `primary_key` are required once `partition_type` is set (per-stream `partition_column`/`primary_key` overrides the component-level one). `mode` is ignored for partitioned streams — a partition run always replaces its window regardless of `mode`.
- The delete-then-load step (`partition_replace`, on by default) is what makes a partition an exact replacement rather than an append-only upsert — without it, rows deleted at the source would linger in the target forever. It's skipped automatically the first time a target table doesn't exist yet, so the very first run doesn't try to `DELETE FROM` a table that isn't there.
- All streams in one component share the same partition definition — `@sling_assets` takes a single `partitions_def` for the whole multi-asset, so per-stream partition schemes aren't possible within one component instance.
- The delete runs directly through `sling.Connection(name).exec(...)` (a real SQL execution against the named Sling connection), not Sling's `target_options.pre_sql`/`post_sql` -- confirmed those are now ALSO gated behind a paid "Sling CLI Pro" license on recent Sling CLI releases, the same as the hooks feature (a free/open-source install fails at runtime with "unable to validate CLI Pro token. Please see https://docs.slingdata.io/sling-cli/cli-pro to enable pre_sql / post_sql"). This keeps partition_replace working on a free Sling CLI install.
- `${VAR}`-style placeholders are not expanded inside `sql`/`source_options` by Sling, so the partition window can't be threaded through via an environment variable — it's computed directly from the partition key at run time instead.

## Sling-native enhancements

Every replication now runs with `stream=True`, which streams Sling's own CLI output live into the Dagster run log (the default batch mode only logs at `DEBUG`, invisible in a normal run view) and reports real `row_count`/`elapsed_time`/`destination_table` metadata per table — the default batch mode reports none of that.

Three optional fields, each with a per-stream override:

- `add_loaded_at_column: true` adds a `_sling_loaded_at` column (unix timestamp of the load) to every target table.
- `column_casing: snake` (or `normalize` / `source` / `target` / `upper` / `lower`) normalizes target column name casing.
- `min_rows: 1` queries the real row count of each target table after a successful replication and emits a non-blocking asset check (`min_rows_<table>`) that fails if it's below this.

```yaml
attributes:
  asset_name: shop
  # ... source/target connection fields ...
  add_loaded_at_column: true
  column_casing: snake
  min_rows: 1   # per-stream `min_rows` overrides this for one table
```

**What was deliberately left out, and why:** Sling has several more replication-config capabilities (`hooks` for row-count/validation checks, `SLING_THREADS`/`SLING_RETRIES` for parallelism and retries, `delete_missing` for detecting source-side deletes in incremental mode) that looked directly relevant here. All three were verified live against the real Sling CLI and fail at runtime with `unable to validate CLI Pro token` — they require a paid Sling CLI Pro license and don't work on a free/open-source Sling CLI install. `min_rows` above achieves the same row-count-validation goal via a plain query instead, which is free.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Output Dagster asset name. With several streams it is the prefix of each asset key. |
| `source_type` | `str` | Source database type: postgres, mysql, mssql, oracle, db2, snowflake, bigquery, redshift, databricks, duckdb, clickhouse, mariadb, sqlite |
| `target_type` | `str` | Target database type (same options as source_type) |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group name |
| `description` | `str` | — | Asset description |
| `owners` | `List[str]` | — | Asset owners |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional asset tags |
| `kinds` | `List[str]` | — | Asset kinds (default: ['sling', source_type, target_type]) |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | daily, hourly, weekly or monthly. Each partition copies only the rows whose partition_column falls in its window, replacing that window in the target. |
| `partition_start` | `str` | — | First partition, as an ISO date (e.g. '2024-01-01'). Required with partition_type. |
| `partition_column` | `str` | — | Date or timestamp column in the source that decides which partition a row belongs to. Required with partition_type unless every stream sets its own. |
| `partition_replace` | `bool` | `true` | Delete the partition's window in the target before loading it, so rows deleted at the source disappear too. If false, a re-run only upserts (requires a primary key). |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `source_connection` | `str` | — | Full Sling-compatible source connection URL (e.g. 'postgres://user:pass@host:5432/db'). Set this OR source_connection_env_var. |
| `source_connection_env_var` | `str` | — | Env var with the source connection URL, read when the asset runs. Set this OR source_connection. |
| `target_connection` | `str` | — | Full Sling-compatible target connection URL (e.g. 'snowflake://user:pass@account.snowflakecomputing.com/db/schema?warehouse=W'). Set this OR target_connection_env_var. |
| `target_connection_env_var` | `str` | — | Env var with the target connection URL, read when the asset runs. Set this OR target_connection. |
| `source_table` | `str` | — | Source table — either 'table' or 'schema.table'. Not used with `streams`. |
| `target_table` | `str` | — | Target table — either 'table' or 'schema.table'. Defaults to the source table. |
| `streams` | `List[StreamSpec]` | — | Several tables over one connection pair, one asset each. Replaces source_table/target_table. |
| `mode` | `str` | `"full_refresh"` | Replication mode: full_refresh (drop+reload), incremental (append/upsert new rows), snapshot (timestamped reload), truncate (truncate+insert). Ignored for partitioned components, which always replace the partition's window. |
| `select_columns` | `List[Union[str, int]]` | — | Columns to replicate. If unset, all columns are replicated. |
| `where_clause` | `str` | — | Optional WHERE clause filter applied to the source (e.g. 'created_at >= 2024-01-01') |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `incremental_column` | `Union[str, int]` | — | Column to track for incremental loads (e.g. 'updated_at', 'id'). Required when mode='incremental'. |
| `primary_key` | `List[str]` | — | Primary key column(s) for upsert behavior in incremental mode, and for partition reloads |
| `add_loaded_at_column` | `bool` | `false` | Add a '_sling_loaded_at' column (unix timestamp of the load) to every target table, via Sling's own SLING_LOADED_AT_COLUMN setting. |
| `column_casing` | `Literal['normalize', 'source', 'target', 'snake', 'upper',…` | — | Normalize target column name casing: 'normalize' (Sling's own default -- match target casing unless a column already has varied casing), 'source', 'target', 'snake', 'upper', or 'lower'. Per-stream column_casing overrides this. |
| `min_rows` | `int` | — | After a successful replication, query the real row count of each target table (via Sling, not a separate client) and emit a failing asset check if it's below this. Per-stream min_rows overrides this. NOT implemented via… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Connection URL formats

```bash
# Postgres
export PG_URL='postgres://user:pass@host:5432/db'

# MySQL
export MYSQL_URL='mysql://user:pass@host:3306/db'

# MSSQL
export MSSQL_URL='sqlserver://user:pass@host:1433/db'

# Oracle
export ORACLE_URL='oracle://user:pass@host:1521/?service_name=ORCL'

# Db2
export DB2_URL='db2://user:pass@host:50000/SAMPLE'

# Snowflake
export SNOWFLAKE_URL='snowflake://user:pass@account.snowflakecomputing.com/DB/SCHEMA?warehouse=COMPUTE_WH&role=TRANSFORMER'

# BigQuery (service account JSON path)
export BIGQUERY_URL='bigquery://project-id/dataset?keyfile=/path/to/sa.json'

# Redshift
export REDSHIFT_URL='redshift://user:pass@cluster.redshift.amazonaws.com:5439/db'

# Databricks
export DATABRICKS_URL='databricks://token:dapi...@host/?http_path=/sql/...'
```

## Example: Oracle → Snowflake full refresh

```yaml
type: dagster_community_components.DatabaseReplicationComponent
attributes:
  asset_name: employees_replicated
  source_connection_env_var: ORACLE_URL
  source_type: oracle
  source_table: HR.EMPLOYEES
  target_connection_env_var: SNOWFLAKE_URL
  target_type: snowflake
  target_table: RAW.EMPLOYEES
  mode: full_refresh
```

## Example: Postgres → Snowflake incremental upsert

```yaml
type: dagster_community_components.DatabaseReplicationComponent
attributes:
  asset_name: orders_replicated
  source_connection_env_var: PG_URL
  source_type: postgres
  source_table: public.orders
  target_connection_env_var: SNOWFLAKE_URL
  target_type: snowflake
  target_table: RAW.ORDERS
  mode: incremental
  incremental_column: updated_at
  primary_key: [order_id]
```

## Example: Db2 → Snowflake with column subset + filter

```yaml
type: dagster_community_components.DatabaseReplicationComponent
attributes:
  asset_name: legacy_customers
  source_connection_env_var: DB2_URL
  source_type: db2
  source_table: SAMPLE.CUSTOMER
  target_connection_env_var: SNOWFLAKE_URL
  target_type: snowflake
  target_table: RAW.LEGACY_CUSTOMERS
  mode: full_refresh
  select_columns: [CUSTOMER_ID, NAME, EMAIL, COUNTRY, CREATED_AT]
  where_clause: "COUNTRY IN ('US', 'CA', 'UK')"
```

## Companion components

This is the **dedicated/opinionated** SQL replication component. Related:

- [`sling_replication_asset`](https://dagster-component-ui.vercel.app/c/sling_replication_asset) — power-user variant. Bring your own Sling `replication.yaml` with full Sling surface (multi-stream, hooks, custom config).
- [`database_tables_migration`](https://dagster-component-ui.vercel.app/c/database_tables_migration) — recreate target tables with full DDL (PKs, FKs, NOT NULLs) before data lands. Pairs with `mode: truncate` on this component.
- [`database_constraints_migration`](https://dagster-component-ui.vercel.app/c/database_constraints_migration) — data-first companion: apply PKs/FKs/NOT NULLs after Sling has loaded data with `mode: full_refresh`.
- [`database_views_migration`](https://dagster-component-ui.vercel.app/c/database_views_migration) — recreate source views on target.
- [`database_schema_inventory`](https://dagster-component-ui.vercel.app/c/database_schema_inventory) — discover what's in source before the migration.

For the full migration playbook (inventory → DDL → data → views), see the [warehouse_migration walkthrough](https://raw.githubusercontent.com/eric-thomas-dagster/dagster-community-components-cli/main/examples/warehouse_migration.md).

## Requirements

```
dagster
dagster-sling>=0.24.0
```

Sling itself is bundled as a binary inside the `dagster-sling` package — no separate install needed.

## Notes

- **No data lands in Python memory.** Sling streams rows directly source→target as parallel batches.
- **Modes** map to Sling's native modes: `full_refresh` → `full-refresh`, `incremental` → `incremental`, etc.
- **Connection drivers**: For Oracle/Db2 you may need additional system libraries — see Sling's documentation for the relevant native driver requirements.
- **Lineage**: The asset is generated by `@sling_assets` so it shows up in the Dagster UI with native Sling metadata (rows replicated, bytes, runtime).

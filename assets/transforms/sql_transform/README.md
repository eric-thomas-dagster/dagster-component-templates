# SQL Transform

Templated SQL → table (CTAS / INSERT pushdown) OR templated SQL → DataFrame (inline read). Vendor-agnostic via SQLAlchemy URLs.

For teams who live in Snowflake / BigQuery / Redshift / Postgres / Oracle / Db2 / DuckDB / Trino and want a lightweight pushdown asset without spinning up a full dbt project. Mirrors the shape of Dagster's `dagster_snowflake.TemplatedSQLComponent` but works against any SQLAlchemy backend.

## Two modes

| Mode | What it does | Asset value |
|---|---|---|
| `return_dataframe: false` (default) | `CREATE TABLE <dest> AS <sql>` (replace) or `INSERT INTO <dest> <sql>` (append) | `MaterializeResult` (table is the side-effect) |
| `return_dataframe: true` | Executes the SQL as a SELECT, returns its result | `pd.DataFrame` (consumable by downstream pandas assets) |

## One instance, many transforms (`transforms:`)

By default one component instance is one transform asset (`asset_name` + `sql` at the top level). `transforms:` instead declares a list, one component instance producing N assets — each entry is a per-transform override on top of the instance's own shared defaults (`connection_url_env_var`, `group_name`, `kinds`, partitioning, etc.):

```yaml
type: dagster_community_components.SqlTransformComponent
attributes:
  connection_url_env_var: SNOWFLAKE_URL   # shared by every transform below
  group_name: warehouse_transforms        # default for entries that don't override it
  transforms:
    - asset_name: orders_dedup
      destination_table: ANALYTICS.PUBLIC.ORDERS_DEDUP
      sql: |
        SELECT * FROM {{ upstream }}
        QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) = 1
      template_vars:
        upstream: ANALYTICS.PUBLIC.ORDERS_RAW
    - asset_name: payments_summary
      destination_table: ANALYTICS.PUBLIC.PAYMENTS_SUMMARY
      sql: SELECT customer_id, SUM(amount) AS total FROM payments GROUP BY customer_id
      group_name: finance_transforms      # overrides the instance-level default for this one
```

Each entry requires at least `asset_name` and `sql`; any other field this component supports (`destination_table`, `template_vars`, `deps`, `partition_type`, `freshness_max_lag_minutes`, ...) can be set per-entry too. `asset_name`/`sql` at the top level and `transforms:` are mutually exclusive — set one or the other, not both.

## Idempotent partitioned writes (`if_exists: overwrite_partition`)

A partitioned asset with **`if_exists: replace` is rejected at build time** — `replace` issues `DROP TABLE IF EXISTS` + `CREATE TABLE AS <this partition's SELECT>`, which would wipe every *other* partition's data on every single-partition run, not just the one being materialized. `append` avoids that but duplicates rows on a rerun/backfill.

**`if_exists: overwrite_partition`** is the idempotent choice: `DELETE FROM <destination_table> WHERE <partition_columns-derived condition>` then `INSERT INTO`, inside one transaction. Requires **`partition_columns`** (`{dimension_name: destination_column}`) and a single `partition_key` per run (not a backfill range — set `backfill_policy: multi_run` or leave `backfill_policy` unset). The DELETE's values are always bound as real SQL parameters, never string-interpolated. On the very first run (destination table doesn't exist yet), it falls back to a plain `CREATE TABLE AS` — there's nothing to delete yet.

```yaml
if_exists: overwrite_partition
partition_columns:
  date: business_date       # single-axis: exactly one entry, matched against the plain partition_key
  site: site_id             # multi-axis (MultiPartitionsDefinition): one entry per dimension
```

For a multi-axis partition, reference each dimension's value in `sql` via `{{ partition_key.keys_by_dimension.<dimension_name> }}` (Jinja falls back to dict-item access on `keys_by_dimension`, a plain dict) — `{{ partition_key }}` alone renders the combined key string (e.g. `2024-01-01|dc_01`), not a single dimension's value.

## Checks (`checks:`)

Optional blocking/non-blocking checks run after the transform writes, against the same connection:

```yaml
checks:
  - name: no_negative_revenue
    sql: "SELECT COUNT(*) FROM marts.site_kpis WHERE revenue < 0"
    blocking: true
```

Each entry's `sql` is a query whose first row's first column is a violation count (0 passes, any other value fails) — rendered with the same auto-injected partition context (`{{ partition_key }}`, etc.) and `template_vars` as the main transform's `sql`.

## How it works

Connection is via a single SQLAlchemy URL env var, so any warehouse with a SQLAlchemy dialect works:

| Warehouse | URL form |
|---|---|
| Snowflake | `snowflake://user:pwd@account/db/schema?warehouse=COMPUTE_WH` |
| BigQuery  | `bigquery://my-project/my_dataset` *(requires `sqlalchemy-bigquery`)* |
| Redshift  | `redshift+psycopg2://user:pwd@host:5439/dbname` |
| Postgres  | `postgresql://user:pwd@host:5432/dbname` |
| DuckDB    | `duckdb:////tmp/local.db` |
| Oracle    | `oracle+oracledb://user:pwd@host:port/?service_name=...` |
| Db2       | `db2+ibm_db://user:pwd@host:port/db` |
| Trino     | `trino://user@host:8080/catalog` |

## Templating

SQL is rendered via **Jinja2** (with a `str.replace` fallback when Jinja2 isn't installed). Supports conditionals, loops, filters:

```sql
SELECT *
FROM {{ orders_table }}
{% if partition_key %}
WHERE order_date = '{{ partition_key }}'
{% endif %}
```

**In YAML, wrap every `{{ partition_key }}`-style reference in `{% raw %}...{% endraw %}`.** Dagster's component YAML is itself resolved as Jinja2 at load time, before this component ever sees the `sql:` string -- so an unescaped `{{ partition_key }}` gets evaluated (and fails) by dg's own templating pass, which runs long before a partition exists to fill it in. `{% raw %}` tells dg's pass to leave that span untouched, so the literal text reaches this component's own, separate render at materialization time:

```yaml
attributes:
  sql: |
    SELECT * FROM orders
    WHERE order_date = '{% raw %}{{ partition_key }}{% endraw %}'
```

This applies to every auto-injected variable below (`partition_key`, `partition_keys`, `partition_key_range_start`/`_end`, `partition_time_window_start`/`_end`, `asset_key`, `run_id`) and to any `template_vars` key -- dg's own templating pass doesn't know about this component's `template_vars:` either, so those need the same `{% raw %}` protection to reach this component's own render instead of being resolved (and likely failing) at load time.

### Auto-injected context vars

When the asset runs, the following are available in the template (no need to declare in `template_vars`):

| Variable | Set when |
|---|---|
| `partition_key` | Asset is partitioned and a partition is being materialized |
| `partition_key_range_start` / `partition_key_range_end` | Partition-range backfills |
| `partition_time_window_start` / `partition_time_window_end` | Time-window partitions (ISO 8601) |
| `asset_key` | Always — slash-joined asset key path |
| `run_id` | Always — the current Dagster run id |

`template_vars` (user-supplied) override auto-injected vars on name conflict.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of the database connection to use, set up once in this project. Its login is used instead of connection_url_env_var. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `asset_name` | `str` | — | Dagster asset name. Required unless `transforms:` is set (mutually exclusive with it). |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. Auto-inferred from the connection URL scheme if unset (e.g. 'snowflake', 'bigquery', 'redshift'). |
| `group_name` | `str` | `"warehouse_transforms"` | Dagster asset group name. |
| `description` | `str` | — | Asset description shown in the catalog. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Key-value tags for the catalog. |
| `owners` | `List[str]` | — | Asset owners — team names or email addresses. |
| `column_lineage` | `Dict[str, List[str]]` | — | Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or th… _(full docs in schema.json + component README)_ |
| `deps` | `List[str]` | — | Lineage-only upstream asset keys (no data passed at runtime). |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. 'single_run' materializes an entire backfill range in one run: the SQL template is rendered ONCE with partition_key_range_start/partition_key_range_end and partition_t… _(full docs in schema.json + component README)_ |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. Builds a FreshnessPolicy when set. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays 9am). |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_columns` | `Dict[str, str]` | — | Required when if_exists='overwrite_partition'. Maps each partition dimension name to the destination table's own column holding that dimension's value, e.g. {date: capture_date, site: site_id}. For a single-axis (non-mul… _(full docs in schema.json + component README)_ |
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'cron', or None for unpartitioned. |
| `partition_start` | `str` | — | Partition start date in ISO format (e.g. '2024-01-01'). Required for time-based partition types. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_date_column` | `Union[str, int]` | — | Column used to filter the upstream DataFrame to the current date partition key. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'. |
| `partition_static_dim` | `str` | — | Dimension name for the static axis in multi-partitioning, e.g. 'customer'. |
| `partition_static_column` | `Union[str, int]` | — | Column used to filter the upstream DataFrame to the current static partition value. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts (same shape as the ExternalXAsset components). Overrides partition_type/partition_values/partition_static_dim when set -- use t… _(full docs in schema.json + component README)_ |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `if_exists` | `Literal['replace', 'append', 'overwrite_partition']` | `"replace"` | 'replace' issues DROP TABLE IF EXISTS + CREATE TABLE AS -- wipes every OTHER partition too, not just the one this run materializes. 'append' issues INSERT INTO -- rerunning the same partition duplicates its rows. 'overwr… _(full docs in schema.json + component README)_ |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `transforms` | `List[Dict[str, Any]]` | — | One component instance, N transform assets: a list of per-transform overrides, each applied on top of this instance's own field values (connection_url_env_var, group_name, kinds, etc. are shared defaults unless an entry… _(full docs in schema.json + component README)_ |
| `connection_url_env_var` | `str` | `"DATABASE_URL"` | Env var holding a SQLAlchemy URL. Examples: SNOWFLAKE_URL, BIGQUERY_URL, REDSHIFT_URL, POSTGRES_URL, or DATABASE_URL (default) pointed at a local file for a zero-setup demo, e.g. 'duckdb:///demo.db'. |
| `destination_table` | `str` | — | Fully-qualified destination table. Format depends on the warehouse: 'DB.SCHEMA.TABLE' for Snowflake, 'project.dataset.table' (or backticked) for BigQuery, 'schema.table' for Redshift. Required when return_dataframe=false. |
| `sql` | `str` | — | The SELECT body. Required unless `transforms:` is set. Will be wrapped in `CREATE TABLE <dest> AS <sql>` or `INSERT INTO <dest> <sql>` based on if_exists. This string is resolved by dg's own component-YAML Jinja templati… _(full docs in schema.json + component README)_ |
| `template_vars` | `Dict[str, str]` | — | Variables to interpolate into the SQL template. Rendered via Jinja2 when installed (so `{% if ... %}` / `{% for ... %}` work), otherwise a simple `{{ name }}` str.replace fallback. |
| `return_dataframe` | `bool` | `false` | When true, execute the SQL as a SELECT and return its result as a DataFrame asset (no CTAS / INSERT). Useful for inline reads downstream of pandas transforms. When false (default), the SQL is wrapped in CREATE TABLE / IN… _(full docs in schema.json + component README)_ |
| `checks` | `List[Dict[str, Any]]` | — | Optional blocking/non-blocking checks run after the transform writes. Each entry: name (required), sql (required -- a query whose first row's first column is a violation count; 0 passes, any other value fails), blocking… _(full docs in schema.json + component README)_ |
| `upstream_asset_keys` | `Union[str, List[str]]` | — | Upstream Dagster asset keys this transform depends on. Typically external_snowflake_table / external_bigquery_table assets that represent the source warehouse tables. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |

[//]: # (FIELDS:END)

## Examples

### Daily-partitioned Snowflake CTAS (uses auto-injected `partition_key`)

```yaml
type: dagster_community_components.SqlTransformComponent
attributes:
  asset_name: daily_revenue
  connection_url_env_var: SNOWFLAKE_URL
  destination_table: ANALYTICS.PUBLIC.DAILY_REVENUE
  sql: |
    {% raw %}
    SELECT region, SUM(amount) AS revenue
    FROM {{ source_table }}
    WHERE order_date = '{{ partition_key }}'
    GROUP BY region
    {% endraw %}
  template_vars:
    source_table: ANALYTICS.PUBLIC.ORDERS
  partition_type: daily
  partition_start: '2024-01-01'
```

### Weekdays-only cadence (business-day reconciliation)

For data that doesn't exist on weekends (market data, bank feeds), `partition_type: cron` restricts the date axis to any cron expression instead of every calendar day:

```yaml
type: dagster_community_components.SqlTransformComponent
attributes:
  asset_name: daily_reconciliation
  connection_url_env_var: SNOWFLAKE_URL
  sql: |
    {% raw %}
    SELECT * FROM staging.trades WHERE trade_date = '{{ partition_key }}'
    {% endraw %}
  partition_type: cron
  partition_start: '2024-01-01'
  partition_cron_schedule: '0 0 * * 1-5'  # Mon-Fri only
```

### Inline read mode (DataFrame for downstream pandas)

```yaml
type: dagster_community_components.SqlTransformComponent
attributes:
  asset_name: top_customers
  connection_url_env_var: SNOWFLAKE_URL
  return_dataframe: true
  sql: |
    {% raw %}
    SELECT customer_id, SUM(amount) AS lifetime_value
    FROM {{ orders }}
    GROUP BY customer_id
    ORDER BY lifetime_value DESC
    LIMIT 100
    {% endraw %}
  template_vars:
    orders: ANALYTICS.PUBLIC.ORDERS
```

`top_customers` is now a DataFrame asset — a downstream `filter` / `summarize` / `dataframe_to_csv` can consume it directly.

### Conditional Jinja for one component used in both daily-batch and full-refresh

```yaml
sql: |
  {% raw %}
  SELECT *
  FROM {{ source_table }}
  {% if partition_key %}
  WHERE event_date = '{{ partition_key }}'
  {% else %}
  WHERE event_date >= CURRENT_DATE - INTERVAL '30 days'
  {% endif %}
  {% endraw %}
```

The `{% raw %}` block above has to wrap the WHOLE templated body, including the `{% if %}`/`{% else %}`/`{% endif %}` control structure, not just the `{{ }}` variable references inside it -- dg's own load-time pass parses the full Jinja grammar, so an unescaped `{% if partition_key %}` would also be evaluated (and fail, since `partition_key` isn't one of dg's own built-in template scopes) before this component's own render ever runs.

### BigQuery aggregation

```yaml
type: dagster_community_components.SqlTransformComponent
attributes:
  asset_name: daily_revenue
  connection_url_env_var: BIGQUERY_URL
  destination_table: "`my-project.analytics.daily_revenue`"
  sql: |
    {% raw %}
    SELECT
      DATE(created_at) AS day,
      SUM(amount) AS total_revenue,
      COUNT(*) AS order_count
    FROM {{ orders }}
    GROUP BY 1
    ORDER BY 1
    {% endraw %}
  template_vars:
    orders: "`my-project.raw.orders`"
  if_exists: replace
```

## Lineage

`upstream_asset_keys` draws lineage edges in the Dagster graph without loading data at runtime. Pair with `external_snowflake_table` / `external_bigquery_table` so upstream warehouse tables show up as proper Dagster assets.

## When to use vs alternatives

| Use this | Use this instead |
|---|---|
| One CTAS asset with templated SQL | A multi-model pipeline → `dagster-dbt` |
| `dagster_snowflake.TemplatedSQLComponent` shape but vendor-agnostic | `dagster_snowflake.TemplatedSQLComponent` (if Snowflake-only) |
| Quick pushdown with partition_key auto-injection | `sql_query_reader` (static query, no template) |

## Requirements

```
sqlalchemy>=1.4
jinja2>=3.0
pandas>=1.5.0  # only when return_dataframe=true
# Plus a warehouse-specific driver:
# snowflake-sqlalchemy
# sqlalchemy-bigquery
# sqlalchemy-redshift + psycopg2-binary
# psycopg / pymysql / oracledb / ibm_db_sa / duckdb-engine / trino
```

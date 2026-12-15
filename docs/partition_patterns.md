# Partition patterns for sinks + transforms + AI components

## Why this doc exists

Partition-awareness isn't one thing. Different component families need different patterns, and picking the wrong one produces silent bugs or ugly downstream ergonomics. This doc lays out the three legit patterns, which family each fits, and how to declare each in YAML.

## The three patterns

### Pattern A — Per-partition-table (or per-partition-path)

**Shape**: `orders_2025-01-15`, `orders_2025-01-16`, ... — one destination per partition.

**When it fits**:
- Object stores where writes are immutable (`bigquery_export_to_gcs`, `s3_writer`, `gcs_writer`).
- Warehouses **when** the user wants partition-level isolation (drop the partition table, re-run — clean).

**How to declare in YAML** (v0.10.51+ on supported sinks):

```yaml
type: dagster_community_components.BigQueryExportToGcsAssetComponent
attributes:
  destination_uri: "gs://exports/{partition_key}/data_*.parquet"
  partition_type: daily
  partition_start: "2025-01-01"
```

On the 2025-01-15 partition, writes to `gs://exports/2025-01-15/data_*.parquet`. Templates without `{partition_key}` pass through unchanged (unpartitioned or full-refresh assets).

**Trade-off**: proliferates destinations. Analytics queries have to `UNION` across all partition tables/paths — annoying at scale.

### Pattern B — Single table, partition_key as column

**Shape**: one table `orders`, with a `partition_date` column that stores the partition key for each row. Analytics queries just filter `WHERE partition_date = '2025-01-15'`.

**When it fits**:
- Warehouses (snowflake, clickhouse, starrocks, doris, bigquery tables, databricks) — the standard analytics pattern.
- Anywhere downstream consumers already know how to filter by a column.

**How to declare in YAML** (v0.10.53+ on supported warehouse sinks):

```yaml
type: dagster_community_components.DataframeToSnowflakeBulkComponent
attributes:
  asset_name: orders_snowflake
  upstream_asset_key: orders_daily
  table: orders                          # single table
  partition_column: partition_date       # each row gets this column with the partition key
  # Partitioning is inherited from the upstream asset (this sink has no partition_type field);
  # the column is only appended when the asset is partitioned.
```

Materializing partition `2025-01-15` appends rows into `orders` with `partition_date='2025-01-15'`. Downstream `WHERE partition_date = ...` filters cleanly.

**Trade-off**: re-running a partition duplicates rows unless the sink also supports delete-then-insert (see [Idempotent per-partition writes](#idempotent-per-partition-writes) below).

### Pattern C — Straight append (no partition-scoping in the sink)

**Shape**: one table `orders`, no partition awareness on the sink side. Every partition materialization appends rows.

**When it fits**:
- Streaming / event sinks where partition_key is *just a Dagster tracking concept*, not a data-model concept: `dataframe_to_eventhub`, `dataframe_to_kusto` (per-event insert), `dataframe_to_prometheus`.
- Sinks whose downstream consumers dedupe by their own semantics (Kafka log compaction, Redis TTL, etc.).

**How to declare in YAML**:

```yaml
type: dagster_community_components.DataframeToEventHubComponent
attributes:
  # Neither {partition_key} in the destination nor partition_column set.
  # Sink just appends what it's given. Dagster still tracks which partitions
  # materialized when in the run history.
  asset_name: orders_eventhub
  upstream_asset_key: orders_daily
  connection_string_env_var: EVENTHUB_CONNECTION_STRING
  eventhub_name: orders-events
  partition_type: daily
  partition_start: "2025-01-01"
```

Dagster tracks materialization history per partition (backfills, retries) even though the sink itself does nothing partition-specific with the data. That's fine — the partition is metadata on the RUN, not on the ROW.

## Per-family default: which pattern to reach for

| Component family | Default pattern | Notes |
|---|---|---|
| **Object stores** (`s3_*`, `gcs_*`, `azure_blob_*`, `bigquery_export_to_gcs`) | **Pattern A** (per-partition-path) | Immutable writes → per-partition path is the safe default |
| **Warehouse tables** (`snowflake_bulk`, `clickhouse`, `starrocks`, `doris`, `bigquery_table_insert`, `databricks`) | **Pattern B** (partition_column) | The standard analytics pattern. Analytics queries filter on the column |
| **Warehouse tables, batch-loader semantic** (rare, e.g. dimensional-fact rebuild) | Pattern A opt-in | Set `{partition_key}` in `table:` when you WANT per-partition table isolation |
| **Streaming / event sinks** (`event_hub`, `kusto` streaming, `kafka_produce`, `pubsub_publish`, telemetry: `prometheus`, `otlp_*`, `sentry`, `newrelic`) | **Pattern C** (straight append) | Per-event insert. Partition_key stays in Dagster's tracking, not in the data. |
| **Cache sinks** (`redis`, `memcached`, `dynamodb` KV writes) | Pattern C or B depending on key strategy | If the cache key includes partition, Pattern B; if TTL-based expiry, Pattern C |
| **Notification sinks** (`smtp_send`, `pagerduty_notify`, `slack_message`) | Pattern C, `partition_type: null` recommended | Notifications are events, not data; partitioning is misleading. Consider removing the field |

## Idempotent per-partition writes (Pattern B, next step)

**Not yet shipped as of v0.10.53** — this is a follow-up. Sinks with `partition_column` set will get a `partition_mode: append | delete_then_insert` field. `delete_then_insert` means:

1. Before writing, `DELETE FROM {table} WHERE {partition_column} = '{partition_key}'`.
2. Insert the new rows.

That makes partition re-runs idempotent for Pattern B. Per-vendor SQL differs (Snowflake `DELETE`, ClickHouse `ALTER TABLE ... DELETE`, etc.) — sink-by-sink implementation.

## Transforms + AI components

**Most don't need any partition-aware code in their compute.** If the upstream is partitioned, Dagster's IO manager provides the correct slice on load. The transform's compute function operates on that slice unchanged. Just declare `partitions_def` correctly (via YAML `partition_type` or `post_processing`) and it works.

The exception: if the transform's compute *depends* on knowing the partition key (e.g., writing partition-suffixed side outputs, sending partition-specific alerts), thread `context.partition_key` in explicitly:

```python
def _asset(context, upstream):
    if context.has_partition_key:
        context.log.info(f"processing partition {context.partition_key}")
    return transform(upstream)
```

## dbt models

**Use the official `dagster_dbt.DbtProjectComponent`** (which our `DbtDocsEnrichedProjectComponent`
inherits from). It does **not** pass the partition to dbt on its own: two things are needed, a
`partitions_def` on the assets and `--vars` in `cli_args` built from the partition window.

1. A template var that returns the partitions definition, in a module next to `defs.yaml`:

```python
# defs/dbt_nightly/template_vars.py
import dagster as dg


@dg.template_var
def daily_partitions_def() -> dg.DailyPartitionsDefinition:
    return dg.DailyPartitionsDefinition(start_date="2024-01-01")  # add timezone= for a non-UTC DAG
```

2. `defs.yaml`: `post_processing` puts the partitions on every dbt asset, and `cli_args` passes the
   window as `--vars` (Dagster JSON-encodes the mapping for the dbt CLI):

```yaml
type: dagster_dbt.DbtProjectComponent

template_vars_module: .template_vars
attributes:
  project: '{{ context.project_root }}/dbt'
  cli_args:
    - build
    - --vars:
        ds: "{{ partition_time_window.start.strftime('%Y-%m-%d') }}"           # Airflow's {{ ds }}
        data_interval_start: "{{ partition_time_window.start.isoformat() }}"
        data_interval_end: "{{ partition_time_window.end.isoformat() }}"

post_processing:
  assets:
    - target: "*"
      attributes:
        partitions_def: "{{ daily_partitions_def }}"
```

The dbt models read the vars:

```sql
{% if is_incremental() %}
  WHERE event_date >= '{{ var("data_interval_start") }}'
    AND event_date <  '{{ var("data_interval_end") }}'
{% endif %}
```

Notes for a converter writing this from Airflow `dbt run --vars '{"ds": "{{ ds }}"}'` tasks:

- **Run, not only read:** `tests/test_partitioned_dbt_project_recipe.py` builds this exact
  `defs.yaml` + `template_vars.py` around a dbt-duckdb project, loads it with
  `load_from_defs_folder`, materializes partition `2024-03-02` and reads back
  `ds = 2024-03-02`, `data_interval_start = 2024-03-02T00:00:00+00:00`,
  `data_interval_end = 2024-03-03T00:00:00+00:00` (Dagster 1.13.33, dagster-dbt 0.29.33, dbt-core
  1.12.8). As with any `DbtProjectComponent`, the manifest must exist before load (`dg dev` or
  `dagster-dbt project prepare-and-package` writes it).
- `partition_key`, `partition_key_range` and `partition_time_window` are top-level names when
  `cli_args` is resolved (confirmed by that test; an older docs example writes
  `context.partition_time_window`). On an unpartitioned run they are `None`, so use them only when
  every asset of the component is partitioned.
- A backfill run that covers several partitions gets one window spanning them all
  (`partition_time_window.start` of the first, `.end` of the last). A model that must run once per
  day needs a backfill that launches one run per partition, or keeps a `dbt_command_asset` per step.
- `translation: {partitions_def: ...}` works too when the partitions differ per model.
- The registry's `enriched_dbt_project` (`DbtDocsEnrichedProjectComponent`) also reads a per-model
  `meta.dagster.partitions_def` from the dbt YAML; the `cli_args` `--vars` above are still needed.
- Downstream registry components declared with the same `partition_type` / `partition_start` line up
  with the dbt assets partition for partition, so a DAG triggered by the dbt DAG keeps its partitions.
- Not run in this registry's tests: the component is dagster-dbt's, and the recipe above follows its
  documentation.

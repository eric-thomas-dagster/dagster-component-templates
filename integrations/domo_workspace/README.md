# `DomoWorkspaceComponent`

Push warehouse-computed data into **Domo** datasets via the Stream API, and optionally observe uploads made outside Dagster (Domo Workbench, a manual upload, another tool).

## Why Domo needs its own component (not reverse-ETL, not ingestion)

Domo is simultaneously an ingestion tool, a proprietary dataset store, and a BI layer. Its ~1,000 built-in connectors land data **inside Domo's own dataset store**, not your warehouse — unlike Fivetran/Airbyte, where the destination is your warehouse and Dagster only needs to *observe* the sync (see `fivetran_usage_observation_sensor`). That makes "get data into Domo" a genuinely separate data-movement problem:

- **This component** — warehouse → Domo (push, via the Stream API). Use it to feed a Domo dashboard from data your Dagster pipelines already computed.
- **A pull-out ingestion component** (not built here) — Domo's dataset store → warehouse, for data that only exists inside Domo (a connector Dagster doesn't have, or a dataset someone built directly in Domo).
- **An `external_*` declare-only asset** (not built here) — no data movement, just "this warehouse table feeds that Domo dashboard" for catalog lineage.

## Auth

Domo's standard OAuth2 client-credentials grant (`client_id_env_var` / `client_secret_env_var`, both read from `developer.domo.com`). Like every other credential field in this registry, an unset env var does not crash the whole code location — `_get_bearer_token()` raises a clear `ValueError` only when the component actually needs a token (at `write_state_to_path`, push, or the polling sensor), never at YAML resolution or class construction.

## `source` — where `source_sql` runs

Supply exactly one:

```yaml
source:
  sqlalchemy_url_env_var: WAREHOUSE_URL     # any SQLAlchemy URL — Postgres, Snowflake, BigQuery, etc.
```

```yaml
source:
  redshift_cluster_identifier: my-cluster   # or redshift_workgroup_name for Serverless
  redshift_database: analytics
  redshift_db_user: admin                   # or redshift_secret_arn_env_var
  redshift_region: us-east-1
```

The Redshift path uses the Redshift Data API (no persistent connection — same client `aws_redshift` already uses), polling `describe_statement` to completion before paginating `get_statement_result`.

## `datasets_by_name` — one entry per Domo dataset

```yaml
datasets_by_name:
  site_kpis:
    dataset_name: "Site KPIs"          # Domo display name; default is the mapping key
    deps: [marts/site_kpis]
    columns:
      - { name: business_date, type: DATE }
      - { name: site_id, type: STRING }
      - { name: revenue, type: DECIMAL }
    source_sql: >
      SELECT business_date, site_id, revenue FROM marts.site_kpis
      WHERE business_date = '{partition_key}'
    update_method: REPLACE            # APPEND | REPLACE | UPSERT
    # upsert_key_columns: [business_date, site_id]   # required when update_method=UPSERT
```

`columns` (type one of `STRING`/`DECIMAL`/`LONG`/`DOUBLE`/`DATE`/`DATETIME`, Domo's own valid set) and `source_sql` are required unless `action: noop`. `{partition_key}` is substituted into `source_sql` at execute time, same convention as every other partitioned asset in this registry. On first push for a dataset with no cached `dataset_id`/`stream_id`, the component does a live name-based lookup before creating a new dataset+stream (`POST /v1/streams`, which creates both together) — so re-running without reloading the code location can't create duplicate streams.

A dataset Domo's own connectors (or a human in Workbench) populate entirely is `action: noop` — Dagster declares it for lineage/`deps:` purposes but never pushes to it.

## Partitioning

Same `partition_type`/`partition_start`/`partition_cron_schedule`/`partition_values`/`dynamic_partition_name` fields as every other partitioned workspace component in this registry (`daily`/`weekly`/`monthly`/`hourly`/`cron`/`static`/`dynamic`). Applies the same `partitions_def` to every dataset.

## Not atomic — commit failure handling

Domo's Stream API is explicitly not atomic (confirmed against the official `pydomo` SDK): a part-upload failure after some parts have already uploaded leaves an **uncommitted** execution, which Domo eventually discards on its own — nothing lands in the dataset. This component never calls `commit` after a failed part upload; it logs the stream/execution id and re-raises, so the Dagster run fails loudly rather than silently committing a partial upload.

## Observing uploads Dagster didn't make

```yaml
polling_sensor: true
observation_interval_seconds: 300
```

One shared sensor polls `GET /v1/streams/{id}/executions` for each dataset with a cached `stream_id`. A successful execution is reported as an `AssetObservation` **unless** its id already appears in this asset's own materialization metadata (`domo/execution_id`) — the same run-id-metadata dedup idiom this registry's other polling sensors use (e.g. the `aws_glue` observation sensor) — so a Dagster-made push is never double-reported as an externally-made one.

## Demo mode

`demo_mode: true` replaces every real Domo API call (OAuth token, dataset/stream lookup, push, the sensor's execution listing) with a synthetic/simulated equivalent, deterministic per dataset name. Use it to exercise the whole shape — multi-dataset push, partitions, the sensor's dedup — with no real Domo account.

## Companion components

- **`qlik_cloud_workspace` / `enriched_powerbi_workspace`** — other BI-layer workspace components in this registry, for platforms where Dagster observes/reloads rather than pushes data.
- **`aws_redshift`** — shares this component's Redshift Data API source path.
- **`warehouse_schema_assets`** — the natural upstream: enumerate the warehouse tables a Domo dataset's `source_sql` reads from.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `domo_instance` | `str` | Domo instance subdomain (e.g. 'mycompany' for mycompany.domo.com). Used only for building clickable dashboard links -- all API calls go to api.domo.com. |
| `client_id_env_var` | `str` | Env var holding the Domo OAuth2 client ID (from developer.domo.com). |
| `client_secret_env_var` | `str` | Env var holding the Domo OAuth2 client secret. |
| `datasets_by_name` | `Dict[str, Dict[str, Any]]` | One entry per Domo dataset, keyed by a short name used for the Dagster asset key (and as the Domo dataset name if dataset_name is omitted). Per-entry keys: dataset_name (Domo display name, default: the mapping key), data… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"domo"` | Dagster asset group. |
| `kinds` | `List[str]` | — | Asset kinds badge. Default: ['domo', 'bi']. |
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Additional asset tags. |
| `owners` | `List[str]` | — | Asset owners (team names / email addresses). |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily'\|'weekly'\|'monthly'\|'hourly'\|'cron'\|'static'\|'dynamic', or None for unpartitioned. Applies the SAME partitions_def to every dataset. |
| `partition_start` | `str` | — | ISO start date for time-based partition types (e.g. '2024-01-01'). |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for partition_type='static'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `demo_mode` | `bool` | `false` | Skip real Domo API calls entirely. Dataset/stream lookup returns synthetic ids, push logs a simulated upload lifecycle, the polling sensor simulates an occasional externally-made execution. Use to smoke-test the whole sh… _(full docs in schema.json + component README)_ |
| `source` | `DomoSourceConfig` | — | Where source_sql is read from. Required unless every dataset in datasets_by_name has action='noop' (observe-only, no push). |
| `asset_key_prefix` | `List[str]` | — | Prefix for every emitted asset key. Default: ['domo']. |
| `polling_sensor` | `bool` | `false` | If true, adds ONE sensor polling GET /v1/streams/{id}/executions for each dataset and emitting AssetObservation for successful executions Dagster itself did not create (Domo Workbench, manual upload, another tool) -- det… _(full docs in schema.json + component README)_ |
| `observation_interval_seconds` | `int` | `300` | Seconds between sensor polls. Only used when polling_sensor=True. |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'). |
| `defs_state` | `ResolvedDefsStateConfig` | `DefsStateConfigArgs.local_filesystem()` | — |

[//]: # (FIELDS:END)

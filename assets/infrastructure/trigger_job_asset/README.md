# TriggerJobAsset

An asset that launches another Dagster job (or an ad-hoc asset selection) with config — the Airflow `TriggerDagRunOperator` equivalent, Dagster-to-Dagster. `wait=True` (default) waits for it to finish; `wait=False` fires it in the background and returns immediately.

Two related components in this repo cover adjacent but different cases — this one fills the real gap between them:

| Component | Shape |
|---|---|
| `jobs/airflow_trigger_job` | Dagster → an **external Airflow** DAG, via REST API. |
| `sensors/asset_to_job_trigger_sensor` | **Reactive**: a sensor fires a job when an asset materializes. |
| **`trigger_job_asset` (this one)** | An **asset** that launches another **Dagster** job, waiting or not. |

## How it works

Verified against this repo's own `assets/ai/dagster_workflow_tools` component before writing anything: `dagster.execute_job` (a real, documented, synchronous, out-of-process execution entrypoint) with a `ReconstructableJob` built via `dagster._core.definitions.reconstruct.build_reconstructable_job` is the correct mechanism for `wait=True`. `instance.submit_run` — the obvious candidate for fire-and-forget — needs a live `BaseWorkspaceRequestContext` that a running op does not have; that's a confirmed architectural gap in Dagster itself (documented in `dagster_workflow_tools`'s own docstring), not something this component works around.

## `wait: false` — fire-and-forget (Airflow's `wait_for_completion=False`)

Confirmed live, not guessed: `execute_job` itself is just `instance.create_run_for_job(...)` (synchronous, returns a real run_id immediately, before any step has executed) followed by `dagster._core.execution.api.execute_run(...)` (the actual, slower execution). `wait=False` splits those two steps: it creates the run synchronously (so you get a real `triggered_run_id` back right away) and executes it in a background thread, returning without waiting. No `instance.submit_run`/workspace context needed at all.

```yaml
attributes:
  wait: false
  # timeout_seconds is rejected when wait=false -- there's nothing to time out if not waiting
```

The triggered run keeps executing after this asset materializes; this asset has no way to report whether it eventually succeeded or failed (look it up by `triggered_run_id` in the Dagster UI/API). `metadata.waited` tells you which mode ran.

## Usage

```yaml
type: dagster_community_components.TriggerJobAssetComponent
attributes:
  asset_key: pipeline/trigger_downstream_job
  definitions_module: my_project.definitions:defs
  job_name: nightly_rollup_job        # or asset_keys: [...] for an ad-hoc selection
  run_config:
    ops:
      rollup:
        config:
          mode: full
  tags:
    triggered_from: pipeline
```

`definitions_module` is `'pkg.module'` or `'pkg.module:attr'` (default attr `defs`) — the target `Definitions` object containing the job (or assets) to launch. Set exactly one of `job_name` (an existing named job) or `asset_keys` (an ad-hoc asset-selection job, built the same way `dagster_workflow_tools`'s `materialize_assets` tool does).

Every triggered run is tagged `dagster-community/triggered-by=<this asset's key>` plus any `tags` you set, for audit. `run_config` and `partition_key` are passed straight through to the triggered run.

## `template_vars` — compute the triggered run's partition at run time

Airflow's `TriggerDagRunOperator(logical_date="{{ ds }}")`. With `template_vars: true`,
`partition_key`, `run_config` (string values, recursively) and `tags` are rendered from the
current run when the job is triggered -- `"{partition_key}"` for the same key, `"{prev_ds}"` for
the previous day:

```yaml
attributes:
  asset_key: pipeline/trigger_yesterday
  definitions_module: my_project.definitions
  job_name: daily_reconcile
  deps: [warehouse/daily_orders]
  template_vars: true
  partition_key: "{prev_ds}"
  tags: {source_partition: "{partition_key}"}
```

This asset is unpartitioned: put it in a partitioned job and the values are that run's partition.
The triggered key is recorded as `triggered_partition_key` metadata.

Write run-time values as single-brace `{name}`. Dagster renders every component string through
Jinja when the YAML **loads**, so Airflow's `{{ ds }}` would already be gone (rendered to an empty
string) by the time the run starts; `{ds}` survives to run time.

| Airflow | Here | Value |
|---|---|---|
| `{{ ds }}` | `{ds}` | `YYYY-MM-DD` of the logical date (the start of the run's partition window) |
| `{{ ds_nodash }}` | `{ds_nodash}` | `YYYYMMDD` |
| `{{ ts }}` | `{ts}` | ISO logical datetime, e.g. `2026-01-03T00:00:00+00:00` |
| `{{ ts_nodash }}` | `{ts_nodash}` | `YYYYMMDDTHHMMSS` |
| `{{ logical_date }}` | `{logical_date}` | ISO logical datetime (same as `{ts}`) |
| `{{ logical_date.strftime("%H") }}`, `{{ ts \| ... }}` | `{logical_date:%H}`, `{ts:%Y/%m/%d}`, `{data_interval_end:%Y%m%d%H}` | any date/time name with a strftime format after a colon (`ds`, `ts`, `logical_date`, `data_interval_start/_end`, `prev_ds`/`next_ds`, a time-based `partition_date`/`_start`/`_end`); on a non-date value (`run_id`, a non-date partition key) the run fails |
| `{{ data_interval_start }}` / `{{ data_interval_end }}` | `{data_interval_start}` / `{data_interval_end}` | ISO datetimes of the partition window |
| `{{ prev_ds }}` / `{{ next_ds }}` (+ `_nodash`) | `{prev_ds}` / `{next_ds}` (+ `_nodash`) | the calendar day before / after `ds` |
| `{{ ti.try_number }}` | `{try_number}` / `{retry_number}` | 1-based attempt / 0-based retry of this step (Control-M `%%RUNCOUNT`-style counters) |
| `{{ macros.ds_add(ds, -3) }}` | `{ds:-3d}`, `{ds_nodash:+1w}`, `{ts:-2h:%H}` | a date/time name shifted by days (`d`), hours (`h`) or weeks (`w`), keeping the name's own layout unless a strftime format follows (`{ds:-3d:%Y%m%d}`) |
| `{{ run_id }}` | `{run_id}` | the Dagster run id |
| `{{ params.x }}` / `{{ dag_run.conf }}` | — | use run config / env vars instead |
| — | `{partition_key}` | the partition key (comma-joined for a single-run backfill range) |
| — | `{partition_date}`, `{partition_start}`, `{partition_end}` | time-window date / ISO bounds |
| — | `{partition_<dimension>}` | each dimension's key of a multi-partition |

- Only these names are replaced. Other braces -- JSON, awk's `'{print $1}'`, `{anything_else}` --
  and shell expansion `${ds}` are left exactly as written (no `str.format`).
- **Unpartitioned run:** `ds`/`ts` come from the schedule tick (the run's
  `dagster/scheduled_execution_time` tag), else the current UTC time, and `data_interval_start ==
  data_interval_end`. That is the tick's own date, not Airflow's "previous interval" -- partition the
  asset (or use `{prev_ds}`) for Airflow's exact semantics. A `{partition_*}` name in an unpartitioned
  run fails the run with a clear error instead of running with an empty value.
- **Pinning the logical date / Airflow 2 intervals (unpartitioned runs):** the run tag
  `template_vars/logical_date` (ISO date or datetime) overrides the schedule tick, e.g. to rerun a past
  business date by hand. The run tags `template_vars/interval_cron` (+ `template_vars/interval_timezone`,
  default UTC) reproduce Airflow 2's data interval: `data_interval_end` is the tick,
  `data_interval_start` the cron's previous tick, and `ds` / `ts` / `logical_date` = `data_interval_start`.
  Set them through `cron_schedule`'s `tags`, e.g. `tags: {"template_vars/interval_cron": "30 4 * * 1-5"}`.
- A partition key that isn't time-based but reads as a date (`2026-01-03`, `20260103`,
  `2026-01-03-05:00`) is used as the logical date.

## `conf` — Airflow's `TriggerDagRunOperator(conf=...)`

`conf` is a dict the triggered run receives as config of the ops or assets named in `conf_to`
(the target tasks that read `dag_run.conf`). It is merged into `run_config` as
`ops: {<op>: {config: <conf>}}` (over any config `run_config` already gives that op), and the whole
`run_config` is validated against the target job **before** the run is launched: a conf key the
target's config schema does not accept, or a `conf_to` name that is not in the target job, fails this
step and launches nothing. The conf is also recorded on the triggered run as the tag
`dagster-community/conf` (JSON). With `template_vars: true`, string values in `conf` are rendered like
`run_config`.

```yaml
type: dagster_community_components.TriggerJobAssetComponent
attributes:
  asset_key: dbt_nightly/trigger_warehouse
  definitions_module: my_project.definitions
  job_name: warehouse_daily_job
  template_vars: true
  conf: {source: dbt_nightly, run_date: "{ds}"}
  conf_to: [warehouse/load_orders]   # an asset key (its op is warehouse__load_orders) or an op name
```

The target reads it as ordinary Dagster config:

```python
class TriggerConf(dg.Config):
    source: str
    run_date: str

@dg.asset(key=["warehouse", "load_orders"])
def load_orders(config: TriggerConf): ...
```

A converter can check the mapping statically: every `conf_to` entry must be an asset or op of the
target job, and every `conf` key a field of that asset's `Config`; the component checks both again at
run time, before launching.

## Partitions

The standard partition fields (`partition_type`, `partition_start`, `partition_values`,
`partition_cron_schedule`, `partition_end_offset`, `partition_timezone`, `dynamic_partition_name`,
`partition_dimensions`, `backfill_policy`) make the trigger asset itself partitioned, so it can sit in a
ds-partitioned job even when nothing upstream is partitioned (Dagster refuses a partitioned schedule over
only unpartitioned assets). With `template_vars` the values are its own partition:

```yaml
attributes:
  asset_key: trigger/downstream_daily
  definitions_module: my_project.defs:defs
  job_name: downstream_daily_job
  partition_type: daily
  partition_start: "2026-01-01"
  template_vars: true
  partition_key: "{prev_ds}"
```

## Concurrency, retries, and timeouts

- `pool: <name>` — Dagster's native named concurrency pool (Airflow's `pool`), sharing a fixed number of slots across every asset/op using the same pool name. The slot count is configured at the deployment level (`dagster.yaml`'s `concurrency: pools:`, or the Dagster+ UI).
- `retry_policy_max_retries`/`retry_policy_delay_seconds`/`retry_policy_backoff` — a `RetryPolicy` for THIS trigger asset's own step. A retry re-triggers the downstream job again (`dagster.execute_job` has no retry of its own).
- `timeout_seconds` — bounds how long THIS step waits, via a background-thread wrapper. `dagster.execute_job` has no native timeout, and the triggered run is NOT terminated on timeout -- it keeps running until it finishes on its own.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

### depends_on_past

`depends_on_past: true` is Airflow's `depends_on_past` on a time-partitioned asset: the asset
depends on its own previous partition (`TimeWindowPartitionMapping(-1, -1)`), so a backfill runs the
partitions in order, and a partition whose previous partition is not materialized fails before doing
any work. The definition's first partition goes ahead. Static, dynamic and multi partitions are
rejected when the definitions load.

```yaml
partition_type: daily
partition_start: "2026-01-01"
depends_on_past: true
```

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_key` | `str` | Dagster asset key for this trigger asset, slash-delimited (e.g. 'pipeline/trigger_downstream'). |
| `definitions_module` | `str` | 'pkg.module' or 'pkg.module:attr' (default attr 'defs') pointing at the target Definitions containing the job/assets to run. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `timeout_seconds` | `float` | — | Fail this trigger asset if the triggered job hasn't finished after this many seconds. Enforced via a background-thread wrapper -- dagster.execute_job has no native timeout, and the triggered run is NOT terminated on time… _(full docs in schema.json + component README)_ |

### conf

| Field | Type | Default | Description |
|---|---|---|---|
| `conf` | `dict` | — | Airflow's TriggerDagRunOperator conf, passed as config of every op/asset in `conf_to`, validated against the target before launch, and recorded as the tag `dagster-community/conf`. |
| `conf_to` | `list[str]` | — | Ops or asset keys in the target job that receive `conf` as their config. Required with `conf`. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Extra tags on the triggered run (in addition to dagster-community/triggered-by). |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for this trigger asset's own lineage (in this component's own pipeline, separate from definitions_module's graph). |
| `group_name` | `str` | `"infrastructure"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog (distinct from `tags`, which land on the triggered RUN). |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. |
| `backfill_policy` | `str` | — | Backfill execution strategy for a partitioned asset: 'single_run' (a whole backfill range in one run; {partition_key} is then the comma-joined keys and {ds} / {data_interval_start} / {data_interval_end} span the range) o… _(full docs in schema.json + component README)_ |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_key` | `str` | — | Partition key for the triggered run, if the target job/assets are partitioned. With template_vars it can be computed from this run at run time, e.g. '{partition_key}' (the same key), '{prev_ds}' (the previous day) or '{ds_nodash}'. |
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None for unpartitioned (default). Partitioning this asset lets it share a partitioned job (e.g. a ds-partitioned Airflow DA… _(full docs in schema.json + component README)_ |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on THIS trigger asset's own step if it fails. Defines a RetryPolicy -- re-triggers the downstream job again on retry (dagster.execute_job has no built-in retry of its own). |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `job_name` | `str` | — | Name of an existing job in definitions_module to run. Set this or asset_keys, not both. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `asset_keys` | `List[str]` | — | Asset keys in definitions_module to run as an ad-hoc selection job. Set this or job_name, not both. |
| `run_config` | `Dict[str, Any]` | — | Run config passed to the triggered run. |
| `template_vars` | `bool` | `false` | Opt-in: substitute run-time values written as `{name}` into partition_key, run_config (string values, recursively) and tags when the job is triggered: {partition_key}, {partition_date}, {partition_start}, {partition_end}… _(full docs in schema.json + component README)_ |
| `wait` | `bool` | `true` | True (default): wait synchronously for the triggered job to finish -- Airflow's TriggerDagRunOperator(wait_for_completion=True). False: fire-and-forget -- create the run (a real run_id is returned immediately) and return… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `pool` | `str` | — | Dagster's native named concurrency pool (e.g. Airflow's `pool` -- a fixed number of slots shared across every asset/op using the same pool name). The pool's own slot count is configured at the deployment level (dagster.y… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Requirements

```
dagster
```

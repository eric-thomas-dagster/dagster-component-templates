# `DbtCloudTriggerJobComponent`

Kick off a dbt Cloud job run from a Dagster op-job. The missing "Dagster triggers dbt Cloud" primitive — closes the gap between the observing-only `dbt_cloud_job_sensor` (dbt Cloud → Dagster) and the local-only `dbt_run_job` (dbt Core via subprocess).

Wraps [`DbtCloudResource.run_job_and_poll`](https://docs.dagster.io/api/libraries/dagster-dbt#dagster_dbt.DbtCloudResource) so YAML is enough to build the trigger — no custom op file.

## When to use this

- You want a Dagster sensor / schedule / upstream-event to trigger a **dbt Cloud** run (not dbt Core).
- The `dbt_cloud_job_sensor` component gives you the reverse (observe dbt Cloud completions to trigger downstream Dagster work). This component completes the round-trip.
- Common pairing: `snowflake_workspace polling_sensor: true` fires on Snowpipe load events → a Dagster sensor targets `DbtCloudTriggerJobComponent`'s `job_name` → dbt Cloud job runs → optionally, `dbt_cloud_job_sensor` observes the completion and triggers downstream Dagster mart work.

## Dependencies

Requires a registered `DbtCloudResource` — commonly via the community `dbt_cloud_resource` component (which registers `dagster_dbt.DbtCloudResource` behind YAML).

```yaml
# resources.yaml — register the dbt Cloud resource ONCE per code location
type: dagster_community_components.DbtCloudResourceComponent
attributes:
  resource_key: dbt_cloud_resource
  auth_token_env_var: DBT_CLOUD_API_TOKEN
  account_id: 12345
```

Then reference the resource key from this component:

```yaml
# jobs/dbt_build_hourly.yaml
type: dagster_community_components.DbtCloudTriggerJobComponent
attributes:
  job_name: dbt_build_hourly_job
  dbt_cloud_job_id: 67890
  dbt_cloud_resource_key: dbt_cloud_resource     # matches the resource above
  wait_for_completion: true
  cause: "Triggered by Dagster on Snowpipe load event"
```

## How it wires into a Dagster sensor

The sensor / schedule / upstream event references this component's `job_name`. Example — a filesystem_monitor variant that fires when Snowpipe emits AssetObservations:

```yaml
# sensors/snowpipe_to_dbt_cloud.yaml
type: dagster_community_components.SnowflakeSnowpipeLoadSensorComponent
attributes:
  sensor_name: snowpipe_to_dbt_cloud
  job_name: dbt_build_hourly_job    # ← same string as DbtCloudTriggerJobComponent.job_name above
  pipe_name: FUEL_AND_TRADING_PIPE
  # … (Snowflake auth fields)
```

The chain: Snowpipe load → sensor tick → sensor emits `RunRequest(job_name="dbt_build_hourly_job")` → Dagster launches the op-job → op calls `DbtCloudResource.run_job_and_poll(job_id=67890)` → dbt Cloud runs → op emits per-model `AssetMaterialization` events → downstream Dagster assets automate on those materializations.

## Fields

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

Asset shape (`asset_name`) only: with `continue`, no dbt Cloud call is made and the metadata also has `dbt_cloud/job_id`. The job shape is unchanged: its op already succeeds outside the window (metadata `run_window/skipped`).

## Freshness: `freshness_max_lag_minutes` / `freshness_cron`

Same fields as `shell_command_asset` and `task_chain_asset`. `freshness_max_lag_minutes` puts a
freshness policy on the asset (a time window of that many minutes); with `freshness_cron` as well,
the policy is a cron deadline (`FreshnessPolicy.cron(deadline_cron=freshness_cron,
lower_bound_delta=freshness_max_lag_minutes)`). Unset (default): no freshness policy.

Asset shape (`asset_name`) only; the job shape has no asset to carry a policy.

## Partitions (asset shape)

On the asset shape (`asset_name`), the standard partition fields (`partition_type`, `partition_start`,
`partition_values`, `partition_dimensions`, `backfill_policy`, ...). A run of a partition substitutes
`{partition_key}` in `cause`, `steps_override`, `schema_override`, `git_branch` and `git_sha`. The job
shape rejects them. Unset (default): unpartitioned, fields used as written.

## `partition_rows`: row-valued static partitions

A RunMyJobs loop over a table feeds each iteration several columns of a row. `partition_rows` lists the
rows; each row's `key` becomes one static partition, and a run of a partition substitutes
`{partition.<column>}` with that row's value in `cause`, `steps_override`, `schema_override`, `git_branch` and `git_sha` (asset shape only) (`{partition.key}` is the key). Leave
`partition_type` unset (or `static`) and `partition_values` / `partition_dimensions` unset. A run must
target exactly one partition; a column the row doesn't have fails the run.

```yaml
attributes:
  asset_name: mart/by_region
  steps_override: ["dbt build --select {partition.selector}"]
  partition_rows:
    - {key: eu, selector: "tag:eu"}
    - {key: us, selector: "tag:us"}
```

## `continue_on_failure` and `failure_check`

Same fields and names as `shell_command_asset`. `continue_on_failure: true` makes a failure of the dbt Cloud call (the run errored or was cancelled, a poll timeout, an API error)
still **materialize** the asset, with metadata `failed: true` and `failure_reason`, so the assets after
it run (RunMyJobs "mark completed on error"). `failure_check: warn` declares a non-blocking asset check
`tolerated_failure` that fails with WARN severity when the latest materialization recorded such a
failure, so it shows in the UI. Defaults: `continue_on_failure: false` (a failure fails the run),
`failure_check: none`.

```yaml
attributes:
  continue_on_failure: true
  failure_check: warn
```

On the job shape, `continue_on_failure` makes the op succeed with that output metadata; `failure_check` needs the asset shape.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `dbt_cloud_job_id` | `int` | dbt Cloud job ID to trigger (numeric — from the dbt Cloud UI URL or the dbt Cloud REST API). |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `wait_for_completion` | `bool` | `true` | If true, the op blocks until the dbt Cloud run terminates (uses `run_job_and_poll`). If false, the op returns as soon as dbt Cloud accepts the trigger (uses `run_job`). |
| `poll_interval_seconds` | `float` | `10.0` | Seconds between polls to dbt Cloud for run status. Ignored when `wait_for_completion: false`. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Dagster job tags — applied to every run of this job. |
| `asset_name` | `str` | — | If set, this component emits a real materializable `@dg.asset` (with `deps`) instead of a plain op-job — so the triggered dbt Cloud run can sit in the asset graph with upstream dependencies, be targeted by automation con… _(full docs in schema.json + component README)_ |
| `deps` | `List[str]` | — | Upstream asset keys (slash-separated form, e.g. 'raw/snowpipe_landing'). Only used when `asset_name` is set. |
| `group_name` | `str` | — | Asset group name. Only used when `asset_name` is set. |
| `description` | `str` | — | Description shown in the Dagster UI -- on the asset (asset shape) or on the job and its op (job shape). Unset: 'Triggers dbt Cloud job <id> and waits for completion.' on the asset, no description on the job (as before). |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. Only used when `asset_name` is set (op-jobs have no owners). |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Key-value tags on the asset in the Dagster catalog. Only used when `asset_name` is set; for the job shape use `tags` (run tags). |
| `backfill_policy` | `str` | — | Backfill execution strategy for a partitioned asset: 'single_run' (a whole backfill range in one run; {partition_key} is then the comma-joined keys and {ds} / {data_interval_start} / {data_interval_end} span the range) o… _(full docs in schema.json + component README)_ |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None for unpartitioned (default). Partitioning this asset lets it share a partitioned job (e.g. a ds-partitioned Airflow DA… _(full docs in schema.json + component README)_ |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields. |
| `partition_rows` | `List[Dict[str, Any]]` | — | Row-valued static partitions (a RunMyJobs loop over a table): [{key: ..., <column>: <value>, ...}]. One static partition per row's `key`; a run of a partition substitutes `{partition.<column>}` with that row's value in c… _(full docs in schema.json + component README)_ |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `job_name` | `str` | — | Dagster op-job name. Use this in sensor/schedule `job_name:` fields to target this job for triggering. Required unless `asset_name` is set. |
| `default_status` | `str` | `"STOPPED"` | Initial schedule status: STOPPED or RUNNING. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `dbt_cloud_resource_key` | `str` | `"dbt_cloud_resource"` | Resource key of a registered `dagster_dbt.DbtCloudResource` (commonly via the `dbt_cloud_resource` community component). |
| `poll_timeout_seconds` | `float` | — | Overall timeout (seconds) for a synchronous run. None = no timeout (dbt Cloud runs can be long). Ignored when `wait_for_completion: false`. |
| `step_timeout_seconds` | `int` | — | Dagster's own run-monitoring step timeout -- an EXTERNAL wall-clock bound enforced by Dagster's execution machinery (the `dagster/max_runtime` run tag, checked by the run-monitoring daemon's `check_run_timeout`), NOT by… _(full docs in schema.json + component README)_ |
| `cause` | `str` | `"Triggered by Dagster"` | dbt Cloud's `cause` field on the run — a short string shown in the dbt Cloud UI explaining WHY the run started. |
| `steps_override` | `List[str]` | — | dbt Cloud per-run `steps_override` — replaces the job's configured steps for this run only. E.g. `['dbt build --select tag:hourly']`. |
| `schema_override` | `str` | — | dbt Cloud per-run `schema_override` — target schema for this run only. Useful for branch-deployment isolation. |
| `git_branch` | `str` | — | dbt Cloud per-run `git_branch` — run against this branch instead of the job's configured branch. |
| `git_sha` | `str` | — | dbt Cloud per-run `git_sha` — run against this exact commit. |
| `emit_materializations_for` | `List[str]` | — | Optional list of asset keys (slash-separated form, e.g. 'mart/daily_summary'). After the dbt Cloud run succeeds, the op emits one `AssetMaterialization` event per key so the run edges into Dagster's asset graph. Requires… _(full docs in schema.json + component README)_ |
| `schedule` | `str` | — | Optional cron string (e.g. '0 3 * * *'). If set, attaches a `ScheduleDefinition` that triggers this job on cron. Ignored when `asset_name` is set (use an automation condition or a separate schedule/sensor targeting the asset instead). |
| `on_window_closed` | `Literal['skip_downstream', 'continue']` | `"skip_downstream"` | What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does to the assets after this one. 'skip_downstream' (default): the asset is not materialized, so Dagster skips every asset that depen… _(full docs in schema.json + component README)_ |
| `continue_on_failure` | `bool` | `false` | If True, a failed dbt Cloud call (the run errored or was cancelled, a poll timeout, an API error) still succeeds, with metadata `failed: true` and `failure_reason`, so downstream assets keep running (RunMyJobs 'mark comp… _(full docs in schema.json + component README)_ |
| `failure_check` | `Literal['none', 'warn']` | `"none"` | 'warn': declare an asset check `tolerated_failure` on this asset that fails with WARN severity when its latest materialization recorded a failure that continue_on_failure tolerated (metadata `failed: true`), so the carri… _(full docs in schema.json + component README)_ |
| `dry_run` | `bool` | `false` | Log what would be triggered (job id, cause, any per-run overrides) and skip the actual dbt Cloud API call -- no resource is looked up, nothing goes over the network. Output metadata always includes dry_run so a materiali… _(full docs in schema.json + component README)_ |
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York mon,tue,wed,thu,fri'). Outside this window, the run SKIPS cleanly instead of triggering or failing -- dbt Cloud is not called. Asset shape (`asset_name`)… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `run_window_only_on` | `List[str]` | — | Calendar days the asset may run on at all: the date (in run_window's timezone) must match at least one entry, else the run skips (not fails). Same vocabulary as run_window_exclude_dates: 'month_start', 'month_end', 'firs… _(full docs in schema.json + component README)_ |
| `run_window_holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with run_window_holiday_calendar's dates they make 'business_day', 'first_business_day' and 'last_business_day' skip holidays, and are what the 'holi… _(full docs in schema.json + component README)_ |
| `run_window_holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `pool` | `str` | — | Dagster's native named concurrency pool (e.g. Airflow's `pool` -- a fixed number of slots shared across every asset/op using the same pool name, e.g. a dbt Cloud account-level concurrent-run cap). The pool's own slot cou… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Run window (`run_window` and its calendar fields)

The same `run_window` support as `shell_command_asset` (an identical inlined block, kept in sync by `tests/test_run_window_drift.py`): `run_window` ('HH:MM-HH:MM tz [days]'), `run_window_exclude_dates`, `run_window_only_on`, `run_window_holidays`, `run_window_holiday_calendar` (optional `holidays` package). Outside the window dbt Cloud is not called and nothing fails:

- **Asset shape** (`asset_name`): the asset yields no materialization, and real downstream dependents skip too. Only with `run_window` or `run_window_only_on` set is the asset's output made optional; unset, it is exactly as before.
- **Job shape** (`job_name`): the op succeeds without triggering, logs why, and records `run_window/skipped: true` in its output metadata. `emit_materializations_for` events are not emitted.

```yaml
attributes:
  asset_name: mart/month_end_close
  dbt_cloud_job_id: 67890
  run_window: "06:00-20:00 America/New_York"
  run_window_only_on: [last_business_day]
  run_window_holiday_calendar: US
```


## Emitting `AssetMaterialization` events

The `emit_materializations_for` field is the seam that makes the dbt Cloud run visible in Dagster's asset graph. Without it, the run happens but no asset lineage edges into or out of it. Common configuration:

```yaml
emit_materializations_for:
  - mart/daily_summary
  - mart/hourly_pricing
  - mart/site_details
```

Use the **same slash-form asset keys** the corresponding assets are declared with (e.g. via `snowflake_workspace` on the downstream Snowflake mart tables). Once the dbt Cloud run finishes successfully, the op emits one `AssetMaterialization` per key with metadata:

- `dbt_cloud/run_id` — the dbt Cloud run ID
- `dbt_cloud/run_url` — clickable URL back to dbt Cloud's run page
- `dbt_cloud/status` — human-readable run status

Downstream automation conditions (`AutomationCondition.on_upstream_asset_materialized()`) will trip when these materialization events land.

## `description`, `owners`, `asset_tags`

`description` is shown on the asset (asset shape) or on the job and its op (job shape).
`owners` and `asset_tags` go on the asset in the catalog and apply only when `asset_name` is set;
for the job shape use `tags` (run tags).

## Per-run overrides

Every field dbt Cloud's REST API accepts as a per-run override is available as an attribute — see the field descriptions above for the mapping. Use these when the same dbt Cloud job needs different behavior per trigger context:

- **`steps_override`** — replace the job's configured steps for this run only. E.g., `["dbt build --select tag:hourly"]` when Dagster wants only the hourly-tagged models built.
- **`schema_override`** — target schema for this run only. Useful when triggering against a branch-deployment schema.
- **`git_branch` / `git_sha`** — run against a specific branch or commit instead of the job's default.

## Fire-and-forget mode

For very-long-running dbt Cloud jobs where you don't want a Dagster op to block:

```yaml
attributes:
  wait_for_completion: false
```

The op returns as soon as dbt Cloud accepts the trigger. Downstream Dagster work should then be gated on `dbt_cloud_job_sensor` (which observes dbt Cloud → triggers when the run completes), NOT on this op's success — this op's success only tells you "the trigger was accepted."

## `step_timeout_seconds` vs `poll_timeout_seconds` — two different timeouts

These bound completely different things, and it's easy to assume one covers the other:

- **`poll_timeout_seconds`** is logic *inside this component's own code*. It bounds how long the op's `run_job_and_poll` loop keeps asking dbt Cloud's API "is the run done yet?" before giving up. If the op is stuck on something else — a hung HTTP connection before the poll loop ever starts, or any other part of the op blocking indefinitely — `poll_timeout_seconds` never gets a chance to fire, because the op's own code never gets control back to check it.
- **`step_timeout_seconds`** is an *external* wall-clock bound, enforced by Dagster itself, independent of anything this component's code does. It sets the `dagster/max_runtime` run tag, which Dagster's run-monitoring daemon (`check_run_timeout`, in `dagster._daemon.monitoring.run_monitoring`) checks on every run still in progress — if a run has been going longer than this, the daemon terminates and force-fails it, regardless of what the op is doing or whether it's capable of noticing the timeout itself. This is the safety net for exactly the "stuck socket" case `poll_timeout_seconds` can't catch.

Requires the run-monitoring daemon to be enabled in the deployment: on by default in Dagster+; in OSS, set `run_monitoring: { enabled: true }` in `dagster.yaml`. Without it, `step_timeout_seconds` sets the tag but nothing ever reads it.

**Op-job shape (`job_name`):** wired automatically. `step_timeout_seconds` is merged onto the job's own `tags`, which become the run's tags the moment the job executes — no extra wiring needed.

**Asset shape (`asset_name`):** Dagster does **not** automatically promote an op's tags onto the run's tags (confirmed empirically — an op's `tags=` never show up in `DagsterRun.tags`, only a job's `tags=` do). So on the asset shape, `step_timeout_seconds` is set as an op tag (visible in the Dagster UI, useful for discovery), but for the run-monitoring daemon to actually enforce it you also need to put `{"dagster/max_runtime": "<step_timeout_seconds>"}` on whatever actually launches the run — e.g.:

```python
dg.ScheduleDefinition(
    name="...", cron_schedule="...", job=my_asset_job,
    tags={"dagster/max_runtime": "120"},
)
```

or the equivalent `tags=` on a sensor's `RunRequest(...)` / on `run_config` at manual launch.

## See also

- **`dbt_cloud_resource`** — the resource this component depends on.
- **`dbt_cloud_job_sensor`** — the reverse direction: observes dbt Cloud, triggers Dagster.
- **`dbt_run_job`** — runs dbt CORE via subprocess. Local dbt-Core scheduling, not dbt Cloud.
- **`snowflake_workspace`** with `polling_sensor: true` — the typical upstream that triggers this component's job.

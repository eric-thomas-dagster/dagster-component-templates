# prefect_background_task

Submit a Prefect background task via `.delay()` and materialize it as a Dagster asset. Requires a task worker already serving the task (`prefect task serve`) — without one, the task run stays scheduled and this blocks until the Dagster run is terminated.

**Story**: same as `prefect_flow_run` (Dagster owns schedule/partition/catalog, Prefect owns the run), but for Prefect's lighter-weight background-task primitive instead of a full deployment. Use this when the unit of work is a single `@task`, not a whole `@flow`.

**The one real difference from `prefect_flow_run`**: `deployment_name` is just a string Prefect resolves — no import needed. A background task has no equivalent by-name trigger API; `.delay()` needs the actual Python function object, so `task_import_path` must be importable from wherever this component builds its defs (installed dependency, or vendored onto the path). This is a real Prefect constraint, not a choice this component made — the official `dagster-prefect` package's `PipesPrefectTaskClient` has the identical requirement.

Works against:
- **Local server**: `prefect server start` → default `api_url` `http://127.0.0.1:4200/api`.
- **Prefect Cloud**: set `api_url` + `api_key_env_var`.

**Requires Prefect 3.0+ — hard requirement, not a soft preference.** Verified directly: Prefect 2's `@task` objects have no `.delay()` method at all — background tasks are a Prefect 3 feature that doesn't exist in 2.x. (The official `dagster-prefect` package requires the same: `prefect<4,>=3.0`, per its own package metadata.)

## Observability without a shared filesystem or blob store

`stream_logs` and `stream_artifacts` work exactly like they do on `prefect_flow_run` — see that component's README for the full explanation of why they exist (short version: `dagster-prefect`'s Pipes message reader defaults to a temp file, which silently drops metadata/logs/checks unless the Dagster step and the Prefect worker share a filesystem; polling Prefect's own `read_logs`/`read_artifacts` APIs sidesteps that with no extra infrastructure). Here they filter by `task_run_id` instead of `flow_run_id`.

## Cancellation is not supported

Unlike `prefect_flow_run`, there's no `forward_termination` field. Prefect's task workers run a task to completion regardless of a cancellation request — confirmed directly in `dagster-prefect`'s own source, which logs a warning and gives up for task-run kind rather than attempting a cancel. This component does the same: if the Dagster run is terminated while waiting, it logs that the task will keep running rather than pretending to stop it.

## Templating

String parameter values support `{partition_key}`, `{run_id}`, `{partition_date}` (`YYYY-MM-DD`, time-window partitions), `{partition_window_start}` / `{partition_window_end}` (time-window partitions only), and, for a multi-dimensional partition, `{partition_<dimension>}` per axis. Non-string values pass through unchanged.

`{partition_key}` on a multi-dimensional partition is rejected with a clear error rather than silently substituting a meaningless comma-joined composite string — reference the per-dimension tokens instead. Matches `dagster-prefect`'s own `PipesPrefectDeploymentClient`, which rejects a `MultiPartitionKey` passed as `partition_parameter` for the identical reason.

## Serving the task

Prefect derives a task's identity (`task_key`) from how its defining module was imported. If you serve the task by running its own file directly (`python my_tasks.py` with a `__main__` guard calling `.serve()`), it registers under `__main__` — not the dotted path `task_import_path` uses — so `.delay()`-submitted runs sit at `SCHEDULED` forever; the worker never sees them as the same task. Serve it from a small driver script that imports the task the same way instead:

```python
# serve_tasks.py
from my_project.tasks import summarize
summarize.serve()
```

## Check convention

Identical to `prefect_flow_run.check_names`, including the required translation: a table artifact (`create_table_artifact`) whose KEY, with dashes read as underscores, matches a declared `check_names` entry — e.g. `check_names: [word_count_check]` matches an artifact keyed `word-count-check`. Pass `table=[{"passed": bool, ...}]` (a one-row table — `create_table_artifact` rejects a bare dict). This is a convention this component defines on top of Prefect's artifacts — Prefect itself has no pass/fail check primitive, and its key-naming rule (lowercase/digits/dashes) directly conflicts with Dagster's check-name rule (`^[A-Za-z0-9_]+$`, no dashes), which is why the translation exists at all. An unreported declared check is reported as `passed=False` with an explanatory description, not silently skipped — Dagster requires every declared check to get a result every run, or the whole step fails with a confusing engine error instead.

## Related

- [`prefect_flow_run`](../prefect_flow_run) — the deployment-triggering equivalent; read its README for the full observability story.
- [`prefect_resource`](../../../resources/prefect_resource) — optional shared connection resource.
- [`prefect_flow_run_sensor`](../../../sensors/prefect_flow_run_sensor) — react to Prefect-owned work from Dagster.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Dagster asset name (or '/' path). |
| `task_import_path` | `str` | 'module.path:function_name' of the @task-decorated function to submit. Must be importable from wherever this component builds its defs — background tasks have no by-name trigger API the way deployments do. |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a Prefect connection in this project (a prefect_resource component). It fills in whichever of these are left empty: api_url, api_key_env_var. |
| `api_key_env_var` | `str` | — | Env var holding a Prefect Cloud API key. Leave unset for local server. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `parameters` | `Dict[str, Any]` | — | Keyword arguments passed to task.delay(**parameters). String values are templated: `{partition_key}` (rejected with a clear error for a multi-dimensional partition — use the per-dimension tokens instead), `{run_id}`, `{p… _(full docs in schema.json + component README)_ |
| `timeout_seconds` | `int` | — | Only used when wait_for_result=True. Max seconds to wait. None = wait indefinitely. If exceeded, the asset raises. |
| `poll_interval_seconds` | `float` | `5.0` | Only used when wait_for_result=True. Seconds between polls. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Asset group. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Extra asset tags. |
| `kinds` | `List[str]` | — | Asset kinds. Defaults to ['prefect']. |
| `deps` | `List[str]` | — | — |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. 'single_run' fires ONE background task submission covering the whole backfill range -- the {partition_key}/{partition_window_start}/{partition_window_end} tokens this… _(full docs in schema.json + component README)_ |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | — |
| `freshness_cron` | `str` | — | — |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | 'daily'\|'weekly'\|'monthly'\|'hourly'\|'static'\|'dynamic'\|'multi'\|None |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | — |
| `partition_values` | `Union[str, List[str]]` | — | — |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | — |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | — |
| `retry_policy_delay_seconds` | `int` | — | — |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `stream_logs` | `bool` | `false` | Only in execution_mode='poll'. Forward the task's own Prefect logs into the Dagster run log while waiting, via read_logs — no shared filesystem or blob store required. Off by default. |
| `stream_artifacts` | `bool` | `false` | Only in execution_mode='poll'. Forward Prefect artifacts the task creates as AssetObservation events. Combine with check_names to turn specific artifacts into AssetCheckResults. Off by default. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `wait_for_result` | `bool` | `true` | Wait for the task run to reach a terminal state before the Dagster asset finishes materializing. When False, the asset returns immediately after submitting the task run. |
| `api_url` | `str` | `"http://127.0.0.1:4200/api"` | Prefect API URL. Default is local server at :4200. |
| `ui_url` | `str` | — | Base URL of the Prefect UI, used to build the 'Prefect Run URL' materialization metadata link. Defaults to api_url with its trailing '/api' stripped. Prefect Cloud needs this set explicitly. |
| `fail_on_task_run_failure` | `bool` | `true` | When True and wait_for_result=True, the Dagster asset fails if the Prefect task run ends in a non-COMPLETED state. When False, the asset always materializes successfully — inspect the state in the metadata. Ignored when… _(full docs in schema.json + component README)_ |
| `check_names` | `List[str]` | — | Requires stream_artifacts=True, wait_for_result=True, and execution_mode='poll' (validated at build time). Same convention as prefect_flow_run.check_names: a table artifact whose KEY, READ WITH DASHES AS UNDERSCORES, mat… _(full docs in schema.json + component README)_ |
| `execution_mode` | `str` | `"poll"` | 'poll' (default) — trigger + poll via the plain Prefect SDK, zero task code changes required. 'pipes' — delegate to dagster-prefect's PipesPrefectTaskClient; requires `pip install dagster-prefect` and the task to accept… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | — |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |

[//]: # (FIELDS:END)

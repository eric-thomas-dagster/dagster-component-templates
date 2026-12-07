# Prefect

[Prefect](https://www.prefect.io/) is a Python-native workflow engine — flows and tasks defined in code, executed on Python workers, with a hosted control plane (Prefect Cloud) or self-hosted Prefect Server. Common landings: ETL that lives in Python, background jobs, teams that grew up on the Prefect DSL, ML training loops, script-forward data science work.

Prefect is a **workflow engine**, not a data orchestrator, and both benefit from being placed into Dagster's asset catalog rather than replacing it. Dagster's role in a Prefect-adopting stack is the connective tissue: give Prefect flows first-class asset identity with lineage, gate downstream data work on their completion, and drive them from Dagster's schedule / sensor / partition model.

The community registry ships **5 Prefect components** covering the trigger + observe + discovery + resource-registration surface — the same shape as [Argo](argo.md).

**Requires Prefect 3.0+.** Verified directly, not assumed: Prefect 2's `@task` objects have no `.delay()` method at all (background tasks are a Prefect 3 feature), and Prefect 2's client schema classes (`LogFilter`, `ArtifactFilter`, etc.) aren't even Pydantic v2 models the way Prefect 3's are. Prefect 3 was a substantial rewrite — deployment model, client internals, background tasks as a new capability — nothing here works against 2.x unmodified.

## Positioning — Prefect vs. Dagster

|                                    | Prefect                     | Dagster                    |
|---|---|---|
| **Primary domain**                  | Python workflows            | Data assets + lineage    |
| **Programming model**               | `@flow` / `@task` decorators | `@asset` / `@op` decorators |
| **Execution model**                 | Python worker pool          | Compute per-asset         |
| **State survival**                  | Storage-backed              | Materialization events    |
| **Native asset lineage**            | No                          | **Yes** (first-class)    |
| **Native data-side triggers** (S3, DB, freshness) | No               | **Yes**                  |
| **Typical use case shift TO Dagster** | "we have flows but no lineage / data catalog" | — |

The pattern: **Prefect → Dagster** when the team hits "we don't know what data our flows produce or when."

**Dagster doesn't replace Prefect.** It puts Prefect's flows in the asset catalog and connects them to the rest of the data stack.

## Two modes of interaction

|                              | Trigger from Dagster                          | Observe from Dagster                       |
|------------------------------|-----------------------------------------------|--------------------------------------------|
| **Prefect deployment**       | `prefect_flow_run` (materializable asset)     | `prefect_flow_run_sensor` (terminal-state polling) |
| **Prefect background task**  | `prefect_background_task` (materializable asset — submits via `.delay()`) | — (no by-name identity to watch for; observe the flow/deployment that submitted it instead) |

## Components

| Component | Category | What it does | Validation |
|---|---|---|---|
| [`prefect_resource`](https://dagster-component-ui.vercel.app/c/prefect_resource) | resource | Registers a Dagster resource that configures the Prefect Python SDK for a specific Prefect instance (local server or Prefect Cloud). Used by `prefect_flow_run` and `prefect_flow_run_sensor`, or referenced directly. | `live` |
| [`prefect_flow_run`](https://dagster-component-ui.vercel.app/c/prefect_flow_run) | infrastructure | Materializable asset that triggers a Prefect deployment and (optionally) waits for completion. Captures `flow_run_id`, `state`, and a clickable Prefect run link in materialization metadata. `forward_termination` cancels the Prefect run if the Dagster run is interrupted. `stream_logs` / `stream_artifacts` forward the flow's own logs and artifacts (as observations, or as real `AssetCheckResult`s via `check_names`) into Dagster while it waits — no shared filesystem or blob store needed. Optional `execution_mode='pipes'` delegates to the official `dagster-prefect` client instead. Works against local Prefect server and Prefect Cloud. | `live` |
| [`prefect_background_task`](https://dagster-component-ui.vercel.app/c/prefect_background_task) | infrastructure | Materializable asset that submits a Prefect background task via `.delay()` and (optionally) waits for completion. Same `stream_logs` / `stream_artifacts` / `check_names` observability as `prefect_flow_run`, filtered by `task_run_id` instead of `flow_run_id`. No `forward_termination`: Prefect's task workers run to completion regardless of a cancellation request. `task_import_path` must be importable from wherever this component builds its defs — background tasks have no by-name trigger API the way deployments do. | `code` |
| [`prefect_flow_run_sensor`](https://dagster-component-ui.vercel.app/c/prefect_flow_run_sensor) | sensor | Dagster sensor watching Prefect's API for flow runs entering terminal states (`Completed` / `Failed` / `Crashed` / `Cancelled`). Launches a Dagster job per new completion. Filters by `flow_name` / `deployment_name` / state list. Bridges Prefect-owned upstream work into the Dagster catalog. | `live` |
| [`prefect_workspace`](https://dagster-component-ui.vercel.app/c/prefect_workspace) | ingestion | `StateBackedComponent` — auto-discovers every deployment in a Prefect instance via the live API and emits one triggerable asset per deployment, with `prefect_flow_run`'s full observability (`forward_termination`, `stream_logs`, `stream_artifacts`) applied uniformly. `check_names` and Dagster-side scheduling are explicit, per-deployment opt-ins via `assets_by_name` — never global or inferred (Prefect has no native check concept to auto-discover from, and inferring scheduling from Prefect's own paused state would be too implicit). Optional `polling_sensor` observes completions across every discovered deployment at once. Removes the "one YAML block per deployment" tax `prefect_flow_run` has on its own. | `code` |

### Observability without a shared filesystem or blob store

`prefect_flow_run` and `prefect_background_task` both offer `stream_logs` and `stream_artifacts` as an alternative to the official `dagster-prefect` Pipes client's approach. Pipes' default message reader is a temp file — it only works when the Dagster step and the Prefect worker share a filesystem, which isn't true for Dagster+ or any worker on separate infrastructure. Without a reachable reader, `dagster-prefect`'s own docs say the asset still materializes on success, but silently *without* the metadata/logs/checks the flow reported — a quiet failure mode, not an error. `stream_logs` / `stream_artifacts` sidestep this by polling Prefect's own `read_logs` / `read_artifacts` APIs (the same stores the Prefect UI reads from, centrally hosted, reachable wherever the Prefect API already is) — no extra infrastructure required, just one additional API call per poll tick.

`check_names` turns a matching Prefect table artifact into a real Dagster `AssetCheckResult` — a convention this registry defines on top of Prefect's artifacts (Prefect has no native pass/fail check primitive), not something `dagster-prefect` does. One real wrinkle worth knowing: Prefect artifact keys must be lowercase letters/digits/dashes (no underscores), while Dagster check names must match `^[A-Za-z0-9_]+$` (no dashes) — the two systems' naming rules directly conflict. Both components translate automatically (`check_names: [row_count_check]` matches an artifact keyed `row-count-check`), but the flow/task author needs to know the dash form when writing `create_table_artifact(key=...)`.

### Honest comparison to the official `dagster-prefect` client

Checked directly against the installed `dagster-prefect` source, not assumed:

- **True, symmetric Pipes protocol.** `PipesPrefectDeploymentClient` / `PipesPrefectTaskClient` give the full two-way Pipes contract (materializations, asset checks, arbitrary metadata, logs) — the same mental model as every other Pipes-based Dagster integration (Databricks, K8s, etc.). `execution_mode: pipes` on `prefect_flow_run` / `prefect_background_task` delegates to this exact client, so this isn't a gap — it's an available mode for teams that already know Dagster Pipes and would rather reuse that model than learn this registry's own `stream_logs` / `stream_artifacts` / `check_names` convention.
- **Raw log lines forwarded live — checked, and not a gap.** `stream_logs` already forwards every Prefect log line into `context.log`, mapping Prefect's numeric log levels onto the matching Dagster log method (critical/error/warning/info) as it goes — a more faithful forward than the official client's own flat-text log line.
- **Partition → flow parameter safety — a real gap, now fixed.** The official client's `partition_parameter` explicitly rejects a `MultiPartitionKey` ("pass the dimensions you want as ordinary parameters instead"), because a multi-dimensional partition's key is a meaningless comma-joined composite string once substituted into a parameter. `{partition_key}` here used to substitute exactly that composite string with no warning. Fixed: it's now rejected with a clear error pointing at the `{partition_<dimension>}` tokens, which already existed but were silently never substituted — found while verifying this comparison, not reported separately.

## Pairing patterns

**Case A — Prefect owns the schedule (observe-only).** Prefect Cloud deployment schedules, application-code-driven `run_deployment` calls, cron in Prefect. Pair `prefect_resource` + `prefect_flow_run_sensor` — the sensor emits `AssetMaterialization` events keyed to whatever asset represents the flow's output, and Dagster downstream work triggers off those materializations.

**Case B — Dagster owns the schedule.** Dagster asset triggers a Prefect deployment (potentially per partition). Use `prefect_flow_run` as a Dagster asset with `wait_for_completion: true`. Materialization completes when the Prefect run reaches a terminal state. Downstream Dagster assets get lineage back to the Prefect run automatically.

**Case C — Both worlds.** Use both patterns simultaneously — some flows Dagster triggers, others Prefect owns. `prefect_flow_run` and `prefect_flow_run_sensor` share the same `prefect_resource` and can both target the same asset keys.

**Case D — Task-level, not flow-level.** The unit of work is a single `@task`, not a whole `@flow` — use `prefect_background_task` instead of `prefect_flow_run`. Requires a task worker already serving the task (`prefect task serve`); the tradeoff is `task_import_path` must be importable from wherever Dagster builds its defs, since `.delay()` needs the actual Python function object (deployments avoid this because Prefect resolves them by name).

**Case E — Adopting a whole Prefect instance at once.** Skip hand-writing `prefect_flow_run` per deployment — point `prefect_workspace` at the instance and get a triggerable asset per deployment automatically, with `stream_logs`/`stream_artifacts` observability out of the box. Add `deployment_selector` to scope to a subset; add `polling_sensor` if some of those deployments are also triggered outside Dagster; opt individual deployments into `check_names` or Dagster-side scheduling via `assets_by_name` — both stay explicit, per deployment, never global.

## Connection / auth — quick reference

| Surface | Setting | Notes |
|---|---|---|
| Local Prefect server | `api_url: http://localhost:4200/api` | Default local dev server. No auth. |
| Prefect Cloud | `api_url: https://api.prefect.cloud/api/accounts/<account_id>/workspaces/<workspace_id>` | Full workspace URL. |
| Auth: Cloud | `api_key_env_var: PREFECT_API_KEY` | Personal or service account key. |
| Auth: self-hosted with basic auth | `api_key_env_var: PREFECT_SERVER_API_KEY` | Same field, custom-issued key. |

All 5 components accept the same connection shape — swap `api_url` / `api_key_env_var` to point at Cloud vs. local vs. self-hosted with zero other component-level change.

## Where Dagster adds value that Prefect alone doesn't

- **Catalog placement + lineage.** Prefect flows become first-class Dagster assets. Downstream dbt models / SQL transforms / dashboards depend on them via `deps:`. Prefect's own UI shows flow runs; Dagster's shows the whole data graph the flow sits in.
- **Data-side triggers.** Prefect has no notion of "wait for the S3 file to arrive" or "gate on Snowflake table freshness." Dagster's sensors + `AutomationCondition` do — Prefect flows fit into wider DAGs alongside Snowflake / Databricks / dbt / Fivetran / Airbyte / etc.
- **Cross-tool orchestration.** A Prefect flow that lands data in Snowflake can trigger downstream dbt Cloud runs via `enriched_dbt_cloud_workspace`, refresh Power BI datasets via `dagster-powerbi`, and gate on freshness via `post_processing`'s `attributes.freshness_policy`. None of that is Prefect's job; all of it is Dagster's.
- **Partitioning.** Dagster's asset-partitioning model lets one `prefect_flow_run` component fan out to per-day / per-tenant runs of the same Prefect deployment — with Dagster tracking which partitions succeeded, retried, or need backfill. Prefect handles per-run state; Dagster handles the collection.

## Gotchas — most handled by the components

- **Prefect flow-run state IS the completion signal.** `prefect_flow_run_sensor` watches for state transitions to `Completed` (success) / `Failed` / `Crashed` / `Cancelled` (terminal). The sensor's cursor tracks the last flow-run ID seen; late-arriving runs still fire.
- **Prefect Cloud URL format.** The `api_url` for Prefect Cloud must include the full account + workspace path: `https://api.prefect.cloud/api/accounts/<account_id>/workspaces/<workspace_id>`. Bare `https://api.prefect.cloud/api` doesn't work.
- **Deployment vs flow.** `prefect_flow_run` triggers a deployment (by name), not a bare flow. Prefect's model requires a deployment to specify infrastructure + parameters + schedule; the component follows that convention.
- **Parameters vs config.** Flow parameters go in the component's `parameters:` dict, not run config. The Dagster launchpad exposes these for override on manual re-run.
- **Background task identity is import-path-sensitive.** Prefect derives a task's identity (`task_key`) from how its defining module was imported. If the task-serving process runs its own file directly (`python my_tasks.py` with a `__main__` guard calling `.serve()`), that task registers under `__main__`, not the dotted path `task_import_path` uses — the two processes then have mismatched identities, `.delay()`-submitted runs sit at `SCHEDULED` forever, and the worker never sees them. Serve the task from a small driver script that imports it the same way (`from my_tasks import my_task; my_task.serve()`), never from the defining file's own `__main__`.

## Design note — revised: `prefect_workspace` does exist now

An earlier version of this doc argued against a `prefect_workspace` component: "Prefect deployments are code-defined... the flows are already Python modules the customer owns," implying discovery would be redundant. That reasoning didn't hold up — it's only true if the customer is *also* running something that statically scans their Prefect repo for flow/deployment definitions, which nothing in this registry does. Without that, "the customer owns the code" doesn't help them; they still have to hand-write one `prefect_flow_run` block per deployment, the same problem `mlflow_workspace` / `snowflake_workspace` exist to solve for their own targets. `prefect_workspace` closes that gap the same way.

## Walkthroughs

- [Dagster orchestrates Prefect](https://dagster-component-ui.vercel.app/examples/dagster_orchestrates_prefect) — end-to-end: Dagster project + local Prefect server + `prefect_resource` + `prefect_flow_run` (Dagster partitions per file → triggers Prefect flow per file) + `prefect_flow_run_sensor` (polls for completions and triggers downstream Dagster processing). Zero credentials, laptop-runnable.
- [Prefect Workspace](https://dagster-component-ui.vercel.app/examples/prefect_workspace) — one `prefect_workspace` component block auto-discovers two live Prefect deployments (no per-deployment YAML), mirrors a paused Prefect cron into a Dagster `ScheduleDefinition`, and turns a table artifact into a passing `AssetCheckResult` — both opted in per deployment via `assets_by_name`, never globally. Zero credentials, laptop-runnable.

# `StreamSetsWorkspaceComponent`

Wrap **StreamSets Control Hub** Jobs as Dagster assets — the control plane for StreamSets DataOps Platform (Data Collector / Transformer pipelines deployed as Jobs). One Dagster asset per configured job, with an optional status-change observation sensor.

## When to use this

- You run CDC or streaming ETL pipelines on StreamSets and want Dagster to own their start/stop lifecycle and have visibility into job status.
- You're consolidating orchestration onto Dagster and want StreamSets jobs to appear in the same asset graph as their downstream warehouse tables.
- You want a `job_active` health check wired into Dagster's asset-check surface instead of watching the Control Hub UI separately.

## Important: StreamSets jobs are usually continuous, not batch

A StreamSets job is typically a **continuously-running streaming pipeline** — unlike a package or stored procedure run to completion, it doesn't "finish" the way a batch job does. So `action: start` here means **"ensure this job is running"** (start it, then poll until it reaches `ACTIVE`) — not "run it and wait for it to complete."

## What's verified vs. well-corroborated

This component is upfront about the gap between what's independently confirmed against official documentation and what's well-corroborated by multiple independent third-party sources but not from a reference this component's author could directly verify.

**Verified** against IBM's own Control Hub docs (`ibm.com/docs/SSBH9Y`, "Enabling Access to the REST APIs"):
- Required headers on every call: `Content-Type: application/json`, `X-Requested-By: <any client name>`, `X-SS-REST-CALL: true`, `X-SS-App-Component-Id: <credential ID>`, `X-SS-App-Auth-Token: <auth token>`.
- API credentials are created in Control Hub UI (Manage > API Credentials); the auth token is shown exactly once and cannot be retrieved later — regenerating keeps the same Component ID but issues a new token. Max 10 credentials per user.

**Verified** against StreamSets/IBM's own Job Status documentation: job status is one of `ACTIVE` / `INACTIVE` / `ACTIVATING` / `DEACTIVATING`, each with an "... with error" variant surfaced via a `color` field. `ACTIVATING`/`DEACTIVATING` are pure transition states — no job action is valid while in either.

**Live-verified** (2026-11-25) against a real Control Hub trial org + a real registered Data Collector engine — the literal Job Runner endpoint paths:

```
POST {base}/jobrunner/rest/v1/job/{jobId}/start
POST {base}/jobrunner/rest/v1/job/{jobId}/stop
GET  {base}/jobrunner/rest/v1/job/{jobId}/currentStatus
```

This wasn't a documentation cross-check — a real pipeline and job were created with the official `streamsets` Python SDK, then this file's own `StreamSetsTransport.start_job`/`stop_job`/`get_job_status` were imported and called directly against that live job. Observed transitions matched the documented vocabulary exactly: `ACTIVE` (green) → `stop_job` → `DEACTIVATING` (green) → `INACTIVE` (gray) → `start_job` → `ACTIVATING` (green) → `ACTIVE` (green). Each path still lives in exactly one method on `StreamSetsTransport` (`start_job`/`stop_job`/`get_job_status`) — if your Control Hub install uses a different path (version-specific APIs do shift), patch those three methods, not the asset/sensor logic around them.

There's also no independently-confirmed "list all jobs" endpoint, so jobs are declared explicitly via `jobs:`, not discovered. Similarly, no officially-confirmed metrics/throughput field exists on `currentStatus`, so the polling sensor below tracks **status changes only** — a deliberate scope limit, not an oversight.

**Researched for `schedule_cron`/`pipeline_id` (same honesty standard):** Control Hub DOES have its own native "Scheduled Task" subsystem (cron-driven, fires start/stop/upgrade against a job) — but its REST surface is a separate API family (`/scheduler/rest/v2/...`) whose literal shape is only corroborated by a single multi-year-old community forum post (whose own author suggested reverse-engineering the payload from browser devtools) — weaker corroboration than this component already requires, so it isn't called. A real "Job Runner Metrics" API category is independently confirmed to exist (IBM's Control Hub release notes describe per-job-run input/output/error record counts), but no literal endpoint path could be confirmed from an official reference — so metrics polling isn't implemented, a known gap rather than an oversight. A job's `pipeline_id` (and pipeline commit reference) IS confirmed, independently, on StreamSets' own Platform SDK's `Job` model.

**Live-verified** (2026-11-25), on top of the Job Runner start/stop/status round trip above — every other moving part of this component, exercised for real against the same trial org, not just in isolation:
- `pipeline_id`/`pipeline_commit_id` metadata: built from the real job's actual `job.pipeline_id`/`job.commit_id` values (confirmed real attributes on the Platform SDK's `Job` model, read directly off the live job) and confirmed they land correctly as asset metadata.
- `schedule_cron`: confirmed the generated `ScheduleDefinition` carries the exact configured cron expression, timezone, and default status.
- `require_active` asset check: confirmed `passed=True` with `status=ACTIVE` while the real job was running, and `passed=False` with `status=INACTIVE` after a real `stop_job` call — both the pass and fail path, not just the happy path.
- `polling_sensor`: confirmed it correctly detects a real `ACTIVE → INACTIVE` transition (and back) across two real `stop_job`/`start_job` round trips, and correctly emits nothing on a tick where nothing changed.

## Jobs — explicit list, per-job overrides

```yaml
jobs:
  - job_id: "8f6e1f2a-1234-5678-9abc-def012345678:acme-org"
    asset_key: streamsets/orders_cdc_pipeline
    pipeline_id: orders_cdc_pipeline-abc123   # carried through as asset metadata -- job-to-pipeline binding
    pipeline_commit_id: commit-456
    schedule_cron: "0 6 * * *"                # see "Scheduling" below
  - job_id: "1a2b3c4d-1234-5678-9abc-def012345678:acme-org"
    asset_key: streamsets/clickstream_pipeline
    deps: [streamsets/orders_cdc_pipeline]

assets_by_job:
  "8f6e1f2a-1234-5678-9abc-def012345678:acme-org":
    key: cdc/orders
    group_name: cdc
```

`assets_by_job` is keyed by `job_id`, mirroring the official `dagster-databricks` `DatabricksWorkspaceComponent.assets_by_task_key` shape: `key`/`group_name`/`description`/`kinds`/`owners` replace; `deps`/`metadata`/`tags` merge.

## Scheduling

```yaml
jobs:
  - job_id: "8f6e1f2a-...:acme-org"
    asset_key: streamsets/orders_cdc_pipeline
    schedule_cron: "0 6 * * *"
    schedule_timezone: America/New_York   # optional, defaults to UTC
    schedule_default_status: running      # optional, defaults to stopped
```

When `schedule_cron` is set on a job, this component adds a plain Dagster `ScheduleDefinition` that re-materializes that job's asset on the given cron cadence — i.e. it re-runs `action: start`'s already-verified "ensure running" path, the Dagster-native way. This is **not** a call into Control Hub's own Scheduled Task subsystem — see the research note above for why. It also fits the "continuously-running streaming pipeline" model better: Control Hub's own scheduler examples (start/stop/upgrade) read as built for less-continuous jobs, where periodically re-confirming an already-running streaming job is less of a fit.

## Actions

- **`action: noop` (default)** — external asset shape, materialize does nothing.
- **`action: start`** — materialize calls the Job Runner start endpoint, then polls `currentStatus` until it reaches `ACTIVE` (raising if it instead lands on `INACTIVE` — the start failed — or times out while `ACTIVATING`).

## Observing status changes

```yaml
polling_sensor: true
check_interval_seconds: 60
```

One shared sensor polls every declared job's `currentStatus` and emits `AssetObservation` only when the status actually changed since the last tick (first sighting is baseline-only — no spurious bootstrap event). Useful for catching a job someone stopped outside of Dagster, or one that transitioned into an error variant.

## Health check

```yaml
require_active: true
```

Attaches a `job_active` asset_check per job that fails when the job's current status isn't `ACTIVE`.

## Demo mode — no Control Hub required

`demo_mode: true` replaces every real REST call with a deterministic synthetic equivalent — start always lands on `ACTIVE`, and the polling sensor occasionally simulates an `ACTIVATING` blip (seeded per job_id) so you can exercise the observation path too. Use it to smoke-test `assets_by_job`, the sensor, and the check with no real Control Hub instance available.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a StreamSets Control Hub login in this project (a service_login_resource component). It fills in whichever of these are left empty: control_hub_url_env_var, component_id_env_var, auth_token_env_var. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `poll_interval_seconds` | `int` | `5` | Seconds between status polls after start. Only used when action=start. |
| `timeout_seconds` | `int` | `120` | Max seconds to wait for a job to reach ACTIVE before failing the run. Only used when action=start. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group for jobs without their own group_name. |
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Catalog tags applied to every job asset (merged with each job's own tags). |
| `owners` | `List[str]` | — | Default asset owners for jobs without their own. |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `sensor_name` | `str` | `"streamsets_workspace_observer"` | Sensor name. Only used when polling_sensor=True. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `control_hub_url_env_var` | `str` | `"STREAMSETS_CONTROL_HUB_URL"` | Env var holding the Control Hub base URL, e.g. https://cloud.streamsets.com (SaaS) or your on-prem Control Hub URL. |
| `component_id_env_var` | `str` | `"STREAMSETS_COMPONENT_ID"` | Env var with the API credential's Component ID (Control Hub > Manage > API Credentials). |
| `auth_token_env_var` | `str` | `"STREAMSETS_AUTH_TOKEN"` | Env var with the API credential's Auth Token. Shown once at credential creation -- regenerate the credential if lost (keeps the same Component ID, issues a new token). |
| `jobs` | `List[StreamSetsJobSpec]` | `list()` | Control Hub Jobs to wrap as Dagster assets, one entry per job. |
| `assets_by_job` | `Dict[str, Dict[str, Any]]` | — | Override the asset spec for specific jobs by job_id. Mirrors the official dagster-databricks `DatabricksWorkspaceComponent.assets_by_task_key` shape. Per-job keys (all optional): key, group_name, description, deps (merge… _(full docs in schema.json + component README)_ |
| `action` | `str` | `"noop"` | noop (default) = external asset, declare-only, materialize does nothing. start = materialize starts the job and polls currentStatus until it reaches ACTIVE (or raises if it instead lands on INACTIVE, meaning the start fa… _(full docs in schema.json + component README)_ |
| `polling_sensor` | `bool` | `false` | If true, adds ONE sensor (not one per job) that polls each job's currentStatus and emits AssetObservation only when the status changed since the last tick (e.g. a job stopped externally, or transitioned to an error varia… _(full docs in schema.json + component README)_ |
| `check_interval_seconds` | `int` | `60` | Seconds between sensor polls. Only used when polling_sensor=True. |
| `require_active` | `bool` | `false` | If true, attach a `job_active` asset_check per job that fails when the job's current status isn't ACTIVE. |
| `demo_mode` | `bool` | `false` | Skip the real Control Hub connection entirely. Start/stop and currentStatus all return synthetic, deterministic values instead of calling the REST API. Use to smoke-test the whole shape (assets_by_job, the sensor, the ch… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

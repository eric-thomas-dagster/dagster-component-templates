# OpConIntegrationComponent

**SMA Technologies / Continuous OpCon** workload-automation REST API integration. Each declared OpCon Daily Job becomes a **daily-partitioned Dagster asset** with a retry policy, `deps` set per-job (not one list shared by every job). Everything beyond the job assets themselves — force-restart/hold/release/cancel/reconciliation ops+jobs, the inbound-trigger sensor — is **opt-in** via `generate_*` flags, off by default; only the external-execution monitor sensor is on by default.

`demo_mode: true` (default) swaps in a demo client that logs a simulated REST lifecycle (token exchange + scheduleactions + dailyjobs status polling) on stdout instead of making real HTTP calls. The demo and real clients share one `submit`/`poll` interface (see "Client abstraction" below), so the asset body's submit-then-poll-to-terminal-state loop runs through the *same code* in both modes. OpCon is on-prem workload-automation software with no public Docker image or license-free trial, so the demo client is the only zero-license way to exercise the calling logic. Flip `demo_mode` to `false` and set `OPCON_USER` / `OPCON_PASSWORD` to hit a real OpCon instance.

## What you get

```
Dagster catalog after `dg dev` (defaults — no generate_* flags set):

Assets   ── opcon_eod_ledger_close             [daily partitioned, kinds: python, opcon]
         ── opcon_regulatory_extract           [daily partitioned, kinds: python, opcon]
         ── opcon_gl_ledger_table              [source, kinds: opcon, database]  (optional)

Sensors  ── opcon_external_execution_monitor   (poll every 60s, on by default)
```

Turn on the rest explicitly:

```
generate_force_restart_job: true          # Jobs    ── opcon_force_restart_job       (run config: {job_id})
generate_hold_release_cancel_jobs: true   # Jobs    ── opcon_hold_job / opcon_release_job / opcon_cancel_job (run config: {job_id})
generate_reconciliation: true             # Jobs    ── opcon_reconciliation          (drift report)
                                           # Schedules ── opcon_reconciliation_schedule  (cron: 0 * * * *)
generate_inbound_trigger_sensor: true     # Sensors ── opcon_inbound_trigger         (stub -- logs only, see below)
```

## Integration pattern

```
       ┌──────────────────────────────────────────────────────────┐
       │        SMA Technologies / Continuous OpCon (on-prem)      │
       │                                                          │
       │  Schedule: DAILY_FINANCE                                 │
       │   ├─ EOD_LEDGER_CLOSE     (machine: AS400-PROD-01)       │
       │   └─ REGULATORY_EXTRACT   (machine: AS400-PROD-01)       │
       │                                                          │
       │  REST API  (Authorization: Token <token> from /tokens)   │
       └──────────────────────────────┬───────────────────────────┘
                                      │
        Dagster -> OpCon              │ OpCon -> Dagster
        POST /tokens                  │ POST https://dagster.cloud/graphql
        POST /api/scheduleactions     │ mutation { launchRun(...) }
             {action: JOB:FORCERESTART}
        GET  /api/dailyjobs/{jId}/status
        GET  /api/dailyjobs/count_by_status
                                      ▼
       ┌──────────────────────────────────────────────────────────┐
       │        OpConIntegrationComponent (one YAML)                │
       │                                                          │
       │  daily-partitioned assets  +  RetryPolicy(max_retries=2) │
       │  external-execution monitor sensor (on by default)       │
       │  op jobs + inbound trigger + reconciliation: opt-in       │
       │  (generate_* flags, off by default)                      │
       └──────────────────────────────────────────────────────────┘
```

## Try it in one command

```bash
bash setup_opcon_integration_demo.sh
```

Scaffolds a Dagster project, installs the component (with every `generate_*` flag turned on so the demo shows the full surface), materializes one partition end-to-end, and prints the full simulated REST API call trace (AUTH → ACTION → POLL × 4 → EVENTS → DONE).

Then open the Dagster UI:

```bash
cd opcon-demo
uv run dg dev
```

## Point at a real OpCon instance

```bash
export OPCON_USER=svc_dagster
export OPCON_PASSWORD='<your-password>'
```

Set `demo_mode: false` and override `endpoint` to your OpCon REST base URL:

```yaml
attributes:
  demo_mode: false
  endpoint: "https://opcon.prod.internal"
  ...
```

> **API-path caveat.** OpCon has the richest publicly documented API in this integration family — a full hosted OpenAPI/Swagger reference (`help.smatechnologies.com/opcon/core/api/22-0`), a live Swagger UI on every instance (`/api-doc/index.html`), and even an official Java client on Maven Central. The endpoints this component calls (`POST /tokens`, `POST /api/scheduleactions` with `JOB:START`/`JOB:FORCERESTART`, `GET /api/dailyjobs/{jId}/status`, `GET /api/dailyjobs/count_by_status`) are confirmed from SMA/Continuous's own docs and community posts. The exact `JOB:HOLD` / `JOB:RELEASE` / `JOB:CANCEL` action names used by `hold_opcon_job` / `release_opcon_job` / `cancel_opcon_job` follow the same documented `JOB:<VERB>` convention as the confirmed START/FORCERESTART actions, but weren't individually confirmed from public sources — verify them (and every request-body field name) against your instance's own Swagger UI before relying on this in production.

> **No public Docker image.** OpCon is on-prem workload-automation software (traditionally mainframe/AS400/Windows-centric) with no public container image or license-free trial. The demo simulator is the only zero-license way to exercise the full surface; production wiring targets a real installed OpCon instance.

## The two-way trigger story

OpCon and Dagster both need to be able to start work in the other. This component wires both directions:

**Dagster -> OpCon** (assets):
Each declared OpCon Daily Job becomes a daily-partitioned Dagster asset. Materializing the asset exchanges credentials for a token (`POST /tokens`), force-starts the job via `POST /api/scheduleactions`, polls `GET /api/dailyjobs/{jId}/status` until terminal state, and records the job id + duration.

**OpCon -> Dagster** (inbound trigger sensor):
Production wire-up: an OpCon job (or a generic HTTP/REST job step) calls Dagster's GraphQL API with a `launchRun` mutation. The `opcon_inbound_trigger` sensor confirms the trigger was received and produces observable ticks in the Dagster UI.

## Operational ops — opt-in, Dagster as the pane of glass

Five ops ship as Dagster jobs, **off by default** (`generate_force_restart_job` / `generate_hold_release_cancel_jobs` / `generate_reconciliation`) so you can force-restart / hold / release / cancel / reconcile OpCon daily jobs directly from the Dagster UI once you actually want them:

| Job | Flag | Config | Purpose |
|---|---|---|---|
| `opcon_force_restart_job` | `generate_force_restart_job` | `{job_id}` | Force-restart a job, ignoring dependencies (`JOB:FORCERESTART`, confirmed). Off by default — Dagster+'s own re-execution-from-failure covers most of this. |
| `opcon_hold_job` | `generate_hold_release_cancel_jobs` | `{job_id}` | Hold a job (`JOB:HOLD`, verify against your version) |
| `opcon_release_job` | `generate_hold_release_cancel_jobs` | `{job_id}` | Release a held job (`JOB:RELEASE`, verify against your version) |
| `opcon_cancel_job` | `generate_hold_release_cancel_jobs` | `{job_id}` | Cancel a running job (`JOB:CANCEL`, verify against your version) |
| `opcon_reconciliation` | `generate_reconciliation` | — | `GET /api/dailyjobs/count_by_status` (confirmed endpoint); compare against Dagster state, report drift |

`generate_reconciliation: true` also builds `opcon_reconciliation_schedule` (hourly, STOPPED by default — toggle in the UI when ready).

The `opcon_inbound_trigger` sensor (`generate_inbound_trigger_sensor`, off by default) is a **stub**: in demo mode it logs a simulated message every third tick; in real mode it does nothing until you replace its body with a real event source. It defaults off so it doesn't look like working functionality out of the box.

## Client abstraction — demo mode exercises the real calling logic

`_OpConClient` declares `submit`/`poll`/`status_counts`/`action`; `_DemoOpConClient` and `_RealOpConClient` both implement it. The asset body, and every op that talks to OpCon, call these methods and nothing else — the submit-then-poll-to-terminal-state loop, the timeout handling, and the terminal-status check all run through the *same code* whether `demo_mode` is `true` or `false`. Only what's inside `submit`/`poll`/`status_counts`/`action` differs (print statements vs. real HTTP calls, including the real token exchange against `/tokens`). A bug in the polling loop itself would show up in demo mode, not just in production.

Demo job ids are seeded off `(job_name, scheduled_date, call_count)` rather than random, so a given demo run is reproducible — the same inputs produce the same job id — rather than printing a different id on every run.

## Customizing tags/metadata — `translation:`

The component sets a handful of default tags (`tier`, `domain`, `integration_pattern`, `scheduler_owner`, `deployment_mode`) and metadata (`opcon_schedule`, `opcon_machine`) on every job asset. To add, override, or (for everything except tags/metadata) fully replace what's generated, supply a `translation:` hook — the same native Dagster `TranslationFn` mechanism `hvr_hub_workspace` / `azure_data_factory` / `talend_cloud_workspace` already use in this repo:

```yaml
translation:
  tags:
    team: "{{ job.department }}"
  group_name: finance_integrations
```

`group_name` / `kinds` / `deps` / `description` / `owners` are **replaced** by whatever you set. `tags` / `metadata` are **merged** onto the component's defaults — this is a Dagster framework behavior (`TRANSLATOR_MERGE_ATTRIBUTES`), not something this component can opt out of, so a default tag/metadata key can be overridden to a new value but not deleted outright by `translation:` alone.

## Hybrid deployment vs migration

Designed for the **hybrid** shape — OpCon keeps owning the batch that only OpCon can own (mainframe/AS400/Windows-centric legacy scheduling, cross-platform dependency chains), Dagster owns the cloud/analytics/AI pipeline, both share a single Dagster UI with correct lineage.

Not an OpCon killer. This component keeps OpCon in the loop as the workload-automation system of record.

Sister components with a similar asset / op / sensor / schedule surface for other workload-automation and scheduler platforms:

- [`jams_integration`](../jams_integration/README.md) — Fortra JAMS Scheduler
- [`controlm_integration`](../controlm_integration/README.md) — BMC Control-M
- [`goanywhere_integration`](../goanywhere_integration/README.md) — Fortra GoAnywhere MFT

A shop running two or three schedulers can present a single Dagster pane of glass over all of them.

## Two instances in one project

The generated op, job, schedule and sensor names are fixed (`opcon_force_restart_job`, `opcon_reconciliation_schedule`, ...), so a second instance in the same code location (a second server or environment) needs `name_prefix`. Each instance then gets its own names (`east_opcon_force_restart_job`, `west_opcon_reconciliation_schedule`, ...); asset names already come from your `asset_name` fields, so keep those distinct too. Letters, digits and underscores only. Leave it unset and the names stay exactly as before.

```yaml
type: dagster_community_components.OpConIntegrationComponent
attributes:
  name_prefix: east_
  # ...the rest of this instance's attributes
```

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of an OpCon login in this project (a service_login_resource component). It fills in whichever of these are left empty: endpoint, opcon_user_env, opcon_password_env. |
| `endpoint` | `str` | `"https://opcon.internal"` | OpCon REST API base URL (used when demo_mode=false); scheduleactions/dailyjobs/tokens are relative to this. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `poll_interval_seconds` | `int` | `10` | Seconds between OpCon daily-job status polls (real mode only -- demo mode doesn't sleep). |
| `max_retries` | `int` | `2` | Dagster-side asset retries on failure. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"opcon_integration"` | Dagster asset group for the job assets. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_start_date` | `str` | `"2024-01-01"` | Start date for the daily partitioned assets. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_delay_seconds` | `int` | `60` | Delay between Dagster asset retries. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `source_tables` | `List[OpConSourceTableSpec]` | `list()` | Tables loaded by OpCon that Dagster observes (adds to lineage). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `demo_mode` | `bool` | `true` | Use the demo client (logs a simulated REST lifecycle, no external calls) instead of the real REST client. |
| `jobs` | `List[OpConJobSpec]` | `list()` | OpCon Daily Jobs to wrap as daily-partitioned Dagster assets. |
| `opcon_user_env` | `str` | `"OPCON_USER"` | Env var holding the OpCon username for token exchange. |
| `opcon_password_env` | `str` | `"OPCON_PASSWORD"` | Env var holding the OpCon password for token exchange. |
| `poll_timeout_seconds` | `int` | `3600` | Total seconds to wait for terminal state before failing. |
| `generate_external_monitor_sensor` | `bool` | `true` | Build the opcon_external_execution_monitor sensor (observes OpCon-initiated runs Dagster didn't trigger). Cycles through every declared job, not just the first. |
| `generate_inbound_trigger_sensor` | `bool` | `false` | Build the opcon_inbound_trigger sensor. It only logs a simulated message in demo mode and does nothing in real mode until you wire a real webhook/event source -- off by default. |
| `generate_force_restart_job` | `bool` | `false` | Build the opcon_force_restart_job op-backed job. Off by default -- Dagster+'s own re-execution-from-failure covers most of what this would be used for. |
| `generate_hold_release_cancel_jobs` | `bool` | `false` | Build the opcon_hold_job / opcon_release_job / opcon_cancel_job op-backed jobs. |
| `generate_reconciliation` | `bool` | `false` | Build the reconciliation op/job and its hourly schedule. |
| `reconciliation_cron` | `str` | `"0 * * * *"` | Cron for the OpCon vs Dagster state reconciliation job (only used when generate_reconciliation=true). |
| `translation` | `TranslationFn[OpConJobSpec]` | — | Optional per-job customization hook applied to each job's AssetSpec (e.g. `translation: {tags: {team: '{{ job.department }}'}}`). group_name/kinds/deps/description/owners are REPLACED by whatever you set; tags/metadata a… _(full docs in schema.json + component README)_ |
| `name_prefix` | `str` | — | Prefix for this instance's sensor, job, op and schedule names (e.g. 'fin_' -> 'fin_opcon_force_restart_job'), so two instances in one code location don't collide. Letters, digits and underscores only. Unset: the fixed names, as before. |

[//]: # (FIELDS:END)

## Example YAML

```yaml
type: dagster_community_components.OpConIntegrationComponent

attributes:
  demo_mode: true
  endpoint: "https://opcon.internal"

  group_name: opcon_integration
  opcon_user_env: OPCON_USER
  opcon_password_env: OPCON_PASSWORD

  max_retries: 2
  retry_delay_seconds: 60

  # Opt-in scaffold -- all off except the external monitor sensor
  generate_force_restart_job: false
  generate_hold_release_cancel_jobs: false
  generate_reconciliation: false
  generate_inbound_trigger_sensor: false

  # deps is per-job now, not one list shared by every job
  jobs:
    - job_name: EOD_LEDGER_CLOSE
      asset_name: opcon_eod_ledger_close
      schedule_name: DAILY_FINANCE
      machine: AS400-PROD-01
      force_restart: true

    - job_name: REGULATORY_EXTRACT
      asset_name: opcon_regulatory_extract
      schedule_name: DAILY_FINANCE
      machine: AS400-PROD-01
      deps: ["opcon_eod_ledger_close"]

  # Optional — bring OpCon-managed tables into Dagster's lineage
  source_tables:
    - table_name: "FINANCE.GL_LEDGER"
      asset_name: opcon_gl_ledger_table
      produced_by: opcon_eod_ledger_close
```

## REST API endpoints

```
POST /tokens                              — exchange credentials for a short-lived token
POST /api/scheduleactions                 — {action: "JOB:START"|"JOB:FORCERESTART"|..., jobName/jId, scheduleName, jobDate} -> jId
GET  /api/dailyjobs                       — list daily jobs (rich filters: status, schedule, machine, dates, tags, dept, access code)
GET  /api/dailyjobs/{jId}                 — one daily job
GET  /api/dailyjobs/{jId}/status          — poll job status
GET  /api/dailyjobs/{jId}/events          — job event history
GET  /api/dailyjobs/count_by_status       — status counts, used for reconciliation
GET  /api/jobhistories                    — historical job runs
```

Terminal statuses: `Successful | Failed | Cancelled | Skipped`. Full reference (257 endpoints, OpenAPI/Swagger): `help.smatechnologies.com/opcon/core/api/22-0`, or `/api-doc/index.html` on your own instance.

## Requirements

```
dagster
requests
```

## References

- OpCon REST API reference (22.0): <https://help.smatechnologies.com/opcon/core/api/22-0>
- Getting Started with the OpCon API: <https://community.continuous.com/rest-api-40/getting-started-with-the-opcon-api-469>
- Official Java client: <https://github.com/SMATechnologies/opcon-rest-api-client-java>

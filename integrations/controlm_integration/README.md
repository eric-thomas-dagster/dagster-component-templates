# ControlMIntegrationComponent

BMC Control-M Automation API integration. Each declared Control-M job becomes a **daily-partitioned Dagster asset** with a retry policy. Ships with 5 operational ops + jobs (restart / hold / free / kill / reconcile), 2 sensors (external-execution monitor + inbound trigger), and an hourly reconciliation schedule.

`demo_mode: true` simulates the whole Automation API lifecycle on stdout — the component runs end-to-end with zero external dependencies, and every job reports "Ended OK". It is for demos and tests: the default is `false` (it used to be `true`), which hits a real Automation API server with `CONTROLM_USER` / `CONTROLM_PASSWORD`.

## Order date, server, partitions, TLS

- **`odate`** is sent as `YYYYMMDD` (the Automation API's format; `odate_format` changes it). Before, the partition key (`YYYY-MM-DD`) was sent as is.
- **`ctm_server`** (component level, or per job) is the order's `ctm`, the Control-M server; `host` stays the job's agent and shows as `controlm_host` metadata. With no `ctm_server`, `host` is sent as `ctm`, as before.
- **`partition_type: none`** makes the job assets unpartitioned: the order uses the run's logical date (its `logical_date` tag from `cron_schedule`'s `add_logical_date_tag`, or the schedule's `dagster/scheduled_execution_time` tag), else today. With the default daily partitions, **`partition_end_offset: 1`** makes today's partition exist, so a schedule or `on_cron` rule that orders the latest partition orders today's ODATE instead of yesterday's.
- **`name_prefix`** prefixes the sensor, job, op and schedule names (`fin_controlm_restart_job`, ...), so two instances can live in one code location.
- **`verify_ssl`** (default `true`; requests used to go out with `verify=False`) and **`ca_bundle_path`** (an internal CA's PEM bundle) control TLS verification.

```yaml
attributes:
  ctm_server: ctm-prod
  partition_type: none
  name_prefix: fin_
  ca_bundle_path: /etc/ssl/certs/corp-ca.pem
  jobs:
    - job_name: EOD_BATCH
      asset_name: eod_batch
      folder: DAILY
      host: agent-01
```

## What you get

```
Dagster catalog after `dg dev`:

Assets   ── controlm_eod_settlement            [daily partitioned, kinds: python, control-m]
         ── controlm_regulatory_extract        [daily partitioned, kinds: python, control-m]
         ── controlm_settlement_table          [source, kinds: control-m, database]  (optional)

Jobs     ── controlm_restart_job               (run config: {run_id})
         ── controlm_hold_folder               (run config: {folder, server})
         ── controlm_free_folder               (run config: {folder})
         ── controlm_kill_job                  (run config: {job_id})
         ── controlm_reconciliation            (drift report)

Sensors  ── controlm_external_execution_monitor   (poll every 60s)
         ── controlm_inbound_trigger              (Control-M -> Dagster GraphQL)

Schedules ── controlm_reconciliation_schedule  (cron: 0 * * * *)
```

## Integration pattern

```
       ┌──────────────────────────────────────────────────────────┐
       │              Control-M / z/OS mainframe                  │
       │                                                          │
       │  Folder: DAILY_BATCH                                     │
       │   ├─ EOD_BATCH_SETTLEMENT (CORE_BANKING/SETTLEMENT)      │
       │   └─ REGULATORY_EXTRACT   (COMPLIANCE/REG_REPORTING)     │
       │                                                          │
       │  Automation API v2  (POST /session/login -> Bearer JWT)  │
       └──────────────────────────────┬───────────────────────────┘
                                      │
        Dagster -> Control-M          │ Control-M -> Dagster
        POST /run/order               │ POST https://dagster.cloud/graphql
        GET  /run/jobs/status         │ mutation { launchRun(...) }
        POST /run/event/{runId}       │
                                      ▼
       ┌──────────────────────────────────────────────────────────┐
       │      ControlMIntegrationComponent (one YAML)             │
       │                                                          │
       │  daily-partitioned assets  +  RetryPolicy(max_retries=2) │
       │  op jobs (restart / hold / free / kill / reconcile)      │
       │  sensors (external-execution monitor + inbound trigger)  │
       │  hourly reconciliation schedule                          │
       └──────────────────────────────────────────────────────────┘
```

## Try it in one command

```bash
bash setup_controlm_integration_demo.sh
```

Scaffolds a Dagster project, installs the component in demo mode, materializes one partition end-to-end, and prints the full simulated Automation API call trace (LOGIN → SUBMIT → POLL × 5 → OUTPUT → DONE → FEEDBACK → LOGOUT).

Then open the Dagster UI:

```bash
cd controlm-demo
uv run dg dev
```

## Point at a real Control-M

```bash
export CONTROLM_USER=svc_dagster
export CONTROLM_PASSWORD='<your-password>'
```

Set `demo_mode: false` and (optionally) override `endpoint` to your Automation API URL:

```yaml
attributes:
  demo_mode: false
  endpoint: "https://controlm.prod.internal:8443/automation-api"
  ...
```

Everything else stays exactly as the demo — same job list, same partition shape, same ops.

## The two-way trigger story

Control-M and Dagster both need to be able to start work in the other. This component wires both directions:

**Dagster -> Control-M** (assets):
Each declared job becomes a daily-partitioned Dagster asset. Materializing the asset submits the job to Control-M via `POST /run/order`, polls `GET /run/jobs/status` until terminal state, retrieves the spool output, and posts a `DAGSTER_JOB_COMPLETE` event back to Control-M.

**Control-M -> Dagster** (inbound trigger sensor):
Production wire-up: your Control-M job's post-processing step calls Dagster's GraphQL API with a `launchRun` mutation. The `controlm_inbound_trigger` sensor confirms the trigger was received and produces observable ticks in the Dagster UI.

## Operational ops — Dagster as the pane of glass

Five ops ship as Dagster jobs so you can restart / hold / free / kill / reconcile Control-M jobs directly from the Dagster UI (or trigger them from Dagster+ Automations, or via GraphQL from any other tool):

| Job | Config | Purpose |
|---|---|---|
| `controlm_restart_job` | `{run_id}` | Restart a failed job (`POST /run/runNow`) |
| `controlm_hold_folder` | `{folder, server}` | Hold all jobs in a folder |
| `controlm_free_folder` | `{folder}` | Release held jobs |
| `controlm_kill_job` | `{job_id}` | Kill a running job |
| `controlm_reconciliation` | — | Compare Control-M state vs Dagster state; report drift |

The `controlm_reconciliation_schedule` runs the reconciliation job every hour (STOPPED by default — toggle in the UI when ready).

## Migrating from Control-M vs living alongside it

This component is designed for the **hybrid deployment** shape — Control-M keeps owning the batch that only Control-M can own (JCL submission, JES scheduling, mainframe agents), Dagster keeps owning the cloud/analytics/AI pipeline, and both are visible from the same Dagster UI with correct lineage.

Not a Control-M killer. If you're doing a full migration off Control-M, the `shell_command_asset` / `sql_transform` / `snowflake_workspace` / etc. patterns are what you want — this component keeps Control-M in the loop.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a Control-M login in this project (a service_login_resource component). It fills in whichever of these are left empty: endpoint, controlm_user_env, controlm_password_env. |
| `endpoint` | `str` | `"https://controlm.internal:8443/automation-api"` | Control-M Automation API base URL (used when demo_mode=false). |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `poll_interval_seconds` | `int` | `10` | Seconds between Control-M status polls. |
| `max_retries` | `int` | `2` | Dagster-side asset retries on failure. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"controlm_integration"` | Dagster asset group for the job assets. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | `"daily"` | 'daily' (default): each job asset is daily-partitioned and orders with the partition's date. 'none': unpartitioned assets that order with the run's logical date (its 'logical_date' or 'dagster/scheduled_execution_time' t… _(full docs in schema.json + component README)_ |
| `partition_end_offset` | `int` | `0` | end_offset of the daily partitions. 0 (default): partitions end yesterday, so a schedule orders the previous day's ODATE. 1: today's partition exists, so a schedule ordering the latest partition orders today's ODATE. |
| `partition_start_date` | `str` | `"2024-01-01"` | Start date for the daily partitioned assets (ODATE origin). |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_delay_seconds` | `int` | `60` | Delay between Dagster asset retries. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `source_tables` | `List[ControlMSourceTableSpec]` | `list()` | Tables loaded by Control-M that Dagster observes (adds to lineage). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `demo_mode` | `bool` | `false` | Simulate the Automation API on stdout (no external calls; every job reports 'Ended OK'). For demos and tests only. Default false (it was true before: a bridge that silently pretends a job ran is unsafe outside a demo). |
| `ctm_server` | `str` | — | Control-M server sent as each order's `ctm` (a job's own ctm_server overrides it). Unset: the job's `host` is sent, as before. |
| `odate_format` | `str` | `"%Y%m%d"` | strftime format of the order's `odate`. The Automation API takes YYYYMMDD (the default). |
| `name_prefix` | `str` | — | Prefix for this instance's sensor, job, op and schedule names (e.g. 'fin_' -> 'fin_controlm_restart_job'), so two instances in one code location don't collide. Unset: the fixed names, as before. |
| `verify_ssl` | `bool` | `true` | Verify the Automation API's TLS certificate (default true; it was never verified before). Set false only for a lab server. |
| `ca_bundle_path` | `str` | — | Path to a CA bundle (PEM) used to verify the Automation API's certificate, e.g. an internal CA. Overrides verify_ssl. |
| `jobs` | `List[ControlMJobSpec]` | `list()` | Control-M jobs to wrap as daily-partitioned Dagster assets. |
| `upstream_deps` | `List[str]` | `list()` | Default upstream asset keys (slash-separated for nested keys) that must complete before jobs run. Applies to every job in `jobs:` EXCEPT a job that sets its own `deps:` list, which overrides this default for that job onl… _(full docs in schema.json + component README)_ |
| `controlm_user_env` | `str` | `"CONTROLM_USER"` | Env var holding the Automation API username. |
| `controlm_password_env` | `str` | `"CONTROLM_PASSWORD"` | Env var holding the Automation API password. |
| `poll_timeout_seconds` | `int` | `3600` | Total seconds to wait for terminal status before failing. |
| `spool_retrieval` | `bool` | `true` | Retrieve job spool output on completion. |
| `reconciliation_cron` | `str` | `"0 * * * *"` | Cron for the Control-M vs Dagster state reconciliation job. |

[//]: # (FIELDS:END)

## Example YAML

```yaml
type: dagster_community_components.ControlMIntegrationComponent

attributes:
  demo_mode: true
  endpoint: "https://controlm.internal:8443/automation-api"

  group_name: controlm_integration
  controlm_user_env: CONTROLM_USER
  controlm_password_env: CONTROLM_PASSWORD

  max_retries: 2
  retry_delay_seconds: 60

  jobs:
    - job_name: EOD_BATCH_SETTLEMENT
      asset_name: controlm_eod_settlement
      folder: DAILY_BATCH
      application: CORE_BANKING
      sub_application: SETTLEMENT
      host: ctm-agent-prod-01

    - job_name: REGULATORY_EXTRACT
      asset_name: controlm_regulatory_extract
      folder: DAILY_BATCH
      application: COMPLIANCE
      sub_application: REGULATORY_REPORTING
      host: ctm-agent-prod-02
      # Per-job deps: this job needs a DIFFERENT upstream than the rest of
      # the jobs declared from this same component instance -- overrides
      # the component-level `upstream_deps` for this job only.
      deps:
        - raw/compliance_feed

  # Optional — bring Control-M-managed tables into Dagster's lineage
  source_tables:
    - table_name: "CORE_BANKING.SETTLEMENT_LEDGER"
      asset_name: controlm_settlement_table
      produced_by: controlm_eod_settlement
```

## Per-job upstream deps

`upstream_deps` is a component-level DEFAULT, applied to every job declared in `jobs:`. When different Control-M jobs in the same component instance need different upstreams, set `deps:` on the individual `ControlMJobSpec` entry instead -- it overrides `upstream_deps` for that job only, so you no longer need a separate `ControlMIntegrationComponent` instance per distinct set of upstreams. A job with no `deps:` set (the default, an empty list) falls back to `upstream_deps`.

## Automation API endpoints

```
POST /session/login              — Bearer JWT
POST /run/order                  — submit a job
GET  /run/jobs/status?runId=…    — poll status
GET  {outputURI}                 — spool output
POST /run/event/{runId}          — post feedback event
POST /run/runNow                 — restart a failed job
DELETE /run/job/{id}/kill        — kill a running job
POST /session/logout             — end session
```

## Requirements

```
dagster
requests
```

## References

- Control-M Automation API docs: <https://docs.bmc.com/docs/automation-api>
- Automation API quickstart repo: <https://github.com/controlm/automation-api-quickstart>

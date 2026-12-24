# RunMyJobsIntegrationComponent

Redwood **RunMyJobs** (aka SAP Redwood Scheduler / RMJ) REST API integration. Two mutually-compatible ways to represent a JobDefinition:

- **`jobs:`** — Dagster submits the chain (`POST /scheduler/api/submitjob`), polls it, and wraps it as a **daily-partitioned Dagster asset** with a retry policy.
- **`observed_chains:`** — RunMyJobs stays the master scheduler. The chain becomes a **non-executable external `AssetSpec`** — Dagster never submits/executes it. `runmyjobs_external_monitor` polls `GET /scheduler/api/processes?status=Completed` and emits one partitioned `AssetMaterialization` per completed process (partition derived from the process parameter named by `business_date_parameter`, default `BUSINESS_DATE`), deduped via a cursor so the same completion is never replayed.

Restart/hold/release/kill/reconcile ops+jobs and the hourly reconciliation schedule are **opt-in** (`include_operations: true`) — most deployments only need the asset(s) and the external monitor.

`demo_mode: true` (default) simulates the whole REST API lifecycle deterministically on stdout — the component runs end-to-end with zero external dependencies. Flip to `false` and set `RUNMYJOBS_USER` / `RUNMYJOBS_PASSWORD` to hit a real RunMyJobs instance.

## What you get

```
Dagster catalog after `dg dev`:

Assets   ── rmj_eod_settlement                 [daily partitioned, kinds: python, runmyjobs]       (jobs: -- Dagster-submitted)
         ── rmj_regulatory_extract             [daily partitioned, kinds: python, runmyjobs]       (jobs: -- Dagster-submitted)
         ── rmj_sap_fi_nightly_close           [external, daily partitioned, kinds: runmyjobs]      (observed_chains: -- RMJ-owned)
         ── rmj_settlement_table               [source, kinds: runmyjobs, database]  (optional)

Sensors  ── runmyjobs_external_execution_monitor   (poll every 60s -- records observed_chains completions)
         ── runmyjobs_inbound_trigger              (RMJ -> Dagster GraphQL)

# Only built when include_operations: true
Jobs     ── runmyjobs_restart_process          (run config: {process_id})
         ── runmyjobs_hold_application         (run config: {application, queue})
         ── runmyjobs_release_processes        (run config: {application})
         ── runmyjobs_kill_process             (run config: {process_id})
         ── runmyjobs_reconciliation           (drift report)

Schedules ── runmyjobs_reconciliation_schedule (cron: 0 * * * *)
```

## Integration pattern

```
       ┌──────────────────────────────────────────────────────────┐
       │           Redwood RunMyJobs scheduler                    │
       │                                                          │
       │  Application: DAILY_BATCH                                │
       │   ├─ EOD_SETTLEMENT (queue: prod_queue)                  │
       │   └─ REG_EXTRACT    (queue: compliance_queue)            │
       │                                                          │
       │  REST API  (Authorization: Basic base64(user:pass))      │
       └──────────────────────────────┬───────────────────────────┘
                                      │
        Dagster -> RunMyJobs          │ RunMyJobs -> Dagster
        POST /scheduler/api/submitjob │ POST https://dagster.cloud/graphql
        GET  /scheduler/api/          │ mutation { launchRun(...) }
             processes/{id}           │
        POST /scheduler/api/          │
             processes/{id}/events    │
                                      ▼
       ┌──────────────────────────────────────────────────────────┐
       │      RunMyJobsIntegrationComponent (one YAML)            │
       │                                                          │
       │  daily-partitioned assets  +  RetryPolicy(max_retries=2) │
       │  op jobs (restart / hold / release / kill / reconcile)   │
       │  sensors (external-execution monitor + inbound trigger)  │
       │  hourly reconciliation schedule                          │
       └──────────────────────────────────────────────────────────┘
```

## Try it in one command

```bash
bash setup_runmyjobs_integration_demo.sh
```

Scaffolds a Dagster project, installs the component in demo mode, materializes one partition end-to-end, and prints the full simulated REST API call trace (AUTH → SUBMIT → POLL × 5 → STDOUT → DONE → EVENT).

Then open the Dagster UI:

```bash
cd runmyjobs-demo
uv run dg dev
```

## Point at a real RunMyJobs instance

```bash
export RUNMYJOBS_USER=svc_dagster
export RUNMYJOBS_PASSWORD='<your-password>'
```

Set `demo_mode: false` and override `endpoint` to your RMJ REST base URL:

```yaml
attributes:
  demo_mode: false
  endpoint: "https://runmyjobs.prod.internal:8443/RunMyJobs/api-rest"
  ...
```

> **API-path caveat.** RunMyJobs REST paths shift across versions (v6 vs v9 vs SAP-branded builds vary in prefix and payload shape). The URIs in this component target the modern JSON REST surface. If your instance uses a different prefix (`/scheduler/api/v1/…` vs `/scheduler/api/…` vs a fully-custom `/api-rest/` path), either bake the prefix into `endpoint` or fork `_execute_runmyjobs` in `component.py` to match. Demo mode is unaffected — the whole simulator runs on stdout.

## The two-way trigger story

RunMyJobs and Dagster both need to be able to start work in the other. This component wires both directions:

**Dagster -> RunMyJobs** (assets):
Each declared JobDefinition becomes a daily-partitioned Dagster asset. Materializing the asset submits the job to RunMyJobs via `POST /scheduler/api/submitjob`, polls `GET /scheduler/api/processes/{id}` until terminal state, retrieves stdout, and posts a `DAGSTER_JOB_COMPLETE` event back to RunMyJobs.

**RunMyJobs -> Dagster** (inbound trigger sensor):
Production wire-up: your RunMyJobs process's post-step calls Dagster's GraphQL API with a `launchRun` mutation. The `runmyjobs_inbound_trigger` sensor confirms the trigger was received and produces observable ticks in the Dagster UI.

## Operational ops — Dagster as the pane of glass

Five ops ship as Dagster jobs so you can restart / hold / release / kill / reconcile RunMyJobs processes directly from the Dagster UI:

| Job | Config | Purpose |
|---|---|---|
| `runmyjobs_restart_process` | `{process_id}` | Rerun a failed process (`POST /processes/{id}/rerun`) |
| `runmyjobs_hold_application` | `{application, queue}` | Hold all processes in an application on a queue |
| `runmyjobs_release_processes` | `{application}` | Release held processes |
| `runmyjobs_kill_process` | `{process_id}` | Kill a running process |
| `runmyjobs_reconciliation` | — | Compare RunMyJobs state vs Dagster state; report drift |

The `runmyjobs_reconciliation_schedule` runs the reconciliation job every hour (STOPPED by default — toggle in the UI when ready).

## Terminology cheat-sheet — Control-M vs RunMyJobs

For teams running both (or migrating between them):

| Control-M | RunMyJobs |
|---|---|
| Job | JobDefinition |
| Folder | Application |
| Agent / Host | Queue |
| ODATE | scheduledTime |
| runId | processId |
| "Ended OK" / "Ended Not OK" | "Completed" / "Error" |

The [`controlm_integration`](../controlm_integration/README.md) sister component has the same asset / op / sensor / schedule surface, so a shop running both can present a single Dagster pane of glass over both schedulers.

## Hybrid deployment vs migration

Designed for the **hybrid** shape — RunMyJobs keeps owning the batch that only RMJ can own (SAP process chains, mainframe wrappers, legacy scheduling), Dagster owns the cloud/analytics/AI pipeline, both share a single Dagster UI with correct lineage.

Not a RunMyJobs killer. If you're doing a full migration off RMJ, the `shell_command_asset` / `sql_transform` / `snowflake_workspace` patterns fit better — this component keeps RMJ in the loop.

## Two instances in one project

The generated op, job, schedule and sensor names are fixed (`runmyjobs_restart_process`, `runmyjobs_reconciliation_schedule`, ...), so a second instance in the same code location (a second server or environment) needs `name_prefix`. Each instance then gets its own names (`east_runmyjobs_restart_process`, `west_runmyjobs_reconciliation_schedule`, ...); asset names already come from your `asset_name` fields, so keep those distinct too. Letters, digits and underscores only. Leave it unset and the names stay exactly as before.

```yaml
type: dagster_community_components.RunMyJobsIntegrationComponent
attributes:
  name_prefix: east_
  # ...the rest of this instance's attributes
```

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a RunMyJobs login in this project (a service_login_resource component). It fills in whichever of these are left empty: endpoint, api_key_env, runmyjobs_user_env, runmyjobs_password_env. |
| `endpoint` | `str` | `"https://runmyjobs.internal:8443/RunMyJobs/api-rest"` | RunMyJobs REST API base URL (used when demo_mode=false). |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `poll_interval_seconds` | `int` | `10` | Seconds between RunMyJobs process status polls. |
| `max_retries` | `int` | `2` | Dagster-side asset retries on failure. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"runmyjobs_integration"` | Dagster asset group for the job assets. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_start_date` | `str` | `"2024-01-01"` | Start date for the daily partitioned assets. |
| `partition_timezone` | `str` | — | IANA timezone for the daily partitions definition (defaults to UTC, matching Dagster's own default). |
| `partition_type` | `Literal['daily', 'hourly', 'weekly', 'monthly']` | `"daily"` | Partitioning of the `jobs:` assets: daily (default, as before), hourly, weekly or monthly, starting partition_start_date; null for unpartitioned assets (scheduledTime is then the run's date). observed_chains stay daily-p… _(full docs in schema.json + component README)_ |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_delay_seconds` | `int` | `60` | Delay between Dagster asset retries. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `source_tables` | `List[RunMyJobsSourceTableSpec]` | `list()` | Tables loaded by RunMyJobs that Dagster observes (adds to lineage). |
| `output_path` | `str` | — | Override the preset's output (stdout) path, with '{id}'. '' turns the output call off. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `demo_mode` | `bool` | `true` | Simulate the REST API on stdout (no external calls). |
| `jobs` | `List[RunMyJobsJobSpec]` | `list()` | RunMyJobs JobDefinitions to wrap as daily-partitioned Dagster assets. |
| `observed_chains` | `List[RunMyJobsObservedChainSpec]` | `list()` | RunMyJobs chains where RMJ stays the master scheduler. Each becomes a non-executable external AssetSpec; `runmyjobs_external_monitor` records completions. Use this instead of `jobs:` whenever Dagster should never submit/… _(full docs in schema.json + component README)_ |
| `business_date_parameter` | `str` | `"BUSINESS_DATE"` | Name of the RunMyJobs process parameter that carries the business date for a completed process. Used by `runmyjobs_external_monitor` to derive the Dagster partition key for an observed-chain completion. |
| `include_operations` | `bool` | `false` | Build the restart/hold/release/kill/reconcile ops+jobs and the reconciliation schedule. Default False -- most deployments only need the asset(s) and the external-execution monitor sensor. |
| `upstream_deps` | `List[str]` | `list()` | Upstream asset keys (slash-separated for nested keys) that must complete before jobs run. |
| `runmyjobs_user_env` | `str` | `"RUNMYJOBS_USER"` | Env var holding the RunMyJobs REST username. |
| `runmyjobs_password_env` | `str` | `"RUNMYJOBS_PASSWORD"` | Env var holding the RunMyJobs REST password. |
| `poll_timeout_seconds` | `int` | `3600` | Total seconds to wait for terminal status before failing. |
| `stdout_retrieval` | `bool` | `true` | Retrieve process stdout on completion. |
| `pool` | `str` | — | Dagster's native named concurrency pool for every `jobs:` asset (e.g. a cap on concurrent RunMyJobs submissions). The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI). |
| `dry_run` | `bool` | `false` | Log the submit payload each `jobs:` asset would send and materialize without any HTTP call (and without the demo simulator). Output metadata includes dry_run. |
| `verify_ssl` | `bool` | `false` | Verify the RunMyJobs server's TLS certificate on every REST call. Default False keeps the earlier behaviour (verify=False, warnings suppressed) for self-signed on-prem endpoints; set True for any endpoint with a trusted certificate. |
| `reconciliation_cron` | `str` | `"0 * * * *"` | Cron for the RunMyJobs vs Dagster state reconciliation job. |
| `api_style` | `Literal['scheduler_api', 'inbound_rest']` | `"scheduler_api"` | REST path preset for the `jobs:` assets' submit / status / output / event calls. 'scheduler_api' (default, today's paths): POST /scheduler/api/submitjob, GET /scheduler/api/processes/{id} (+ /stdout, /events). 'inbound_r… _(full docs in schema.json + component README)_ |
| `submit_path` | `str` | — | Override the preset's submit path; '{job_definition}' is filled in, e.g. '/rest/v1/Job/{job_definition}/submit'. |
| `status_path` | `str` | — | Override the preset's status path; '{id}' is the process id from the submit response, '{job_definition}' also works. |
| `event_path` | `str` | — | Override the preset's completion-event path, with '{id}'. '' turns the event call off. |
| `api_key_env` | `str` | — | Env var holding an Inbound REST API key, sent as the X-API-KEY header instead of HTTP Basic auth (runmyjobs_user_env / runmyjobs_password_env) on the `jobs:` assets' calls. |
| `name_prefix` | `str` | — | Prefix for this instance's sensor, job, op and schedule names (e.g. 'fin_' -> 'fin_runmyjobs_restart_process'), so two instances in one code location don't collide. Letters, digits and underscores only. Unset: the fixed names, as before. |

[//]: # (FIELDS:END)

## Example YAML

```yaml
type: dagster_community_components.RunMyJobsIntegrationComponent

attributes:
  demo_mode: true
  endpoint: "https://runmyjobs.internal:8443/RunMyJobs/api-rest"

  group_name: runmyjobs_integration
  runmyjobs_user_env: RUNMYJOBS_USER
  runmyjobs_password_env: RUNMYJOBS_PASSWORD

  max_retries: 2
  retry_delay_seconds: 60

  jobs:
    - job_definition: EOD_BATCH_SETTLEMENT
      asset_name: rmj_eod_settlement
      application: DAILY_BATCH
      partition_type: CORE_BANKING
      sub_partition_type: SETTLEMENT
      queue: prod_queue

    - job_definition: REGULATORY_EXTRACT
      asset_name: rmj_regulatory_extract
      application: DAILY_BATCH
      partition_type: COMPLIANCE
      sub_partition_type: REGULATORY_REPORTING
      queue: compliance_queue

  # Optional — bring RunMyJobs-managed tables into Dagster's lineage
  source_tables:
    - table_name: "CORE_BANKING.SETTLEMENT_LEDGER"
      asset_name: rmj_settlement_table
      produced_by: rmj_eod_settlement
```

## Per-job parameters, deps, timeouts; partitioning, pool, dry_run, verify_ssl

```yaml
attributes:
  demo_mode: false
  partition_type: null          # unpartitioned (default daily; also hourly, weekly, monthly)
  pool: rmj_submissions
  verify_ssl: true              # default false = earlier behaviour (verify=False)
  jobs:
    - job_definition: EOD_SETTLEMENT
      asset_name: rmj_eod_settlement
      parameters: {P_COMPANY: "1000", P_DATE: "{partition_key}"}
      deps: [raw/bank_statements]
      timeout_seconds: 7200      # overrides poll_timeout_seconds for this job
```

`parameters` goes into the submit payload's `parameters` object (empty by default, as before).
`dry_run: true` logs each job's payload and makes no HTTP call.

## REST API endpoints (modern JSON surface)

```
POST /scheduler/api/submitjob                    — submit a JobDefinition
GET  /scheduler/api/processes/{id}               — poll process status
GET  /scheduler/api/processes/{id}/stdout        — process output
POST /scheduler/api/processes/{id}/events        — post feedback event
POST /scheduler/api/processes/{id}/rerun         — restart a failed process
POST /scheduler/api/processes/{id}/kill          — kill a running process
POST /scheduler/api/applications/{app}/hold      — hold all processes in an application
POST /scheduler/api/applications/{app}/release   — release held processes
GET  /scheduler/api/processes?since=1h&limit=200 — list processes for reconciliation
```

Verify against your RMJ version's REST reference — the JSON surface has evolved across Redwood 6.x / 9.x / SAP-branded builds.

> **Not confirmed against Redwood's published docs.** The only public REST reference found
> (December 2026) is Redwood's [Inbound REST Extension](https://documentation.redwood.com/extensions/Content/InboundREST/InboundRestExtension-1.0.0.5.htm),
> which submits with `POST <base>/rest/v1/Job/<JobDefinition>/submit` (API key or, on 2025.4+,
> Basic auth) and points to its own `rest/swagger.yml` for other operations. That is a different
> path and payload shape from the `/scheduler/api/...` paths above, so check your instance before
> setting `demo_mode: false`.

### `api_style` and configurable paths

The `jobs:` assets' four calls (submit, status, output, completion event) take their paths from
`api_style`, and each can be overridden. `endpoint` is the base the paths are appended to;
`{job_definition}` and `{id}` (the process id from the submit response: `processId`, `id`,
`uniqueId` or `jobId`) are filled in, URL-quoted.

| `api_style` | submit | status | output | event |
|---|---|---|---|---|
| `scheduler_api` (default) | `POST /scheduler/api/submitjob` | `GET /scheduler/api/processes/{id}` | `/stdout` | `/events` |
| `inbound_rest` | `POST /rest/v1/Job/{job_definition}/submit` | `GET /rest/v1/Job/{id}` | none | none |

`inbound_rest` sends the definition's `parameters` under `params` (and `queue` when set). Only its
submit path is from Redwood's published docs: confirm the status path and body against your
tenant's `rest/swagger.yml` and override what differs. `api_key_env` sends an Inbound REST API key
as `X-API-KEY` instead of Basic auth. An empty `output_path` / `event_path` turns that call off.
The operational ops (restart / hold / release / kill / reconcile) keep the `scheduler_api` paths.

```yaml
attributes:
  demo_mode: false
  endpoint: https://mytenant.runmyjobs.cloud/redwood
  api_style: inbound_rest
  api_key_env: RMJ_API_KEY
  status_path: /rest/v1/Job/{id}          # override if your tenant's Swagger differs
  jobs:
    - job_definition: GLOBAL.FIN_EOD
      asset_name: fin_eod
      parameters: {BusinessDate: "{partition_key}"}
```

## Requirements

```
dagster
requests
```

## References

- Redwood RunMyJobs docs: <https://documentation.runmyjobs.cloud/>
- Redwood developer portal: <https://www.redwood.com/product/runmyjobs/>

# SAP Job Trigger Asset Component

Start an SAP background job or BW process chain from Dagster, then wait for it to finish — the same "trigger external job, poll, surface the vendor's own error" shape as [`abinitio_run_asset`](../abinitio_run_asset/), just over SAP's RFC protocol instead of REST. Dagster owns the schedule; SAP executes the work.

Pairs with [`sap_rfc_resource`](../../../resources/sap_rfc_resource/) which holds the connection. See its README for the SAP NetWeaver RFC SDK install steps. See [`sap_rfc_ingestion`](../../ingestion/sap_rfc_ingestion/) for reading SAP tables/BAPIs into a DataFrame instead of triggering a job.

## Not verified against a live SAP system

No pyrfc/SAP sandbox is available in this repo's development environment — the same constraint `sap_rfc_ingestion` already documents. `BAPI_XMI_LOGON`/`BAPI_XMI_CLOSE` and the `BAPI_XBP_*` family are SAP's own publicly documented **XBP (External Background Processing) interface** — the same one third-party schedulers (RunMyJobs, Control-M, Automic, Redwood) use to trigger and monitor SAP background jobs — not a guess at an undocumented API. Each BAPI's `RETURN` table is checked generically against the standard BAPI convention (`{TYPE, ID, NUMBER, MESSAGE}` structs, `TYPE` in `S`/`W`/`E`/`A`/`I`). The `RSPC_API_*` process-chain function modules are widely used in practice (BW consulting references and third-party function-module catalogs such as se80.co.uk/sapdatasheet.org) but, unlike XBP, are **not** an SAP-supported external interface — confirm their exact signature on your BW release before relying on `process_chain` mode. Their parameter names below (`I_CHAIN`/`I_LOGID`/`E_LOGID`/`E_STATUS`/`E_MANUAL_ABORT`/`E_T_LOG`) come from those community/catalog sources, not SAP's own documentation, so they're a real improvement over guessing but still worth checking in SE37 on your system. `status_field`/`success_statuses`/`failure_statuses` are deliberately configurable rather than hardcoded, since the exact status vocabulary a given system returns can vary by release — `process_chain`'s defaults (`G`/`F` success, `R`/`X`/`J` failure) are themselves forum-sourced, not SAP-documented.

The exact XBP call signatures (`BAPI_XMI_LOGON` requiring `EXTCOMPANY`/`EXTPRODUCT`, `EXTERNAL_USER_NAME` on every job call, `BAPI_XBP_JOB_ADD_ABAP_STEP`/`_START_IMMEDIATELY`/`_JOBLOG_READ`'s real names and parameters, and `BAPI_XBP_JOB_STATUS_GET`'s one-character `STATUS` vocabulary) were checked against SAP's XBP 6.10 interface documentation and corrected to match it. Still confirm against a current ABAP system before relying on this in production — XBP 2.0 has been stable for a long time, but the documentation used to check this is old.

## `target_type: background_job`

Logs on via the XBP interface, then either starts an already-scheduled job immediately, or creates and starts a new one-step job:

```yaml
type: dagster_community_components.SapJobTriggerAssetComponent
attributes:
  asset_key: sap/nightly_close
  sap_rfc_resource_key: sap_ecc
  target_type: background_job
  job_name: ZNIGHTLY_CLOSE
  program_name: ZNIGHTLY_CLOSE_PROG   # create+start a new one-step job
  variant_name: PROD_VARIANT
  poll_interval_seconds: 30
  timeout_seconds: 7200
```

To instead start a job that's already scheduled in SM36/SM37 (common when the job's steps are configured outside Dagster), set `job_count` and leave `program_name` unset:

```yaml
  job_name: ZNIGHTLY_CLOSE
  job_count: "12345678"   # BAPI_XBP_JOB_START_IMMEDIATELY
```

To run a **template** job without ever starting the template itself, add `copy_job: true`. The
job `job_name`/`job_count` is copied with `BAPI_XBP_JOB_COPY` (the copy gets a new job count),
and the copy is started, polled and logged, so the template stays reusable every run:

```yaml
  job_name: ZNIGHTLY_TEMPLATE
  job_count: "12345678"
  copy_job: true
  copy_target_job_name: ZNIGHTLY_RUN   # optional; default keeps job_name
```

On failure, the asset raises with the job's own log (`BAPI_XBP_JOB_JOBLOG_READ`) appended.

`xmi_ext_company`/`xmi_ext_product` identify the calling external system to `BAPI_XMI_LOGON` (both required by the XBP interface); `external_user_name` is sent on every XBP call (required by `_OPEN`/`_ADD_ABAP_STEP`/`_CLOSE`/`_START_IMMEDIATELY`). `target_server`/`job_class` are optional. `success_statuses`/`failure_statuses` default to `['F']`/`['A']` for `background_job` mode -- `BAPI_XBP_JOB_STATUS_GET`'s documented one-character `STATUS` code (`P` scheduled, `S` released, `Y` ready, `R` active, `F` finished, `A` cancelled).

## `target_type: process_chain`

Starts a BW process chain (`RSPC_API_CHAIN_START`, `I_CHAIN=process_chain_id`) and polls its status (`RSPC_API_CHAIN_GET_STATUS`, `I_CHAIN`/`I_LOGID`):

```yaml
type: dagster_community_components.SapJobTriggerAssetComponent
attributes:
  asset_key: sap/bw_daily_chain
  sap_rfc_resource_key: sap_bw
  target_type: process_chain
  process_chain_id: ZDAILY_LOAD_CHAIN
```

On failure, the asset raises with the chain's own log (`RSPC_API_CHAIN_GET_LOG`) appended. If `RSPC_API_CHAIN_GET_STATUS`'s `E_MANUAL_ABORT` flag comes back set, the run is treated as failed immediately, even if `E_STATUS` hasn't yet settled into one of `failure_statuses`.

## Polling and status vocabulary

`poll_interval_seconds` / `timeout_seconds` bound the wait the same way as `abinitio_run_asset` — the poll loop's own `while elapsed < timeout_seconds` enforces the timeout, not a background-thread wrapper. A poll call that itself errors (a transient RFC communication blip) is logged and retried, not treated as job failure.

`status_field` names the field read off each poll response; `success_statuses`/`failure_statuses` classify its value (case-insensitive). Anything not in either list keeps polling. Defaults are per `target_type`: `background_job` reads `STATUS` from `BAPI_XBP_JOB_STATUS_GET` (`['F']` success, `['A']` failure); `process_chain` reads `E_STATUS` from `RSPC_API_CHAIN_GET_STATUS` (`['G','F']` success, `['R','X','J']` failure — forum-sourced, confirm against your system).

## `run_window`, `pool`, `dry_run`

Same conventions as `sql_asset`/`task_chain_asset`: `run_window` skips cleanly outside a configured time window (e.g. don't trigger a nightly job outside its real maintenance window), `pool` caps concurrent triggers via Dagster's named concurrency pools, and `dry_run` logs what would be triggered without opening a connection at all. To share one `run_window` value across several assets instead of repeating the same literal string in each component instance, see `task_chain_asset`'s README ("Sharing one `run_window` across several assets") for a `template_vars_module` example.

For calendar days (month-end, last business day, holidays), use `run_window_only_on`, `run_window_holidays` and `run_window_holiday_calendar`. They work the same as in `task_chain_asset`; see its README section "Calendar rules: `run_window_only_on`, holidays, business days".

## `resource_gate`: several units, several resources, shared or exclusive (opt-in)

`pool` gives a step one slot in one pool. `resource_gate` holds units of named counters and shared /
exclusive locks of a [`resource_gate_resource`](../../../resources/resource_gate_resource/README.md) for
as long as the step runs (Control-M quantitative and control resources). The step waits until everything
it asks for is free, then takes it all at once. A dry run, or a closed run window, takes nothing.

```yaml
  resource_gate:
    resource_key: resource_gate      # default; a ResourceGateResourceComponent with this key
    counters: {db_connections: 3}    # units of declared counters
    locks: {gl_ledger: exclusive}    # shared | exclusive
    timeout_seconds: 3600            # unset: wait forever; past it the step fails
```

The gate is held for the whole step, from the RFC trigger through polling to the job's end. Unset (the
default), the asset needs no extra resource and behaves as before.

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

With `continue`, no RFC connection is opened and no job is started.

## Freshness: `freshness_max_lag_minutes` / `freshness_cron`

Same fields as `shell_command_asset` and `task_chain_asset`. `freshness_max_lag_minutes` puts a
freshness policy on the asset (a time window of that many minutes); with `freshness_cron` as well,
the policy is a cron deadline (`FreshnessPolicy.cron(deadline_cron=freshness_cron,
lower_bound_delta=freshness_max_lag_minutes)`). Unset (default): no freshness policy.

## Partitions

The standard partition fields (`partition_type`, `partition_start`, `partition_values`,
`partition_dimensions`, `backfill_policy`, ...), as on the other job assets. A run of a partition
substitutes `{partition_key}` in `job_name`, `program_name`, `variant_name`, `copy_target_job_name`,
`process_chain_id` and `trigger_params` values. Unset (default): unpartitioned, names used as written.

## `partition_rows`: row-valued static partitions

A RunMyJobs loop over a table feeds each iteration several columns of a row. `partition_rows` lists the
rows; each row's `key` becomes one static partition, and a run of a partition substitutes
`{partition.<column>}` with that row's value in `job_name`, `program_name`, `variant_name`, `copy_target_job_name`, `process_chain_id` and `trigger_params` values (`{partition.key}` is the key). Leave
`partition_type` unset (or `static`) and `partition_values` / `partition_dimensions` unset. A run must
target exactly one partition; a column the row doesn't have fails the run.

```yaml
attributes:
  target_type: background_job
  job_name: "LOOP_{partition.abap}"
  program_name: "{partition.abap}"
  variant_name: "{partition.variant}"
  partition_rows:            # RunMyJobs: a loop of SAP_AbapRun over a table of program + variant
    - {key: "1", abap: RSPARAM, variant: V_ONE}
    - {key: "2", abap: RSUSR000, variant: V_TWO}
```

## `continue_on_failure` and `failure_check`

Same fields and names as `shell_command_asset`. `continue_on_failure: true` makes a failure of the SAP run (a failure status, a BAPI error, a timeout, a manual abort)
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

The `failure_reason` includes the job log.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Control-M SAP job types: selector, steps, variants, events, monitor, logs (opt-in)

All of the below are off by default; a component that sets none of them behaves exactly as before.
**None of it has run against a live SAP system.** The XBP function names come from SAP's XBP function
list (`BAPI_XBP_JOB_SELECT`, `_JOB_ADD_EXT_STEP`, `_VARIANT_CHANGE`, `_EVENT_RAISE`,
`_JOB_HEADER_MODIFY`, `_JOB_CHILDREN_GET`, `_JOB_SPOOLLIST_READ`; `BAPI_XBP_BTC_EVTHISTORY_GET` and the
variant / parent-child calls need XBP 3.0). The parameter names were written from SAP's docs and
third-party catalogs, **not checked in SE37**. Check them on your release: `steps[].params`,
`start_condition_params`, `job_select_params`, `trigger_params`, `variant_change_function` and
`variant_change_table` let you fix a name without a code change. The tests pin what is sent; they do not
prove SAP accepts it.

| Control-M | Field | XBP call |
|---|---|---|
| R3 COPY / monitor `JobCount: FirstScheduled / LastScheduled / First / Last` | `job_count_selector` (`first_scheduled`, `last_scheduled`, `first`, `last`) | `BAPI_XBP_JOB_SELECT` by `job_name`, ordered by job count; `*_scheduled` keeps status P only |
| R3 CREATE with several `Steps`, ExternalCommand / ExternalProgram steps | `steps: [{type: abap / external_program / external_command, ...}]` | `_JOB_ADD_ABAP_STEP` / `_JOB_ADD_EXT_STEP` (`EXT_PROGRAM_NAME` or `EXT_COMMAND_NAME`) |
| `VariantParameters` | `variant_parameters` (also per ABAP step) | `BAPI_XBP_VARIANT_CHANGE` before the step is added |
| `StartCondition: AfterEvent` | `start_condition: after_event`, `start_event_id`, `start_event_param` | `BAPI_XBP_JOB_HEADER_MODIFY` (event in `JOB_HEADER`) instead of `_START_IMMEDIATELY` |
| `Job:SAP:R3:TriggerSapEvent` | `operation: raise_event`, `event_id`, `event_param` | `BAPI_XBP_EVENT_RAISE` |
| `Job:SAP:R3:WatchSapEvent` | `operation: watch_event` | polls `event_history_function` for a matching entry that was not there when the run started |
| Monitor an existing SAP job | `operation: monitor` + `job_count` or `job_count_selector` | `BAPI_XBP_JOB_STATUS_GET` only; nothing is started |
| BW `RerunOption` (restart from the failed step) | `restart_failed_chain_attempts` (process_chain) | `RSPC_API_CHAIN_RESTART` with the run's log id, then polling resumes |
| `PostJobAction` JobLog / Spool | `job_log_to_run_log`, `job_log_path`, `spool_path`, `spool_step_number` | `_JOB_JOBLOG_READ`, `_JOB_SPOOLLIST_READ` after the job finishes OK |
| `DetectSpawnedJob` | `wait_for_child_jobs` | `BAPI_XBP_JOB_CHILDREN_GET`, then each child is polled; a failed child fails the run |

```yaml
type: dagster_community_components.SapJobTriggerAssetComponent
attributes:
  asset_key: sap/month_end_close
  sap_rfc_resource_key: sap_ecc
  job_name: ZMONTH_END
  steps:
    - {type: abap, program: ZFI_CLOSE, variant: MONTHLY, variant_parameters: {P_BUKRS: "1000"}}
    - {type: external_program, program: /usr/sap/scripts/archive.sh, parameters: "-d", target_host: sapapp01}
  start_condition: after_event
  start_event_id: Z_GL_READY
  job_log_to_run_log: true
  wait_for_child_jobs: true
```

Not covered (use another route): BW InfoPackages (no SAP-documented RFC starts one; wrap it in a process
chain and use `process_chain_id`), temporary variants (`TemporaryVariantParameters`: no XBP call for them
could be confirmed; set `variant_parameters` on a variant reserved for the job), SAP profile activation.
Data Archiving write jobs and batch input sessions run as ordinary ABAP programs (the archiving object's
write program; `RSBDCSUB` with the session name in `variant_parameters`).

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_key` | `str` | Dagster asset key (e.g. 'sap/nightly_close'). |
| `sap_rfc_resource_key` | `str` | Key of a registered sap_rfc_resource (provides the RFC connection). |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `poll_interval_seconds` | `float` | `15.0` | Seconds between status polls. |
| `timeout_seconds` | `int` | `3600` | Max seconds to wait for the job/chain to finish before raising a timeout error. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `backfill_policy` | `str` | — | Backfill execution strategy for a partitioned asset: 'single_run' (a whole backfill range in one run; {partition_key} is then the comma-joined keys and {ds} / {data_interval_start} / {data_interval_end} span the range) o… _(full docs in schema.json + component README)_ |
| `group_name` | `str` | `"sap"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for lineage. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. Auto-includes 'sap' if empty. |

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
| `partition_rows` | `List[Dict[str, Any]]` | — | Row-valued static partitions (a RunMyJobs loop over a table): [{key: ..., <column>: <value>, ...}]. One static partition per row's `key`; a run of a partition substitutes `{partition.<column>}` with that row's value in j… _(full docs in schema.json + component README)_ |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `job_name` | `str` | — | ABAP background job name (background_job mode; required then). |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `target_type` | `Literal['background_job', 'process_chain']` | `"background_job"` | 'background_job': start an ABAP background job via the XBP (External Background Processing) interface. 'process_chain': start a BW process chain. |
| `target_server` | `str` | — | Optional application server to run the job on (BAPI_XBP_JOB_START_IMMEDIATELY / _CLOSE's TARGET_SERVER). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `job_count` | `str` | — | If set, start this already-scheduled job (job_name + job_count) immediately via BAPI_XBP_JOB_START_IMMEDIATE, instead of creating a new one-step job. Takes precedence over program_name/variant_name when both are set. |
| `program_name` | `str` | — | ABAP program to run as the job's one step, used when job_count is unset -- a new job is opened (BAPI_XBP_JOB_OPEN), this program added as its only step (BAPI_XBP_JOB_ADD_STEP), then closed and started immediately (BAPI_XBP_JOB_CLOSE). |
| `variant_name` | `str` | — | ABAP program variant (optional; program_name's own default variant is used when unset). |
| `copy_job` | `bool` | `false` | Run a TEMPLATE job: copy the existing job job_name/job_count with BAPI_XBP_JOB_COPY (the copy gets a new job count, in status scheduled), start the copy with BAPI_XBP_JOB_START_IMMEDIATELY and poll the copy -- the templa… _(full docs in schema.json + component README)_ |
| `copy_target_job_name` | `str` | — | copy_job only: name for the copied job (BAPI_XBP_JOB_COPY's TARGET_JOBNAME). Unset: the copy keeps job_name. |
| `operation` | `Literal['run', 'monitor', 'raise_event', 'watch_event']` | `"run"` | background_job mode only. 'run' (default): start a job as before. 'monitor': start nothing -- poll the existing job job_name + job_count (or job_count_selector) until it finishes. 'raise_event': raise the SAP background… _(full docs in schema.json + component README)_ |
| `job_count_selector` | `Literal['first_scheduled', 'last_scheduled', 'first', 'last…` | — | Resolve the job count at run time by job name (Control-M R3 COPY/monitor 'JobCount' other than SpecificJob) instead of a fixed job_count: BAPI_XBP_JOB_SELECT with job_name, ordered by job count. '*_scheduled' selects amo… _(full docs in schema.json + component README)_ |
| `job_select_params` | `Dict[str, Any]` | — | job_count_selector only: extra/overriding fields of BAPI_XBP_JOB_SELECT's JOB_SELECT_PARAM (e.g. USERNAME). |
| `steps` | `List[Dict[str, Any]]` | — | Create a job with several steps (instead of program_name's one ABAP step). Each item: {type: abap, program, variant?, variant_parameters?, sap_user?, language?} -> BAPI_XBP_JOB_ADD_ABAP_STEP; {type: external_program, pro… _(full docs in schema.json + component README)_ |
| `variant_parameters` | `Dict[str, Any]` | — | Set the variant's selection values at run time before the step is added (Control-M VariantParameters): BAPI_XBP_VARIANT_CHANGE on program_name/variant_name. A value is a parameter (scalar), a list (several EQ rows of a s… _(full docs in schema.json + component README)_ |
| `variant_change_function` | `str` | `"BAPI_XBP_VARIANT_CHANGE"` | Function module used by variant_parameters (XBP 3.0). |
| `variant_change_table` | `str` | `"SELINFO"` | Name of the selection-table parameter variant_parameters' rows are passed in (rows: SELNAME, KIND, SIGN, OPTION, LOW, HIGH). Check it in SE37 on your release. |
| `start_condition` | `Literal['immediately', 'after_event']` | `"immediately"` | 'immediately' (default, as before): BAPI_XBP_JOB_START_IMMEDIATELY. 'after_event' (Control-M StartCondition AfterEvent): the created/copied job is released to start when SAP event start_event_id (+ start_event_param) is… _(full docs in schema.json + component README)_ |
| `start_event_id` | `str` | — | start_condition 'after_event': the SAP event ID (SM62). |
| `start_event_param` | `str` | — | start_condition 'after_event': the event parameter (optional). |
| `start_condition_params` | `Dict[str, Any]` | — | start_condition 'after_event': extra/overriding parameters of BAPI_XBP_JOB_HEADER_MODIFY (e.g. a different JOB_HEADER field name on your release). |
| `event_id` | `str` | — | operation 'raise_event' / 'watch_event': the SAP event ID. |
| `event_param` | `str` | — | operation 'raise_event' / 'watch_event': the event parameter (optional). |
| `event_history_function` | `str` | `"BAPI_XBP_BTC_EVTHISTORY_GET"` | operation 'watch_event': function module that lists raised events (XBP 3.0 event history). Rows are matched on EVENTID/EVTID and EVENTPARM/EVTPARM. |
| `wait_for_child_jobs` | `bool` | `false` | Spawned-job detection (Control-M DetectSpawnedJob): after the job finishes, list the jobs it spawned (BAPI_XBP_JOB_CHILDREN_GET, XBP 3.0 parent/child; the parent-child function must be switched on in SAP) and wait for ea… _(full docs in schema.json + component README)_ |
| `job_log_to_run_log` | `bool` | `false` | Copy the SAP job log (BAPI_XBP_JOB_JOBLOG_READ) into the Dagster run log after the job ends (Control-M PostJobAction JobLog). Default False: read only on failure, as before. |
| `job_log_path` | `str` | — | Also write the job log to this local file after the job ends. Tokens: {job_name}, {job_count}, {run_id}. |
| `spool_path` | `str` | — | Write the spool list of step spool_step_number (BAPI_XBP_JOB_SPOOLLIST_READ) to this local file after a successful job (Control-M PostJobAction Spool). Tokens as job_log_path. |
| `spool_step_number` | `int` | `1` | spool_path only: the job step whose spool list is read. |
| `process_chain_id` | `str` | — | BW process chain technical ID (process_chain mode; required then). |
| `restart_failed_chain_attempts` | `int` | `0` | process_chain only: when the chain fails, restart it from the failed process up to this many times (RSPC_API_CHAIN_RESTART with the run's log id, Control-M RerunOption) and keep polling the same run. Default 0: a failure… _(full docs in schema.json + component README)_ |
| `xmi_ext_company` | `str` | `"Dagster"` | BAPI_XMI_LOGON EXTCOMPANY value -- required by the XBP interface; identifies the calling external company/organization. |
| `xmi_ext_product` | `str` | `"dagster-community-components"` | BAPI_XMI_LOGON EXTPRODUCT value -- required by the XBP interface; identifies the calling external product. |
| `xmi_interface` | `str` | `"XBP"` | BAPI_XMI_LOGON INTERFACE value -- the external interface this component identifies itself as. |
| `xmi_version` | `str` | `"3.0"` | BAPI_XMI_LOGON VERSION value. |
| `external_user_name` | `str` | `"DAGSTER"` | EXTERNAL_USER_NAME sent on every XBP call -- required by BAPI_XBP_JOB_OPEN / _ADD_ABAP_STEP / _CLOSE / _START_IMMEDIATELY; optional on _STATUS_GET / _JOBLOG_READ (sent there too, for consistency). |
| `job_class` | `str` | — | Optional ABAP job class (BAPI_XBP_JOB_OPEN's JOBCLASS, e.g. 'A'/'B'/'C'). |
| `status_field` | `str` | — | Field name read off the status-poll response to determine job/chain state. Defaults by target_type when unset: background_job -> 'STATUS' (BAPI_XBP_JOB_STATUS_GET's documented one-character STATUS code); process_chain ->… _(full docs in schema.json + component README)_ |
| `success_statuses` | `List[str]` | — | status_field values (case-insensitive) treated as success. Defaults by target_type when unset: background_job -> ['F'] (BAPI_XBP_JOB_STATUS_GET's documented one-character STATUS code for 'finished'); process_chain -> ['G… _(full docs in schema.json + component README)_ |
| `failure_statuses` | `List[str]` | — | status_field values (case-insensitive) treated as failure. Any other value keeps polling. Defaults by target_type when unset: background_job -> ['A'] ('cancelled'); process_chain -> ['R','X','J'] (forum-sourced 'ended wi… _(full docs in schema.json + component README)_ |
| `trigger_params` | `Dict[str, Any]` | — | Extra kwargs merged into the trigger call (e.g. job-step print parameters not covered by variant_name). |
| `dry_run` | `bool` | `false` | Log what would be triggered and skip opening a connection entirely -- no resource is looked up, no RFC call is made. Output metadata always includes dry_run so a materialization history shows which runs were real. |
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '22:00-05:00 Europe/Berlin mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of triggering or failing -- no SAP job/chain is started, and real downstream dep… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `run_window_only_on` | `List[str]` | — | Calendar days the asset may run on at all: the date (in run_window's timezone) must match at least one entry, else the run skips (not fails). Same vocabulary as run_window_exclude_dates: 'month_start', 'month_end', 'firs… _(full docs in schema.json + component README)_ |
| `run_window_holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with run_window_holiday_calendar's dates they make 'business_day', 'first_business_day' and 'last_business_day' skip holidays, and are what the 'holi… _(full docs in schema.json + component README)_ |
| `run_window_holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `pool` | `str` | — | Dagster's native named concurrency pool (e.g. Airflow's `pool` -- a fixed number of slots shared across every asset/op using the same pool name, e.g. a cap on concurrent SAP background-job triggers). The pool's own slot… _(full docs in schema.json + component README)_ |
| `resource_gate` | `dict` | — | Hold counters / locks of a resource_gate_resource while the step runs; see the section above. |
| `on_window_closed` | `Literal['skip_downstream', 'continue']` | `"skip_downstream"` | What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does to the assets after this one. 'skip_downstream' (default): the asset is not materialized, so Dagster skips every asset that depen… _(full docs in schema.json + component README)_ |
| `continue_on_failure` | `bool` | `false` | If True, a failed SAP run (a failure status, a BAPI error, a timeout, a manual abort) still materializes the asset successfully, with metadata `failed: true` and `failure_reason` (the job log included), so downstream ass… _(full docs in schema.json + component README)_ |
| `failure_check` | `Literal['none', 'warn']` | `"none"` | 'warn': declare an asset check `tolerated_failure` on this asset that fails with WARN severity when its latest materialization recorded a failure that continue_on_failure tolerated (metadata `failed: true`), so the carri… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## See also

- [`sap_rfc_resource`](../../../resources/sap_rfc_resource/) — connection registration + SDK install instructions
- [`sap_rfc_ingestion`](../../ingestion/sap_rfc_ingestion/) — read SAP tables/BAPIs into a DataFrame
- [`abinitio_run_asset`](../abinitio_run_asset/) — the same trigger-and-poll shape over REST

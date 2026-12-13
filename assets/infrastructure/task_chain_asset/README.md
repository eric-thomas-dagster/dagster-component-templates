# TaskChainAsset

Run an ordered list of `command`/`sql`/`python` steps as a single Dagster asset — what a job
scheduler like RunMyJobs/AutoSys/Control-M calls one job with multiple sequential steps. Each
step runs in order; the first failing step stops the chain immediately (later steps never run)
and fails the whole asset with the failing step's id/type attached.

## Step types

Each entry in `steps` is a dict with a unique `id`, a `type`, and type-specific fields:

```yaml
steps:
  - id: extract
    type: command
    command: "./scripts/extract.sh {{ partition_key }}"
    success_exit_codes: [0, 2]   # optional -- 2 also counts as success
    skip_on_exit_code: 3         # optional -- 3 skips the REST of the chain without failing
  - id: load
    type: sql
    resource_key: warehouse
    sql: "COPY INTO raw.orders FROM @stage/{{ partition_key }}"
  - id: notify
    type: python
    callable_path: myproject.tasks:notify_done
```

- **`command`**: runs via the shell (same subprocess idiom as `ShellCommandAssetComponent`).
  `success_exit_codes` extends the normal "0 is the only success" rule; `skip_on_exit_code`
  stops the chain cleanly (no failure) when the command exits with that code.
- **`sql`**: runs against exactly one of `resource_key` (a resource providing
  `get_connection()`/a DBAPI connection, same contract as `SqlAssetComponent`) or
  `connection_env_var` (an env var holding a SQLAlchemy URL, connected directly — no Dagster resource
  needed), unless the chain's own `dry_run` is `true`, which needs neither. Exactly one of `sql`,
  `sql_file`, or `sql_statements` is required. A step's `resource_key` is only declared as a
  required resource when it's actually in play (not `dry_run`) — see `SqlAssetComponent`'s own
  README for why that specific constraint can't be avoided for `resource_key` itself; use
  `connection_env_var` or this chain's `dry_run` if you need the asset's definitions to load before
  the resource is wired up.
- **`python`**: resolves `callable_path` (`module.path:function_name`) and calls it with no
  arguments — use the step body to read `context`/partition state via closures in your own
  module if needed.

- **`command`** also takes `interpreter` (bash, sh, zsh, ksh, csh, tcsh, pwsh, powershell, cmd,
  perl, python, or a path; same defaults as `ShellCommandAssetComponent`, including Windows),
  `script` (a multi-line body run from a temp file, instead of `command`) and
  `fail_on_output_pattern` (a regex; a match in stdout/stderr fails the step even on exit 0).
- **`email`**: sends one message over SMTP with `smtplib` (no resource needed): `to` (list or
  comma-separated), optional `cc`/`bcc`, `subject`, `body`, `html_body`, `from_addr` (defaults to
  the SMTP username), `smtp_host` or `smtp_host_env_var`, `smtp_port` (587; 465 with
  `smtp_security: ssl`), `smtp_security` (`starttls` default, `ssl`, `none`),
  `smtp_username_env_var`, `smtp_password_env_var`. `{partition_key}` works in subject and bodies.
- **`sap_job`**: starts an SAP background job over XBP and waits for it, with the same calls as
  `SapJobTriggerAssetComponent`'s `background_job` mode: `resource_key` (a `sap_rfc_resource`),
  `job_name`, and `job_count` (start that scheduled job) or `program_name` (+ `variant_name`).
  `copy_job: true` (with `job_count`) copies the template job via `BAPI_XBP_JOB_COPY` (to
  `target_job_name`, default the same name) and starts the copy. `poll_interval_seconds`
  (default 15) and the step's `timeout_seconds` (wait limit, default 3600) control polling. Not
  verified against a live SAP system.

### Per-step `timeout_seconds`, `retries`, `continue_on_failure`

Any step can carry:

```yaml
  - id: load
    type: command
    command: ./load.sh
    timeout_seconds: 600        # fail this step after 10 minutes (the process is killed)
    retries: 2                  # re-run this step up to 2 more times before giving up
    retry_delay_seconds: 30
    continue_on_failure: true   # record the failure and run the next step anyway
```

`retries` re-runs just that step (the chain-level `retry_policy_*` re-runs the whole chain). A step
that fails with `continue_on_failure` shows up in `step_results` as `status: failed,
continued: true`, and the asset's metadata lists it under `failed_steps`. For `sql`, `python` and
`email` steps the timeout stops the wait but can't kill the running thread (same trade-off as the
chain-level `timeout_seconds`).

`{{ partition_key }}` in a `command` string or `sql`/`sql_statements` entries is substituted
with the asset's current partition key (or left as literal text if unpartitioned).

## `run_window` — skip cleanly, don't fail, outside a time window

```yaml
run_window: "09:00-17:00 America/New_York mon,tue,wed,thu,fri"
```

Checked once per materialization, before any step runs (not per-step). Outside the window, the
asset **skips cleanly** — no steps execute, the run succeeds, and real downstream dependents
skip too (via `AssetOut(is_required=False)`), rather than failing or blocking the DAG. A
malformed spec fails open (always runs) rather than silently blocking a chain forever. Unset
(default): always runs. This component has no inline `schedule:` block by design — pair it with
a separate `CronScheduleComponent` targeting this asset, and use `run_window` only to narrow
*within* that cadence (e.g. a schedule that fires hourly, but should only actually do work
during a business-hours sub-window).

**Sharing one `run_window` across several assets** instead of repeating the same literal string
in every component instance: Dagster's own `template_vars_module` mechanism (real, built-in —
not anything new here) lets several `defs.yaml` files reference one Python-defined value by
name. Define it once:

```python
# template_vars.py (sibling to the defs.yaml files that reference it)
import dagster as dg

@dg.template_var
def business_hours() -> str:
    return "09:00-17:00 America/New_York mon,tue,wed,thu,fri"
```

then in each asset's `defs.yaml`:

```yaml
template_vars_module: .template_vars   # relative to this defs.yaml; or an absolute module path
                                        # (e.g. my_project.shared.template_vars) to share across
                                        # defs.yaml files in different directories
attributes:
  run_window: "{{ business_hours }}"   # no parens -- business_hours() already returned the string at load time
```

Changing the window means editing one function, not every asset that uses it. (Confirmed from
Dagster's own `dagster.components.component.template_vars` docstring and source directly — not
live-tested against a running `dg` project in this environment.)

## `dry_run`

```yaml
dry_run: true
```

Logs every step's fully-resolved "would run" summary (command text / SQL text / callable path)
and skips executing any of them — no subprocess, no SQL, no callable invocation. Output metadata
always includes `dry_run` so materialization history shows which runs were real.

## `timeout_seconds` bounds the whole chain

Unlike `pool`/`retry_policy_*` (applied via Dagster's own asset-level mechanisms),
`timeout_seconds` is enforced by a background-thread wrapper around the **entire** chain (every
step), not any one step — a step may continue running past the deadline (Python threads can't
be forcibly killed), but the Dagster step fails and moves on once the deadline passes.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_key` | `str` | Dagster asset key (e.g. 'infra/nightly_batch'). |
| `steps` | `List[Dict[str, Any]]` | Ordered list of step dicts, each `{id, type, ...type-specific fields}`. Steps run in order; the FIRST step to fail stops the chain (a later step never runs) and fails the whole asset. `type`: Every step also accepts `tim… _(full docs in schema.json + component README)_ |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `timeout_seconds` | `float` | — | Kill the wait and fail the run if the WHOLE chain (every step) hasn't finished after this many seconds. Enforced via a background-thread wrapper -- a step may continue running past the deadline (Python threads can't be f… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"infrastructure"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for lineage. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. Auto-includes 'task_chain' if empty. |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'dynamic', 'multi', or None for unpartitioned. With a partition type set, `{partition_key}` is substituted into any `command` step's `command`/`cwd`. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | 0 (default): a time-based partition set only ever holds COMPLETED windows. 1: include the current, still-in-progress window. |
| `partition_timezone` | `str` | — | IANA timezone for the partitions definition (defaults to UTC). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required when partition_type is time-based. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec. Overrides flat fields when set. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Retries the WHOLE chain from step 1, not just the failing step. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of running or failing -- no steps execute, and real downstream dependents ski… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `dry_run` | `bool` | `false` | If True, log every step's 'would run' summary (the fully-resolved command/sql/callable) and skip executing any of them -- no subprocess, no SQL, no callable invocation. Output metadata always includes dry_run so a materi… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (partition_type='dynamic'). |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only. |
| `pool` | `str` | — | Dagster's native named concurrency pool (e.g. Airflow's `pool` -- a fixed number of slots shared across every asset/op using the same pool name). The pool's own slot count is configured at the deployment level (dagster.y… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.TaskChainAssetComponent
attributes:
  asset_key: infra/nightly_batch
  run_window: "22:00-23:59 America/New_York"
  steps:
    - id: extract
      type: command
      command: "./scripts/extract.sh {{ partition_key }}"
    - id: load
      type: sql
      resource_key: warehouse
      sql: "COPY INTO raw.orders FROM @stage/{{ partition_key }}"
    - id: notify
      type: python
      callable_path: myproject.tasks:notify_done
  partition_type: daily
  partition_start: "2024-01-01"
  retry_policy_max_retries: 2
  timeout_seconds: 1800
```

## Requirements

```
dagster
sqlalchemy
```

`sqlalchemy` is only imported when a `sql` step actually uses `connection_env_var` (the old key `connection_env` is still accepted, for back-compat). A `resource_key`
step instead needs whatever DBAPI driver the referenced resource depends on (not a requirement
of this component itself).

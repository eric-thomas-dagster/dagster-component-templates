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

## Calendar rules: `run_window_only_on`, holidays, business days

`run_window` covers hours and weekdays. For calendar days (month-end close, "last working day",
holidays) there are three more optional fields, the same in every component that has `run_window`:

```yaml
run_window: "00:00-24:00 Europe/Berlin"   # dates are judged in this timezone
run_window_only_on: [last_business_day]   # run only on these days
run_window_exclude_dates: [holiday]       # never on these days (wins over only_on)
run_window_holidays: ["2026-12-24"]       # your own holiday dates
run_window_holiday_calendar: "DE-BY"      # public holidays (needs `pip install holidays`)
```

Rules, used in both `run_window_only_on` and `run_window_exclude_dates`:

| Rule | Matches |
|---|---|
| `month_start` / `month_end` | the 1st / the last calendar day of the month |
| `first_business_day` / `last_business_day` | first / last business day of the month |
| `business_day` | Mon-Fri and not a holiday |
| `weekend` | Sat, Sun |
| `holiday` | a date in `run_window_holidays` or `run_window_holiday_calendar` |
| `mon` .. `sun` (or `monday` .. `sunday`) | that weekday |
| `day_of_month:N` | day N (1..31); negative counts from the month end: `-1` = last day, `-2` = the day before |
| `2026-12-24` | that date (in `run_window_only_on`: only that date) |

The checks run in this order, on the date in `run_window`'s timezone: (1) if `run_window_only_on` is set,
the date must match at least one entry; (2) it must not match any `run_window_exclude_dates` entry;
(3) the usual weekday list and `HH:MM-HH:MM` window. If any check fails, the run skips (it doesn't fail).

- **Holidays.** The holiday set is `run_window_holidays` plus the dates in `run_window_holiday_calendar`.
  `run_window_holiday_calendar` takes an ISO country code with an optional subdivision (`US`, `DE-BY`,
  `GB-ENG`) or a market (`NYSE`), from the optional `holidays` package, which is imported only when the field is set.
  With no holidays, business day means Mon-Fri, exactly as before. With holidays, `business_day`,
  `first_business_day` and `last_business_day` skip them: with `run_window_holidays: ["2026-12-31"]`,
  the last business day of December 2026 is the 30th.
- **`run_window_only_on` without `run_window`.** Setting `run_window_only_on` alone implies
  `run_window: "00:00-24:00 UTC"`: the whole day, with dates judged in UTC. Set `run_window`
  explicitly (for example `"00:00-24:00 Europe/Berlin"`) to judge dates in another timezone.
  `run_window_exclude_dates` and the holiday fields on their own (no `run_window`, no `run_window_only_on`)
  are still ignored, as before.
- **Validation.** An unknown rule name, a bad `day_of_month:N`, a bad holiday date, an unknown
  calendar code, or a missing `holidays` package fails when the component loads, and the error lists the
  supported rules. At run time the window still fails open: a malformed `run_window` never blocks a run,
  and a holiday calendar that can't be loaded falls back to `run_window_holidays`.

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

## `failure_check`: flag a failure that a step's `continue_on_failure` carried on after

With `continue_on_failure` a failure does not fail the run; it is only recorded in the
materialization's metadata (`failed_steps`, and the step's entry in `step_results`). `failure_check: warn` declares an asset check named
`tolerated_failure` on the asset: it reads the latest materialization and fails with **WARN**
severity when that materialization recorded such a failure (passes otherwise), so the failure shows
in the UI. The check is non-blocking and runs with the asset (also in the job of `cron_schedule`
where the component has one). `failure_check: none` (default): no check.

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

The window applies to the whole chain: with `continue`, no step runs and the chain asset materializes.

## `partition_rows` — row-valued static partitions (a loop over a table)

A RunMyJobs loop over a table (e.g. rows of `abap` + `variant` into an SAP step) becomes
`partition_rows`: each row's `key` is a static partition, and on a run of one partition
`{partition.<column>}` is replaced by that row's value in every step field except `id` and `type` --
command, script, cwd, env_vars, sql / sql_statements / pre_sql / parameters, email subject / body,
sap_job `job_name` / `program_name` / `variant_name`, python args / kwargs. `{partition.key}` is the key.
Leave `partition_type` unset (or `static`) and `partition_values` / `partition_dimensions` unset. A
column the row lacks, or a run of several keys at once, fails the run.

```yaml
attributes:
  asset_key: sap/abap_loop
  partition_rows:
    - {key: "1", abap: ZREP_A, variant: V1}
    - {key: "2", abap: ZREP_B, variant: V2}
  steps:
    - id: run
      type: sap_job
      resource_key: sap
      job_name: LOOP_{partition.key}
      program_name: "{partition.abap}"
      variant_name: "{partition.variant}"
```

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## `template_vars` — run dates and partition keys in steps

`{partition_key}` is always substituted into command/email steps on a partitioned run (unchanged).
`template_vars: true` adds the vocabulary below to every step's `command`, `script`, `cwd`,
`env_vars`, `sql`, `sql_statements`, `pre_sql`, `subject`, `body` and `html_body` (other step keys,
e.g. a python step's `kwargs`, are untouched).

Write run-time values as single-brace `{name}`. Dagster renders every component string through
Jinja when the YAML **loads**, so a `{{ ds }}` would already be gone (rendered to an empty
string) by the time the run starts; `{ds}` survives to run time.

| Airflow macro (when migrating) | Here | Value |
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
  data_interval_end`. That is the tick's own date, not the previous interval -- partition the
  asset (or use `{prev_ds}`) for previous-interval semantics. A `{partition_*}` name in an unpartitioned
  run fails the run with a clear error instead of running with an empty value.
- **Pinning the logical date / cron data intervals (unpartitioned runs):** the run tag
  `template_vars/logical_date` (ISO date or datetime) overrides the schedule tick, e.g. to rerun a past
  business date by hand. The run tags `template_vars/interval_cron` (+ `template_vars/interval_timezone`,
  default UTC) set a cron data interval: `data_interval_end` is the tick,
  `data_interval_start` the cron's previous tick, and `ds` / `ts` / `logical_date` = `data_interval_start`.
  Set them through `cron_schedule`'s `tags`, e.g. `tags: {"template_vars/interval_cron": "30 4 * * 1-5"}`.
- A partition key that isn't time-based but reads as a date (`2026-01-03`, `20260103`,
  `2026-01-03-05:00`) is used as the logical date.


### depends_on_past

`depends_on_past: true` (time-partitioned assets only): the asset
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
| `partition_rows` | `List[Dict[str, Any]]` | — | Row-valued static partitions: `[{key: ..., <column>: <value>}]`; `{partition.<column>}` is replaced by the run's row value. See `partition_rows` above. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Retries the WHOLE chain from step 1, not just the failing step. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of running or failing -- no steps execute, and real downstream dependents ski… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `run_window_only_on` | `List[str]` | — | Calendar days the asset may run on at all: the date (in run_window's timezone) must match at least one entry, else the run skips (not fails). Same vocabulary as run_window_exclude_dates: 'month_start', 'month_end', 'firs… _(full docs in schema.json + component README)_ |
| `run_window_holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with run_window_holiday_calendar's dates they make 'business_day', 'first_business_day' and 'last_business_day' skip holidays, and are what the 'holi… _(full docs in schema.json + component README)_ |
| `run_window_holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |
| `template_vars` | `bool` | `false` | Opt-in: besides {partition_key} (always substituted into command/email steps on a partitioned run, as before), substitute these run-time values written as `{name}` into every step's command, script, cwd, env_vars, sql, s… _(full docs in schema.json + component README)_ |
| `failure_check` | `Literal['none', 'warn']` | `"none"` | 'warn': declare an asset check `tolerated_failure` on this asset that fails with WARN severity when its latest materialization recorded a step failure that a step's continue_on_failure tolerated (metadata `failed_steps`)… _(full docs in schema.json + component README)_ |
| `on_window_closed` | `Literal['skip_downstream', 'continue']` | `"skip_downstream"` | What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does to the assets after this one. 'skip_downstream' (default): the asset is not materialized, so Dagster skips every asset that depen… _(full docs in schema.json + component README)_ |
| `dry_run` | `bool` | `false` | If True, log every step's 'would run' summary (the fully-resolved command/sql/callable) and skip executing any of them -- no subprocess, no SQL, no callable invocation. Output metadata always includes dry_run so a materi… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (partition_type='dynamic'). |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only. |
| `pool` | `str` | — | Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name). The pool's own slot count is configured at the deployment level (dagster.y… _(full docs in schema.json + component README)_ |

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

## Migrating from Airflow

- `{{ ds }}` and other macros in steps → `template_vars` (table above); `depends_on_past` → `depends_on_past`.

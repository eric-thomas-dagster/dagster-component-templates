# ShellCommandAsset

Run a shell command (or multiline script) as a Dagster asset via `subprocess.Popen(cmd, shell=True, executable="/bin/bash")`. **Not** `dagster-shell`'s `execute_shell_command` (an earlier version of this README claimed that, incorrectly — the code has always used `subprocess` directly, and `dagster-shell`'s last release pins `dagster==1.9.13`, so it isn't even installable alongside a current Dagster). Captured stdout/stderr stream to the run log live, exit code → asset success/failure, optional `cwd` + `env_vars` (merged with the parent process's own environment).

Runs specifically via `bash -c`, not the OS default `/bin/sh` that bare `shell=True` would otherwise pick — on many Linux distros `/bin/sh` is `dash`, which rejects bashisms like `[[ ]]` / `${var:-default}` / arrays.

## `command_asset_key` — command from an upstream asset (`@task.bash`-style)

```yaml
command_asset_key: build_deploy_command   # upstream asset's materialized value IS the command
command: echo fallback                    # used only if the upstream value is falsy
```

The upstream asset's value is the command to run. `command_asset_key` adds that asset as a dependency automatically; `command` becomes optional (but at least one of the two is required).

## `interpreter` / `script` — other shells, script files, Windows

`interpreter` picks what runs the command: `bash` (the default), `sh`, `zsh`, `ksh`, `csh`, `tcsh`,
`pwsh`, `powershell`, `cmd`, `perl` or `python`, or a path to one of those executables. An inline
`command` goes through the interpreter's own inline flag (`-c`, pwsh `-Command`, cmd `/c`, perl
`-e`). `script` is a multi-line body written to a temp file with the usual extension (`.sh`, `.ps1`,
`.cmd`, `.pl`, `.py`), run as a file, then deleted:

```yaml
attributes:
  asset_name: legacy_report
  interpreter: perl
  script: |
    use strict;
    print "rows: 42\n";
```

With `interpreter` unset nothing changes on Linux/macOS (`/bin/bash -c`). On Windows, where there is
no `/bin/bash`, the default is Git for Windows' bash when installed (System32's WSL `bash.exe` is
skipped), otherwise `cmd`. `python` alone means the Python running Dagster. An interpreter that
isn't installed fails the run with a clear message.

## `fail_on_output_pattern` and `continue_on_failure`

`fail_on_output_pattern` is a regular expression searched in stdout and stderr: a match fails the
run even when the command exits 0 (legacy scripts that print `ERROR` and exit 0).
`continue_on_failure: true` turns any failure (bad exit code, pattern match, timeout) into a
successful materialization with `failed: true`, `exit_code` and `failure_reason` metadata, so
downstream assets still run.

## `skip_on_exit_code` — a matching exit code succeeds instead of failing

A common convention is exit code `99` for "nothing to do" (marked skipped, not failed). This field is **not defaulted to 99** here — this component predates it, and existing YAML may rely on every nonzero exit code failing the run. Set it explicitly to opt in:

```yaml
skip_on_exit_code: 99
```

The asset still materializes successfully (Dagster has no native "skipped" status for a single-asset op); metadata records `skipped: true` and the real exit code so you can tell a real no-op apart from a plain success.

To skip the task **and everything downstream of it**, add `on_skip_exit_code: skip_downstream`:

```yaml
skip_on_exit_code: 99
on_skip_exit_code: skip_downstream
```

The asset is then not materialized on that exit code (an asset observation records `skipped: true`, `skip_reason: skip_on_exit_code` and the exit code), so Dagster skips every asset that depends on it in the same run; the run itself still succeeds. The default, `continue`, keeps the behaviour above.

## `success_exit_codes` — treat more nonzero codes as plain success

Some legacy scripts exit nonzero on "nothing to do," and that should count as a normal success, not a skip. `success_exit_codes` is distinct from `skip_on_exit_code`: it adds no `skipped` metadata marker at all, just an ordinary successful materialization. Checked before `skip_on_exit_code` and before the exit-code-nonzero failure, so a code can only match one of the two:

```yaml
success_exit_codes: [5, 6]
```

## `dry_run` — log the command without running it

```yaml
dry_run: true
```

Logs the fully-resolved command (after `{partition_key}` substitution) and returns a successful materialization with no `subprocess.Popen` call at all — no `exit_code`/`stdout_preview` metadata either, since nothing ran. Every materialization (dry or real) always carries a `dry_run: true`/`false` metadata key, so a history shows which runs were real.

## `return_last_stdout_line` — feed a downstream asset the command's output

A source system's shell step is often read by its downstream steps as its last line of output.
Set `return_last_stdout_line: true` to return that line as this asset's materialized value (off
by default — the existing metadata-only behavior is unchanged). Add `parse_json_output: true` to
parse that line as JSON when it is valid JSON (falls back to the raw string otherwise):

```yaml
command: ./scripts/compute_row_count.sh
return_last_stdout_line: true
parse_json_output: true
```

## `env_from_config`: values given when the run is launched

```yaml
asset_name: send_file
command: ./send_file.sh "$IN_FILE" "$REGION"
env_from_config:
  IN_FILE: null     # required: the run can't be launched without it
  REGION: EMEA      # default
```

The values are this step's run config, shown in the Launchpad: `ops: {send_file: {config: {IN_FILE: /data/a.csv}}}`
(the step name is the asset key with `/` replaced by `__`). A schedule or sensor can set them too. They are not for
secrets: run config is stored with the run and shown in the UI. Quote the variables in the command, as above.

## `env_from_upstream`: values from earlier steps

```yaml
env_from_upstream:
  ROWS: orders/count                                          # the asset's value
  IN_FILE: {asset: landing/orders_file, metadata_key: file_path}   # metadata of its latest materialization
```

`ROWS: orders/count` works with any asset that returns a value, such as another `shell_command_asset` with
`return_last_stdout_line: true`. The upstream assets become dependencies. Lists and objects arrive as JSON, null as
an empty string. The metadata form reads the **latest** materialization: when several files can arrive before the
step runs, launch one run per file instead (`filesystem_monitor`'s `run_config_template` with `env_from_config`).

To run the command only for some values, test them in the script and use `skip_on_exit_code`:

```yaml
command: |
  [ "$ROWS" = "42" ] || exit 99
  ./report.sh
skip_on_exit_code: 99
```

## `on_success_asset_keys`: signal that the command really succeeded

An asset that was skipped, or failed with `continue_on_failure`, is still materialized so the steps after it run.
Anything that must react only to a real success can depend on an extra asset instead:

```yaml
asset_name: report
on_success_asset_keys: [events/report_done]
```

`events/report_done` is materialized only when the command ran and succeeded: not when it failed, was skipped,
was outside its run window, or was a dry run. A job that selects `report` must select `events/report_done` too.

## `timeout_seconds`

Kills the process and fails the run if it runs longer than this many seconds. Unset (default): no timeout.

## `run_window` — skip cleanly, don't fail, outside a time window

```yaml
run_window: "09:00-17:00 America/New_York mon,tue,wed,thu,fri"
```

Checked once per materialization, before `dry_run` or the command itself runs. Outside the
window, the asset **skips cleanly** — no subprocess is spawned, the run succeeds, and real
downstream dependents skip too, rather than failing or blocking the DAG. A malformed spec fails
open (always runs) rather than silently blocking the command forever. Unset (default): always
runs.

**Sharing one `run_window` across several assets** instead of repeating the same literal string
in every component instance: Dagster's own `template_vars_module` mechanism (real, built-in --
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
Dagster's own `dagster.components.component.template_vars` docstring and source directly -- not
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

## Partitioning

With `partition_type` set, `{partition_key}` is substituted into both `command` and `cwd` before running:

```yaml
command: "./export.sh --date={partition_key}"
cwd: "/data/{partition_key}"
partition_type: daily
partition_start: "2024-01-01"
```

## `failure_check`: flag a failure that `continue_on_failure` carried on after

With `continue_on_failure` a failure does not fail the run; it is only recorded in the
materialization's metadata (`failed: true`, `exit_code`, `failure_reason`). `failure_check: warn` declares an asset check named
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

With `return_last_stdout_line`, the skipped materialization's value is `None`.

## `partition_rows` — row-valued static partitions (a loop over a table)

A RunMyJobs loop over a table feeds the looped step several columns of each row. `partition_rows`
lists the rows; each row's `key` becomes a static partition, and on a run of one partition
`{partition.<column>}` is replaced by that row's value in `command`, `script`, `cwd` and `env_vars`
(`{partition.key}` is the key; `{partition_key}` still works). Leave `partition_type` unset (or
`static`) and `partition_values` / `partition_dimensions` unset. A column the row lacks, or a
run of several keys at once (a single-run backfill), fails the run. Without `partition_rows`,
`{partition.x}` is left as written.

```yaml
attributes:
  asset_name: abap_reports
  command: "run_report.sh {partition.abap} {partition.variant}"
  env_vars: {REPORT_VARIANT: "{partition.variant}"}
  partition_rows:
    - {key: "1", abap: ZREP_A, variant: V1}
    - {key: "2", abap: ZREP_B, variant: V2}
```

## `succeed_on_output_pattern` — output decides success (Control-M "On output -> OK")

A regex searched in stdout and stderr: when it matches, a nonzero exit is a success (metadata
`succeeded_on_output_pattern: true`). A timeout, `fail_on_output_pattern` and `skip_on_exit_code` are
checked first and win.

## `run_as_user` — run as another OS user (Control-M Run-As)

POSIX only. The command runs as `sudo -n -u <user> -- <interpreter> ...`, so sudoers must allow the code
location's user to run the interpreter as that user without a password, e.g.
`dagster ALL=(batch) NOPASSWD: /bin/bash`. `-n` fails at once instead of prompting. sudo resets the
environment, so `env_vars` are passed with `--preserve-env=<names>` (the sudoers rule needs `SETENV:` or
`env_keep` for them). A `script` temp file is made world-readable so the other user can read it. On
Windows, or with no `sudo` on PATH, the run fails with a clear message; `dry_run` only logs the wrapped
command. Metadata records `run_as_user`.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## `template_vars` — run dates and partition keys in the command

`{partition_key}` is always substituted on a partitioned run (unchanged). `template_vars: true`
adds the rest of the vocabulary below to `command`, `script`, `cwd` and `env_vars` values:

```yaml
attributes:
  asset_name: daily_export
  partition_type: daily
  partition_start: "2024-01-01"
  template_vars: true
  command: ./export.sh --date {ds} --out /data/export_{ds_nodash}.csv
  env_vars: {RUN_DATE: "{ds}"}
```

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
| `{{ logical_date.in_timezone('America/New_York') }}` | `{ts@America/New_York}`, `{ts@America/New_York:%Y-%m-%d}`, `{ts@America/New_York:-1d:%Y%m%d}` | the moment in that time zone, then the offset and format; for `ts`, `logical_date` and `data_interval_start` / `_end` |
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
| `asset_name` | `str` | Dagster asset name. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `timeout_seconds` | `int` | — | Kill the command and fail the run if it runs longer than this many seconds. Unset: no timeout. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"shell"` | Asset group. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for lineage (in addition to command_asset_key, which is added automatically). |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. Auto-inferred from component name when unset. |
| `automation_condition` | `Any` | — | AutomationCondition for this asset. In YAML, write as a Jinja template against the dg namespace, e.g. '{{ dg.AutomationCondition.eager() }}' -- Dagster's component loader resolves it to the actual AutomationCondition object. |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'dynamic', 'multi', or None for unpartitioned. With a partition type set, `{partition_key}` is substituted into `command`/`cwd`. |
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
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `command` | `str` | — | Shell command (or multiline script) to execute, run via `bash -c`. Supports `{partition_key}` when `partition_type` is set. Required unless `command_asset_key` is set (in which case the upstream asset's value IS the comm… _(full docs in schema.json + component README)_ |
| `command_asset_key` | `str` | — | Upstream asset key whose materialized value becomes the command string to run. Adds that asset as a dependency automatically. |
| `interpreter` | `str` | — | Interpreter that runs `command` (or `script`): one of bash, sh, zsh, ksh, csh, tcsh, pwsh, powershell, cmd, perl, python -- or a path to one of those executables (e.g. '/usr/bin/ksh', 'C:/Program Files/Git/bin/bash.exe')… _(full docs in schema.json + component README)_ |
| `script` | `str` | — | Script body (multi-line) written to a temporary file with the interpreter's usual extension (.sh, .ps1, .cmd, .pl, .py, ...), run as `<interpreter> <file>`, then deleted. Use instead of `command` for scripts that need a… _(full docs in schema.json + component README)_ |
| `cwd` | `str` | — | Working directory for the command. |
| `env_vars` | `Dict[str, str]` | — | Additional env vars to pass to the shell (merged with the parent process's own environment). |
| `env_from_config` | `Dict[str, Optional[str]]` | — | Environment variables whose values are given when the run is launched, as this step's run config: {NAME: default}. A null default makes the value required: the run can't be launched without it, and an empty value fails t… _(full docs in schema.json + component README)_ |
| `env_from_upstream` | `Dict[str, Union[str, Dict[str, str]]]` | — | Environment variables filled from upstream assets: {NAME: asset_key} passes the asset's value (its IO manager output, e.g. of a shell_command_asset with return_last_stdout_line), {NAME: {asset: asset_key, metadata_key: f… _(full docs in schema.json + component README)_ |
| `on_success_asset_keys` | `List[str]` | — | Extra assets materialized only when the command really ran and succeeded: not on a failure (even with continue_on_failure), a skip exit code, a closed run window or a dry run. Assets that depend on them react to the succ… _(full docs in schema.json + component README)_ |
| `template_vars` | `bool` | `false` | Opt-in: besides {partition_key} (always substituted on a partitioned run, as before), substitute these run-time values written as `{name}` into command, script, cwd and env_vars values: {partition_date}, {partition_start… _(full docs in schema.json + component README)_ |
| `skip_on_exit_code` | `int` | — | Exit code treated as a no-op success instead of a failure (unset by default, so every nonzero exit code fails the run; set it to opt in, e.g. 99). The asset still materializes successfully; metadata records `skipped: tru… _(full docs in schema.json + component README)_ |
| `on_skip_exit_code` | `Literal['continue', 'skip_downstream']` | `"continue"` | What the skip_on_exit_code exit code does to the assets after this one: 'continue' (default) materializes with `skipped: true` so downstream runs; 'skip_downstream' does not materialize, so Dagster skips the downstream assets. |
| `success_exit_codes` | `List[int]` | — | Additional exit codes treated as a normal, successful materialization -- unlike skip_on_exit_code, no 'skipped' metadata marker, just success. For legacy scripts that exit nonzero on 'nothing to do' and should count as s… _(full docs in schema.json + component README)_ |
| `fail_on_output_pattern` | `str` | — | Regular expression searched (Python `re`, multiline) in the command's stdout and stderr. A match fails the run even when the exit code is 0 (or a success/skip code) -- for legacy scripts that print ERROR but exit 0. Unse… _(full docs in schema.json + component README)_ |
| `succeed_on_output_pattern` | `str` | — | Regex searched in stdout/stderr; a match makes a nonzero exit a success (Control-M 'On output -> OK'). |
| `run_as_user` | `str` | — | Run as this OS user via `sudo -n -u <user> --` (POSIX only; sudoers NOPASSWD rule needed). |
| `continue_on_failure` | `bool` | `false` | If True, a failing command (nonzero exit not covered by success_exit_codes / skip_on_exit_code, a fail_on_output_pattern match, or a timeout) still materializes the asset successfully, with metadata `failed: true`, `exit… _(full docs in schema.json + component README)_ |
| `failure_check` | `Literal['none', 'warn']` | `"none"` | 'warn': declare an asset check `tolerated_failure` on this asset that fails with WARN severity when its latest materialization recorded a failure that continue_on_failure tolerated (metadata `failed: true`), so the carri… _(full docs in schema.json + component README)_ |
| `on_window_closed` | `Literal['skip_downstream', 'continue']` | `"skip_downstream"` | What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does to the assets after this one. 'skip_downstream' (default): the asset is not materialized, so Dagster skips every asset that depen… _(full docs in schema.json + component README)_ |
| `dry_run` | `bool` | `false` | If True, log the fully-resolved command (after {partition_key} substitution) and skip actually running it -- no subprocess is spawned. Output metadata always includes dry_run so a materialization history shows which runs were real. |
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of running or failing -- the command does not run, and real downstream depend… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `run_window_only_on` | `List[str]` | — | Calendar days the asset may run on at all: the date (in run_window's timezone) must match at least one entry, else the run skips (not fails). Same vocabulary as run_window_exclude_dates: 'month_start', 'month_end', 'firs… _(full docs in schema.json + component README)_ |
| `run_window_holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with run_window_holiday_calendar's dates they make 'business_day', 'first_business_day' and 'last_business_day' skip holidays, and are what the 'holi… _(full docs in schema.json + component README)_ |
| `run_window_holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |
| `pool` | `str` | — | Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name). The pool's own slot count is configured at the deployment level (dagster.y… _(full docs in schema.json + component README)_ |
| `return_last_stdout_line` | `bool` | `false` | Return the command's last non-empty stdout line as this asset's materialized value (via the IO manager), not just metadata, so a downstream asset can take it as an input the usual way. Mirrors what a source system's last… _(full docs in schema.json + component README)_ |
| `parse_json_output` | `bool` | `false` | Only with return_last_stdout_line: if that last line parses as valid JSON, return the parsed value instead of the raw string. Falls back to the raw string when it isn't valid JSON. |
| `cron_schedule` | `str` | — | Cron expression (e.g. '0 */6 * * *') to run this asset on a schedule, wrapped in an asset job targeting just this asset. Unset (default): no schedule is created -- materialize manually, via a sensor, or via another sched… _(full docs in schema.json + component README)_ |
| `schedule_job_name` | `str` | — | Name for the asset job the schedule targets, when cron_schedule is set. Defaults to '{asset_name}_job'. |
| `schedule_default_status` | `str` | `"STOPPED"` | STOPPED \| RUNNING -- initial status of the schedule created from cron_schedule. |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (partition_type='dynamic'). |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only. |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.ShellCommandAssetComponent
attributes:
  asset_name: refresh_reports
  command: ./scripts/refresh_reports.sh
  cwd: /opt/reports
  env_vars:
    REPORT_ENV: production
  skip_on_exit_code: 99
  timeout_seconds: 600
  group_name: shell
  description: Rebuild the nightly report files
  deps:
    - raw/orders
```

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

## `pool` — Dagster's native concurrency pool

Set `pool: <name>` to share a fixed number of concurrent slots across every asset/op using the
same pool name. The slot count itself is configured at
the deployment level (`dagster.yaml`'s `concurrency: pools:`, or the Dagster+ UI), not on this
component.

For trigger-rule style conditions (`automation_condition`) instead of a slot limit, see
[`automation_condition_applicator`](https://dagster-component-ui.vercel.app/c/automation_condition_applicator)
— it attaches a named preset to any asset by selection, so there's no separate
`automation_condition` field needed here.

## Requirements

```
dagster
```

No third-party dependency — `subprocess` is standard library.

## Migrating from Airflow

- `BashOperator` / `@task.bash` → this component. It runs `bash -c` like `BashOperator`'s default executable; `command_asset_key` covers `@task.bash` (a callable's return value is the command).
- `BashOperator` defaults `skip_exit_code` to `99`: set `skip_on_exit_code: 99`, plus `on_skip_exit_code: skip_downstream` to also skip everything downstream.
- `{{ ds }}` and other macros → `template_vars` (table above); `depends_on_past` → `depends_on_past`; `pool` → `pool`; `retries` / `retry_delay` / `retry_exponential_backoff` → the `retry_policy_*` fields.

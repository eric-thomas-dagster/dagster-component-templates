# TaskGraphJobComponent

A Dagster job of several dependent steps, declared in YAML: one op per step, `depends_on` for
ordering and value passing, Airflow trigger rules, the exit-99 skip, retries, params and
TaskGroups. It is for the Airflow DAG made of dependent tasks that saves nothing (no table or
file worth an asset), which otherwise becomes a hand-written job of ops. `shell_command_job` and
`python_callable_job` are one-op jobs; `task_chain_asset` runs its steps inside a single asset.

```yaml
type: dagster_community_components.TaskGraphJobComponent
attributes:
  job_name: nightly_maintenance
  cron_schedule: "0 3 * * *"
  params: {region: us, keep_days: 30}
  steps:
    - id: check_source
      command: test -s /data/incoming/latest.csv || exit 99     # skip everything downstream
    - id: cleanup.purge_tmp                                      # TaskGroup "cleanup"
      command: find /data/tmp -mtime +$PARAM_KEEP_DAYS -delete && echo done
      depends_on: [check_source]
      retries: 2
      retry_delay_seconds: 60
    - id: cleanup.vacuum
      callable_path: mypkg.maintenance:vacuum                    # gets cleanup_purge_tmp="done" if it accepts it
      depends_on: [cleanup.purge_tmp]
    - id: notify
      command_file: scripts/notify.sh
      depends_on: [cleanup.vacuum]
      trigger_rule: all_done
```

## Airflow to fields

| Airflow | task_graph_job |
|---|---|
| `dag_id`, `schedule`, `timezone` | `job_name`, `cron_schedule`, `execution_timezone` (default UTC); the schedule starts `STOPPED` unless `default_schedule_status: RUNNING` |
| `BashOperator` / `@task.bash` | a `command` step (`command` or `command_file`, `env`, `cwd`) |
| `PythonOperator` / `@task` | a `python` step (`callable_path: module:function`, `kwargs`) |
| `a >> b`, `chain(a, b, c)`, `[a, b] >> c` | `depends_on` on the downstream step |
| XCom return value | the step's value: a command's last non-empty stdout line, a callable's return value |
| `trigger_rule=` | `trigger_rule`: `all_success` (default), `all_done`, `none_failed`, `none_failed_min_one_success`, `one_success` |
| `retries`, `retry_delay`, `retry_exponential_backoff` | `retries`, `retry_delay_seconds` (default 1), `retry_backoff` (`fixed` default, `linear`, `exponential`), as in `python_callable_job` |
| `execution_timeout` | `execution_timeout_seconds` (command steps) |
| `params` / `dag_run.conf` | `params` defaults, overridden per run (below) |
| `TaskGroup("group1")` | dotted ids: `group1.task1` |
| exit code 99 / `AirflowSkipException` | `skip_exit_code` (default 99) / raise `SkipStep` |

## Steps

- **command**: run with `bash -c` (Git Bash on Windows) in a fresh temp directory unless `cwd` is
  set (relative paths are resolved from the component's directory), stderr merged into stdout.
  The last non-empty stdout line is the step's value. The process gets:
  - `PARAM_<NAME>` for each param (name upper-cased, non-alphanumerics to `_`; non-strings as
    JSON) and `PARAMS_JSON` with all of them;
  - `UPSTREAM_<STEP_ID>` for each upstream step's value (id upper-cased, non-alphanumerics to
    `_`: `group1.task1` -> `UPSTREAM_GROUP1_TASK1`); unset when that upstream produced no value;
  - `env` on top.

  The YAML templating of component fields renders `{{ ... }}` when the component loads, so a
  `command` can't keep literal braces (Jinja in a migrated BashOperator, Go templates, etc.). Put
  that command in a script and use `command_file`: the file is read at run time, untouched.
- **python**: `callable_path: module:function`, called with `kwargs`, plus each upstream value as a
  keyword argument named by the upstream id (non-alphanumerics to `_`: `group1.task1` ->
  `group1_task1`) when the signature has that parameter or `**kwargs`, and `params` (a dict) when
  it declares `params` or `**kwargs`. The return value is the step's value (keep it picklable: the
  IO manager stores it).

## Skipping

A command that exits with `skip_exit_code` (default 99, Airflow's) yields no value. A python step
skips by raising `SkipStep` (exported by this module; any exception class named `SkipStep` or
`AirflowSkipException` works, so the callable doesn't need to import the component). Downstream
`all_success` steps are then skipped, `none_failed` steps run. Dagster can't show a step that ran
as skipped, so the skipping step succeeds and logs `airflow/state: skipped` metadata on its output.

## Trigger rules

With every step on `all_success` (the default), the job is plain Dagster: each op has one input per
upstream step, so a skipped upstream makes Dagster skip the step and a failed one keeps it from
running.

When any step uses another rule, the job's executor gets
`step_dependency_config: {require_upstream_step_success: false}` (forced for the multiprocess and
in_process executors; other executor settings still apply), and every op passes an outcome
`{state, value}` downstream as its last act, also when it fails on its final attempt (earlier
attempts that will be retried report nothing). Each step evaluates its rule from its upstreams'
states:

| rule | runs when | otherwise |
|---|---|---|
| `all_success` | every upstream succeeded | `upstream_failed` if any failed, else `skipped` |
| `all_done` | always, once every upstream finished | |
| `none_failed` | no upstream failed (skipped is fine) | `upstream_failed` |
| `none_failed_min_one_success` | no upstream failed and at least one succeeded | `upstream_failed` / `skipped` |
| `one_success` | at least one upstream succeeded (after all have finished) | `upstream_failed` / `skipped` |

A step that doesn't run that way does none of its work and records the state in
`airflow/state` metadata; states keep flowing, so `a` fails -> `b` (all_success) is
`upstream_failed` -> `c` (all_done) still runs. Upstreams without a value pass `None` to a callable
and leave the `UPSTREAM_*` env var unset. A failed step still fails the run.

## Params

`params` sets defaults. Override them per run in the launchpad or run config; run values replace the
same keys:

```yaml
resources:
  params:
    config: {region: eu}
```

The job binds this `params` resource itself (one place for every op), so don't define another
resource named `params` for it.

## Task groups

Dotted ids become nested graphs, so the Dagster step keys equal the Airflow task ids
(`group1.task1`, `group2.sub.task1`); edges across groups are mapped through graph inputs and
outputs automatically. Each id segment must be letters, digits or `_` for the key to match exactly
(other characters become `_`, and the original id is in the op tag `airflow/task_id`). Airflow
allows group edges that loop between two groups (`g1.a >> g2.b >> g1.c`), which nested graphs
can't express; such a job is built flat instead, with step keys `g1__a`, `g2__b`, `g1__c` and the
original ids in `airflow/task_id`.

## Validated at load

Unique ids, `depends_on` names existing steps, no cycles, a command step has exactly one of
`command` / `command_file`, known `trigger_rule` / `retry_backoff` values, command-only fields not
on python steps, and no id that is also another id's group.

## What it can't do

- Airflow-only states: `upstream_failed`, `skipped` and so on exist only as `airflow/state`
  metadata; in Dagster such a step shows as succeeded (or, in an all-`all_success` job, as skipped
  / not run).
- A step that ran can't show as `skipped` in Dagster.
- `execution_timeout_seconds` only applies to command steps (a python step logs a warning).
- `one_success` waits for every upstream to finish rather than firing on the first success.
- Other trigger rules (`all_failed`, `one_failed`, `always`, `all_skipped`, ...), sensors,
  branching, dynamic task mapping, pools and SLAs are out of scope.
- A step whose process dies outright (not an exception) reports no outcome, so its non-default
  downstream steps don't run.

## Dependencies
(none)

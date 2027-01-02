# TaskGraphJobComponent

A Dagster job of several dependent steps, declared in YAML: one op per step, `depends_on` for
ordering and value passing, Airflow trigger rules, the exit-99 skip, retries, params,
TaskGroups, branching, named inputs and multiple outputs, run-time Jinja templating and task / DAG
callbacks. It is for the Airflow DAG made of dependent tasks that saves nothing (no table or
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
| partitioned DAG (`dag_run.partition_key`, a partitioned schedule) | `partition_type` and the `partition_*` fields (below) |
| `dag_id`, `schedule`, `timezone` | `job_name`, `cron_schedule`, `execution_timezone` (default UTC); the schedule starts `STOPPED` unless `default_schedule_status: RUNNING` |
| `BashOperator` / `@task.bash` | a `command` step (`command` or `command_file`, `env`, `cwd`) |
| `BashOperator(bash_command=<callable>)` (called with `context`, `jinja_env`) | `command_callable: module:function` on a command step: called the same way, its return value is run (not rendered again); `None` fails |
| `PythonOperator` / `@task` | a `python` step (`callable_path: module:function`, `kwargs`) |
| `a >> b`, `chain(a, b, c)`, `[a, b] >> c` | `depends_on` on the downstream step |
| XCom return value | the step's value: a command's last non-empty stdout line, a callable's return value |
| `trigger_rule=` | `trigger_rule`: `all_success` (default), `all_done`, `none_failed`, `none_failed_min_one_success`, `one_success` |
| `retries`, `retry_delay`, `retry_exponential_backoff`, `max_retry_delay` | `retries`, `retry_delay_seconds` (default 1), `retry_backoff` (`fixed` default, `linear`, `exponential`), `max_retry_delay_seconds`. `exponential` waits as Airflow does: between `retry_delay * 2**(try-1)` and twice that (deterministic jitter), at most 24 h; Dagster's own exponential backoff would wait `(2**try - 1) * delay` (60, 180, 420 s instead of about 60, 120, 240 s for a 60 s delay) |
| `execution_timeout` | `execution_timeout_seconds` |
| `params` / `dag_run.conf` | `params` defaults, overridden per run (below) |
| `TaskGroup("group1")` | dotted ids: `group1.task1` |
| exit code 99 / `AirflowSkipException` | `skip_exit_code` (default 99) / raise `SkipStep` |
| `@task.branch` / `BranchPythonOperator` | `branch: true` on a python step |
| TaskFlow argument passing (`process(data=extract())`) | `inputs: {data: extract}` |
| `@task(multiple_outputs=True)`, `XComArg["key"]` | `multiple_outputs: true` / `outputs: [...]`, `inputs: {x: step.key}` |
| `ti.xcom_push(key=..., value=...)` in a python callable | `outputs: [key]` on the step, `inputs: {x: step.key}` downstream |
| `BashOperator(env={"NAME": XComArg})` | `inputs: {NAME: step.key}` (exported as `$NAME`) |
| Jinja in `bash_command` (`{{ ds }}`, `{{ params.x }}`, `{{ ti.xcom_pull(...) }}`) | `render_template: true` |
| `AIRFLOW_CTX_*` env vars | `airflow_context_env: true` |
| `on_execute_callback`, `on_success_callback`, `on_failure_callback`, `on_retry_callback` | same names on a step; `on_success_callback` / `on_failure_callback` on the job |
| `outlets=[Dataset(...)]` / `outlets=[Asset(...)]`, `outlet_events[asset].extra = {...}` | `outlets` on the step: a materialization per outlet on success, with `extra` as its metadata |
| `inlets=[...]`, `context["inlet_events"][asset]` | `inlets` on the step; `inlet_events[asset]` lists the asset's materializations |
| `context["triggering_dataset_events"]` / `triggering_asset_events` | the same keys, filled when `asset_to_job_trigger_sensor` started the run |
| `ti.xcom_pull(dag_id=..., task_ids=..., include_prior_dates=True)` / `run_id=...` | the same call: reads another run's step (below) |
| `.partial(...).expand(x=[...])` (dynamic task mapping) | `expand: {x: [...]}` or `expand: {x: upstream_id}` |
| `as_teardown()` / `@teardown` | `teardown: true` |
| `logging.getLogger("airflow.task")` output in the task log | shown in the step's stdout by default (`show_loggers`, below) |

## Steps

- **command**: run with `bash -c` (Git Bash on Windows) in a fresh temp directory unless `cwd` is
  set (relative paths are resolved from the component's directory), stderr merged into stdout.
  The last non-empty stdout line is the step's value. The process gets:
  - `PARAM_<NAME>` for each param (name upper-cased, non-alphanumerics to `_`; non-strings as
    JSON) and `PARAMS_JSON` with all of them;
  - `UPSTREAM_<STEP_ID>` for each upstream step's value (id upper-cased, non-alphanumerics to
    `_`: `group1.task1` -> `UPSTREAM_GROUP1_TASK1`); unset when that upstream produced no value;
  - `UPSTREAM_<PARAM_NAME>` for each entry of `inputs` (below);
  - `AIRFLOW_CTX_*` with `airflow_context_env: true` (below);
  - `env` on top.

  The YAML templating of component fields renders `{{ ... }}` when the component loads, so a
  `command` can't keep literal braces (Jinja in a migrated BashOperator, Go templates, etc.).
  Wrap them in `{% raw %}...{% endraw %}` (Dagster's load-time Jinja turns that into the literal
  text), or put the command in a script and use `command_file`: the file is read at run time,
  untouched.
- **python**: `callable_path: module:function`, called with `kwargs`, plus each upstream value as a
  keyword argument named by the upstream id (non-alphanumerics to `_`: `group1.task1` ->
  `group1_task1`) when the signature has that parameter or `**kwargs`, and `params` (a dict) when
  it declares `params` or `**kwargs`. Like Airflow, a callable with `**kwargs` (`def f(**context)`)
  also gets the whole Airflow context below (`ti`, `ds`, `logical_date`, `dag_run`, `inlet_events`,
  `outlet_events`, `triggering_dataset_events`, ...), and one that names a context key as a
  parameter (`def f(ds, ti)`) gets that key. The return value is the step's value (keep it
  picklable: the IO manager stores it). `callable_path` and callbacks also accept `module.function`.
  `resources: {argument: resource_key}` hands the callable a shared connection of the project:

  ```yaml
  - id: export_news
    callable_path: my_project.news:export_news   # def export_news(redis, kafka): ...
    resources: {redis: redis_resource, kafka: kafka_resource}
  ```

  The argument gets the resource object (`redis.get_client()`, `kafka.get_producer()`), so the
  function needs no address or password of its own. A key that no resource of the project has is an
  error when the project loads, and a command step takes `env` instead.

## Skipping

A command that exits with `skip_exit_code` (default 99, Airflow's) yields no value. A python step
skips by raising `SkipStep` (exported by this module; any exception class named `SkipStep` or
`AirflowSkipException` works, so the callable doesn't need to import the component). Downstream
`all_success` steps are then skipped, `none_failed` steps run. Dagster can't show a step that ran
as skipped, so the skipping step succeeds and logs `task/state: skipped` metadata on its output.

## Trigger rules

With every step on `all_success` (the default), the job is plain Dagster: each op has one input per
upstream step, so a skipped upstream makes Dagster skip the step and a failed one keeps it from
running.

When any step uses another rule, every op passes an outcome `{state, value}` downstream as its
last act, also when it fails on its final attempt (earlier attempts that will be retried report
nothing). Each step evaluates its rule from its upstreams' states:

| rule | runs when | otherwise |
|---|---|---|
| `all_success` | every upstream succeeded | `upstream_failed` if any failed, else `skipped` |
| `all_done` | always, once every upstream finished | |
| `none_failed` | no upstream failed (skipped is fine) | `upstream_failed` |
| `none_failed_min_one_success` | no upstream failed and at least one succeeded | `upstream_failed` / `skipped` |
| `one_success` | at least one upstream succeeded (after all have finished) | `upstream_failed` / `skipped` |

A step that doesn't run that way does none of its work and records the state in
`task/state` metadata. Upstreams without a value pass `None` to a callable and leave the
`UPSTREAM_*` env var unset. A failed step still fails the run.

Only some rules ever run a step after an upstream **failed**: `all_done`, and `one_success` with
more than one upstream. Only a job with such a step gets
`step_dependency_config: {require_upstream_step_success: false}` on its executor (forced for the
multiprocess and in_process executors; other executor settings still apply), so steps start once
their upstreams' outcomes exist; states then keep flowing, so `a` fails -> `b` (all_success) records
`upstream_failed` -> `c` (all_done) still runs.

Every other job keeps Dagster's default executor rule: a step with a failed upstream is never
started, which is Airflow's `upstream_failed` for `all_success`, `none_failed` and
`none_failed_min_one_success` (and for `one_success` with a single upstream). Such a step shows as
not executed in Dagster rather than recording `task/state: upstream_failed`.

## Branching

`branch: true` on a python step makes it Airflow's `@task.branch` / `BranchPythonOperator`: the
callable returns the task id to follow, a list of them, or `None` (follow nothing). Ids are the full
step id or, for a branch inside a task group, the bare id within that group (`g.br` returning `a`
means `g.a`).

```yaml
steps:
  - id: branch_1
    callable_path: mypkg.flow:choose            # returns "true_1" or "false_1"
    branch: true
  - {id: true_1, command: echo t1, depends_on: [branch_1]}
  - {id: false_1, command: echo f1, depends_on: [branch_1]}
  - id: join_1
    command: echo joined
    depends_on: [true_1, false_1]
    trigger_rule: none_failed_min_one_success   # runs when either path ran
```

- The branch op has one optional output per direct downstream step (`to_<step>`), yielded only for
  the followed ones, so Dagster really skips the others (`STEP_SKIPPED`, they never start), and
  the skip spreads downstream: an `all_success` step below a skipped one is skipped too.
- Joins follow the trigger rules. In a trigger-rule job, a `none_failed_min_one_success` /
  `one_success` step below a branch takes its upstreams as one fan-in input, which Dagster skips
  only when every upstream is missing: it runs when at least one path ran and is skipped (truly)
  when all its upstreams were skipped. `all_done` / `none_failed` steps also receive a marker
  output (`skip_<step>`) from each branch above them, so they always run, as in Airflow.
- Returning an id that isn't a direct downstream step fails the branch step, naming the valid ids.
- The branch step's value is what the callable returned (Airflow's `return_value` XCom: a task id,
  a list of them, or None); the resolved ids it followed are recorded as `task/branch_followed`
  metadata. Each followed step receives that value as its upstream value.
- If the branch step itself skips (`SkipStep`) or, in a trigger-rule job, fails or doesn't run, its
  downstream steps are handled as for any other step with that state.

With Dagster's default executor rule a fan-in join needs nothing extra: it runs when at least one
source produced, is skipped when none did, and is never started when an upstream failed. That is
exactly `none_failed_min_one_success` below a branch, so a branching job whose joins use
`none_failed_min_one_success` / `none_failed` uses only public Dagster.

**When a private Dagster hook is used.** One combination needs more: a job that has a join below a branch (a fan-in
input) **and** a step that must run after a failure (`all_done`, or `one_success` with several
upstreams), because that job runs under `require_upstream_step_success: false`. In that mode
Dagster never starts a fan-in step whose sources are only partly there (the run would wait
forever). For such a job only, while it is built, the component adjusts that readiness check in
the private Dagster class `ActiveExecution`, and only for the steps it tags
`task_graph_job/fan_in`: a fan-in source also counts as ready once its step has finished without
yielding it. Every other step, in this job and others, keeps Dagster's own rule, and nothing is
changed at import time or for any other job. If the installed Dagster doesn't have that class
and method in the expected shape, that job fails to build with an error naming the combination
and the Dagster version, instead of hanging or misbehaving at run time.

A fan-in input can only join steps of the same task group; a trigger-rule join whose upstreams
sit in other groups makes the job flat (as for group cycles, below).

## Named inputs

By default every upstream value goes to a callable as a kwarg named after the upstream id. `inputs`
maps parameter names to upstreams instead, so an existing function taking `data` or `value`
receives the value unchanged, without an adapter:

```yaml
  - id: load
    callable_path: mypkg.etl:load               # def load(data, table): ...
    kwargs: {table: events}
    inputs: {data: transform}                   # transform's value as `data`
    depends_on: [check]                         # ordering only: not passed
```

- With `inputs`, only the mapped upstreams are passed as kwargs (always, whatever the signature);
  the other `depends_on` steps are ordering only. `params` is still passed when declared.
- An upstream named in `inputs` is a dependency even if `depends_on` doesn't list it.
- A list keeps the default names: `inputs: [transform]` passes only `transform` (as `transform`).
- `step_id.key` passes one key of a step with `outputs` / `multiple_outputs` (next section).
- Command steps get `UPSTREAM_<PARAM_NAME>` for each entry (`inputs: {data: transform}` ->
  `$UPSTREAM_DATA`), in addition to the usual `UPSTREAM_<STEP_ID>` variables, and the value under the
  entry's own name when that is a valid variable name. So Airflow's
  `BashOperator(env={"DAG_FOLDER": describe["dag_folder"]})` is
  `inputs: {DAG_FOLDER: describe.dag_folder}` and the command (`echo "$DAG_FOLDER"`) stays as written.
- `env` on a command step sets fixed variables; with `render_template: true` its values are rendered
  like the command (BashOperator's `env` is a template field).

## Multiple outputs

`outputs: [name, ...]` (or `multiple_outputs: true`, TaskFlow's) on a step that returns a dict: each
listed key becomes its own Dagster output, and the whole dict stays the step's value (the `result`
output, Airflow's `return_value` XCom). Downstream `inputs` pick one key with `step_id.key`.

A python callable that takes `ti` (or `task_instance`) gets the task instance, and
`ti.xcom_push(key, value)` fills the output `key` too, so a step can return one value and push
others, as Airflow's keyed XComs: `return "tomato"` plus `ti.xcom_push("message", "apple")` with
`outputs: [message]` gives `result` "tomato" and `message` "apple". A key in a returned dict wins
over a pushed one (Airflow pushes the return value last). Pushed keys with no matching output are
recorded as `task/outputs_pushed` metadata only.

```yaml
  - id: stats
    callable_path: mypkg.etl:stats              # returns {"total": 10, "count": 4}
    outputs: [total, count]
  - id: ratio
    callable_path: mypkg.etl:ratio              # def ratio(total, count)
    inputs: {total: stats.total, count: stats.count}
  - id: counts
    command: echo '{"rows": 12, "files": 3}'    # a command: a JSON object on its last stdout line
    outputs: [rows, files]
```

- With `multiple_outputs: true` the keys need not be listed: every `step_id.key` a downstream
  `inputs` names becomes an output.
- The value must be a dict (for a command, the last stdout line must parse as a JSON object) that
  has every listed / referenced key; otherwise the step fails.
- Key names must be identifiers, not `result`, `state` or `return_value`.

## Run-time templating

`render_template: true` renders a command step's `command` (or the `command_file` contents) with
Jinja when the step runs, never at load. Because Dagster's own component templating renders `{{ }}`
at load, write the template inside `{% raw %}...{% endraw %}`, or keep it in a `command_file`:

```yaml
  - id: export
    render_template: true
    command: "{% raw %}./export.sh --day {{ ds }} --region {{ params.region }} --since {{ macros.ds_add(ds, -7) }}{% endraw %}"
  - id: report
    render_template: true
    command_file: scripts/report.sh             # may contain {{ ti.xcom_pull(task_ids='export') }}
    depends_on: [export]
```

The template context:

| name | value |
|---|---|
| `params` | the run's params |
| `logical_date` (`execution_date`), `ds`, `ds_nodash`, `ts`, `ts_nodash` | the `logical_date` param if set (ISO date or datetime), else the run's start time, in UTC |
| `run_id`, `dag_run` (`.run_id`, `.conf`) | the Dagster run id; `conf` is the params |
| `dag` (`.dag_id`), `task` (`.task_id`) | the job name / the step id (both render as that text) |
| `task_instance_key_str` | `<job>__<task>__<ds_nodash>` |
| `macros.ds_add`, `macros.ds_format`, `macros.datetime`, `macros.timedelta` | as in Airflow |
| `ti` / `task_instance` | `.xcom_pull(task_ids=..., key=...)` returns upstream values that are present (a list for a list of ids); `.xcom_push(key, value)` (see Multiple outputs); also `.task_id`, `.dag_id`, `.run_id`, `.try_number` |
| `var.value.<name>`, `var.json.<name>` | env var `AIRFLOW_VAR_<NAME>` (Airflow's env-var backend) |

An undefined name fails the step. On a python step, `render_template: true` renders the string
values in `kwargs` (nested in lists and dicts too) the same way.

`airflow_context_env: true` on a command step exports `AIRFLOW_CTX_DAG_ID`, `AIRFLOW_CTX_TASK_ID`,
`AIRFLOW_CTX_LOGICAL_DATE` (the `ts` above), `AIRFLOW_CTX_TRY_NUMBER` and `AIRFLOW_CTX_DAG_RUN_ID`.

## Steps that run a component

A step can run any asset component: a Kubernetes pod, a Docker container, SQL, a file copy, a wait. Give its type in `component` and
its settings in `attributes`. It behaves as it does on its own, including its connections, `template_vars` and partition, and it follows the
step's `trigger_rule`, `retries` and `pool` instead of its own.

```yaml
steps:
  - id: find_tables
    component: dagster_community_components.K8sJobAssetComponent
    attributes: {image: acme/tools:1.4, command: [tools, list, --json], return_last_log_line: true}
  - id: load_table
    component: dagster_community_components.K8sJobAssetComponent
    render_template: true
    attributes: {image: acme/tools:1.4, args: [load, --day, "{% raw %}{{ ds }}{% endraw %}"]}
    expand: {env_vars: find_tables}      # one pod for each item
  - id: clean_up
    component: dagster_community_components.DockerContainerAssetComponent
    attributes: {image: acme/clean:2}
    depends_on: [load_table]
    trigger_rule: all_done
```

- The step's value is what the component returns, or `return_value` in its metadata, or else its metadata as a dict.
- `inputs` and `expand` fill the component's settings of those names, or the inputs its asset reads.
- `execution_timeout_seconds` becomes the component's `timeout_seconds` when it has one.
- A component that gives no result (a closed run window, a wait with `on_timeout: skip`) skips the step.
- The component has to make exactly one asset. Its own retries, pool, schedule and partitions are not used here.

## Logs of Python loggers

A python step's `print` output is in its compute log. Records a callable logs through Python's `logging`
are not, unless something configures that logger: Airflow does this for `airflow.task`, Dagster does not.
So while a python step runs, records of the loggers in `show_loggers` (default `["airflow.task"]`) at
INFO and up are written to its stdout as `LEVEL - message`. Add more names to show other loggers, or set
`show_loggers: []` to show none.

## Callbacks

Steps take `on_execute_callback`, `on_success_callback`, `on_failure_callback` and
`on_retry_callback`: a dotted callable path (`module.function` or `module:function`) or a list of
them, called in order with an Airflow-like context dict:

```yaml
  - id: load
    callable_path: mypkg.etl:load
    retries: 2
    on_failure_callback: mypkg.alerts:page_oncall
    on_retry_callback: [mypkg.alerts:log_retry]
```

- The context: `ti` / `task_instance` (`task_id`, `dag_id`, `run_id`, `state`, `try_number`),
  `params`, `exception` (failure and retry), plus the template names above (`ds`, `run_id`, ...).
- `on_execute_callback` fires at the start of every attempt (state `running`); `on_retry_callback`
  after a failed attempt that will be retried (`up_for_retry`); `on_failure_callback` once, after
  the last attempt (`failed`); `on_success_callback` after success. A skipped step, or one a
  trigger rule doesn't run, calls none of them.
- A callback that raises is logged as a warning and doesn't change the step's result.

The job takes `on_success_callback` / `on_failure_callback` too (DAG-level), with a context of
`dag_id`, `run_id`, `dag_run` (`run_id`, `state`, `conf`), `params`, `reason`, `failed_tasks` and
`exception`:

```yaml
attributes:
  job_name: nightly
  on_failure_callback: mypkg.alerts:dag_failed
  steps: [...]
```

They run in the run process, once every step has finished: the component wraps the job's executor
(multiprocess or in_process, keeping its settings) and calls them after its last event; the run
counts as failed when any step failed, as Dagster decides. This was chosen over run-status sensors
(which run later in the daemon and need it running) and over a final op (which can't observe steps
that a branch or a failure kept from running). `execute_in_process` bypasses the job's executor, so
it doesn't call job-level callbacks; real runs (`dg dev`, the daemon, `execute_job`) do. In a test,
run the job with `dg.execute_job(dg.reconstructable(...), run_config={"execution": {"config": {"in_process": {}}}})`
to see them.

Besides the keys above, the context has `ti` / `task_instance`, as Airflow's DAG-level callbacks get:
the last step that failed when the run failed, otherwise the last step to finish (`task_id`, `state`,
`dag_id`, `run_id`; `None` when no step ran), and `task_instances`, every finished step by key, in
finishing order. So a callback written for Airflow (`context["ti"].task_id`, `context["ti"].state`)
runs unchanged.

## Assets: outlets, inlets and triggering events

A step can update assets and read their events, as Airflow tasks do with datasets / assets.

- **`outlets`**: when the step succeeds, it records a materialization of each outlet. Give a list
  of asset keys (`outlets: [sales/daily]`), or map each Airflow asset name or URI to an asset key
  (`outlets: {"s3://dataset1/or.csv": dataset1_or}`; a URI usually isn't a usable asset key). In
  the callable, `outlet_events[asset].extra = {...}` (or `.extra["k"] = v`) becomes that
  materialization's metadata; `asset` can be the Airflow `Asset` / `Dataset` object, its URI or
  name, or the asset key. Each materialization also has `task/id` (and `task/outlet_uri` when
  mapped). A step that fails or skips records nothing. To show the assets in the asset graph, set
  `outlets_as_assets: true` on the job: it defines one for each outlet, linked to the step's
  `inlets` and the outlets of the steps before it. Leave it off when something else in the project
  already defines an asset with one of those keys.
- **`inlets`**: the same shapes. `inlet_events[asset]` is the list of the asset's materializations,
  oldest first (the newest 100), each with `.extra` (its metadata), `.timestamp`,
  `.source_run_id`, `.source_dag_id` (the job of that run), `.source_task_id` and
  `.partition_key`; `events[-1]` is the latest. An asset key string that isn't in `inlets` is
  looked up as is.
- **`triggering_dataset_events`** / **`triggering_asset_events`**: `{asset: [events]}` of the
  materializations that started the run, filled when `asset_to_job_trigger_sensor` launched it
  (it tags the run with them); empty for any other run, as Airflow's is for a manual run.

```yaml
steps:
  - id: produce
    callable_path: my_dag.tasks:produce        # outlet_events["s3://dataset1/or.csv"].extra = {"myNum": 23}
    outlets: {"s3://dataset1/or.csv": dataset1_or}
  - id: read_latest
    callable_path: my_dag.tasks:read_latest    # context["inlet_events"][Dataset("s3://dataset1/or.csv")][-1].extra
    inlets: {"s3://dataset1/or.csv": dataset1_or}
```

## XComs of other runs

Every step records its XComs (its value as `return_value`, its output / pushed keys) as JSON
metadata `task/outputs` on its output (when they are JSON and under 64 KB). So `ti.xcom_pull`
reaches other runs like Airflow's:

- `xcom_pull(dag_id="other_job", task_ids="t", key=...)`: the newest run of job `other_job` (the
  last 50) where step `t` recorded that key;
- `xcom_pull(..., run_id=...)`: that run (e.g. `inlet_events[asset][-1].source_run_id`);
- `xcom_pull(task_ids="t", include_prior_dates=True)`: this run's value, else the newest earlier
  run of this job.

The producing job must be a `task_graph_job` (or record the same metadata).

## Dynamic task mapping (`expand`)

`expand: {param: [...]}` runs the step once per list element (several params: once per
combination, Airflow's cross product), in order, inside the one op; the step's value is the list
of their values. A param can also name an upstream (`expand: {x: make_list}` or
`{x: step.key}`) whose value is the list (a command's last stdout line is parsed as JSON). `kwargs`
are the fixed (`partial`) arguments. A command step maps `command`, `env` (a list of mappings) or
an env var name. An instance that skips is left out; when all skip, or the list is empty, the step
skips. `ti.map_index` is the instance's index. A mapped step can't be a branch or have `outputs`.

## Teardown

`teardown: true` marks a teardown task. It runs whatever happened upstream (`trigger_rule`
defaults to `all_done`), and when it fails on its last attempt the run doesn't fail for it, as in
Airflow: the step records `task/state: failed` and the error, and logs the error.

The run's outcome follows Airflow's rule for a DAG run: its leaf tasks, not counting teardowns
(a task with only teardowns after it counts as a leaf). So when a task after a failed teardown ends
`upstream_failed`, its step still succeeds and records that state, and the run then fails with a
message naming the leaf task, as the Airflow DAG run would. A teardown that is the last task fails
nothing.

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
(other characters become `_`, and the original id is in the op tag `task/id`). Airflow
allows group edges that loop between two groups (`g1.a >> g2.b >> g1.c`), which nested graphs
can't express; such a job is built flat instead, with step keys `g1__a`, `g2__b`, `g1__c` and the
original ids in `task/id`.

## The same step id in several jobs

Two jobs can both have a `start` step. Dagster wants one definition per op name in a project, so
each op is defined as `<job_name>__<step id>` and used under the step's own id: step keys, logs and
run config keep saying `start`.

## Validated at load

Unique ids, `depends_on` names existing steps, no cycles, a command step has exactly one of
`command` / `command_file`, known `trigger_rule` / `retry_backoff` values, command-only fields not
on python steps, no id that is also another id's group, `inputs` naming existing steps / declared
keys, valid `outputs` names, `branch` only on python steps without outputs, `expand` lists or
upstream refs (not with `branch` / `outputs`), and dotted callback paths.

## Run tags and metadata keys

The job records what each step did under these names. Every one is also written under its older
`airflow/...` name (second column), so tools that read the old names keep working; where the
library reads one of these keys (this component, `python_callable_asset`'s cross-run `xcom_pull`)
it accepts either name.

| Key | Also written as | Where | Value |
|---|---|---|---|
| `task/id` | `airflow/task_id` | step output metadata, outlet materializations, op tag | the step id (dotted for task groups) |
| `task/state` | `airflow/state` | step output metadata | `success`, `skipped`, `failed`, `upstream_failed`, ... |
| `task/outputs` | `airflow/xcom` | step output metadata | `{key: value}` of the step's JSON outputs, `return_value` included (up to 64 KB) |
| `task/outputs_pushed` | `airflow/xcom_pushed` | step output metadata | previews of values pushed with `ti.xcom_push` |
| `task/branch_followed` | `airflow/followed` | branch step output metadata | the step ids the branch followed |
| `task/branch` | `airflow/branch` | op tag | `"true"` on a branch step |
| `task/trigger_rule` | `airflow/trigger_rule` | op tag | the step's `trigger_rule` |
| `task/outlet_uri` | `airflow/uri` | outlet materialization metadata | the outlet's name, when it isn't the asset key |
| `task/leaf_states` | `airflow/leaf_states` | run failure metadata | `{leaf step id: state}` of the leaves that ended failed |
| `trigger/asset_events` | `airflow/triggering_asset_events` | run tag (set by `asset_to_job_trigger_sensor`) | `{asset key: [storage id]}` of the materializations that triggered the run |

## Partitions

Set `partition_type` (and its fields) to partition the job; each run is then for one partition key.
The fields are the same as on the library's asset components: `partition_type` (`daily`, `weekly`,
`monthly`, `hourly`, `cron`, `static`, `dynamic`, `multi`), `partition_start`,
`partition_cron_schedule` / `partition_cron_fmt` (for `cron`), `partition_end_offset`,
`partition_timezone`, `partition_values` (for `static`), `dynamic_partition_name` (for `dynamic`) and
`partition_dimensions` (several axes).

```yaml
attributes:
  job_name: daily_inference
  partition_type: daily
  partition_start: "2024-01-01"
  steps:
    - {id: run_inference, type: python, callable_path: mypkg.tasks:run_inference}
```

Steps see the key:

- python steps: `dag_run.partition_key` in the Airflow context (None when the job isn't partitioned).
  For a time partition, `logical_date` / `ds` are the window's start and `dag_run.data_interval_start` /
  `data_interval_end` the window, unless the `logical_date` param is set;
- command steps: `$PARTITION_KEY` (unset when the job isn't partitioned).

With `cron_schedule` on a time-partitioned job, each tick runs the newest partition that has ended by
then (Airflow's data interval ending at the tick): a daily job scheduled `0 6 * * *` runs yesterday's
partition at 06:00. A cron schedule on static, dynamic or multi partitions is refused at load: use a
sensor (`partition_window_sensor`, `dynamic_partition_mapping_sensor`, `asset_to_job_trigger_sensor`)
to say which key to run.

## What it can't do

- Airflow-only states: `upstream_failed`, `skipped` and so on exist only as `task/state`
  metadata; in Dagster such a step shows as succeeded (or, in an all-`all_success` job, as skipped
  / not run).
- A step that ran can't show as `skipped` in Dagster.
- `execution_timeout_seconds` kills a command. A python step fails at its limit too, but its function can't be killed: it goes on in the background until it returns.
- `one_success` waits for every upstream to finish rather than firing on the first success.
- Other trigger rules (`all_failed`, `one_failed`, `always`, `all_skipped`, ...), sensors,
  pools and SLAs are out of scope.
- Mapped instances run one after another inside one op (not as separate Dagster steps), and
  `expand_kwargs` / mapping over a mapped step's per-instance outputs isn't supported (map over its
  list value instead).
- Asset aliases (`outlet_events[AssetAlias(...)].add(...)`) aren't supported.
- In a trigger-rule job, an `all_success` step with one upstream skipped by a branch and another
  failed is skipped by Dagster (Airflow would say `upstream_failed`).
- `on_skipped_callback` and `sla_miss_callback` aren't supported.
- A step whose process dies outright (not an exception) reports no outcome, so its non-default
  downstream steps don't run.

## Dependencies
(none)

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `job_name` | `str` | Dagster job name (e.g. the Airflow dag_id). |
| `steps` | `List[Dict[str, Any]]` | The tasks. Each: id (dots = task groups), type command\|python\|component, component + attributes (any asset component, run as this step: K8sJobAssetComponent, DockerContainerAssetComponent, SqlAssetComponent, WaitUntilA… _(full docs in schema.json + component README)_ |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `params` | `Dict[str, Any]` | — | Run-time parameters (Airflow `params` / `dag_run.conf`) with their defaults. Override per run with run config `resources: {params: {config: {name: value}}}`; run values replace the same keys. Command steps get them as en… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Job description. |
| `tags` | `Union[Dict[str, str], List[str]]` | — | Dagster job tags: a mapping, or a list of 'key=value' strings. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition the job: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'dynamic' or 'multi'. Unset: not partitioned. Each run is then for one partition key (the launchpad asks for it). |
| `partition_start` | `str` | — | First partition, ISO date (e.g. '2024-01-01'). Required for the time-based types. |
| `partition_cron_schedule` | `str` | — | With partition_type 'cron': the cron expression of the partition windows, e.g. '0 0 * * 1' for weeks starting Monday. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | With partition_type 'cron': strftime format of the partition keys, e.g. '%Y-%m-%dT%H:%M:%S'. |
| `partition_end_offset` | `int` | `0` | Time-based types: 0 holds only finished windows (today's daily partition appears tomorrow); 1 adds the current one. |
| `partition_timezone` | `str` | — | Time-based types: IANA timezone of the windows (default UTC). |
| `partition_values` | `Union[str, List[str]]` | — | With partition_type 'static' (or 'multi'): the keys, as a list or a comma-separated string. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Several axes instead of the flat fields: a list of {name, type, start, values, dynamic_partition_name, cron_schedule, fmt}. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `cron_schedule` | `str` | — | Cron schedule for the job. Unset: no schedule. |
| `execution_timezone` | `str` | `"UTC"` | Timezone the cron schedule runs in. |
| `default_schedule_status` | `str` | `"STOPPED"` | STOPPED \| RUNNING |
| `dynamic_partition_name` | `str` | — | With partition_type 'dynamic': the name of the dynamic partition set, e.g. 'regions'. |
| `on_success_callback` | `Union[str, List[str]]` | — | Job-level (DAG-level) callback(s), 'module.function' paths called with a context dict when the run succeeds; run in the run process after the last step. |
| `on_failure_callback` | `Union[str, List[str]]` | — | Job-level (DAG-level) callback(s) called with a context dict when the run fails. |
| `outlets_as_assets` | `bool` | `false` | Define each step's `outlets` as an asset of this project, so the tables and files the job writes show in the asset graph, linked to what they are made from: the step's `inlets` and the outlets of the steps before it. Lea… _(full docs in schema.json + component README)_ |
| `show_loggers` | `List[str]` | `lambda: ['airflow.task']()` | Python loggers whose records (INFO and up) a python step writes to its stdout, the run's compute log, while it runs. Code ported from Airflow logs through `airflow.task`, which Dagster shows only when configured. An empty list shows none. |

[//]: # (FIELDS:END)

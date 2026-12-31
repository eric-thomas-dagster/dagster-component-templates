# Databricks Pipeline

Chain Databricks work in **one Dagster asset**: existing jobs, one-off notebook runs, Lakeflow Declarative Pipelines (DLT) updates and SQL on a SQL warehouse. Control flow goes around them. Pipeline parameters become the asset's run config, so one definition can be launched for any date, region or tenant from the Launchpad, a schedule, a sensor or the GraphQL API.

It runs on the same pipeline interpreter as `pandas_pipeline`, `polars_pipeline`, `warehouse_pipeline`, `pyspark_pipeline`, `snowpark_pipeline` and `snowflake_pipeline`, so the control-flow steps and `@expressions` work the same way in all of them.

## Steps

**Databricks steps.** Each one waits for its run unless `wait: false`. A failed run fails the step, which a `depends_on: {step: Failed}` step can catch.

| Step | Runs | Output (read as `@activity('<name>').output.…`) |
|---|---|---|
| `{op: run_job, job_id \| job_name, job_parameters, notebook_params, python_params, python_named_params, sql_params, only}` | `jobs.run_now`, then polls the run | `runId`, `runPageUrl`, `resultState`, `notebookOutput` (the `dbutils.notebook.exit` value, JSON-parsed), `taskOutputs` |
| `{op: run_notebook, notebook_path, parameters, cluster_id, run_name}` | a one-off `jobs.submit` of the notebook, on `cluster_id` (or the component's), else on serverless jobs compute | as `run_job` |
| `{op: run_pipeline, pipeline_id \| pipeline_name, full_refresh, refresh_selection, full_refresh_selection}` | `pipelines.start_update`, then polls the update | `pipelineId`, `updateId`, `state` |
| `{op: sql, statement}` | one statement, or a list run in order, on the SQL warehouse | `statementIds`, `rowCount`, `firstRow` |

Waiting steps also take `poll_interval_seconds` (default 10) and `max_wait_seconds` (default 3600).

**Data steps.** `{id, source: {kind: table | sql | ref}}` names a SQL relation. Nothing runs on the warehouse until something reads it: a `write` step, a `lookup`, or a `rowCount`. In `source.sql`, `<<other_step_id>>` refers to an earlier relation. `write` takes `table` and `mode`:

- `replace`: `CREATE OR REPLACE TABLE … AS`
- `append`: `INSERT INTO`
- `truncate_insert`: `INSERT OVERWRITE`
- `view`: `CREATE OR REPLACE VIEW`

Give a write an `asset_key` and the table becomes its own asset in the graph. `lookup` with `query:` or `source:` reads from the SQL warehouse. Add `resource_key:` to run the `query:` on another database instead, through a resource with `get_connection()` or `get_engine()`.

**Control flow.** These steps work as they do in the other `*_pipeline` components: `foreach` (with `batch_count`), `if`, `switch`, `until`, `set_variable`, `append_variable`, `filter`, `lookup`, `wait`, `fail`, `execute_pipeline` (with child `pipelines:`), `call_python`, `call_resource` and `invoke_component`. Any step can take:

- `depends_on`, with `Succeeded`, `Failed`, `Completed` or `Skipped` conditions
- `retry` and `retry_interval_seconds`
- `timeout_seconds`
- `state: inactive`

## Example

See [`example.yaml`](example.yaml). It runs an ingestion job, then updates a DLT pipeline. A scoring notebook runs only if the gold table has rows for the day. Then one revenue table per region is written in parallel, and an alert row is inserted if the job fails.

## How values reach Databricks safely

- `@{expression}` inside SQL text is sent as a **named statement parameter** (`:__p0`, …) through the Statement Execution API. The value is never part of the SQL text, so there is nothing to escape. Strings, numbers, booleans and NULL keep their types, and a list becomes a list of parameters for `IN (…)`.
- The one exception is a `view` write, because Databricks does not accept parameters in a view definition. There the values are written as literals, with Databricks SQL's backslash escaping.
- Table and view names must be plain Unity Catalog names (`name`, `schema.name` or `catalog.schema.name`; `backticked` parts are allowed). Anything else is refused before it is sent.
- Job and notebook parameters are passed as API fields, never as SQL.

## Databricks pipeline or a Databricks job?

Databricks Jobs (Lakeflow Jobs) already chains tasks inside Databricks: notebooks, pipelines, SQL, run-job tasks, and if/else and for-each tasks. If everything lives in Databricks and the chain is happy there, a job is the natural home. You can still run it from Dagster with a single `run_job` step, or with `databricks_jobs_resource`.

This component fits when **Dagster is the orchestrator**:

- The chain sits in the same asset graph as non-Databricks work (ingestion, other warehouses, reverse ETL), with lineage, schedules, sensors and alerting in one place.
- Steps branch on data, for example on a SQL warehouse query result, or on a notebook's exit value.
- Each launch takes typed run-config parameters, with partitions and backfills.
- The step log, each run's page URL and every statement id land in the asset's metadata.

## Checks: `op: check` becomes a Dagster asset check

```yaml
    - name: no_negative_amounts
      op: check
      condition: "@equals(activity('neg').output.firstRow.n, 0)"
      severity: WARN                     # ERROR (default) or WARN
      metadata: {negative_rows: "@activity('neg').output.firstRow.n"}
    - name: table_has_rows
      op: check
      asset_key: orders_clean            # default: the pipeline's own asset; or any write step's asset_key
      blocking: true                     # hold downstream assets until it passes
      condition: "@greater(activity('save').output.tableRowCount, 0)"
```

- **Asset checks.** Every `check` step, wherever it sits (inside `foreach` / `if` / child pipelines too), is declared as an asset check. It then shows up as a pass/fail badge in the Dagster UI, and `blocking: true` holds downstream assets until it passes.
- **Failing.** A failed check lets the pipeline go on (`on_fail: continue`, the default). Set `on_fail: fail_step` to fail the step instead, so `depends_on: {gate: Failed}` branches run and the leaf rule applies.
- **Inside a `foreach`.** Each iteration counts as one evaluation. The check passes only when all of them pass, and its metadata lists the failures.
- **When the step never runs** (a branch not taken, a skipped step, an earlier failure), the check still reports, as set by `if_not_run`:
  - `warn` (default): a WARN saying it was not evaluated
  - `pass`
  - `fail`
- `check_name` renames the check (default: the step name). `metadata` values are expressions.

## Variables that persist between runs (`persist_variables`)

```yaml
  variables: {watermark: 0}
  persist_variables: {variables: [watermark], table: main.ops.pipeline_state}
```

- **Load and save.** Values saved by the last successful run replace the variables' defaults when the next run starts. A failed run saves nothing.
- **Incremental loads.** This gives an incremental load in two steps: read `@variables('watermark')` in the SQL, then `set_variable` it to the new high-water mark.
- **Per partition.** `per_partition: true` keeps separate values for each partition.
- **Metadata.** The saved values are recorded as `databricks/persisted_variables` metadata.

The table (`pipeline_key, name, value, updated_at`) is created if missing, on the SQL warehouse (so `persist_variables` needs `warehouse_id`).

## Write metadata

A `write` step's asset gets `dagster/row_count`, `dagster/table_name`, `dagster/column_schema` (from the table's result manifest, no rows read) and `databricks/sql`, the SELECT that produced it.

## Watching the steps

**`step_previews: true`** shows what every step did to the data, in the asset's `databricks/step_previews` metadata and in the run's log.

```yaml
step_previews: true
step_preview_rows: 5      # 0 shows only counts and columns
```

There is a section per data step: its row count, its columns and its first rows. Each one is an extra statement, so previews cost warehouse time. The sample rows are stored in Dagster's event log, so for sensitive data leave previews off or set `step_preview_rows: 0`.

**`step_execution: op_per_step`** runs every top-level step as its own op of the same asset:

```yaml
step_execution: op_per_step
```

- Each step gets its own box, log, time and retries in the run. Steps that don't depend on each other can run at the same time.
- "Re-execute from failure" starts at the step that failed. The steps before it are not run again.
- The asset, its metadata and its checks stay the same. A loop or a branch, with the steps inside it, is one op.

**The data stays in Databricks.** A step hands on its query, not its rows.

- The IO manager named by `step_io_manager_key` (default `io_manager`) stores what passes between the ops: each step's status, variables and query. It must store any Python object, as Dagster's default does. If steps can run on different machines, use one that all of them can reach.
- Each op opens its own client, so a temporary view or session variable made in one step is not there in the next. Keep statements that share one in a single step, or use `single_op`.
- A later op runs the earlier steps' query again as part of its own, so random or current-time functions can give new values in each op.
- After a failed step nothing else runs, so a step that depends on `Failed`, `Skipped` or `Completed` is refused. Put it and the step it watches inside one `if` or `foreach`, or use `single_op`.

**`step_execution: asset_per_step`** makes every top-level step an asset of its own, `<asset_name>_steps/<step>`, linked to the steps it uses, so the asset graph shows the whole flow. The last asset is the pipeline's own.

- Every step has its own row count, preview, history and status, and can be materialized on its own. To run the whole flow, select the pipeline's asset with everything upstream: `+key:"<asset_name>"`.
- **A data step's asset stands for its query, as a view does.** No table is made, and a later step runs the query again. To keep a step's rows, write them: a `write` step with an `asset_key` is that asset.
- A step's status, output and variables are kept in the asset's `step_state` metadata, where later steps read them, so don't put secrets in variables.
- A check on a table that another step writes is shown on the pipeline's asset, named `<table>__<check>`.
- With partitions a run takes one partition, so `backfill_policy: single_run` is refused.
- The other points above hold here too.

## Connection

Set `resource_key` to a resource that gives a `WorkspaceClient`: dagster-databricks' `DatabricksClientResource`, or this registry's `databricks_jobs_resource`. Or use the auth fields, which are built the same way as `databricks_jobs_resource`: `workspace_host` with `workspace_token_env_var`, or `auth_profile`, or a service principal (`client_id_env_var` and `client_secret_env_var`). With none of them, databricks-sdk unified auth applies (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`, a profile, …).

SQL needs `warehouse_id` or `warehouse_id_env_var`. Pipelines without SQL steps don't. `catalog` and `schema` set the SQL defaults.

The Statement Execution API keeps no session, so a parallel `foreach` runs its iterations' statements at the same time.

## Limits

- A DataFrame returned by `call_python`, `call_resource` or `invoke_component` is not uploaded. Write it to a table in that step, then read the table with a data step.
- Data steps take a `source` only. For an operations list, use `pyspark_pipeline` (Spark) or `warehouse_pipeline` (SQL).

## Status

Tested against a stand-in `WorkspaceClient` that returns the databricks-sdk's own response objects. SQL runs on DuckDB with the parameters bound from the request; jobs and pipeline updates follow scripted states. **It has not yet been run against a live Databricks workspace.**

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Asset key of the pipeline asset (the step log, variables and outputs are its metadata). |
| `steps` | `List[Dict[str, Any]]` | The pipeline, in order. Databricks steps: {name, op: run_job, job_id \| job_name, job_parameters, notebook_params, python_params, python_named_params, sql_params, only, wait, poll_interval_seconds, max_wait_seconds}, {na… _(full docs in schema.json + component README)_ |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Key of a resource that gives a WorkspaceClient: dagster-databricks' DatabricksClientResource, or this registry's databricks_jobs_resource. When set, the workspace_* / auth fields are ignored. |
| `client_id_env_var` | `str` | — | OAuth M2M (service principal): env var with the client id. |
| `client_secret_env_var` | `str` | — | OAuth M2M (service principal): env var with the client secret. |
| `catalog` | `str` | — | Default Unity Catalog catalog for SQL. |
| `schema` | `str` | — | Default schema for SQL. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `parameters` | `Dict[str, Any]` | — | Pipeline parameters: {name: {type, default, description}} or {name: default}. They become the asset's run config (the Launchpad shows the defaults); one with no default is required. Read them as @pipeline().parameters.<name>. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | — |
| `description` | `str` | — | — |
| `owners` | `List[str]` | — | — |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | — |
| `kinds` | `List[str]` | — | Asset kinds (default: databricks). |
| `deps` | `List[str]` | — | Upstream asset keys (ordering only). |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'dynamic', or None. The key is @pipeline().partitionKey and <<partition_key>> in any string. |
| `partition_start` | `str` | — | Partition start date (ISO), for time-based partitions. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static partitions. |
| `partition_cron_schedule` | `str` | — | Cron expression for partition_type='cron'. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition_type='cron' keys. |
| `partition_end_offset` | `int` | `0` | Include the current, in-progress window when 1. |
| `partition_timezone` | `str` | — | IANA timezone for time partitions (default UTC). |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Retries of the whole asset on failure (per-step retry is the step's own `retry:`). |
| `retry_policy_delay_seconds` | `int` | — | Seconds between asset retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Asset retry backoff: 'fixed', 'linear' or 'exponential'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `variables` | `Dict[str, Any]` | — | Pipeline variables: {name: {type, default}} or {name: default}. Changed by set_variable / append_variable steps; read as @variables('<name>'). |
| `outputs` | `Dict[str, Any]` | — | Values recorded when the pipeline finishes: {name: '@expression'}. Shown in metadata. |
| `pipelines` | `Dict[str, Dict[str, Any]]` | — | Child pipelines for execute_pipeline steps: {name: {parameters, variables, steps, outputs}}. |
| `step_previews` | `bool` | `false` | Show what every step did to the data: rows and columns after its source and after each operation, and a few sample rows, as the `databricks/step_previews` metadata and in the run's log. Each data step is counted with an… _(full docs in schema.json + component README)_ |
| `step_preview_rows` | `int` | `5` | Sample rows per step with step_previews. 0 shows only counts and columns. |
| `step_execution` | `Literal['single_op', 'op_per_step', 'asset_per_step']` | `"single_op"` | 'single_op' (default) runs all steps in one op. 'op_per_step' runs every top-level step as its own op of the same asset: its own box, log, time and retries in the run, and re-execution from the step that failed. The data… _(full docs in schema.json + component README)_ |
| `step_io_manager_key` | `str` | `"io_manager"` | With step_execution: op_per_step or asset_per_step, the IO manager that passes each step's status, variables and query to the next. It must store any Python object, as Dagster's default does: set another key when your `i… _(full docs in schema.json + component README)_ |
| `pipeline_name` | `str` | — | The pipeline's name for @pipeline().Pipeline (default: asset_name). Set it when the SQL it runs stores the pipeline's name, e.g. in a LoadedBy column. |
| `global_parameters` | `Dict[str, Any]` | — | Factory-wide values, read as @pipeline().globalParameters.<name>. |
| `workspace_host` | `str` | — | Workspace URL, e.g. 'https://dbc-abc123.cloud.databricks.com'. Unset: databricks-sdk unified auth (DATABRICKS_HOST, a profile, ...). |
| `workspace_token_env_var` | `str` | — | Env var holding a personal access token. Unset: databricks-sdk unified auth resolves credentials. |
| `auth_profile` | `str` | — | databricks-sdk config profile from ~/.databrickscfg. Ignored when workspace_token_env_var is set. |
| `warehouse_id` | `str` | — | SQL warehouse id for sql steps, data steps, lookups and writes. |
| `warehouse_id_env_var` | `str` | — | Env var holding the SQL warehouse id (instead of warehouse_id). |
| `cluster_id` | `str` | — | Default existing cluster for run_notebook steps. Unset: the notebook runs on serverless jobs compute. |
| `statement_timeout_seconds` | `int` | `3600` | Longest a SQL statement may run before it is cancelled. |
| `persist_variables` | `Dict[str, Any]` | — | Keep variables between runs (a watermark, a last-processed id): {variables?: [names] (default all), table: <catalog.schema.table>, per_partition?: bool}. The table (pipeline_key, name, value, updated_at) is created if mi… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name of the DynamicPartitionsDefinition (partition_type='dynamic'). |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run': maximum partitions per run. |

[//]: # (FIELDS:END)

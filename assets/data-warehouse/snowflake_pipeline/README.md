# Snowflake Pipeline

Chain Snowflake work in **one Dagster asset**: COPY INTO, stored procedures, tasks, dynamic-table refreshes and plain SQL, with control flow around them. Pipeline parameters become the asset's run config, so one definition can be launched for any date, region or tenant from the Launchpad, a schedule, a sensor or the GraphQL API.

It runs on the same pipeline interpreter as `pandas_pipeline`, `polars_pipeline`, `warehouse_pipeline`, `pyspark_pipeline` and `snowpark_pipeline`, so the control-flow steps and `@expressions` work the same way in all of them.

## Steps

**Snowflake steps**

| Step | Runs | Output (read as `@activity('<name>').output.…`) |
|---|---|---|
| `{op: sql, statement}` | one statement, or a list run in order | `queryIds`, `rowCount`, `firstRow` |
| `{op: call_procedure, procedure, args}` | `CALL proc(args)`; args become SQL values (lists and dicts as `PARSE_JSON`) | `returnValue` (JSON parsed when it is JSON), `queryId` |
| `{op: execute_task, task, wait, retry_last, poll_interval_seconds, max_wait_seconds}` | `EXECUTE TASK` (or `… RETRY LAST`), then polls `TASK_HISTORY` until the run ends. A failed or cancelled run fails the step. `wait: false` returns once the task is scheduled. | `state`, `queryId`, `completedTime` |
| `{op: refresh_dynamic_table, table}` | `ALTER DYNAMIC TABLE … REFRESH` | the refresh result's columns, `queryId` |
| `{op: copy_into, table, stage, file_format, pattern, options}` | `COPY INTO table FROM @stage`; `file_format` is a dict of options or a named file format | `rowsLoaded`, `filesLoaded`, `errorsSeen`, `files` |

Write `stage` without its leading `@` (`RAW.LANDING/orders/`), because in YAML a value starting with `@` is read as an expression.

**Data steps.** `{id, source: {kind: table | sql | ref}}` names a SQL relation. Nothing runs until something reads it: a `write` step, a `lookup`, or a `rowCount`. In `source.sql`, `<<other_step_id>>` refers to an earlier relation. `write` takes `table` and `mode` (`replace`, `append`, `truncate_insert` or `view`) and, optionally, `table_type: transient | temporary`. Give it an `asset_key` and the table becomes its own asset in the graph.

**Control flow.** These steps work as they do in the other `*_pipeline` components: `foreach` (with `batch_count`), `if`, `switch`, `until`, `set_variable`, `append_variable`, `filter`, `lookup`, `wait`, `fail`, `execute_pipeline` (with child `pipelines:`), `call_python`, `call_resource` and `invoke_component`. Any step can take:

- `depends_on`, with `Succeeded`, `Failed`, `Completed` or `Skipped` conditions
- `retry` and `retry_interval_seconds`
- `timeout_seconds`
- `state: inactive`

## Example

See [`example.yaml`](example.yaml). It lands files, dedupes them with a procedure only if rows arrived, refreshes a dynamic table, runs the publish task and waits for it, then writes one table per region in a parallel `foreach`. An alert row is inserted only if the task fails.

## How values reach Snowflake safely

- Inside SQL text, `@{expression}` is replaced by a **quoted SQL literal**. A run-config value of `0 OR 1=1` arrives as the string `'0 OR 1=1'`, never as SQL.
- Object names (tables, procedures, tasks, dynamic tables, file formats) must be plain Snowflake names (`name`, `schema.name` or `db.schema.name`; quoted parts are allowed). Anything else is refused before it is sent.
- Stage paths may not contain spaces, quotes or semicolons.
- Procedure arguments are rendered as SQL values, never pasted in as text.

## When to use it

Use it to operate Snowflake objects that already exist: load with COPY INTO, call procedures, run tasks and wait for them, refresh dynamic tables. Steps branch on each other's results (`rowsLoaded`, a procedure's return value, a task's state), loop over lookups, retry, and run failure-path steps, and each launch takes typed parameters. The step log and every statement's query id land in the asset's metadata.

Assets that build models on the loaded tables can depend on the pipeline, and the pipeline can `deps:` on other assets.

## Connection

Set `resource_key` to a `dagster-snowflake` `SnowflakeResource` (its `get_connection()` is used), or use the `*_env_var` fields:

- account, user and password
- or a PAT
- or key-pair auth (`private_key_path_env_var` and an optional passphrase)

All steps share one connection, and statements run one at a time on it. A parallel `foreach`'s iterations take turns on the connection, and a task's polling sleep does not hold it.

## Watching the steps

**`step_previews: true`** shows what every step did to the data, in the asset's `snowflake/step_previews` metadata and in the run's log.

```yaml
step_previews: true
step_preview_rows: 5      # 0 shows only counts and columns
```

There is a section per data step: its row count, its columns and its first rows. Each one is an extra query, so previews cost warehouse time. The sample rows are stored in Dagster's event log, so for sensitive data leave previews off or set `step_preview_rows: 0`.

**`step_execution: op_per_step`** runs every top-level step as its own op of the same asset:

```yaml
step_execution: op_per_step
```

- Each step gets its own box, log, time and retries in the run. Steps that don't depend on each other can run at the same time.
- "Re-execute from failure" starts at the step that failed. The steps before it are not run again.
- The asset, its metadata and its checks stay the same. A loop or a branch, with the steps inside it, is one op.

**The data stays in Snowflake.** A step hands on its query, not its rows. Only a DataFrame made in Python (`call_python`) travels, and each op that uses it uploads it again.

- The IO manager named by `step_io_manager_key` (default `io_manager`) stores what passes between the ops: each step's status, variables and query. It must store any Python object, as Dagster's default does. If steps can run on different machines, use one that all of them can reach.
- Each op opens its own connection, so a temporary table or session variable made in one step is not there in the next. Keep statements that share one in a single step, or use `single_op`.
- A later op runs the earlier steps' query again as part of its own, so random or current-time functions can give new values in each op.
- After a failed step nothing else runs, so a step that depends on `Failed`, `Skipped` or `Completed` is refused. Put it and the step it watches inside one `if` or `foreach`, or use `single_op`.

**`step_execution: asset_per_step`** makes every top-level step an asset of its own, `<asset_name>_steps/<step>`, linked to the steps it uses, so the asset graph shows the whole flow. The last asset is the pipeline's own.

- Every step has its own row count, preview, history and status, and can be materialized on its own. To run the whole flow, select the pipeline's asset with everything upstream: `+key:"<asset_name>"`.
- **A data step's asset stands for its query, as a view does.** No table is made, and a later step runs the query again. To keep a step's rows, write them: a `write` step with an `asset_key` is that asset.
- A step's status, output and variables are kept in the asset's `step_state` metadata, where later steps read them, so don't put secrets in variables.
- A check on a table that another step writes is shown on the pipeline's asset, named `<table>__<check>`.
- With partitions a run takes one partition, so `backfill_policy: single_run` is refused.
- The other points above hold here too.

## Status

Tested against a stand-in connection: DuckDB for ordinary SQL, with scripted answers for `EXECUTE TASK`, `TASK_HISTORY`, `CALL`, `ALTER DYNAMIC TABLE` and `COPY INTO`. The tests check the exact SQL sent. **It has not yet been run against a live Snowflake account.**

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Asset key of the pipeline asset (the step log, variables and outputs are its metadata). |
| `steps` | `List[Dict[str, Any]]` | The pipeline, in order. Snowflake steps: {name, op: sql, statement} (one statement or a list), {name, op: call_procedure, procedure, args}, {name, op: execute_task, task, wait, retry_last, poll_interval_seconds, max_wait… _(full docs in schema.json + component README)_ |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Key of a dagster-snowflake SnowflakeResource (its get_connection() is used). When set, the *_env_var fields are ignored. |
| `account_env_var` | `str` | — | Env var with the Snowflake account identifier. |
| `user_env_var` | `str` | — | Env var with the Snowflake username. |
| `password_env_var` | `str` | — | Env var with the Snowflake password (or use PAT / key-pair auth). |
| `warehouse_env_var` | `str` | — | Env var with the Snowflake warehouse. |
| `role_env_var` | `str` | — | Env var with the Snowflake role. |
| `database` | `str` | — | Default database for the session. |
| `schema` | `str` | — | Default schema for the session. |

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
| `kinds` | `List[str]` | — | Asset kinds (default: snowflake). |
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
| `step_previews` | `bool` | `false` | Show what every step did to the data: rows and columns after its source and after each operation, and a few sample rows, as the `snowflake/step_previews` metadata and in the run's log. Each data step is counted with an e… _(full docs in schema.json + component README)_ |
| `step_preview_rows` | `int` | `5` | Sample rows per step with step_previews. 0 shows only counts and columns. |
| `step_execution` | `Literal['single_op', 'op_per_step', 'asset_per_step']` | `"single_op"` | 'single_op' (default) runs all steps in one op. 'op_per_step' runs every top-level step as its own op of the same asset: its own box, log, time and retries in the run, and re-execution from the step that failed. The data… _(full docs in schema.json + component README)_ |
| `step_io_manager_key` | `str` | `"io_manager"` | With step_execution: op_per_step or asset_per_step, the IO manager that passes each step's status, variables and query to the next. It must store any Python object, as Dagster's default does: set another key when your `i… _(full docs in schema.json + component README)_ |
| `pipeline_name` | `str` | — | The pipeline's name for @pipeline().Pipeline (default: asset_name). Set it when the SQL it runs stores the pipeline's name, e.g. in a LoadedBy column. |
| `global_parameters` | `Dict[str, Any]` | — | Factory-wide values, read as @pipeline().globalParameters.<name>. |
| `pat_env_var` | `str` | — | Env var with a Snowflake Programmatic Access Token. |
| `private_key_path_env_var` | `str` | — | Env var with the path to an RSA private key (key-pair auth). |
| `private_key_passphrase_env_var` | `str` | — | Env var with the private-key passphrase (optional). |
| `dynamic_partition_name` | `str` | — | Name of the DynamicPartitionsDefinition (partition_type='dynamic'). |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run': maximum partitions per run. |

[//]: # (FIELDS:END)

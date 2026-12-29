# Snowflake Pipeline

Chain Snowflake work in **one Dagster asset**: COPY INTO, stored procedures, tasks, dynamic-table refreshes and plain SQL, with Azure Data Factory-style control flow around them. Pipeline parameters become the asset's run config, so one definition can be launched for any date, region or tenant from the Launchpad, a schedule, a sensor or the GraphQL API.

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

## Snowflake pipeline or dbt?

They do different jobs and work well side by side in one Dagster project (via `dagster-dbt`).

- **dbt** is built for modeling: transformations written as SQL models, with ref-based lineage, tests, docs and incremental builds. dbt can also run arbitrary SQL and call procedures (hooks, `run-operation` macros), and dbt-snowflake can build dynamic tables.
- **snowflake_pipeline** is built for operating Snowflake objects that already exist: loading with COPY INTO, calling procedures, running tasks and waiting for them, and refreshing dynamic tables. Its steps branch on each other's results (`rowsLoaded`, a procedure's return value, a task's state), loop over lookups, retry, and run failure-path steps, and each launch takes typed parameters. The step log and every statement's query id land in the asset's metadata.

A common split: dbt owns the models; a Snowflake pipeline owns the load → procedure → task chain around them. The pipeline can `deps:` on the dbt assets, or the dbt assets can depend on the pipeline.

## Connection

Set `resource_key` to a `dagster-snowflake` `SnowflakeResource` (its `get_connection()` is used), or use the `*_env_var` fields:

- account, user and password
- or a PAT
- or key-pair auth (`private_key_path_env_var` and an optional passphrase)

All steps share one connection, and statements run one at a time on it. A parallel `foreach`'s iterations take turns on the connection, and a task's polling sleep does not hold it.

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
| `outputs` | `Dict[str, Any]` | — | Values recorded when the pipeline finishes (ADF's pipelineReturnValue): {name: '@expression'}. Shown in metadata. |
| `pipelines` | `Dict[str, Dict[str, Any]]` | — | Child pipelines for execute_pipeline steps: {name: {parameters, variables, steps, outputs}}. |
| `pipeline_name` | `str` | — | The pipeline's name for @pipeline().Pipeline (default: asset_name). Set it when the source system's name is stored by the SQL it runs, e.g. in a LoadedBy column. |
| `global_parameters` | `Dict[str, Any]` | — | Factory-wide values, read as @pipeline().globalParameters.<name>. |
| `pat_env_var` | `str` | — | Env var with a Snowflake Programmatic Access Token. |
| `private_key_path_env_var` | `str` | — | Env var with the path to an RSA private key (key-pair auth). |
| `private_key_passphrase_env_var` | `str` | — | Env var with the private-key passphrase (optional). |
| `dynamic_partition_name` | `str` | — | Name of the DynamicPartitionsDefinition (partition_type='dynamic'). |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run': maximum partitions per run. |

[//]: # (FIELDS:END)

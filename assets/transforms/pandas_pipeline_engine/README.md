# Pipeline Engine (pandas)

Run a whole **ADF-style pipeline** — control flow *and* in-memory data steps — as **one Dagster asset**, with the
pipeline's parameters taken from **Dagster run config**.

It is the shape of an Azure Data Factory / Fabric / Synapse pipeline: `parameters` (with defaults), `variables`, and
an ordered list of `steps`, each with `depends_on` conditions (Succeeded / Failed / Completed / Skipped). Control-flow
ops are Filter, ForEach, If, Switch, Until, Set / Append Variable, Fail and Wait. Data ops read, transform and write
pandas DataFrames.

It is built as the **target of the ADF-to-Dagster converter**: one ADF pipeline becomes one `defs.yaml`, with each
activity becoming one step that has the same name, dependency conditions, retry policy, timeout and inactive mark.

Status: **prototype (v0.1)**. It is the first of a planned family of engines (polars, PySpark, Snowpark, SQL
warehouse) that share one engine-neutral step list. Only the data ops are engine-specific.

## Microsoft's Filter + ForEach sample

This is the sample from the ADF docs ("Filter activity in Azure Data Factory"), unchanged except for its syntax:

```yaml
type: dagster_community_components.PandasPipelineEngineComponent
attributes:
  asset_name: filter_foreach_sample
  parameters:
    inputs: {type: array, default: [1, 2, 3, 4, 5, 6]}
  variables:
    test: {type: string, default: "0"}
  steps:
    - name: MyFilterActivity
      op: filter
      items: "@pipeline().parameters.inputs"
      condition: "@greater(item(), 3)"
    - name: MyForEach
      op: foreach
      depends_on: {MyFilterActivity: Succeeded}
      items: "@activity('MyFilterActivity').output.value"
      batch_count: 1
      steps:
        - {name: MySetVariable, op: set_variable, variable: test, value: "@string(item())"}
  outputs:
    kept: "@activity('MyFilterActivity').output.FilteredItemsCount"
    last_value: "@variables('test')"
```

When you materialize it, the metadata shows `variables: {test: "6"}` and `outputs: {kept: 3, last_value: "6"}`. To run
it on other inputs, open the Launchpad (the defaults are filled in) or pass run config:

```yaml
ops:
  filter_foreach_sample:
    config:
      inputs: [10, 2, 7]
```

## A data pipeline

This one reads a CSV, keeps the large orders, totals them per region and writes Parquet:

```yaml
attributes:
  asset_name: orders_by_region_pipeline
  parameters:
    source_path: {type: string, default: data/orders.csv}
    min_amount: {type: float, default: 100}
    output_path: {type: string, default: out/orders_by_region.parquet}
  steps:
    - {name: orders, op: read, path: "@pipeline().parameters.source_path"}
    - name: large_orders
      op: filter_rows
      depends_on: orders
      input: orders
      where: "amount >= @{pipeline().parameters.min_amount} AND status <> 'cancelled'"
    - name: by_region
      op: aggregate
      depends_on: large_orders
      input: large_orders
      group_by: [region]
      aggregations: {orders: count(*), total_amount: sum(amount), avg_amount: avg(amount)}
    - {name: sorted, op: sort, depends_on: by_region, input: by_region, by: ["total_amount desc"]}
    - name: save
      op: write
      depends_on: sorted
      input: sorted
      path: "@pipeline().parameters.output_path"
      asset_key: orders_by_region      # this write is also its own asset, with rows_written metadata
  output_dataset: sorted               # the pipeline asset's value, for downstream DataFrame components
```

## YAML reference

### Top-level fields

| Field | Meaning |
|---|---|
| `asset_name` | The pipeline asset's key. The run config is keyed by its op name (the same, with non-word characters as `_`). |
| `parameters` | `name: {type, default, description}`, or `name: default`, where the type is inferred. The types are `string`, `int`, `float`, `bool`, `array`, `object` and `any`. Each parameter becomes a run-config field, and one with no default is required at launch. |
| `variables` | Declared the same way. Only declared variables can be set. |
| `steps` | The step list (see below). |
| `outputs` | `name: "@expression"`, evaluated after the last step and shown as metadata. This is ADF's `pipelineReturnValue`. |
| `output_dataset` | The name of a top-level dataset to return as the asset's value. If unset, the asset returns `None`. |
| `pipelines` | Child pipelines for `execute_pipeline`: `name: {parameters, variables, steps, outputs}`. Each has its own step names, variables and scope. Load fails if a call names a missing pipeline or the calls loop. |
| `global_parameters` | ADF global parameters, read as `@pipeline().globalParameters.<name>` by every pipeline. |
| `group_name`, `description`, `deps`, `owners`, `asset_tags`, `kinds`, `pool` | The usual catalog settings. |
| `retry_policy_*`, `freshness_*` | These apply to the whole pipeline. Per-step retry is the step's own `retry` field. |

### Fields every step has

| Field | Meaning |
|---|---|
| `name` | Unique across the whole pipeline, nested steps included, as in ADF. |
| `op` | One of the ops listed below. |
| `depends_on` | `A`, `[A, B]`, `{A: Failed}`, `{A: [Succeeded, Skipped]}` or `[{step: A, conditions: [Completed]}]`. It may only name earlier steps in the same list. |
| `retry`, `retry_interval_seconds` | Per-step retry (ADF `policy.retry` / `retryIntervalInSeconds`). A `fail` step is never retried. |
| `timeout_seconds` | ADF `policy.timeout`. The step fails with `ActivityTimeout` at the deadline. (On `until` this is the loop's own timeout.) |
| `state`, `on_inactive_mark_as` | ADF's `"state": "Inactive"` and `onInactiveMarkAs`. An inactive step does not run; it takes the status Succeeded (the default), Failed or Skipped, and its followers and the leaf rule see that status. |

Steps run in the order they are listed, and a step runs only if its `depends_on` conditions hold (otherwise it is
**Skipped**). Each list (the top level, a foreach body, an if branch) then succeeds or fails by **ADF's leaf rule**.
Every leaf (a step nothing depends on) is judged, and a skipped leaf is judged by its parents instead. So a lone
`{X: Failed}` handler works as try/catch: the run succeeds. A failed step whose `{X: Succeeded}` follower was skipped
fails the run.

### Control-flow ops

| op | Fields | Output (`activity('x').output`) |
|---|---|---|
| `filter` | `items`, `condition` (`item()` is each element) | `{ItemsCount, FilteredItemsCount, Value}` |
| `foreach` | `items`, `steps`, `sequential` (default false), `batch_count` (default 20, max 50 threads) | `{ItemsCount}` |
| `if` | `condition`, `if_true`, `if_false` | `{branch}` |
| `switch` | `expression` (ADF's `on`, which YAML reads as `true` when unquoted; `on:` is accepted), `cases` (`[{value, steps}]` or `{value: steps}`), `default` | `{case}` |
| `until` | `condition` (checked after each pass), `steps`, `max_iterations` (1000), `timeout_seconds` (3600), `interval_seconds`, `fail_on_error` | `{Iterations}` |
| `set_variable` / `append_variable` | `variable`, `value` | `{value}` |
| `fail` | `message`, `error_code` | |
| `wait` | `seconds` | `{seconds}` |
| `execute_pipeline` | `pipeline` (a name under `pipelines:`), `parameters` (case-insensitive; a missing required one fails the step) | `{pipelineName, pipelineRunId, pipelineReturnValue}`, where the return value is the child's `outputs`. A child failure fails the step. The child's steps appear in the same step log as `Caller>step`. It always waits for the child, even with `wait_on_completion: false`. |

A foreach iteration's steps see the iteration's own outputs. As in ADF, steps inside a foreach or if are not visible
outside it. A failed iteration fails the foreach, but only after every iteration has run. Until follows ADF: a failed
pass is logged and the loop goes on, unless `fail_on_error: true`.

### Data ops (pandas)

A data step stores its result as a **dataset** named after the step (or its `as:`), and its output is
`{rowCount, columns}`. Datasets made inside a foreach iteration stay in that iteration. Datasets made in an if/switch
branch or an until loop are visible after it.

| op | Fields |
|---|---|
| `read` | Files: `path` (any fsspec URL; a glob such as `part-*.csv` is concatenated), `format` (csv/parquet/json/jsonl/excel, otherwise taken from the extension), `options` (passed to `pd.read_*`) and `storage_options`. Database: `query` or `table` with `connection_env_var`, `connection_url` or `resource_key`. `asset_key` declares lineage to an upstream asset. |
| `filter_rows` | `input`, `where` (row expression) |
| `derive` | `input`, `columns: {name: row expression}`. The columns are added in order, so a later one may use an earlier one. |
| `select` | `input`, `columns` (`["a", "b AS c"]`), `exclude`, `rename` |
| `sort` | `input`, `by` (`["amount desc", "region nulls first"]`) |
| `join` | `input` (left), `right`, `on` (`[key]` or `{left_col: right_col}`), `how` (inner/left/right/full/cross/semi/anti), `suffix` (`_right`) |
| `aggregate` | `input`, `group_by`, `aggregations: {name: "sum(amount)"}`. The functions are sum, avg/mean, min, max, count(*), count(col), count(distinct col), first, last, stddev, variance and median, and the argument may be an expression. NULL groups are kept, as in SQL. |
| `union` | `inputs: [a, b]`, `distinct`. Columns are matched by name. |
| `pivot` | `input`, `index`, `columns`, `values`, `agg` |
| `distinct` | `input`, optional `columns` |
| `limit` | `input`, `n` |
| `lookup` | `input` (a dataset) or a read spec (`path` / `query`), plus `first_row_only` (default true). The output is `{count, firstRow}` or `{count, value}`. This is the bridge from data to control flow: `foreach` over `@activity('L').output.value`. |
| `invoke_component` | Runs an **existing registry component's** asset function in-process on a dataset, without registering an asset. Fields: `component_type` (for example `dagster_community_components.FilterComponent`, or any `module.Class`), `attributes` (its own YAML attributes; `@expressions` allowed), `input` (one dataset) or `inputs` (`{asset input name: dataset}`), `resources` (`{its resource key: this asset's resource key}`) `asset_name` (when it builds several assets) and `asset_key` (as on `write`: the result is also its own asset). A DataFrame result becomes this step's dataset; anything else is `output.value`. Its metadata is in `output.metadata`. |
| `call_resource` | Calls a method of a Dagster resource: `resource_key`, `method`, `args`, `kwargs`. A DataFrame result becomes a dataset; anything else is `output.value`. |
| `call_python` | Calls a function in your project: `function` (`pkg.module:name`), `args`, `kwargs`, `pass_context` (adds `context={parameters, variables, run_id, pipeline, log, resources}`). This is the escape hatch for an activity with no step of its own. A DataFrame result becomes a dataset; a dict result's keys are on `output` (so `activity('Web1').output.statusCode` works). |
| `write` | `input`. Files: `path`, `format`, `mode` (overwrite/append/error_if_exists/ignore; append works for csv and jsonl), `options` and `storage_options`. Database: `table`, `schema`, `mode` (overwrite/append/error_if_exists) and a connection. `asset_key` makes the write its own asset. |

## Expressions

There are two expression languages, each used where it fits.

**Pipeline expressions** use the ADF syntax. A field that starts with `@` is an expression
(`@greater(item(), 3)`), and `@{...}` interpolates inside a string (`out/@{item().region}.csv`). `@@` escapes a literal
`@`. They support `pipeline().parameters.x`, `pipeline().RunId` / `.Pipeline` / `.TriggerTime` / `.globalParameters` /
`.TriggeredByPipelineName` / `.TriggeredByPipelineRunId`, `trigger().startTime`,
`activity('x').output` / `.status` / `.error.message`, `variables('v')`, `item()` and `env('NAME')`, with `.prop`,
`?.prop` and `[i]` access. Property names are case-insensitive, as in ADF. The functions are equals, not, and, or, if
(evaluated lazily), greater/less(OrEquals), add, sub, mul, div, mod, concat, string, int, float, bool, json, length,
empty, first, last, contains, startsWith, endsWith, toLower, toUpper, trim, substring, replace, split, join, indexOf,
coalesce, createArray, union, intersection, take, skip, range, min, max, utcNow, formatDateTime, addDays/Hours/Minutes/Seconds,
addToTime, subtractFromTime, getFutureTime, getPastTime, startOfDay/Hour/Month, dayOfMonth, dayOfWeek, dayOfYear, ticks, rand,
guid, base64, uriComponent, dataUri and their inverses. Not supported yet: the time-zone conversions (convertTimeZone and
the rest), xml/xpath, and `trigger().outputs`.

**Row expressions** (`where`, `derive`, `aggregate`) are a small SQL expression subset, the one notation that pandas,
polars, Spark, Snowpark and a warehouse all share. It has `+ - * / %`, `||`, `= != <> < <= > >=`, AND / OR / NOT,
IS [NOT] NULL, [NOT] IN, [NOT] BETWEEN, [NOT] LIKE, CASE WHEN … END, CAST(x AS int|double|varchar|boolean|date|timestamp),
lower, upper, trim, length, abs, round, coalesce, nullif, concat, substr, replace, year, month, day, date,
current_date, greatest and least. NULLs follow SQL's three-valued logic: `NOT (amount > 100)` does not keep rows where
`amount` is NULL. `/` is true division. An `@{...}` inside a row expression is replaced by a **SQL literal** (strings
quoted, arrays as a comma list for `IN (...)`), so a parameter cannot inject SQL.

Every expression is parsed when the component loads, so a typo fails `dg check defs`, not a run.

## What you see in Dagster

There is one asset (plus one per `write` with an `asset_key`), and its metadata holds:

- `step_log`: every step run, including each foreach iteration (`MyForEach[2]/MySetVariable`), with its status,
  duration, row count and error (capped at 200 rows in the table);
- `steps_succeeded`, `steps_failed`, `steps_skipped`, `duration_ms`;
- `parameters` (as run), final `variables`, `outputs`, `writes` (path/table and rows of each) and the row counts of
  top-level `datasets`.

A failed run raises `dg.Failure` with the same metadata. Write targets that were written before the failure still
materialize. The tradeoff is that the steps are **not** separate Dagster assets or ops: you cannot re-execute from a
failed step, and a step's lineage shows only through `asset_key`. If each step should be its own asset, wire separate
components together with `deps`.

## Limits (v0.1)

- Everything runs in one process and in memory: pandas data must fit on the machine.
- There are no partitions yet, no Copy-activity connectors beyond fsspec files and SQLAlchemy (use `invoke_component`
  with a registry ingestion or sink component), no built-in web, notebook or stored-procedure activities (use
  `invoke_component` / `call_resource`), and no ADF data flows.
- Parallel `foreach` uses threads, so `set_variable` inside a parallel loop races, exactly as in ADF.
- Data ops use their own row-expression evaluator, not DuckDB as `pandas_pipeline` does. The two components' op names
  and fields differ.

## Related

- [`pandas_pipeline`](../pandas_pipeline/README.md), [`polars_pipeline`](../polars_pipeline/README.md),
  [`pyspark_pipeline`](../pyspark_pipeline/README.md), [`snowpark_pipeline`](../snowpark_pipeline/README.md) and
  [`warehouse_pipeline`](../warehouse_pipeline/README.md) run multi-step **data** chains in one asset without control
  flow or run-config parameters.
- [`agentic_pipeline`](../../ai/agentic_pipeline/README.md) is the same "whole pipeline in one YAML" idea for LLM steps.

# PythonCallableAsset

> **For general Python, use [`python_asset`](../python_asset/README.md)** (`callable_path` + `args`/`kwargs`/`inputs`, or inline `code`, optional loop, retries and pool). This component is the variant for callables that expect an Airflow task context (`context_mode: airflow`, `params`/`dag_run.conf`, XCom); its fields are unchanged.

Run an arbitrary Python callable as a Dagster asset — the Airflow `PythonOperator` / `@task` equivalent. With `context_mode: "airflow"`, the callable is given an Airflow-compatible execution context so a converted callable body can run largely unmodified, without needing a real Airflow installation.

## The two modes

- **`context_mode: "none"`** (default): calls `callable_path(*args, **kwargs)`. `inputs` (upstream asset values) are still bound directly to matching parameter names — this works independently of `context_mode`.
- **`context_mode: "airflow"`**: additionally builds an Airflow-shaped context and injects **only the names the callable's own signature declares** (or everything, if it declares `**kwargs`) — checked via `inspect.signature`, matching how Airflow callables opt into specific context keys by naming them as parameters.

## The Airflow context

| Name | Value |
|---|---|
| `ds` | `logical_date.strftime("%Y-%m-%d")` |
| `ds_nodash` | `logical_date.strftime("%Y%m%d")` |
| `ts` | `logical_date.isoformat()` |
| `logical_date` | see below |
| `data_interval_start` / `data_interval_end` | see below — run tags, then the partition window, then a loud fallback |
| `run_id` | `context.run.run_id` |
| `params` | the component's static `params` field, with the run conf's keys merged over it (see below) |
| `dag_run` | object with `.conf` — JSON-decoded from the `dag_run_conf_tag` run tag, or `{}` |
| `ti` | object with `.xcom_pull(task_ids=name)` (resolves from `inputs`; with `dag_id=` / `include_prior_dates=True` / `run_id=` it reads earlier runs, and `task_ids` may be a list -- see [XComs of other runs](#xcoms-of-other-runs-dag_id-include_prior_dates-list-task_ids)), `.xcom_push(key, value)` / `.xcom_pull(key=...)` for keyed XComs of this task (recorded as `xcom/<key>` metadata, see below), `.task_id` and `.try_number` (`context.retry_number + 1`) |
| `Variable` | `Variable.get(key, default_var=None)` reads env var `AIRFLOW_VAR_<KEY upper>` — Airflow's own real, documented env-var-backing convention |
| `S3Hook` | a small, **explicitly partial** shim over boto3: `get_key`, `check_for_key`, `load_string`, `read_key` only |
| `outlet_events` | `outlet_events[asset].extra` -- see [Asset events and state](#asset-events-and-state-outlet_events-previous_metadata-asset_state_store) |
| `previous_metadata` | dict: metadata of this asset's previous materialization (see below) |
| `asset_state_store` | `asset_state_store[asset].get(key, default=None)` / `.set(key, value)` (see below) |

**Where `logical_date`/`data_interval_start`/`data_interval_end` come from — in this priority order:**

1. **Run tags**, if the triggering schedule set them: `logical_date` / `data_interval_start` / `data_interval_end` (ISO8601) — exactly the tags `cron_schedule`'s/`interval_schedule`'s own `add_logical_date_tag`/`add_interval_tags` produce. Trusted over everything else, since the schedule component already resolved the real date for this run.
2. **The asset's own partition window**, via Dagster's native `context.partition_time_window`, if no run tags are present. `airflow_version: 2` (default) sets `logical_date` to the interval **start** (Airflow 2's `execution_date` semantics); `airflow_version: 3` sets it to the interval **end** (approximates Airflow 3's `CronTriggerTimetable`, not a full timetable port).
3. **`on_missing_date`**, if neither is available (an un-partitioned asset with no date-tagging schedule): `"warn"` (default) logs a clear warning and falls back to `datetime.now(utc)` — this used to happen **silently**, which was a real bug; `"fail"` raises instead, for pipelines where a wrong date silently flowing into a query or filename is worse than not running.

```yaml
# Paired with a schedule's add_logical_date_tag/add_interval_tags — no partition needed
attributes:
  context_mode: airflow
  on_missing_date: fail   # refuse rather than silently use now() if the tag is somehow missing
```

## `params`, the run conf, and `param_schema`

Like Airflow 2 (`core.dag_run_conf_overrides_params = True`, its default), the triggering run's
conf (the JSON in the `dag_run_conf_tag` run tag) overrides `params` **key by key** for that run:
`params: {limit: 10, table: orders}` launched with conf `{"limit": 50}` gives the callable
`params == {"limit": 50, "table": "orders"}`, and `{{ params.limit }}` renders `50`.
`dag_run.conf` is always the raw conf. Set `dag_run_conf_overrides_params: false` to keep
`params` exactly as configured.

`param_schema` adds Airflow `Param(type=...)` validation, checked after the conf is merged in:

```yaml
attributes:
  context_mode: airflow
  params: {limit: 10}
  param_schema:
    limit: {type: integer, minimum: 1, maximum: 1000}   # Param(10, type="integer", minimum=1, ...)
    env: {type: string, enum: [dev, prod], default: dev}
    run_date: {type: string, format: date}             # no default: conf must supply it
    note: [string, "null"]                              # shorthand: just the type(s)
```

Supported keys: `type` (string, integer, number, boolean, array, object, null, or a list),
`enum`, `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `minLength`, `maxLength`,
`pattern`, `format` (`date`, `date-time` and `time` are checked), `default`, plus
`description`/`title`. A value of the wrong type (e.g. conf `{"limit": "fifty"}`), or a schema'd
param with no value, no default and no `null` type, fails the step before the callable runs, with
every problem listed (`Invalid params: param 'limit'='fifty' is str, expected type integer`). A
static `params` value of the wrong type fails at load time. Params with no `param_schema` entry
are not checked. Any other JSON Schema key is rejected at load time rather than silently ignored.

## `inputs` — replacing XCom

```yaml
inputs:
  upstream_a: mydag/extract   # {name: upstream_asset_key}
```

Each entry's value is loaded via the IO manager. `name` doubles as the Airflow task_id for `ti.xcom_pull(task_ids=name)`, and — if the callable's signature declares a parameter called `name` — is bound directly to it (TaskFlow-style), on top of (or instead of) using `ti.xcom_pull` inside the function body. `ti.xcom_pull` on a `name` not declared in `inputs` raises a clear error at run time naming the fix. Use `deps` instead of `inputs` for a lineage-only upstream with no value needed.

### Reading one named value instead of the whole upstream value

A `.` in the value switches to a metadata lookup instead of an IO-manager value load — the
multi-value XCom pattern, where a task pushes several named values (as metadata on its own
materialization) and a later task reads one of them by name:

```yaml
inputs:
  row_count: mydag/extract.row_count   # {name: 'upstream_asset_key.metadata_key'}
input_defaults:
  row_count: 0   # used if `extract`'s materialization THIS RUN has no 'row_count' metadata
```

The lookup only sees the upstream's materialization event from the **current run** (not any
earlier run) — if the upstream hasn't actually run yet in this run, or didn't set that metadata
key, the entry falls back to `input_defaults[name]` if set, else fails loudly rather than
silently passing `None`.

## `get_upstream_value` — reading a value from an asset that isn't your direct upstream

`inputs` (above) requires a declared `AssetIn`/dependency. For a task that pulls a value
from a step that is **not** its direct upstream — Airflow's `ti.xcom_pull(task_ids=X)` for
any `X`, not just a direct predecessor, common inside graph-form converted DAGs — use the
standalone `get_upstream_value` function instead, from any asset's own compute, no
declared dependency required:

```python
import dagster as dg
from dagster_community_components import get_upstream_value

@dg.asset
def report(context):
    row_count = get_upstream_value(context, "extract/orders", metadata_key="row_count", default=0)
    full_df = get_upstream_value(context, "extract/orders")  # the whole IO-manager value instead
```

- `metadata_key` set: reads that one named metadata entry off the asset's materialization
  event (same multi-value-XCom convention as `inputs: {name: 'key.metadata_key'}` above).
  Unset: loads the asset's full value via its IO manager
  (`context.op_execution_context.load_asset_value` — the same real mechanism
  `dynamic_fanout_asset`'s own `upstream_asset_key` already uses).
- `scope`: `'this_run'` (default) only considers a materialization from the **current run**.
  `'latest'` accepts the most recent materialization from any run — a previous scheduled
  run's value, or a genuine cross-DAG-run lookup.
- `default`: returned when nothing is found. Omit it entirely (not even `None`) to raise
  `dg.Failure` instead of silently returning `None`.

## Jinja templates in `args`/`kwargs`

`context_mode: "airflow"` only. String values in `args`/`kwargs` containing `{{ }}` are rendered with exactly these variables — anything else **raises at component-construction time**, not at run time. Rendered through Jinja's `SandboxedEnvironment`, not a plain `Environment`: the identifier whitelist only checks the top-level name (`{{ ds }}`), not what a template does with it once bound, so the sandbox is what actually stops something like `{{ params.__class__.__mro__ }}` from reaching into Python internals at render time.

- `{{ ds }}`, `{{ ds_nodash }}`
- `{{ logical_date }}`, and `{{ logical_date | ds }}` / `{{ logical_date | ds_nodash }}` (custom filters)
- `{{ params.x }}`
- `{{ var.value.FOO }}` (same `AIRFLOW_VAR_FOO` env var as the `Variable` shim)

## Returning `dg.Output` / `dg.MaterializeResult`, and `ti.xcom_push`

The callable may return a plain value (stored by the IO manager, as before), a `dg.Output(value,
metadata=...)` (value stored, metadata on the materialization) or a `dg.MaterializeResult(metadata=...)`
(metadata only). Prefer this over attaching metadata through the asset context: with `timeout_seconds`
the callable runs on a worker thread, where the asset context isn't usable.

With `context_mode: airflow`, `ti.xcom_push(key=..., value=...)` records a keyed XCom. The same callable
can read it back with `ti.xcom_pull(key=...)` (or `task_ids=ti.task_id`), and each pushed key lands on the
materialization as metadata `xcom/<key>` -- JSON-serialisable values as they are, anything else as its
`repr`. A later task reads one by name with `inputs: {row_count: "<this_asset_key>.xcom/row_count"}`,
Airflow's `xcom_pull(task_ids=..., key=...)`. Keys pushed alongside a returned `dg.Output` /
`dg.MaterializeResult` are merged into its metadata (the callable's own keys win).

```python
def extract(ti):
    rows = load()
    ti.xcom_push(key="row_count", value=len(rows))
    return dg.Output(rows, metadata={"source": "api"})
```

## XComs of other runs: `dag_id`, `include_prior_dates`, list `task_ids`

A copied Airflow 3 task that reads another DAG's (or an earlier run's) XCom runs unchanged:

```python
def report(**context):
    quotes = context["ti"].xcom_pull(
        dag_id="raw_zen_quotes", task_ids="raw_zen_quotes", key="return_value", include_prior_dates=True,
    )
```

`ti.xcom_pull(task_ids, key="return_value", dag_id=None, include_prior_dates=False, *, run_id=None, default=None)`:

- With none of `dag_id` / `include_prior_dates` / `run_id`, nothing changes: `task_ids` must be declared in
  `inputs` (this run's value), else it raises naming the fix.
- With any of them, a `task_ids` declared in `inputs` still returns this run's value (for `key="return_value"`
  and no other `dag_id`); otherwise the value comes from an earlier run, looked up in this order:
  1. the newest of the last 50 runs of job `dag_id` (default: this run's job) -- or exactly run `run_id` --
     with a step that recorded `task/id == task_ids` and `key` in its `task/outputs` metadata (what a
     `task_graph_job` step, and this component, record);
  2. the latest materialization of asset `<dag_id>/<task_ids>`, then of asset `<task_ids>` (the usual shape
     of a converted Airflow 3 `@asset` DAG, whose asset key is its dag_id and task id): its `task/outputs`
     record, else its `xcom/<key>` metadata, else -- for `return_value` only -- the asset's value loaded
     through its IO manager. Dagster only loads that value for an asset the consumer lists in `deps` (or
     `inputs`), so add the producer to `deps` when it is a plain asset that records no `task/outputs`.
- `include_prior_dates` does not filter by logical date: the newest recorded value wins.
- Nothing found -> `None` (or `default=`). A list `task_ids` returns a list, `None` for each one not found
  (Airflow's semantics).

Every materialization records the same XCom metadata `task_graph_job` writes per step, so a later
`python_callable_asset` or a `task_graph_job` step can pull it: `task/id` (the asset key's last
segment) and `task/outputs` -- `{key: value}` for every `ti.xcom_push`ed key plus `return_value`
(JSON-serialisable values only; the whole record is left out past 64 KiB). Both are also written under
their older names `airflow/task_id` and `airflow/xcom` for compatibility, and the lookups above accept
either name.

## Asset events and state: `outlet_events`, `previous_metadata`, `asset_state_store`

These three are passed to any callable whose signature names them, **in either `context_mode`**
(and, with `context_mode: airflow`, to a callable that takes `**kwargs`). The asset an Airflow body
indexes them with -- an `Asset`/`Dataset` object (anything with `.uri`/`.name`) or a plain string --
always means *this* asset, since the component materializes exactly one.

- **`outlet_events`** -- Airflow's `outlet_events[asset].extra`. Assign a dict
  (`outlet_events[asset].extra = {"row_count": 12}`) or set keys
  (`outlet_events[asset].extra["source"] = "api"`); every key becomes metadata on this
  materialization (dicts/lists as JSON, other values as they are, non-JSON values as their `repr`).
  Keys of a returned `dg.Output` / `dg.MaterializeResult` win over the same keys from `.extra`.
  `outlet_events[asset].add_partitions(...)` is not supported here: use
  `RuntimePartitionAssetComponent`, which passes the callable an `outlet_events` whose
  `add_partitions(...)` chooses the partition keys (the Airflow task body runs unchanged).
- **`previous_metadata`** -- a plain dict of the metadata of this asset's latest materialization
  before this run (any partition), `{}` the first time. Values are plain Python values (JSON
  metadata comes back as dicts/lists). Use it to carry state run to run:
  write it with `outlet_events[...].extra` (or a returned `dg.Output`'s metadata), read it back next run.
- **`asset_state_store`** -- Airflow 3's `asset_state_store[asset]` (AIP-103), backed by the same
  metadata: `.get(key, default=None)`, `.set(key, value)`, `.delete(key)`, `.clear()`. Every key is
  written to the materialization as `state/<key>` metadata and read back from the previous
  materialization next run, so state persists until deleted -- `example_asset_state_store_producer`'s
  watermark task runs unchanged:

```python
ORDERS = Asset(name="orders/daily", uri="s3://warehouse/orders/daily")

def load(asset_state_store=None, outlet_events=None):
    state = asset_state_store[ORDERS]
    watermark = state.get("watermark", default="2026-01-01T00:00:00+00:00")
    records = fetch_records(since=watermark)
    state.set("watermark", datetime.now(tz=UTC).isoformat())
    state.set("total_runs", state.get("total_runs", default=0) + 1)
    outlet_events[ORDERS].extra = {"rows_loaded": len(records)}
    return len(records)
```

A downstream asset in the same run reads it with `inputs: {watermark: "orders/daily.state/watermark"}`;
from another run (Airflow's consumer DAG), use
`get_upstream_value(context, "orders/daily", metadata_key="state/watermark", scope="latest")`.

## `pool` / `timeout_seconds`

```yaml
pool: airflow_worker_pool        # Dagster's native named concurrency pool
timeout_seconds: 300             # kills the step's wait past this many seconds
```

`timeout_seconds` is enforced by a background-thread wrapper, not a way to cancel the callable
itself: it may keep running past the deadline (Python threads can't be forcibly killed), but the
Dagster step fails and moves on. Pairs with `retry_policy_max_retries`/etc. below.

## `op_name` — when a job has the asset's name

The asset's op is named after the asset key (`mydag/mytask` -> `mydag__mytask`). If a job in the same code location has that name -- every Airflow 3 `@asset` DAG converts to an asset and a job that share the DAG id -- Dagster refuses to load with "Op/Graph definition names must be unique". Set `op_name` (letters, digits, underscores) to give the op a different name; the asset key, metadata and behaviour don't change.

```yaml
attributes:
  asset_key: daily_report
  op_name: daily_report_op
  callable_path: mypkg.reports:daily
```

## What this does NOT do

- No real Airflow metadata database — `Variable`/`dag_run.conf` are env-var/run-tag-backed shims, not a live Airflow deployment.
- No multiple runs per data interval, no `logical_date=None` ad-hoc runs, and `airflow_version: 3` is a documented approximation of Airflow 3's timetable change (AIP-83), not a full port.
- `S3Hook` covers 4 methods, not the full `airflow.providers.amazon.aws.hooks.s3.S3Hook` surface — extend `_AirflowS3Hook` in `component.py` as real converted callables need more.
- `Variable`/`S3Hook` are available only through the injected context (a parameter the callable declares, or `**kwargs`) — there is no separately-importable `dagster_community_components.airflow_compat` package for a callable's own top-level `import` statements.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_key` | `str` | Dagster asset key, slash-delimited (e.g. 'mydag/mytask'). |
| `callable_path` | `str` | 'module.path:function_name' (e.g. 'mypkg.tasks:extract'). |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `params` | `Dict[str, Any]` | — | Static dict exposed as `params` (mirrors Airflow's DAG-level params). |
| `timeout_seconds` | `int` | — | Kill the wait and fail the run if the callable hasn't returned after this many seconds. Enforced via a background-thread wrapper -- the callable itself may continue running past the deadline (Python threads can't be forc… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `deps` | `List[str]` | — | Lineage-only upstream asset keys -- no value loaded (use `inputs` to load a value). |
| `group_name` | `str` | `"infrastructure"` | Dagster asset group name. |
| `description` | `str` | — | Human-readable description surfaced in the Dagster UI. |
| `backfill_policy` | `Literal['single_run', 'multi_run']` | — | Backfill execution strategy for a partitioned asset. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional tags applied to the asset in the Dagster catalog: a mapping ({team: data}; non-string values become strings), or a list of 'key=value' / 'key:value' strings, or bare 'key' strings (a tag with an empty value) -… _(full docs in schema.json + component README)_ |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. Auto-inferred from component name when unset. |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'dynamic', 'multi', or None for unpartitioned. |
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
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `input_defaults` | `Dict[str, Any]` | — | Default value for an `inputs` metadata-lookup entry ('asset_key.metadata_key') whose metadata key is missing from the upstream's materialization in this run. Entries with no default raise instead of silently passing None. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `op_name` | `str` | — | Name of the op that computes the asset (letters, digits and underscores). Unset (default): Dagster names it after the asset key (e.g. 'mydag__mytask'), as before. Set it when a job (or another op) in the same code locati… _(full docs in schema.json + component README)_ |
| `args` | `List[Any]` | — | Static positional arguments passed to the callable. |
| `kwargs` | `Dict[str, Any]` | — | Static keyword arguments passed to the callable. |
| `template_vars` | `bool` | `false` | Fill run-time values written as `{name}` into `args` and `kwargs`, e.g. kwargs: {path: '/data/{ds}/raw.csv'}. The names: {ds}, {ds_nodash}, {ts}, {logical_date}, {data_interval_start}, {data_interval_end}, {partition_key… _(full docs in schema.json + component README)_ |
| `resources` | `Dict[str, str]` | — | Shared connections to hand to the callable: {argument: resource key}, e.g. {redis: redis_resource}. The argument gets the resource object, such as the project's Redis, Kafka or Postgres connection, so the callable needs… _(full docs in schema.json + component README)_ |
| `inputs` | `Dict[str, str]` | — | {name: upstream_asset_key} loads the whole value via the IO manager. {name: 'upstream_asset_key.metadata_key'} (a '.' in the value) instead reads just that named metadata entry off the upstream asset's materialization ev… _(full docs in schema.json + component README)_ |
| `context_mode` | `Literal['none', 'airflow']` | `"none"` | 'airflow' injects the Airflow-compatible context described above; 'none' calls the callable with just `args`/`kwargs`. In either mode a callable that declares `outlet_events` (Airflow's outlet_events[asset].extra -> this… _(full docs in schema.json + component README)_ |
| `dag_run_conf_tag` | `str` | `"airflow/dag_run_conf"` | Run tag name carrying a JSON-encoded `dag_run.conf` dict -- set `dg launch --tags 'airflow/dag_run_conf={"key": "value"}'` (or your own tag name). Absent tag -> `{}`. Set to None/null to disable. |
| `dag_run_conf_overrides_params` | `bool` | `true` | context_mode='airflow': keys in the triggering run's conf (the `dag_run_conf_tag` run tag) override the same keys of `params`, key by key, for that run -- Airflow 2's default (core.dag_run_conf_overrides_params=True). `d… _(full docs in schema.json + component README)_ |
| `param_schema` | `Dict[str, Any]` | — | Optional validation of `params` (Airflow's `Param(default, type=...)`), checked in context_mode='airflow' after the run conf is merged in: {name: type} or {name: {type, enum, minimum, maximum, exclusiveMinimum, exclusive… _(full docs in schema.json + component README)_ |
| `airflow_version` | `Literal[2, 3]` | `2` | Controls only `logical_date`: 2 (default) = partition interval start (Airflow 2's execution_date semantics -- the overwhelmingly common case for already-written DAGs). 3 = partition interval end (approximates Airflow 3's… _(full docs in schema.json + component README)_ |
| `on_missing_date` | `Literal['warn', 'fail']` | `"warn"` | Only matters for context_mode='airflow' on an UN-PARTITIONED asset with no logical_date/data_interval_* run tags available (neither cron_schedule's/interval_schedule's add_logical_date_tag/add_interval_tags nor a partiti… _(full docs in schema.json + component README)_ |
| `pool` | `str` | — | Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name). The pool's own slot count is configured at the deployment level (dagster.yaml's concurrency: pools… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (partition_type='dynamic'). |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only. |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.PythonCallableAssetComponent
attributes:
  asset_key: mydag/transform
  callable_path: myproject.tasks:transform
  context_mode: airflow
  inputs:
    upstream_a: mydag/extract
  params:
    threshold: 10
  partition_type: daily
  partition_start: "2024-01-01"
  kwargs:
    output_prefix: "{{ ds }}"
```

A converted Airflow callable using the classic context style runs unmodified:

```python
# myproject/tasks.py
def transform(ti, params, ds, **_):
    upstream = ti.xcom_pull(task_ids="upstream_a")
    return do_transform(upstream, threshold=params["threshold"], run_date=ds)
```

## Requirements

```
dagster
jinja2
boto3
```

`boto3` is only needed if a callable actually uses the injected `S3Hook`.

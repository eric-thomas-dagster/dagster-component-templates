# dynamic_fanout_asset

**Generic DynamicOut fan-out as a Dagster asset.** The asset-lineage sibling of `dynamic_fanout_job`. User provides 3 Python callables (`discover` / `process` / `collect` via `module:function` paths in YAML); the component builds the ops, wires them into a `@graph_asset`, and emits a single asset whose materialization is the collected result of parallel per-item processing.

**How it works:**

```
<upstream_asset_key>  (optional)
      │
      ▼  @graph_asset  <asset_name>
            <asset>__discover  ← @op(out=DynamicOut()), yields N items
              │
              ├── <asset>__process[key_1]  ← @op via .map(), runs in parallel
              ├── <asset>__process[key_2]
              └── <asset>__process[key_N]
              │
            <asset>__collect(results)      ← optional aggregation via .collect()
      │
      ▼  materialized value → consumed by downstream assets
```

**Op names are per instance.** The ops are named `<asset>__discover`, `<asset>__process` and
`<asset>__collect`, where `<asset>` is `asset_name` with every character outside `[A-Za-z0-9_]`
replaced by `_`. This lets any number of `dynamic_fanout_asset` instances live in one project
(Dagster requires op names to be unique across a code location; earlier versions used the fixed
names `_discover` / `process` / `collect`, so a second instance failed `dg check defs` with
*conflicting node definitions with the same name "_discover"*). **Behaviour change:** step keys
changed with the op names — e.g. `map_me.process[3]` is now `map_me.map_me__process[3]`. Update
any run-log queries, alert filters or op-selection strings that matched the old step keys.

**Set `mapping_key_field`** when items are dicts and one field is a stable id — DynamicOutput mapping_keys become stable across retries.

**When to reach for this vs [`dynamic_fanout_job`](../../../jobs/dynamic_fanout_job):**
- Fan-out result is a data artifact your downstream assets consume → **this component**.
- Fan-out is a side-effect-only batch (write to a queue, hit an API for each item) → the job version.

**When to reach for this vs partitioned assets:**
- Items are stable, addressable, worth tracking in the catalog long-term (per-tenant, per-date, per-region) → partitioned asset.
- Items are transient within a run (URLs in a queue, today's tickets) → this component.

## `items_from` — skip `discover_callable_path` for the common case

When there's no actual discovery LOGIC — just a known list, or "the items ARE another
asset's value" — `items_from` skips writing a trivial discover callable entirely. Set
`discover_callable_path` **or** `items_from`, not both:

```yaml
# A literal list known at YAML-authoring time:
items_from: [us-east-1, us-west-2, eu-west-1]
process_callable_path: "mypkg.regions:process_region"
```

```yaml
# An upstream asset's materialized value IS the items list (no discover() needed):
items_from: raw/region_list
process_callable_path: "mypkg.regions:process_region"
```

A string value is always treated as an asset key (never a single literal item — wrap a
one-item case in a list: `items_from: [single_item]`). Mutually exclusive with
`upstream_asset_key` (that field is for passing a loaded value INTO a custom
`discover_callable_path`, which `items_from` makes unnecessary).

## `items_from_assets` — items from several upstream assets (`XComArg.concat()`)

`items_from_assets` feeds one fan-out with the items of several upstream assets: each listed asset's materialized value is a list of items,
and the lists are concatenated **in the listed order**:

```yaml
items_from_assets: [raw/us_files, raw/eu_files, raw/apac_files]   # us..., then eu..., then apac...
process_callable_path: "mypkg.files:load_file"
```

Every listed asset becomes an upstream of the fan-out asset. A single key works too. It is a
separate field because a list in `items_from` already means a literal items list. Mutually
exclusive with `items_from`, `discover_callable_path` and `upstream_asset_key`; an asset whose
value is a string, dict or other non-list fails the step. A `None` value contributes no items.

## `process_command` — one shell command per item (`BashOperator.partial(...).expand(...)`)

Instead of `process_callable_path`, run a bash command once per item. The item arrives as env
vars: a dict item sets one variable per key (non-string values are JSON), and every item is also
`ITEM`. The item's result is the **last non-empty stdout line** (what BashOperator pushes to
XCom; `None` with no output), so the collected list is one line per item.

```yaml
# BashOperator.partial(bash_command='load.sh "$TABLE"').expand(env=[{"TABLE": "a"}, {"TABLE": "b"}])
items_from: [{TABLE: a}, {TABLE: b}]
process_command: './load.sh "$TABLE"'
process_env: {TARGET: warehouse}      # static env for every item (item vars win on a clash)
process_cwd: /opt/etl                 # optional
skip_on_exit_code: 99                 # optional: that exit code skips the item instead of failing it

# BashOperator.partial(...).expand(bash_command=["echo one", "echo two"]): the commands are the items
items_from: ["echo one", "echo two"]
process_command: 'eval "$ITEM"'
```

A nonzero exit fails that item's step (retries apply per item). Bash is `/bin/bash` on POSIX and
Git Bash on Windows, as in `shell_command_asset`. A skipped item (`skip_on_exit_code`) is left out
of the collected list; if every item skips, collect and the asset are skipped. `process_kwargs`
and `item_arg` apply only to `process_callable_path`.

## `skip_on_empty` — skip, don't materialize `[]`, on an empty list

`skip_on_empty: true` skips the fan-out, and the steps below it, on an empty upstream list: with no items, no process steps and no
collect step run, the asset is not materialized, and downstream assets are skipped. The default
(`false`) keeps materializing `[]` (or `collect([])`). Mutually exclusive with `fail_on_empty`.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Name of the emitted @graph_asset. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Asset group. |
| `description` | `str` | — | Asset description. |
| `owners` | `List[str]` | — | Asset owners. |
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Extra asset tags. |
| `kinds` | `List[str]` | — | Asset kinds. Defaults to ['fanout', 'transform']. |
| `deps` | `List[str]` | — | Optional list of upstream Dagster asset keys as lineage-only dependencies — declares graph edges without loading data through the IO manager. Use for assets whose materialization doesn't write a value to the IO manager (… _(full docs in schema.json + component README)_ |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in discover_kwargs… _(full docs in schema.json + component README)_ |
| `partition_start` | `str` | — | First partition date, e.g. '2026-01-01'. Needed for time-based partitions. |
| `partition_values` | `Union[str, List[str]]` | — | Values for static or multi partitions, e.g. 'north,south'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | Format of the partition keys when partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | 0 offers only finished periods (yesterday and before). 1 also offers the current one. |
| `partition_timezone` | `str` | — | Timezone of the partitions, e.g. 'America/New_York' (default UTC). |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_max_retries` | `int` | — | Per-item retry max. |
| `retry_delay_seconds` | `int` | — | — |
| `retry_backoff` | `str` | `"exponential"` | Per-item retry backoff: 'exponential' (default), 'linear', or 'fixed' (the same retry_delay_seconds before every retry). Any other value is rejected at load time. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `dynamic_partition_name` | `str` | — | Name of the dynamic partition set (partition_type='dynamic'). |
| `upstream_asset_key` | `Union[str, List[str]]` | — | Optional Dagster asset key to load and pass into the discover callable as `upstream=<value>`. When None, discover fetches its items from its own source (URL list, filesystem, queue, etc.). |
| `discover_callable_path` | `str` | — | 'module:function' that returns an iterable of items. Signature: discover(upstream=<loaded>, **discover_kwargs) → List[item]. The upstream kwarg is only passed when upstream_asset_key is set. Set this OR `items_from`, not both. |
| `discover_kwargs` | `Dict[str, Any]` | — | Static kwargs passed to discover. |
| `items_from` | `Union[List[Any], str]` | — | Alternative to discover_callable_path when there's no custom discovery logic: either a literal list of items (used verbatim, known at YAML-authoring time), or an upstream Dagster asset key (slash-delimited) whose materia… _(full docs in schema.json + component README)_ |
| `items_from_assets` | `Union[List[str], str]` | — | Items from SEVERAL upstream assets, concatenated in the listed order. Each entry is an asset key (slash-delimited) whose materialized value is a list of items; a single key works too. A separate field because a list in `… _(full docs in schema.json + component README)_ |
| `process_callable_path` | `str` | — | 'module:function' that takes one item and returns a result. Signature: process(item, **process_kwargs). Set this OR `process_command`. |
| `process_command` | `str` | — | Shell command run once per item with `bash -c` instead of a Python callable. The item is exposed as env vars: a dict item sets one variable per key (values that aren't strings are JSON), and every item is also `ITEM` (so… _(full docs in schema.json + component README)_ |
| `process_env` | `Dict[str, str]` | — | Only with process_command: extra static env vars for every item's command, layered over the worker's environment (item vars win on a name clash). |
| `process_cwd` | `str` | — | Only with process_command: working directory for the command. Unset: the worker's current directory. |
| `skip_on_exit_code` | `int` | — | Only with process_command: exit code that skips that item instead of failing it (e.g. 99). A skipped item yields no result, so it is left out of the collected list; if every item skips, collect is skipped and the asset is not materialized. |
| `process_kwargs` | `Dict[str, Any]` | — | Static kwargs merged into each process call. |
| `collect_callable_path` | `str` | — | Optional 'module:function' that takes the list of process results and returns the asset's final value. If omitted, the asset materializes as the raw list of process results. |
| `resources` | `Dict[str, str]` | — | Shared connections for the callables: {argument: resource key}, e.g. {slack: slack_resource}. Each of the discover, process and collect functions gets the ones it has a parameter for, as the resource object, so they need… _(full docs in schema.json + component README)_ |
| `mapping_key_field` | `str` | — | If items are dicts, use this field as the DynamicOutput mapping_key so per-item retries are stable across runs. None → the loop index is used (stable within a run, not across). |
| `max_concurrent_tag_value` | `str` | — | If set, applies `dagster/concurrency_key=<value>` to the process op so an instance-level concurrency limit governs fan-out parallelism. |
| `pool` | `str` | — | Dagster's native named concurrency pool for the per-item process op (a fixed number of slots shared by every op using the same pool name). The slot count is deployment configuration (`dagster instance concurrency set <po… _(full docs in schema.json + component README)_ |
| `item_arg` | `str` | — | Pass each item to the process callable as this keyword argument instead of as the first positional argument, e.g. 'guest' calls process(guest=item, **process_kwargs). |
| `fail_on_empty` | `bool` | `false` | Fail the graph if discover returns no items. |
| `skip_on_empty` | `bool` | `false` | When the items list is empty, skip instead of materializing an empty result. No process steps and no collect step run, the asset is not materialized (Dagster's skipped state), and downstream assets are skipped too. Defau… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Related components

- [`dynamic_fanout_job`](../../../jobs/dynamic_fanout_job) — the job-lineage sibling (same runtime shape, produces a `@dg.job` instead of an asset).
- [`llm_multi_path_router`](../../ai/llm_multi_path_router) — domain-specific router agent that uses the same fan-out pattern internally when in `fanout_mode`.

## Migrating from Airflow

- `.expand()` → this component; `a.concat(b, c)` → `items_from_assets`; Airflow's skip of mapped tasks on an empty list → `skip_on_empty: true`.

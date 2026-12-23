# RuntimePartitionAsset

An asset whose partition key is chosen **while it runs**, not before — Airflow 3.3's
`PartitionedAtRuntime` (`outlet_events[self].add_partitions(key)`), verified against
Airflow's own official `example_asset_partition` example DAG source before building
anything.

## Why this needs a different shape than every other partitioned asset in this repo

Dagster requires a partitioned step's partition key to be known **before** the run starts
— the execution plan is built knowing which partition is targeted, and the `dagster/partition`
run tag must match an already-registered key. There is no way for a normal partitioned
`@dg.asset` to decide its own key mid-compute.

Confirmed live, not guessed, the real mechanism that works instead: the **executing step is
unpartitioned** (so Dagster imposes no pre-known-key requirement on it), and once it has
decided the key, it:

1. Registers it via `instance.add_dynamic_partitions(...)` if new.
2. Reports the materialization for a **separate, catalog-facing `AssetSpec`** — partitioned
   with that same `DynamicPartitionsDefinition`, with no compute op of its own — via
   `instance.report_runless_asset_event(AssetMaterialization(partition=key))`.

Same "observed, not computed" shape this repo's own `external_assets/` category already uses
for a different reason (watching an external system) — here it's used to get around Dagster's
own partition-key-known-ahead-of-time constraint.

## `key_source` — where the key comes from

```yaml
type: dagster_community_components.RuntimePartitionAssetComponent
attributes:
  asset_key: regional/region_stats
  dynamic_partitions_name: regions_rt
  callable_path: "myproject.ingestion:ingest_region"
  key_source: callable_return
```

- **`callable_return`** (default) — Airflow's "the task computes the key as it runs" case.
  The callable returns a `(key, payload)` 2-tuple. To record **several keys in one run**
  (Airflow calling `outlet_events[asset].add_partitions(...)` more than once), return one of:
  - a list of keys -- `["us|2026-06-14T03:00:00", "eu|2026-06-14T03:00:00"]` (no payload);
  - a `{key: payload}` dict -- each key gets its own payload;
  - a `(list_of_keys, payload)` tuple -- every key gets the same payload.

  Each key is registered on `dynamic_partitions_name` if it's new (one call for all new keys)
  and gets its own materialization of `asset_key`. An empty list records nothing (with a
  warning). The runner's own materialization lists them in `chosen_partition_keys`
  (`chosen_partition_key` is still set when there is exactly one).
- **`run_tag`** — Airflow's "triggered externally with a region code" case. The key comes
  from a run tag (`key_run_tag`) set by whoever launches the run; the callable is called
  normally and its return value is the payload.
- **`run_config`** — same calling convention as `run_tag`, but the key comes from an op
  config field (`key_config_field`) instead. The field may hold a list of keys to record
  several partitions in one run.

```python
# Airflow: ingest_regional_sales -- one composite region|timestamp partition per region
# (or keep Airflow's own body: see `outlet_events` below)
def ingest_sales():
    timestamp = "2026-06-14T03:00:00"
    return [f"{region}|{timestamp}" for region in ("us", "eu", "apac")]
```

## `outlet_events` — Airflow task bodies unchanged

A callable that declares an `outlet_events` parameter (or takes `**kwargs`) receives Airflow's
`outlet_events` mapping, so a copied Airflow 3 task runs with no adapter:

```python
# Airflow's example_asset_partition `ingest_sales`, copied unchanged
def ingest_sales(*, outlet_events=None):
    timestamp = "2026-06-14T03:00:00"
    for region in ("us", "eu", "apac"):
        outlet_events[regional_sales].add_partitions(f"{region}|{timestamp}")
```

This component reports one asset, so `outlet_events[...]` indexed with any Airflow `Asset` /
`Dataset` (or a plain string) addresses `asset_key`:

- **`.add_partitions(key)`** (also a list of keys, or several arguments) records partition keys
  chosen at run time; `.partition_keys` reads them back, and assigning a list to it replaces them.
  With `key_source: callable_return`, keys added this way are the run's keys (in order, duplicates
  collapsed) and the callable's return value -- Airflow's XCom, often `None` -- becomes each key's
  payload; when none are added, the return value picks the keys as above. With `run_tag` /
  `run_config`, added keys are recorded on top of the tag's / config's key(s).
- **`.extra`** (assign a dict, or set keys) becomes metadata on every partition materialization
  reported this run, next to `runtime_partition_key` and `value` -- Airflow's asset event `extra`.
  If the run reports no partition, `.extra` lands on the runner's own materialization instead.

## Two assets, on purpose

This component emits **two** `AssetsDefinition`/`AssetSpec` entries:

- `asset_key` — the catalog-facing asset, dynamically partitioned by `dynamic_partitions_name`.
  Has no compute op; its materialization history is entirely reported, one event per chosen key.
- `executor_asset_key` (defaults to `<asset_key>_runner`) — the real, unpartitioned asset
  that actually runs `callable_path`. This is the one you depend on / schedule / sensor-trigger.

```yaml
attributes:
  asset_key: regional/region_stats
  executor_asset_key: regional/region_stats_runner   # optional, shown here as the default shape
```

## Consumers

Depend on `asset_key` (the dynamically-partitioned one) the same way you'd depend on any
`DynamicPartitionsDefinition`-backed asset. For the Airflow consumer-mapping cases (identity,
an allow-list of keys, or a composite `"part1|part2"` key split with a mapping per segment),
see [`partition_window_sensor`](https://dagster-component-ui.vercel.app/c/partition_window_sensor).

## Concurrency, retries, and timeouts

- `pool` — Dagster's native named concurrency pool, applied to the executing asset.
- `retry_policy_max_retries`/`retry_policy_delay_seconds`/`retry_policy_backoff` — a
  `RetryPolicy` for the executing asset's own step.
- `timeout_seconds` — bounds how long the executing step waits for the callable, via a
  background-thread wrapper. The callable may continue running past the deadline (Python
  threads can't be forcibly killed); this bounds the step's wait, not the call itself.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_key` | `str` | The catalog-facing asset key (slash-delimited) that ends up partitioned by `dynamic_partitions_name`. Has no compute op of its own -- materializations are reported for it, not produced by it directly. |
| `dynamic_partitions_name` | `str` | Name for the DynamicPartitionsDefinition backing `asset_key`. Register once per logical partition set -- share this name across producers/consumers of the same runtime-chosen keys. |
| `callable_path` | `str` | 'module.path:function_name', the real compute. Return shape depends on `key_source` -- see that field's description. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `timeout_seconds` | `float` | — | Fail the executing asset's step if the callable hasn't returned after this many seconds. Enforced via a background-thread wrapper -- the callable may continue running past the deadline (Python threads can't be forcibly k… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `deps` | `List[str]` | — | Lineage-only upstream asset keys for the executing asset -- no value loaded (use `inputs` to load a value). |
| `group_name` | `str` | `"infrastructure"` | Dagster asset group name (applied to both the executor and the catalog-facing asset). |
| `description` | `str` | — | Asset description (applied to the catalog-facing asset). |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional tags applied to the catalog-facing asset in the Dagster catalog: a mapping ({team: data}; non-string values become strings), or a list of 'key=value' / 'key:value' strings, or bare 'key' strings (a tag with an… _(full docs in schema.json + component README)_ |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on the executing asset's own step if it fails. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own BashOperator default), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `executor_asset_key` | `str` | — | Key (slash-delimited) for the real, unpartitioned executing asset that runs the callable. Defaults to '<asset_key>_runner'. Keep distinct from `asset_key` -- Dagster doesn't allow one AssetsDefinition to be both the unpa… _(full docs in schema.json + component README)_ |
| `key_source` | `Literal['run_tag', 'run_config', 'callable_return']` | `"callable_return"` | Where the chosen partition key comes from. 'run_tag': read from a run tag (`key_run_tag`) set by whoever triggers the run -- Airflow's 'triggered externally with a region code' case; the callable is called as normal and… _(full docs in schema.json + component README)_ |
| `key_run_tag` | `str` | — | key_source='run_tag' only (required then): the run tag name holding the chosen key. |
| `key_config_field` | `str` | — | key_source='run_config' only (required then): the op config field name holding the chosen key. |
| `args` | `List[Any]` | — | Static positional arguments passed to the callable. |
| `kwargs` | `Dict[str, Any]` | — | Static keyword arguments passed to the callable. |
| `inputs` | `Dict[str, str]` | — | {name: upstream_asset_key}. Each entry's value is loaded via the IO manager and bound to a parameter of that name if the callable's signature declares one (TaskFlow-style) -- same shape as python_callable_asset's `inputs`. |
| `report_value_as_metadata` | `bool` | `true` | If true, the callable's returned payload is recorded as `value` metadata on the reported materialization (via dg.MetadataValue.text/json as appropriate) -- best-effort; non-JSON-serializable payloads are stringified. Set… _(full docs in schema.json + component README)_ |
| `pool` | `str` | — | Dagster's native named concurrency pool (e.g. Airflow's `pool` -- a fixed number of slots shared across every asset/op using the same pool name). The pool's own slot count is configured at the deployment level (dagster.y… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Requirements

```
dagster
```

No third-party dependency.

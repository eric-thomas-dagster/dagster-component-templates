# Dynamic Partition Mapping Sensor

Derives a downstream `DynamicPartitionsDefinition`'s keys from one or more upstream
`DynamicPartitionsDefinition`(s) each tick -- the companion sensor half of a dynamic-to-dynamic
partition mapping.

## Why a sensor, not a `PartitionMapping`

Dagster's own `PartitionMapping` base class is explicitly not a supported extension point for
user code: its docstring states "Overriding PartitionMapping outside of Dagster is not
supported. The abstract methods of this class may change at any time." This component does not
attempt one. Instead it implements the tractable half of dynamic-to-dynamic mapping: a sensor
that reads the current upstream dynamic partition key set(s) each tick and issues
`AddDynamicPartitionsRequest`/`DeleteDynamicPartitionsRequest` for the downstream definition.

The actual key-transformation logic for `fan_out`/`rollup`/`custom` modes is inherently
business-specific (there is no generic way to know how one upstream key should expand into
several downstream keys, or how many upstream keys should roll up into one, without knowing
your own data) and must be supplied as a plain Python callable, via the same
`module.path:function_name` convention this repo's other components already use for
user-supplied logic (e.g. `wait_until_asset`'s `callable_path`). This component owns the
generic "diff the current derived set against what already exists downstream, and issue the
right add/delete requests" plumbing -- not the mapping logic itself.

## Modes

- `identity` -- downstream keys == the single upstream def's keys, verbatim.
- `product` -- downstream keys are the cross product of 2+ upstream defs' keys, joined by
  `product_separator` (Airflow's `expand(x=.., y=..)` cross-product pattern).
- `allowed_keys` -- downstream keys are the upstream def's keys filtered by a static
  `allowed_keys` list and/or a user `allowed_keys_callable_path`.
- `fan_out` -- each upstream key expands to 0+ downstream keys via `expand_callable_path`
  (`Callable[[str], Sequence[str]]`).
- `rollup` -- many upstream keys collapse (via `rollup_callable_path`,
  `Callable[[str], str]`) to fewer downstream keys (deduped) -- the fan-in/reduce side of
  dynamic mapping.
- `custom` -- `mapping_callable_path`
  (`Callable[[Sequence[Sequence[str]]], Sequence[str]]`) receives the full current key list
  per upstream def and returns the full downstream key list; the full escape hatch for
  anything the other modes don't fit.
- `segments` -- Airflow's `ProductMapper`: each upstream key is split on `segment_separator`
  (default `|`), segment *i* is mapped by `segment_mappers[i]`, and the results are re-joined.
  See [Composite keys](#composite-keys-mapping_mode-segments) below.

## Composite keys (`mapping_mode: segments`)

For composite partition keys such as `region|timestamp`, list one mapper per segment:

| Mapper | What it does to the segment |
|---|---|
| `identity` | Keeps it as is (Airflow `IdentityMapper`). |
| `start_of_hour` / `start_of_day` / `start_of_week` / `start_of_month` / `start_of_quarter` / `start_of_year` | Parses it as a timestamp (ISO-8601, or `input_format`), truncates it to the start of the period (weeks start on Monday) and formats it with Airflow's default output format: `%Y-%m-%dT%H`, `%Y-%m-%d`, `%Y-%m-%d (W%V)`, `%Y-%m`, `%Y-Q{quarter}`, `%Y` (or `output_format`). Same as Airflow's `StartOfDayMapper` etc. |
| `regex:<pattern>` | Keeps capture group 1 of the first match (or the whole match if the pattern has no group). The dict form `{type: regex, pattern: ..., replacement: '\1-\2'}` builds the result from the groups instead. |

Use the dict form to pass options, e.g. `{type: start_of_day, input_format: "%Y%m%d%H", output_format: "%Y%m%d"}`.
A key with the wrong number of segments, or a segment a mapper can't parse, is skipped with a
warning in the sensor log.

### Launching the downstream job

Set `job_name` and `upstream_asset_key` to also launch a partitioned job: on each tick, every
new materialization of `upstream_asset_key` (tracked in the sensor cursor) has its partition key
mapped, the mapped key is added to `downstream_partitions_def_name` if it's new, and one run of
`job_name` is launched per distinct mapped key, with that partition key. This is Airflow's
`PartitionedAssetTimetable(assets=..., default_partition_mapper=...)`: each upstream partition
event schedules one downstream run for the mapped key, so a later hour of the same region and day
launches that region-day's run again. Run triggering works with the per-key modes (`identity`,
`allowed_keys`, `fan_out`, `rollup`, `segments`).

By default the first evaluation (empty cursor) treats every materialization of
`upstream_asset_key` that already exists as new and launches runs for it. Set
`process_existing: false` to start from now instead: the first evaluation only records the newest
existing materialization in the cursor and launches nothing, so runs start only for
materializations that arrive after the sensor first runs (dynamic partition keys are still added
and pruned as usual).

```yaml
# Airflow: aggregate_regional_sales, scheduled on regional_sales with
# ProductMapper(IdentityMapper(), StartOfDayMapper())
type: dagster_community_components.DynamicPartitionMappingSensorComponent
attributes:
  sensor_name: aggregate_regional_sales_sensor
  upstream_partitions_def_names: [regional_sales]       # "us|2026-06-14T03:00:00", ...
  downstream_partitions_def_name: regional_sales_daily  # "us|2026-06-14", ...
  mapping_mode: segments
  segment_separator: "|"
  segment_mappers: [identity, start_of_day]
  upstream_asset_key: regional_sales
  job_name: aggregate_regional_sales                    # partitioned by regional_sales_daily
  default_status: RUNNING
```

## Pruning

By default downstream keys only ever accumulate -- a key this sensor added once stays forever,
even if its upstream key later disappears. Set `prune_stale_after_days` to opt into removing a
downstream key once it has been absent from the derived set for that many days (tracked via a
small local JSON state file at `prune_state_path`, independent of the sensor's own cursor).

## Example

```yaml
type: dagster_community_components.DynamicPartitionMappingSensorComponent
attributes:
  sensor_name: derive_region_tier_partitions
  upstream_partitions_def_names: [regions, tiers]
  downstream_partitions_def_name: region_tier_pairs
  mapping_mode: product
  product_separator: "/"
  minimum_interval_seconds: 60
  default_status: RUNNING
```

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `sensor_name` | `str` | Dagster sensor name. |
| `upstream_partitions_def_names` | `List[str]` | Names of the upstream DynamicPartitionsDefinition(s) to read each tick. Exactly one for identity/allowed_keys/fan_out/rollup/custom (custom may still list more than one -- its callable receives all of them); 2+ required for product. |
| `downstream_partitions_def_name` | `str` | Name of the downstream DynamicPartitionsDefinition this sensor adds/removes keys from. |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `job_name` | `str` | — | Optional: also launch this (partitioned) job for mapped keys. Needs `upstream_asset_key` and a per-key mapping_mode (identity / allowed_keys / fan_out / rollup / segments). Each tick, every NEW materialization of the ups… _(full docs in schema.json + component README)_ |
| `minimum_interval_seconds` | `int` | — | Minimum seconds between sensor evaluations. |
| `default_status` | `str` | `"STOPPED"` | STOPPED \| RUNNING |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `mapping_mode` | `Literal['identity', 'product', 'allowed_keys', 'fan_out', '…` | `"identity"` | identity: keys pass through unchanged. product: cross product of 2+ upstream defs. allowed_keys: filter by an allow-list. fan_out: one upstream key -> many downstream keys via expand_callable_path. rollup: many upstream… _(full docs in schema.json + component README)_ |
| `product_separator` | `str` | `"|"` | mapping_mode='product' only: join character between each upstream def's contributed key segment. |
| `allowed_keys` | `List[str]` | — | mapping_mode='allowed_keys': static allow-list. Combined (AND) with allowed_keys_callable_path if both set. |
| `allowed_keys_callable_path` | `str` | — | mapping_mode='allowed_keys': 'module.path:function_name', Callable[[str], bool] called per upstream key. |
| `expand_callable_path` | `str` | — | mapping_mode='fan_out' (required): 'module.path:function_name', Callable[[str], Sequence[str]] mapping one upstream key to 0+ downstream keys. |
| `rollup_callable_path` | `str` | — | mapping_mode='rollup' (required): 'module.path:function_name', Callable[[str], str] mapping one upstream key to its rollup (downstream) key; results are deduped. |
| `mapping_callable_path` | `str` | — | mapping_mode='custom' (required): 'module.path:function_name', Callable[[Sequence[Sequence[str]]], Sequence[str]] -- one key-list per upstream_partitions_def_names entry, in order; returns the full downstream key list. |
| `segment_separator` | `str` | `"|"` | mapping_mode='segments' only: the character that separates a composite key's segments (Airflow ProductMapper's delimiter, default '\|'). |
| `segment_mappers` | `List[Union[str, Dict[str, Any]]]` | — | mapping_mode='segments' (required): one mapper per key segment, in order (Airflow ProductMapper's child mappers). Each is 'identity'; a time truncation 'start_of_hour' \| 'start_of_day' \| 'start_of_week' (Monday) \| 'st… _(full docs in schema.json + component README)_ |
| `upstream_asset_key` | `str` | — | With `job_name` (required then): slash-delimited key of the upstream asset whose partition materializations trigger runs. Its partition keys go through the same mapping_mode as the dynamic partition keys. |
| `process_existing` | `bool` | `true` | With `job_name`: True (default): the first evaluation (empty cursor) treats every upstream materialization that already exists as new and requests runs for it. False: the first evaluation only records the newest existing materialization in the cursor and requests no runs, so runs start only for materializations after the sensor first runs. Dynamic partition keys are added (and pruned) as usual either way. |
| `prune_stale_after_days` | `int` | — | When set, downstream keys this sensor has not seen among the derived set for this many days are removed via DeleteDynamicPartitionsRequest. Unset (default): no pruning, downstream keys only ever accumulate. |
| `prune_state_path` | `str` | — | Where prune_stale_after_days persists {partition_key: last_seen} state. Defaults to './{sensor_name}_prune_state.json'. |

[//]: # (FIELDS:END)

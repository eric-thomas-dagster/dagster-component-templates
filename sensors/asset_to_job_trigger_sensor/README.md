# Asset To Job Trigger Sensor

Monitor an asset selection; fire a `RunRequest` at a named job when any matched asset gets a new materialization.

This exists for a real gap: Dagster's declarative reactivity (`deps:` + `AutomationCondition` via `post_processing`, or `define_asset_job`'s own `automation_condition`) only applies to **asset-backed** things. A job built from a bare `@dg.op` — like a component that mirrors an external system's own pre-existing job (triggering it by ID, preserving its own configuration, rather than letting Dagster decide what to run) — isn't asset-backed, and can't be made reactive either way. Reacting to an upstream event for a job-shaped target needs an explicit sensor bridging "this asset updated" → `RunRequest(job_name=...)`. This component is that sensor, built once and configured per case instead of hand-written custom code each time it comes up.

```yaml
type: dagster_community_components.AssetToJobTriggerSensorComponent
attributes:
  sensor_name: electricera_pipe_to_dbt_trigger_sensor
  monitored_selection: "group:electricera_snowpipes"
  job_name: fuel_and_trading_electricera_prod_job
  minimum_interval_seconds: 30
```

## `monitored_selection` syntax

Same selection language this repo's other bulk/selection-driven components already use (`enhanced_data_quality_checks`, `automation_condition_applicator`, `aggregate_freshness_sensor`), resolved against sibling assets in the same defs folder:

| Form | Example | Notes |
|---|---|---|
| Explicit list | `["sap/bseg", "sap/konv"]` | No discovery needed — exact keys. |
| Everything | `"*"` | All discovered sibling assets. |
| Tag | `"tag:cadence=hourly"` | |
| Group | `"group:electricera_snowpipes"` | Hierarchical groups need quotes: `'group:"marketing/*"'`. |
| Kind | `"kind:snowflake"` | |
| Boolean composition | `"group:sap_landing and tag:cadence=hourly"` | |
| Bare glob (fallback) | `"sap/*"` | Only tried if the string isn't valid selection syntax. |

## Any vs. all (`require_all`)

By default the sensor fires as soon as **any** monitored asset has a new materialization (Airflow's `Dataset1 | Dataset2` schedule). Set `require_all: true` for Airflow's `Dataset1 & Dataset2`: the sensor fires only once **every** monitored asset has materialized since the last run request. Until then each tick skips with a reason naming the assets it is still waiting on, and the assets that already updated keep counting.

## Mixed conditions (`condition`)

For Airflow dataset conditions such as `(dataset_a & dataset_b) | dataset_c`, set `condition` to the same expression over the monitored asset keys (slash-delimited, as resolved from `monitored_selection`): `&` (and), `|` (or), parentheses; `&` binds tighter than `|`.

```yaml
attributes:
  sensor_name: orders_ready_sensor
  monitored_selection: ["raw/orders", "raw/customers", "manual/override"]
  condition: "(raw/orders & raw/customers) | manual/override"
  job_name: build_orders_job
```

The sensor keeps one queue of the monitored assets that updated since the last run request. Each tick it checks the condition over that queue: if true it requests a run and starts over for every monitored asset; if not, it skips (naming what has updated so far) and keeps the queue. The expression is checked when the component loads: bad syntax, or a key that isn't one of the monitored assets, is an error. `condition` and `require_all` can't be combined.

## Partitioned jobs

When the target job is partitioned, the sensor starts one run per partition, for that partition. Materializations only count together when they are of the same partition: with `require_all: true` over two daily tables, the run for 2 January starts once both tables have 2 January (Airflow's `ExternalTaskSensor` on the same logical date). A day that misses a table keeps waiting while other days go ahead. `condition` is checked per partition too. An asset without partitions counts for every partition. If none of the monitored assets is partitioned, or the job has no such partition, the tick is skipped and says so.

## Run keys

Each run request's `run_key` names the materializations it consumes (`<sensor_name>:<storage ids>`). The run also gets the tag `trigger/asset_events`, JSON `{asset key: [storage id]}` of those materializations, so the job can read what triggered it: `task_graph_job` gives its steps that as `triggering_asset_events` / `triggering_dataset_events`. The same value is still written under the older tag name `airflow/triggering_asset_events` for compatibility, and `task_graph_job` reads either. Before, the key came from the cursor as it was before the tick, so the first run was always `<sensor_name>_None`; after a cursor reset, or a sensor recreated with the same name, that key repeated and Dagster silently dropped the run.

The sensor declares `job_name` as its target, so Dagster accepts its `RunRequest` for a job defined anywhere in the same code location (before this, ticks failed with "RunRequest for a sensor lacking a specified target" even though `dg check defs` passed).

An empty match raises a clear error naming the sensor and how many sibling assets were found, rather than silently creating a sensor that never fires.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `sensor_name` | `str` | Unique sensor name. |
| `monitored_selection` | `Union[str, List[str]]` | Asset selection to monitor: explicit key list, the Dagster selection DSL (tag:/group:/kind:/boolean composition), '*' for everything, or a bare fnmatch glob. Resolved against sibling assets in the same defs folder. |
| `job_name` | `str` | Name of the job to run via RunRequest when a monitored asset updates. |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `minimum_interval_seconds` | `int` | `30` | Minimum seconds between sensor evaluations. |
| `default_status` | `str` | `"stopped"` | 'running' or 'stopped' -- initial status of the sensor. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `require_all` | `bool` | `false` | False (default): fire when ANY monitored asset has a new materialization (Airflow `Dataset1 \| Dataset2`). True: fire only once EVERY monitored asset has a new materialization since the last run request (Airflow `Dataset… _(full docs in schema.json + component README)_ |
| `condition` | `str` | — | Mixed any/all condition over the monitored assets, like an Airflow dataset condition: monitored asset keys, slash-delimited (e.g. 'sap/bseg'), '&' (and), '\|' (or) and parentheses, e.g. '(a & b) \| c'. Assets that update… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## When to use this vs. direct `post_processing`/`AutomationCondition`

| | `post_processing` + `AutomationCondition` | `asset_to_job_trigger_sensor` |
|---|---|---|
| Target is | A real asset | A job built from a bare op (not asset-backed) |
| Mechanism | Declarative, zero custom code | A real sensor, explicit `RunRequest` |
| Good for | Any normal asset dependency | Mirroring an external system's own pre-existing job by name/ID, where you want to preserve that job's own configuration rather than letting Dagster decide what to run |

If the thing you're triggering is (or could reasonably be) an asset, prefer `post_processing`'s `deps:`/`automation_condition:` instead — it's simpler and needs no sensor at all. Reach for this component specifically when the target is job-shaped and can't be made asset-backed without losing something real (e.g. `enriched_dbt_cloud_workspace`'s `mirror_jobs: job` — asset-backing it would collapse per-model visibility down to one coarse "job ran" node).

## Sister components

- `enhanced_data_quality_checks` / `automation_condition_applicator` / `aggregate_freshness_sensor` — this repo's other selection-DSL-powered components; same resolution mechanism.

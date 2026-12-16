# Stale Partition Rerun

Change a prompt (or model, or config) and rebuild **only the affected results**.

LLM components in this library stamp every materialization with what produced it:

| Component | Metadata keys |
|---|---|
| `litellm_agent`, `litellm_batch_completion`, `checkpoint` judges, other `llm/*` emitters | `llm/prompt_version` (when `prompt_version` is set), `llm/model` |
| `agentic_pipeline` | `agentic_prompt_version`, `agentic_prompt_hash` |
| any Dagster asset | `dagster/code_version`, `dagster/data_version` (materialization tags) |

This sensor reads the latest materialization of every partition of the target asset(s),
compares the recorded value(s) with the **current** value, and requests reruns of only the
partitions that differ. Partitions that were never materialized are ignored unless
`include_missing: true`.

## How it reads the event log

One `get_latest_storage_id_by_partition` call per asset (partition -> latest materialization),
then the records are fetched in batches of 500 by storage id with
`fetch_materializations(AssetRecordsFilter(storage_ids=...))`. No query per partition.

Values are looked up in the materialization's metadata first, then in its tags, so
`dagster/code_version` and `dagster/data_version` work as `metadata_keys` too. Values are
compared as strings.

## Where the current value comes from

| `current_value_source` | Fields | Notes |
|---|---|---|
| `value` (default) | `current_value` | A scalar (one metadata key) or a mapping `{metadata key: value}` |
| `env_var` | `current_value_env_var` | A JSON object in the env var is read as a mapping |
| `file` | `current_value_file`, optional `current_value_json_key` | `.json` / `.yaml` are parsed; anything else is read as plain text. Relative paths resolve against the component's folder, then the working directory. `current_value_json_key` is a dot path (`prompts.summarize.version`) |
| `asset_code_version` | optional `current_value_asset_key` | The asset's `code_version`; unset uses each target asset's own. Pair with `metadata_keys: [dagster/code_version]` |
| `asset_data_version` | `current_value_asset_key` | Data version of that asset's latest materialization (e.g. a prompt-registry asset) |

When the source gives a mapping, each metadata key is compared with its own entry, and a
partition is stale if any key differs. A materialization that recorded nothing for a compared
key counts as stale (it predates the versioning). Set `treat_missing_metadata_as_stale: false`
to skip those.

## Modes

- **`runs`** (default): one `RunRequest` per stale partition. The run_key is
  `<sensor>|<asset>|<partition>|<fingerprint of the current value(s)>`, so each change reruns
  each partition once, and changing the value again reruns it again.
- **`backfill`**: one backfill (`RunRequest.for_asset_graph_subset`, run by Dagster's backfill
  daemon) covering every stale partition picked this tick. It needs an asset target (not
  `job_name`) and the sensor's repository. When either is missing, or the installed Dagster has
  no `for_asset_graph_subset`, the sensor logs a warning and sends one run per partition.

What runs: by default, just the stale asset for that partition. `asset_selection` runs a wider
set for the same partition (e.g. the asset plus its downstream). `job_name` runs a partitioned
job instead.

## Throttling and the cursor

`max_partitions_per_tick` (default 100) caps requests per tick across all `asset_keys`.
`order` picks which go first: `newest_first` (default) or `oldest_first`, in the partitions
definition's order (string order when the sensor can't see the definition). The cursor
remembers which partitions were already requested for the current value, so later ticks move
on to the next batch instead of picking the same in-flight partitions. A partition leaves the
cursor once its rerun lands with the new value. A rerun that fails is not retried
automatically for the same value: the run_key has already been used. Rerun it by hand, or let
it go out with the next value change.

## Filters

- `partition_range_start` / `partition_range_end`: inclusive bounds, in partitions-definition
  order when the bound is one of the asset's keys, else string comparison (fine for ISO dates).
- `materialized_within_days`: only partitions whose latest materialization is that recent.

## Dry run

`dry_run: true` requests nothing and leaves the cursor unchanged. It returns a `SkipReason`
listing the stale partitions per asset (first 100 per asset) and the current value(s). Start
with this when you turn the sensor on.

## Non-partitioned assets

A non-partitioned asset gets one `RunRequest` (no partition key) when its latest
materialization's value differs.

## Example

```yaml
type: dagster_community_components.StalePartitionRerunComponent
attributes:
  sensor_name: rerun_stale_ticket_summaries
  asset_keys: [ticket_summaries]
  metadata_keys: [llm/prompt_version, llm/model]
  current_value_source: file
  current_value_file: prompts/summarize.json   # {"llm/prompt_version": "v3", "llm/model": "gpt-4o"}
  materialized_within_days: 30
  max_partitions_per_tick: 50
  mode: backfill
  default_status: stopped
```

The sensor is created **stopped** (`default_status: stopped`). Turn it on in the UI, or set
`default_status: running`.

## Fields

| Field | Default | Description |
|---|---|---|
| `sensor_name` | required | Unique sensor name |
| `asset_keys` | required | Asset key(s) to check and rerun |
| `metadata_keys` | `[llm/prompt_version]` | Keys to compare (metadata, then tags) |
| `current_value_source` | `value` | `value` / `env_var` / `file` / `asset_code_version` / `asset_data_version` |
| `current_value` | | Literal current value or mapping |
| `current_value_env_var` | | Env var with the current value |
| `current_value_file` | | Repo file with the current value |
| `current_value_json_key` | | Dot path into the JSON/YAML file |
| `current_value_asset_key` | | Asset for code / data version sources |
| `treat_missing_metadata_as_stale` | `true` | Unversioned materializations count as stale |
| `include_missing` | `false` | Also request never-materialized partitions |
| `partition_range_start` / `partition_range_end` | | Inclusive partition bounds |
| `materialized_within_days` | | Recency filter |
| `max_partitions_per_tick` | `100` | Cap per tick |
| `order` | `newest_first` | `newest_first` / `oldest_first` |
| `mode` | `runs` | `runs` / `backfill` |
| `dry_run` | `false` | Report only |
| `job_name` | | Partitioned job to run instead of assets |
| `asset_selection` | | Assets to run per stale partition |
| `run_tags` | | Extra run / backfill tags |
| `minimum_interval_seconds` | `300` | Tick interval |
| `default_status` | `stopped` | `running` / `stopped` |

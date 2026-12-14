# dbt Command

Run one `dbt <command>` as one Dagster asset: the Airflow `BashOperator(bash_command="dbt build --select ...")` pattern. The whole invocation is a single node in the asset graph. For one Dagster asset per dbt model use `enriched_dbt_project` (dagster-dbt); for dbt Cloud jobs use `dbt_cloud_trigger_job`; to call dbt from your own Python asset use `dbt_command_resource`.

```yaml
type: dagster_community_components.DbtCommandAssetComponent
attributes:
  asset_name: dbt_daily_marts
  command: build
  project_dir: /opt/dbt/analytics
  profiles_dir: /opt/dbt/profiles
  target: prod
  select: "tag:daily"
  exclude: "tag:slow"
  vars:
    run_date: "2026-12-12"
```

## What runs

`dbt <command> [<macro>] --project-dir <project_dir> [--profiles-dir ...] [--profile ...] [--target ...] [--select ...] [--exclude ...] [--selector ...] [--vars '<json>'] [--args '<json>'] [--full-refresh] [--fail-fast] [--threads N] [--target-path ...] <extra_args>`

- `command` is any dbt subcommand: `build`, `run`, `test`, `seed`, `snapshot`, `run-operation`, `source freshness`, `compile`, `docs generate`, `deps`, ... A leading `dbt` is dropped.
- `select` / `exclude` take a string (`"tag:daily +orders"`) or a list; each selector becomes its own argument.
- `vars` and, for `run-operation`, `macro_args` are mappings passed as JSON.
- `profile` passes `--profile`: the profiles.yml profile to use instead of the one `dbt_project.yml` names (for example when two projects' profile names had to be made unique).
- The working directory is `project_dir`. `env` adds environment variables (for example the `DBT_ENV_SECRET_*` names your `profiles.yml` reads with `env_var()`); use Dagster env templating for secret values.
- Default: the `dbt` CLI in a subprocess, output streamed into the Dagster log. `use_dbt_runner: true` runs dbt-core's `dbtRunner` in-process instead (dbt-core and the adapter must be installed in the code location).
- A non-zero exit code fails the asset, naming the failing nodes when run_results.json has them. `timeout_seconds` kills dbt and fails the asset.
- `dry_run: true` records the command without running it.

## Metadata

`dbt_command`, `exit_code`, `duration_seconds`, `dbt_log_tail` (last `log_tail_lines` lines). After `run`, `build`, `test`, `seed` and `snapshot`, the `run_results.json` written by this invocation adds `dbt_node_count`, `dbt_status_counts`, `dbt_elapsed_seconds` and `dbt_problems` (nodes with error, fail or warn). After `source freshness`, the same comes from `sources.json`. A stale artifact from an earlier invocation is ignored.

Not included: partitions and `{ds}`-style templating of `vars`. Pass run-specific values through `vars` with Dagster env templating, or wrap `dbt_command_resource` in your own partitioned asset.

## `template_vars` and partitions (Airflow `{{ ds }}`)

`template_vars: true` substitutes run-time values into `vars`, `macro_args`, `select`, `exclude`,
`extra_args` and `env` values -- Airflow's `dbt run --vars '{"ds": "{{ ds }}"}'` becomes:

```yaml
attributes:
  asset_name: dbt_daily_marts
  command: run
  project_dir: /opt/dbt/analytics
  partition_type: daily
  partition_start: "2026-01-01"
  template_vars: true
  vars:
    ds: "{ds}"
    run_hour: "{logical_date:%H}"
```

Write run-time values as single-brace `{name}` -- Airflow's `{{ ds }}` is `{ds}` (Dagster renders
`{{ ... }}` through Jinja when the YAML loads, so double braces are gone before the run starts). Names:
`{ds}`, `{ds_nodash}`, `{ts}`, `{ts_nodash}`, `{logical_date}`, `{data_interval_start}`,
`{data_interval_end}`, `{prev_ds}` / `{next_ds}` (+ `_nodash`), `{run_id}`, and on a partitioned run
`{partition_key}`, `{partition_date}`, `{partition_start}`, `{partition_end}`, `{partition_<dimension>}`.
Any date/time name takes a strftime format after a colon: `{ts:%H}`, `{logical_date:%Y/%m/%d}`
(Airflow's `{{ logical_date.strftime("%H") }}`). Only these names are replaced; other braces and shell
`${VAR}` are left alone. An unpartitioned run's `ds` is its schedule tick (else now, UTC) and a
`{partition_*}` name fails it. Quote a YAML value that starts with `{` (`"{ds}"`), or YAML reads it as a
mapping.

Also: `{try_number}` / `{retry_number}`, day/hour/week offsets such as `{ds:-3d}` or `{ts:-2h:%H}`, and the
run tags `template_vars/logical_date` (pin the logical date of an unpartitioned run) and
`template_vars/interval_cron` / `template_vars/interval_timezone` (Airflow 2 data interval from the
schedule's cron); see shell_command_asset's README for the full table.

The standard partition fields (`partition_type`, `partition_start`, `partition_values`,
`partition_cron_schedule`, `partition_end_offset`, `partition_timezone`, `dynamic_partition_name`,
`partition_dimensions`, `backfill_policy`) make the asset partitioned, so it can share a ds-partitioned
job with other partitioned assets; `{ds}` is then its own partition. Default: unpartitioned, and
`template_vars: false` passes everything exactly as written.

## A partitioned `DbtProjectComponent` (one asset per model)

When the dbt models should be one Dagster asset each (dagster-dbt's `DbtProjectComponent`) and still run per
day, give the assets a `partitions_def` through `post_processing` and pass the partition window to dbt in
`cli_args`. `partition_key`, `partition_key_range` and `partition_time_window` are top-level template names
there, resolved when the run starts:

```yaml
type: dagster_dbt.DbtProjectComponent
attributes:
  project: '{{ project_root }}/dbt'
  cli_args:
    - build
    - --vars
    - "{ds: '{{ partition_time_window.start.strftime(\"%Y-%m-%d\") }}', ds_end: '{{ partition_time_window.end.strftime(\"%Y-%m-%d\") }}'}"
  post_processing:
    assets:
      - target: "*"
        attributes:
          partitions_def:
            type: daily
            start_date: "2026-01-01"
            timezone: UTC
```

A daily partition `2026-03-04` runs `dbt build --vars "{ds: '2026-03-04', ds_end: '2026-03-05'}"`; a backfill of a
range in one run gets the whole window. Read the vars in the models as `{{ var('ds') }}`. The partition names are
`None` on an unpartitioned run, so keep every asset of that component partitioned (narrow `target` and split
unpartitioned models into a second `DbtProjectComponent`, using its `select`). This component
(`dbt_command_asset`) does the same for a single dbt invocation with `partition_type` and `template_vars: true`
(above).

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)


### depends_on_past

`depends_on_past: true` is Airflow's `depends_on_past` on a time-partitioned asset: the asset
depends on its own previous partition (`TimeWindowPartitionMapping(-1, -1)`), so a backfill runs the
partitions in order, and a partition whose previous partition is not materialized fails before doing
any work. The definition's first partition goes ahead. Static, dynamic and multi partitions are
rejected when the definitions load.

```yaml
partition_type: daily
partition_start: "2026-01-01"
depends_on_past: true
```

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Dagster asset key for the dbt invocation. |
| `project_dir` | `str` | Path to the dbt project (the folder with dbt_project.yml). Also the working directory. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `timeout_seconds` | `float` | — | Kill the dbt process and fail the asset after this many seconds (subprocess mode). |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"dbt"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys this dbt run waits for (e.g. the load that fills its sources). |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog (default ['dbt']). |
| `backfill_policy` | `str` | — | Backfill execution strategy for a partitioned asset: 'single_run' (a whole backfill range in one run; {partition_key} is then the comma-joined keys and {ds} / {data_interval_start} / {data_interval_end} span the range) o… _(full docs in schema.json + component README)_ |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None for unpartitioned (default). Partitioning this asset lets it share a partitioned job (e.g. a ds-partitioned Airflow DA… _(full docs in schema.json + component README)_ |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `target` | `str` | — | dbt target (profiles.yml output) to use, e.g. 'prod'. |

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `select` | `Union[str, List[str]]` | — | --select: a node selection, e.g. 'tag:daily +orders' or a list of selectors. |
| `selector` | `str` | — | --selector: a named selector from selectors.yml. |
| `target_path` | `str` | — | --target-path: where dbt writes artifacts (default 'target' inside project_dir). run_results.json is read from here. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `command` | `str` | `"build"` | dbt subcommand: build, run, test, seed, snapshot, run-operation, 'source freshness', compile, 'docs generate', deps, ... Multi-word subcommands are written with a space. |
| `profiles_dir` | `str` | — | Folder holding profiles.yml (dbt's default: the project folder, then ~/.dbt). |
| `profile` | `str` | — | --profile: the profiles.yml profile to use instead of the one dbt_project.yml names. |
| `exclude` | `Union[str, List[str]]` | — | --exclude: nodes to leave out, e.g. 'tag:slow' or a list. |
| `vars` | `Dict[str, Any]` | — | --vars: project variables as a mapping, passed as JSON. |
| `macro` | `str` | — | For command 'run-operation': the macro name. |
| `macro_args` | `Dict[str, Any]` | — | For command 'run-operation': the macro's --args as a mapping, passed as JSON. |
| `full_refresh` | `bool` | `false` | Add --full-refresh (rebuild incremental models and seeds from scratch). |
| `fail_fast` | `bool` | `false` | Add --fail-fast (stop at the first failure). |
| `threads` | `int` | — | --threads: number of concurrent dbt threads (default: the profile's). |
| `extra_args` | `List[str]` | — | Extra CLI arguments appended as-is, e.g. ['--warn-error', '--no-partial-parse']. |
| `env` | `Dict[str, str]` | — | Extra environment variables for dbt (e.g. DBT_ENV_SECRET_* names that profiles.yml reads with env_var()). Use Dagster env templating for secret values. |
| `dbt_executable` | `str` | `"dbt"` | dbt executable (name on PATH or full path) for subprocess mode. |
| `use_dbt_runner` | `bool` | `false` | Run dbt in-process through dbt-core's dbtRunner instead of a subprocess (needs dbt-core and the adapter installed in the code location). |
| `parse_run_results` | `bool` | `true` | Summarise target/run_results.json (or sources.json for 'source freshness') into metadata. |
| `log_tail_lines` | `int` | `200` | How many trailing output lines to keep in the dbt_log_tail metadata (and in the failure message). |
| `dry_run` | `bool` | `false` | Log and record the dbt command without running it. |
| `template_vars` | `bool` | `false` | Opt-in: substitute run-time values written as `{name}` into vars, macro_args, select, exclude, extra_args and env values when the run starts: {partition_key}, {partition_date}, {partition_start}, {partition_end}, {partit… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `pool` | `str` | — | Dagster's native named concurrency pool (slots configured at the deployment level). |

[//]: # (FIELDS:END)

## Requirements

```
dagster
```

plus the dbt CLI and your adapter (e.g. `pip install dbt-core dbt-snowflake`) in the code location's environment.

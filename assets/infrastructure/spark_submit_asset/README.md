# Spark Submit

Run `spark-submit` as a Dagster asset, for a Spark cluster reached through a local Spark install (YARN, a standalone `spark://` master, a `k8s://` master URL or `local[*]`). To call spark-submit from your own Python asset use `spark_submit_resource`; for Livy use `spark_livy_batch_asset`; for Dataproc use `dataproc_job_asset`.

```yaml
type: dagster_community_components.SparkSubmitAssetComponent
attributes:
  asset_name: daily_sessions_spark
  application: /opt/jobs/sessions.py
  master: yarn
  deploy_mode: cluster
  conf:
    spark.executor.memory: 4g
  packages: [org.apache.spark:spark-avro_2.12:3.5.1]
  application_args: ["--date", "2026-12-12"]
```

## What runs

`spark-submit --master ... --deploy-mode ... --class ... --name ... <sizing> --packages a,b --jars ... --py-files ... --files ... --archives ... --conf k=v ... <extra_args> <application> <application_args>`

- `conf` entries become one `--conf key=value` each. List fields (`packages`, `jars`, `py_files`, `files`, `archives`, `repositories`, `exclude_packages`) are comma-joined; a comma-separated string works too.
- `master_env_var` reads the master URL from an env var when `master` is unset.
- `spark_home` runs `$SPARK_HOME/bin/spark-submit` and exports `SPARK_HOME`; `spark_submit_binary` names another executable. `env` adds environment variables (`HADOOP_CONF_DIR`, `PYSPARK_PYTHON`, `JAVA_HOME`, ...).
- Kerberos: `principal` + `keytab`, or `proxy_user` (not both).
- Output is streamed into the Dagster log. A non-zero exit code (other than `success_exit_codes`) fails the asset; `timeout_seconds` kills spark-submit and fails it.
- In standalone `deploy_mode: cluster`, spark-submit returns once the driver is accepted; this asset does not poll the driver afterwards (`spark_submit_resource` has `wait_for_cluster_completion` for that). YARN and Kubernetes cluster mode wait for the application by default.
- `dry_run: true` records the command without running it.

Metadata: `spark_submit_command` (with `--conf` values whose key contains password, secret, token or credential masked), `master`, `exit_code`, `duration_seconds`, `spark_log_tail`.

Not included: partitions and `{ds}`-style templating of `application_args`.

## `template_vars` and partitions

`template_vars: true` substitutes run-time values into `application`, `application_args`, `conf` values,
`env` values, `name` and `extra_args`:

```yaml
attributes:
  asset_name: hourly_sessions_spark
  application: /opt/jobs/sessions.py
  master: yarn
  partition_type: hourly
  partition_start: "2026-01-01-00:00"
  template_vars: true
  application_args: ["--date", "{ds}", "--hour", "{ts:%H}", "--out", "s3a://lake/sessions/{logical_date:%Y/%m/%d/%H}"]
  conf:
    spark.app.run_id: "{run_id}"
```

Write run-time values as single-brace `{name}` -- `{ds}`, not `{{ ds }}` (Dagster renders
`{{ ... }}` through Jinja when the YAML loads, so double braces are gone before the run starts). Names:
`{ds}`, `{ds_nodash}`, `{ts}`, `{ts_nodash}`, `{logical_date}`, `{data_interval_start}`,
`{data_interval_end}`, `{prev_ds}` / `{next_ds}` (+ `_nodash`), `{run_id}`, and on a partitioned run
`{partition_key}`, `{partition_date}`, `{partition_start}`, `{partition_end}`, `{partition_<dimension>}`.
Any date/time name takes a strftime format after a colon: `{ts:%H}`, `{logical_date:%Y/%m/%d}`
(any strftime pattern). Only these names are replaced; other braces and shell
`${VAR}` are left alone. An unpartitioned run's `ds` is its schedule tick (else now, UTC) and a
`{partition_*}` name fails it. Quote a YAML value that starts with `{` (`"{ds}"`), or YAML reads it as a
mapping.

Also: `{try_number}` / `{retry_number}`, day/hour/week offsets such as `{ds:-3d}` or `{ts:-2h:%H}`, and the
run tags `template_vars/logical_date` (pin the logical date of an unpartitioned run) and
`template_vars/interval_cron` / `template_vars/interval_timezone` (a data interval from the
schedule's cron); see shell_command_asset's README for the full table.

The standard partition fields (`partition_type`, `partition_start`, `partition_values`,
`partition_cron_schedule`, `partition_end_offset`, `partition_timezone`, `dynamic_partition_name`,
`partition_dimensions`, `backfill_policy`) make the asset partitioned, so it can share a ds-partitioned
job with other partitioned assets; `{ds}` is then its own partition. Default: unpartitioned, and
`template_vars: false` passes everything exactly as written.

## `pre_commands` / `post_commands` (Hadoop PreCommands / PostCommands)

Shell commands run through the system shell (`/bin/sh -c`; cmd on Windows) with spark-submit's env and
`working_dir`. `pre_commands` run in order before the submit (a nonzero exit fails the asset and nothing
is submitted); `post_commands` run only after spark-submit succeeded. Both are templated with
`template_vars`, and only logged under `dry_run`.

```yaml
  pre_commands: ["hdfs dfs -rm -r -f /out/sessions/{ds}"]
  post_commands: ["hdfs dfs -touchz /out/sessions/{ds}/_DONE"]
```

## Run window and freshness

`run_window`, `run_window_exclude_dates`, `run_window_only_on`, `run_window_holidays`,
`run_window_holiday_calendar` and `on_window_closed` work as on `shell_command_asset`: outside the window
the asset skips (default `skip_downstream`) or materializes with `skipped: true` (`continue`).
`freshness_max_lag_minutes` / `freshness_cron` set a freshness policy.

## `dry_run` without the master env var

A dry run renders the command even when `master_env_var` is unset: `--master` is left out, metadata
`master_unresolved` names the env var and a warning is logged. A real run still fails until it is set.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

### depends_on_past

`depends_on_past: true` (time-partitioned assets only): the asset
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
| `asset_name` | `str` | Dagster asset key for the Spark application run. |
| `application` | `str` | Application to submit: a .py file, a .jar, or an hdfs:// / s3a:// / gs:// URL to one. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `timeout_seconds` | `float` | — | Kill spark-submit and fail the asset after this many seconds. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"spark"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys this Spark job waits for. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog (default ['spark']). |
| `backfill_policy` | `str` | — | Backfill execution strategy for a partitioned asset: 'single_run' (a whole backfill range in one run; {partition_key} is then the comma-joined keys and {ds} / {data_interval_start} / {data_interval_end} span the range) o… _(full docs in schema.json + component README)_ |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None for unpartitioned (default). Partitioning this asset lets it share a partitioned job (e.g. a daily-partitioned job) wi… _(full docs in schema.json + component README)_ |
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

### Source / target

| Field | Type | Default | Description |
|---|---|---|---|
| `queue` | `str` | — | --queue: YARN queue. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `class_name` | `str` | — | --class: main class of a Java/Scala application. |
| `master` | `str` | — | --master URL: yarn, spark://host:7077, k8s://https://host:443, local[*]. |
| `master_env_var` | `str` | — | Env var holding the master URL (used when master is unset). |
| `deploy_mode` | `str` | — | --deploy-mode: 'client' or 'cluster'. |
| `name` | `str` | — | --name: Spark application name (default: Spark's own). |
| `conf` | `Dict[str, str]` | — | Spark configuration; each entry becomes --conf key=value. |
| `packages` | `List[str]` | — | --packages: Maven coordinates (groupId:artifactId:version). |
| `exclude_packages` | `List[str]` | — | --exclude-packages: groupId:artifactId entries to exclude while resolving packages. |
| `repositories` | `List[str]` | — | --repositories: extra Maven repository URLs. |
| `jars` | `List[str]` | — | --jars: jars for the driver and executor classpaths. |
| `py_files` | `List[str]` | — | --py-files: .py/.zip/.egg files for the PYTHONPATH. |
| `files` | `List[str]` | — | --files: files placed in each executor's working directory. |
| `archives` | `List[str]` | — | --archives: archives extracted into each executor's working directory. |
| `driver_memory` | `str` | — | --driver-memory, e.g. '2g'. |
| `executor_memory` | `str` | — | --executor-memory, e.g. '4g'. |
| `driver_cores` | `int` | — | --driver-cores (cluster deploy mode). |
| `executor_cores` | `int` | — | --executor-cores. |
| `num_executors` | `int` | — | --num-executors (YARN, Kubernetes). |
| `total_executor_cores` | `int` | — | --total-executor-cores (standalone, Mesos). |
| `driver_class_path` | `str` | — | --driver-class-path. |
| `properties_file` | `str` | — | --properties-file: a Spark properties file (default conf/spark-defaults.conf). |
| `principal` | `str` | — | --principal: Kerberos principal (with keytab). |
| `keytab` | `str` | — | --keytab: path to the Kerberos keytab for principal. |
| `proxy_user` | `str` | — | --proxy-user: user to impersonate (not combinable with principal/keytab). |
| `verbose` | `bool` | `false` | Add --verbose. |
| `application_args` | `List[str]` | — | Arguments passed to the application after its path. |
| `extra_args` | `List[str]` | — | Extra spark-submit options placed before the application, as-is. |
| `env` | `Dict[str, str]` | — | Extra environment variables for spark-submit (e.g. HADOOP_CONF_DIR, PYSPARK_PYTHON, JAVA_HOME). |
| `spark_home` | `str` | — | SPARK_HOME; when set (and spark_submit_binary is the default), $SPARK_HOME/bin/spark-submit is run and SPARK_HOME is exported. |
| `spark_submit_binary` | `str` | `"spark-submit"` | spark-submit executable (name on PATH or full path). |
| `working_dir` | `str` | — | Working directory for spark-submit (default: the code location's). |
| `success_exit_codes` | `List[int]` | — | Exit codes treated as success besides 0. |
| `log_tail_lines` | `int` | `200` | How many trailing output lines to keep in the spark_log_tail metadata. |
| `dry_run` | `bool` | `false` | Log and record the spark-submit command (and pre_commands / post_commands) without running anything. A master_env_var that is unset does not fail a dry run: the command is rendered without --master and metadata `master_u… _(full docs in schema.json + component README)_ |
| `template_vars` | `bool` | `false` | Opt-in: substitute run-time values written as `{name}` into application, application_args, conf values, env values, name and extra_args when the run starts: {partition_key}, {partition_date}, {partition_start}, {partitio… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `pool` | `str` | — | Dagster's native named concurrency pool (slots configured at the deployment level). |
| `pre_commands` | `List[str]` | — | Shell commands run in order before spark-submit (Control-M / Hadoop PreCommands, e.g. `hdfs dfs -rm -r -f /out/{ds}`), each through the system shell (/bin/sh -c; cmd on Windows) with the same env and working_dir as spark… _(full docs in schema.json + component README)_ |
| `post_commands` | `List[str]` | — | Shell commands run in order after spark-submit succeeded (Hadoop PostCommands); not run when spark-submit fails or times out. A nonzero exit fails the asset. Same shell, env, working_dir and templating as pre_commands. |
| `on_window_closed` | `Literal['skip_downstream', 'continue']` | `"skip_downstream"` | What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does to the assets after this one. 'skip_downstream' (default): the asset is not materialized, so Dagster skips every asset that depen… _(full docs in schema.json + component README)_ |
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of running or failing -- the command does not run, and real downstream depend… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `run_window_only_on` | `List[str]` | — | Calendar days the asset may run on at all: the date (in run_window's timezone) must match at least one entry, else the run skips (not fails). Same vocabulary as run_window_exclude_dates: 'month_start', 'month_end', 'firs… _(full docs in schema.json + component README)_ |
| `run_window_holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with run_window_holiday_calendar's dates they make 'business_day', 'first_business_day' and 'last_business_day' skip holidays, and are what the 'holi… _(full docs in schema.json + component README)_ |
| `run_window_holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## `resource_gate`: several units, several resources, shared or exclusive (opt-in)

`pool` gives a step one slot in one pool. `resource_gate` holds units of named counters and shared /
exclusive locks of a [`resource_gate_resource`](../../../resources/resource_gate_resource/README.md) for
as long as the step runs (Control-M quantitative and control resources). The step waits until everything
it asks for is free, then takes it all at once. A dry run, or a closed run window, takes nothing.

```yaml
  resource_gate:
    resource_key: resource_gate      # default; a ResourceGateResourceComponent with this key
    counters: {db_connections: 3}    # units of declared counters
    locks: {gl_ledger: exclusive}    # shared | exclusive
    timeout_seconds: 3600            # unset: wait forever; past it the step fails
```

## Requirements

```
dagster
```

plus a Spark install with `spark-submit` (no Python package needed).

## Migrating from Airflow

- `SparkSubmitOperator` → this component; the Spark connection's host → `master` or `master_env_var`; `{{ ds }}` → `{ds}` with `template_vars`; `depends_on_past` → `depends_on_past`.

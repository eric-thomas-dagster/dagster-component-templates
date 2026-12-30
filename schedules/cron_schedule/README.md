# CronSchedule

Defines a `ScheduleDefinition` + an underlying asset job that materializes the configured asset keys whenever the cron expression fires. Replaces the ad-hoc `dg launch --assets '*'` pattern with a real Dagster schedule that shows up in the UI.

Two modes — same field surface:

1. **Un-partitioned** (default): `ScheduleDefinition(job=..., cron_schedule=<your cron>)`. `cron_expression` is required.
2. **Time-partitioned** (opt-in via `partition_type` / `partition_dimensions`): `build_schedule_from_partitioned_job`. Each tick auto-targets the most-recent finished partition. `cron_expression` is optional — Dagster infers cadence from the partitions_def. When supplied, the cron is decomposed into `minute_of_hour` / `hour_of_day` / `day_of_week` / `day_of_month` args and combined with the partitions_def cadence (Dagster forbids passing a raw `cron_schedule` for time-partitioned jobs).

## Capabilities at a glance

- **Any partition shape** — daily / weekly / monthly / hourly, multi-axis, plus escape hatches for static / dynamic (rejected in partitioned mode with a helpful error).
- **Cron validated against cadence** — a daily cron paired with hourly partitions raises `ValueError` at load time instead of failing silently.
- **Non-boundary fire times in partitioned mode** — `cron_expression: "15 9 * * *"` + `partition_type: daily` produces a daily schedule that fires at 09:15 instead of the default 00:00.
- **Multi-axis partitions** — declare `partition_dimensions: [{name, type, start, ...}]` for time × static / time × dynamic combinations.
- **Calendar conditions** — `calendar_condition: last_day_of_month | last_business_day_of_month | first_business_day_of_month` (or `business_day`, `day_of_month:N`, weekdays, ...) gates a cron on a calendar boundary cron alone can't express, optionally holiday-aware via `holidays` / `holiday_calendar` (see below).
- **Run config** — `run_config` is passed with every run the schedule requests.
- **Date gates** — `start_date` (no ticks before it), `only_on_dates` (run only on listed dates) and `skip_dates` (run on every date but these).
- **Overlap control** — `if_running: allow | skip | queue` for a target job that is already running.
- **Partition from the tick** — the manually built partitioned path (any `end_date` / tags / calendar
  gate / restricted-day cron) picks the partition as of the tick's `scheduled_execution_time`, so a
  late or caught-up tick gets its own partition, not the wall clock's.

## Airflow migration: `@once`, `end_date`, `logical_date`

- **`cadence: once`** — Airflow's `@once` DAG (or a dbt-deploy-triggered single run): builds a cursor-gated sensor instead of a schedule. It fires exactly one `RunRequest` the first time it evaluates while `default_status: RUNNING`, then returns `SkipReason` forever after. Mutually exclusive with `cron_expression`, partitioning, `end_date`, and `add_logical_date_tag` (none of those apply to a one-shot trigger).
- **`end_date`** — Airflow's DAG `end_date`. Un-partitioned: the schedule stops firing once `scheduled_execution_time` reaches this date. Partitioned: also passed straight through to the partitions_def's own `end_date`, so no partition past it is ever offered. In the partitioned path, setting `end_date` (or `add_logical_date_tag`) requires `cron_expression` to be set explicitly too — the auto-inferred cron used when neither is set doesn't apply to this manually-resolved path.
- **`add_logical_date_tag`** — tags each run with `logical_date`, matching Airflow's run-identifying timestamp: the partition window's start (Airflow's own definition — `logical_date` = start of the data interval) in partitioned mode, or the scheduled trigger time in un-partitioned mode.

```yaml
# Run once, right after this code location deploys (if default_status: RUNNING)
attributes:
  schedule_name: run_dbt_models_once
  asset_keys: ["dbt/models"]
  cadence: once
  default_status: RUNNING
```

```yaml
# Daily, tagged with logical_date, stopping after a known cutover date
attributes:
  schedule_name: legacy_ingest
  asset_keys: ["raw/legacy_orders"]
  cron_expression: "0 6 * * *"
  add_logical_date_tag: true
  end_date: "2026-06-01"
```

## `calendar_condition`: last day of month, business-day boundaries

Plain cron can't express "the actual last day of the month" (28-31, varies) or a business-day
boundary at all — only a fixed day-of-month number. `calendar_condition` closes that gap: set
`cron_expression` to fire on every CANDIDATE day near the boundary, and `calendar_condition` gates
every tick down to the one true match, skipping the rest.

```yaml
# Replaces a hand-written schedule that fires on 0 23 28-31 * * and then has to work out,
# inside the job itself, whether tomorrow is actually the 1st of the month.
attributes:
  schedule_name: month_end_close
  asset_keys: ["finance/month_end_journal"]
  cron_expression: "0 23 28-31 * *"
  calendar_condition: last_day_of_month
```

The original three conditions are `last_day_of_month`, `last_business_day_of_month` and
`first_business_day_of_month`. Pair the last two with a cron day-of-month range like `28-31` / `1-3`
so every month's real candidate dates are covered. `calendar_condition` also accepts the same
calendar rules as the run-window assets' `run_window_only_on`: `month_start`, `month_end`,
`first_business_day`, `last_business_day`, `business_day` (Mon-Fri and not a holiday), `weekend`,
`holiday`, a weekday `mon`..`sun`, or `day_of_month:N` (1..31; negative counts from the month end,
`-1` = last day, so `day_of_month:-2` is 2026-02-27). An unknown name fails at load time and the
error lists the supported rules.
Only valid with `cadence: scheduled`; in the partitioned path it requires `cron_expression` to be
set explicitly, same as `end_date`/`add_logical_date_tag` above.

### Holidays: `holidays` / `holiday_calendar`

With no holidays, "business day" means Mon-Fri, exactly as before. Set `holidays` (ISO dates)
and/or `holiday_calendar` (an ISO country code with an optional subdivision such as `US`, `DE-BY` or
`GB-ENG`, or a market such as `NYSE`, via the optional `holidays` package: `pip install holidays`).
The business-day conditions then skip those dates, and `holiday` matches them. Both fields require
`calendar_condition`.

**Widen the candidate cron when you use holidays.** A holiday can push the real business day further
from the month boundary than a weekend can, so use `26-31` for the last business day and `1-5` for the
first:

```yaml
attributes:
  schedule_name: month_end_close
  asset_keys: ["finance/month_end_journal"]
  cron_expression: "0 23 26-31 * *"
  execution_timezone: Europe/Berlin
  calendar_condition: last_business_day_of_month
  holidays: ["2026-12-31"]        # Dec 2026 then closes on the 30th
  holiday_calendar: "DE-BY"       # plus Bavarian public holidays
```

A missing `holidays` package or an unknown calendar code fails at load time. At tick time, a calendar
that can't be loaded falls back to the `holidays` list and never fails the tick.

## `move_to_business_day`: the 15th, or the next working day

`calendar_condition` names the day; `move_to_business_day: next` (or `previous`) moves it when it is a
weekend day or one of the holidays. Let the cron fire every day, since the day can move into the next
(or previous) month:

```yaml
attributes:
  schedule_name: pay_suppliers
  asset_keys: ["finance/supplier_payments"]
  cron_expression: "0 2 * * *"
  calendar_condition: "day_of_month:15"
  move_to_business_day: next        # Saturday the 15th: runs on Monday the 17th
  holidays: ["2026-12-25"]
```

It works with `day_of_month:N`, `month_start`, `month_end` and the weekdays. To skip the run instead of
moving it, use a cron for the day (`0 2 15 * *`) with `calendar_condition: business_day`.

## `start_date` / `only_on_dates` / `skip_dates`

```yaml
type: dagster_community_components.CronScheduleComponent
attributes:
  schedule_name: month_days_job
  cron_expression: "0 6 * * *"
  asset_keys: [gl_extract]
  start_date: "2026-03-01"                       # no ticks before it
  only_on_dates: ["2026-03-02", "2026-03-16"]    # a named calendar's run dates
```

Both gate each tick on its own `scheduled_execution_time` (the date in `execution_timezone`). The
cron still has to fire on the listed days; `only_on_dates` and `calendar_condition` combine (both
must match). Neither changes `partition_start`.

`skip_dates` is the opposite: the cron's days except the listed ones, e.g. `skip_dates: ["2026-12-25", "2027-01-01"]`.

## `if_running`: overlapping runs

`allow` (default) launches every tick. `skip` skips the tick while the target job (this component's
job, or `existing_job_name`) has a run that is not started, queued, starting or started. `queue`
launches the run tagged `if_running/job: <job name>`; add a run-queue limit on that tag to the
instance (`dagster.yaml`; a component can't set it) so runs of one job wait for each other:

```yaml
run_queue:
  tag_concurrency_limits:
    - key: "if_running/job"
      value:
        applyLimitPerUniqueValue: true
      limit: 1
```

## `run_config`

`run_config` is passed as Dagster run config with every run the schedule requests, and with the
`cadence: once` sensor's single run:

```yaml
attributes:
  schedule_name: nightly_full_refresh
  asset_keys: ["orders"]
  cron_expression: "0 2 * * *"
  run_config:
    ops:
      orders:
        config: {mode: full}
```

In the partitioned path, `run_config` requires `cron_expression` (like `end_date`), because the run
config is attached by a per-tick execution function.

## Airflow `CronPartitionTimetable` / `PartitionedAssetTimetable` → Dagster mapping

Verified against Airflow's real classes (`airflow.sdk`), not guessed — fetched directly
from the official rendered source of Airflow's own `example_asset_partition` example DAG
(not blog posts or PR threads). **Version correction from an earlier pass of this doc:**
`CronPartitionTimetable` is real as of Airflow 3.2.0. The richer mapper/window vocabulary
below (`RollupMapper`, `FanOutMapper`, `FixedKeyMapper`, the window classes, `WaitForAll`,
`MinimumCount`) is Airflow **3.3.0**, not 3.2 — an earlier pass of this section
misattributed it.

**Producer side — `CronPartitionTimetable(cron, timezone=..., run_offset=None,
key_format='%Y-%m-%dT%H:%M:%S')`**: a DAG/asset's partition key is the cron-fired run's
timestamp. Maps to `partition_type: cron` (`TimeWindowPartitionsDefinition`) on this
repo's own schedule and asset components. One real gap closed from the earlier pass:
`key_format` (an strftime/strptime string) must actually match Dagster's own `fmt=` for
the partition keys to line up across the two systems — it's not just "turn on cron mode,"
check that the two format strings agree.

**Consumer side — `PartitionedAssetTimetable(assets=..., default_partition_mapper=... |
partition_mapper_config={asset: mapper})`**: triggers when upstream partitioned asset(s)
update, translating the upstream partition key into this DAG's own key space via a
*mapper*. Confirmed directly from the example DAG's real constructor calls:

| Airflow mapper/window | Dagster equivalent |
|---|---|
| `IdentityMapper` (default passthrough) | No mapping needed — same partitions_def on both sides. |
| `StartOfHourMapper` / `StartOfDayMapper` / `StartOfWeekMapper` / `StartOfMonthMapper` / `StartOfYearMapper` (coarsen time granularity) | Nothing to build — `TimeWindowPartitionMapping` already infers this automatically from the two sides' own partitions_defs. |
| `AllowedKeyMapper([...])` (static allow-list, not time-based) | `StaticPartitionsDefinition` membership — equivalent to this repo's `partition_type: static`. |
| `ProductMapper(a, b)` (splits a composite `"region\|timestamp"` string key, maps each half separately) | **No native Dagster primitive parses a delimited string key.** The converter needs to split the key itself and build a `partition_dimensions` multi-axis config from the parts. |
| `FixedKeyMapper("x")` (collapses every upstream key onto one fixed downstream key) | No direct `PartitionMapping` equivalent, but combined with `RollupMapper` below this is the categorical-rollup case `partition_window_sensor` covers (`window_type: segment`). |
| `RollupMapper(upstream_mapper, window, wait_policy)` + `DayWindow`/`WeekWindow`/`MonthWindow`/`SegmentWindow` + `WaitForAll`/`MinimumCount(n)` (N upstream partitions → 1 downstream run, waiting for the window to fill) | **No native Dagster primitive** — confirmed live: `AutomationCondition.all_deps_match(...)` is documented ("at least one partition of... the target's dependencies") and confirmed to require only ONE matching partition per dependency, not ALL partitions mapped by it. Use [`partition_window_sensor`](https://dagster-component-ui.vercel.app/c/partition_window_sensor) (`mode: rollup`), built for exactly this. |
| `FanOutMapper(upstream_mapper, window, max_downstream_keys \| downstream_mapper)` (1 upstream partition → N downstream runs, the inverse of Rollup) | Same gap, inverse direction — `partition_window_sensor` (`mode: fan_out`). |

Scope note: this now includes a component (`partition_window_sensor`) for the Rollup/
FanOut/window/wait-policy family — the one part of the mapping that genuinely had no
Dagster-side primitive to fall back on. Everything else above either needs zero new code
or needs converter-side string parsing (`ProductMapper`) rather than a Dagster primitive.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `schedule_name` | `str` | Unique schedule name shown in the UI. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `description` | `str` | — | Schedule description, for someone browsing the catalog (mirrors a DAG's own description). Distinct from `tags`, which are RUN tags applied to runs this schedule creates, not catalog metadata on the schedule itself. |
| `tags` | `Union[Dict[str, Any], List[str]]` | — | Tags applied to runs created by this schedule. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned. Note: only time-based types ('daily'/'weekly'/'monthly'/'hourly') work with this schedule's partitioned-job… _(full docs in schema.json + component README)_ |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). Also accepts `timezone` as a config key when partition_type is set (ro… _(full docs in schema.json + component README)_ |
| `partition_start` | `str` | — | Partition start in ISO format (e.g. '2024-01-01' or '2024-01-01-00:00' for hourly). Required for time-based types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning. Only used if you also set partition_type='multi' (and even then the schedule rejects pure static — see partition_type). |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set. |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `job_name` | `str` | — | Name of the underlying job THIS component builds internally (defaults to '<schedule_name>_job'), over asset_keys/asset_check_keys. Mutually exclusive with existing_job_name -- set this only when this component is ALSO de… _(full docs in schema.json + component README)_ |
| `default_status` | `str` | `"STOPPED"` | 'RUNNING' (live) or 'STOPPED' (dormant; user must enable). |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `cron_expression` | `str` | — | Cron expression (5 fields: m h dom mon dow). E.g. '0 9 * * *' = daily 09:00. REQUIRED when no partition fields are set; OPTIONAL in the partitioned-job path (cadence is inferred from the partitions_def). If supplied in t… _(full docs in schema.json + component README)_ |
| `asset_keys` | `List[str]` | — | Slash-separated asset keys to materialize on each tick. Set this, asset_check_keys, or both. |
| `asset_check_keys` | `List[str]` | — | Asset check keys to run on each tick, as '<asset_key>:<check_name>' (asset key segments slash-separated, e.g. 'marts/orders:row_count_check'). Runs just the check -- via Dagster's real AssetSelection.checks(...), confirm… _(full docs in schema.json + component README)_ |
| `existing_job_name` | `str` | — | Name of an EXISTING job defined by another component instance (e.g. asset_job) in the same code location, instead of this component building its own job. When set, no job is built here -- the bare name string is passed t… _(full docs in schema.json + component README)_ |
| `execution_timezone` | `str` | — | IANA timezone for cron evaluation, e.g. 'America/Los_Angeles'. Applied in the un-partitioned path (Dagster falls back to UTC when None). Silently IGNORED in the partitioned path — Dagster's build_schedule_from_partitione… _(full docs in schema.json + component README)_ |
| `timezone` | `str` | — | Cross-component config key (see FIELD_CONVENTIONS.md's 'Timezone fields' section) routed to execution_timezone or partition_timezone depending on partition_type -- never read directly (see those two fields' own descripti… _(full docs in schema.json + component README)_ |
| `cadence` | `str` | `"scheduled"` | 'scheduled' (default): normal cron/partitioned schedule, as below. 'once': fires a single run the first time this component's sensor evaluates while RUNNING, then never fires again. Builds a sensor instead of a schedule… _(full docs in schema.json + component README)_ |
| `end_date` | `str` | — | ISO date or datetime (e.g. '2026-06-01'; a value with no timezone is assumed UTC) after which this schedule stops firing. Un-partitioned: each tick is skipped once scheduled_execution_time reaches this date. Partitioned… _(full docs in schema.json + component README)_ |
| `add_logical_date_tag` | `bool` | `false` | If true, tags each run with 'logical_date', the timestamp that identifies the run. Partitioned: the partition window's start. Un-partitioned: the scheduled trigger time. Only valid with cadence='scheduled'; requires cron… _(full docs in schema.json + component README)_ |
| `add_interval_tags` | `bool` | `false` | If true, also tags each run with 'data_interval_start' / 'data_interval_end' (ISO8601) -- the window of data this run covers, for pipelines that process 'the interval that just ended' rather than a single point in time… _(full docs in schema.json + component README)_ |
| `skip_first_tick` | `bool` | `false` | If true, the first tick this schedule ever fires for is skipped instead of launching a run -- avoids a long/expensive run firing immediately right after a fresh deploy, for a schedule whose cadence (e.g. weekly) means th… _(full docs in schema.json + component README)_ |
| `calendar_condition` | `str` | — | 'last_day_of_month' \| 'last_business_day_of_month' \| 'first_business_day_of_month', or the run_window calendar vocabulary: 'month_start', 'month_end', 'first_business_day', 'last_business_day', 'business_day', 'weekend… _(full docs in schema.json + component README)_ |
| `move_to_business_day` | `str` | — | 'next' or 'previous': when the day named by calendar_condition ('day_of_month:N', 'month_start', 'month_end' or a weekday) is a weekend day or holiday, run on the next (or previous) business day instead. Unset (default)… _(full docs in schema.json + component README)_ |
| `holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD'). Together with holiday_calendar's dates they make calendar_condition's business-day rules (last_business_day_of_month, first_business_day_of_month, business_day) skip holidays, and are wh… _(full docs in schema.json + component README)_ |
| `holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |
| `start_date` | `str` | — | ISO date or datetime (e.g. '2026-03-01'; no timezone = UTC) before which this schedule does not fire: each tick whose scheduled_execution_time is earlier is skipped. Does not change partition_start. Only valid with cadence='scheduled'. |
| `only_on_dates` | `List[str]` | — | Run only on these dates (ISO 'YYYY-MM-DD'): a tick whose date (the tick's own scheduled_execution_time, in execution_timezone) is not listed is skipped. For a named calendar of run dates. Combines with calendar_condition… _(full docs in schema.json + component README)_ |
| `skip_dates` | `List[str]` | — | Never run on these dates (ISO 'YYYY-MM-DD'): a tick whose date (the tick's own scheduled_execution_time, in execution_timezone) is listed is skipped. The opposite of only_on_dates; combines with it, with calendar_conditi… _(full docs in schema.json + component README)_ |
| `if_running` | `str` | `"allow"` | `f"What a tick does when the target job already has a run queued or in progress: 'allow' (default, today's behaviour: launch anyway), 'skip' (skip the tick, looked up in run history by job name), or 'queue' (launch, tagg… _(full docs in schema.json + component README)_ |
| `run_config` | `Dict[str, Any]` | — | Dagster run config passed with every run this schedule (or the cadence='once' sensor) requests, e.g. {ops: {my_asset: {config: {mode: full}}}} or {resources: {...}}. In the partitioned path, setting this requires cron_ex… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'). NOTE: the schedule rejects dynamic-only partitions. |

[//]: # (FIELDS:END)

## Example YAML
```yaml
type: dagster_community_components.CronScheduleComponent
attributes:
  schedule_name: nightly_etl
  cron_expression: "0 2 * * *"
  asset_keys: [orders_clean, customer_segments, daily_revenue]
  execution_timezone: America/Los_Angeles
  default_status: STOPPED
  tags:
    team: data-platform
```

### Partitioned-job mode

When any time-based partition field (`partition_type`, `partition_dimensions`) is set, the component switches from `ScheduleDefinition` to `build_schedule_from_partitioned_job`. Each tick auto-targets the most-recent finished partition — without this switch, `ScheduleDefinition` against a partitioned asset job errors with "no partition key provided" on every tick.

`cron_expression` is OPTIONAL in this mode. When omitted, Dagster fires at the natural period boundary (midnight for daily, top-of-hour for hourly). When supplied:

- It's **validated against the cadence** (`0 * * * *` fine for hourly; `0 9 * * *` for daily; `15 * * * *` for hourly-at-:15 fine; but `0 * * * *` + `daily` raises).
- The cron is **decomposed** into `minute_of_hour` / `hour_of_day` / `day_of_week` / `day_of_month` args and combined with the partitions_def cadence. Dagster forbids passing a raw `cron_schedule` for time-partitioned jobs — this component handles the decomposition transparently.
- Only **single integers** are supported in the fixed positions (e.g. `15 9 * * *` OK; `*/15 9 * * *` not — the offset args accept one value per field, not lists / ranges / steps).
- **Restricted-day crons with daily partitions** (`0 6 * * 1-5`, `30 2 1,15 * *`, a month list) are
  accepted: the schedule uses your cron as is, and each tick targets the last partition as of the
  tick (the previous day with the default `partition_end_offset: 0`; the tick's own day with
  `partition_end_offset: 1`, e.g. to partition by the day the run belongs to).

```yaml
# Hourly partitions, firing at :15 past each hour instead of :00
type: dagster_community_components.CronScheduleComponent
attributes:
  schedule_name: hourly_orders_at_15
  cron_expression: "15 * * * *"
  asset_keys: [python_hourly_orders_for_pipe, orders_to_s3]
  partition_type: hourly
  partition_start: "2026-05-26-00:00"
  default_status: RUNNING
```

```yaml
# Daily partitions, firing at 09:15 every day
type: dagster_community_components.CronScheduleComponent
attributes:
  schedule_name: daily_reports_at_915
  cron_expression: "15 9 * * *"
  asset_keys: [daily_ledger, daily_metrics]
  partition_type: daily
  partition_start: "2024-01-01"
```

`partition_type: static` and `partition_type: dynamic` raise `ValueError` in the partitioned path — `build_schedule_from_partitioned_job` needs a time-based partitions_def. For non-time partitions, use the un-partitioned schedule and select keys downstream.

### Scheduling asset checks, not just assets

`asset_keys` only ever selected assets -- there was no way to put an asset
check on its own schedule (e.g. "re-validate this data quality check every
night without re-materializing the asset"). `asset_check_keys` fixes that:
set it (as `'<asset_key>:<check_name>'` strings, asset key segments
slash-separated), `asset_keys`, or both. Confirmed directly against
Dagster's own `AssetSelection.checks(...)`: a check-only selection really
does run with zero re-materialization of the parent asset.

```yaml
# Re-run a data quality check nightly without re-materializing the (expensive) asset
type: dagster_community_components.CronScheduleComponent
attributes:
  schedule_name: nightly_orders_check
  cron_expression: "0 3 * * *"
  asset_check_keys: ["marts/orders:row_count_check"]
```

```yaml
# Materialize an asset AND run an unrelated asset's check in the same tick
type: dagster_community_components.CronScheduleComponent
attributes:
  schedule_name: nightly_both
  cron_expression: "0 2 * * *"
  asset_keys: [daily_revenue]
  asset_check_keys: ["marts/orders:freshness_check"]
```

### Targeting an EXISTING job by name (`existing_job_name`)

By default this component builds its own job internally (`define_asset_job` over
`asset_keys`/`asset_check_keys`) -- which means two component instances that both
build a job over the same asset selection (two `cron_schedule` instances, or
`cron_schedule` + [`asset_job`](../asset_job/README.md)) collide on the job's name.

`existing_job_name` fixes that: set it to the name of a job ALREADY defined by another
component instance (e.g. `asset_job`) in the same code location, and this component
builds NO job of its own. The bare name string is passed straight through to Dagster's
own `ScheduleDefinition(job_name=...)` constructor kwarg -- confirmed live against the
real `dagster` package: Dagster stores it as a by-name target and resolves it against
the repository's actual job definitions via `repository_def.get_job(job_name)` at
tick-evaluation time, not by re-defining a new job object here. That means it correctly
targets whatever job the OTHER component instance actually built, with zero name
collision.

```yaml
# asset_job instance: owns the job definition
type: dagster_community_components.AssetJobComponent
attributes:
  job_name: nightly_etl_job
  asset_keys: [orders_clean, customer_segments, daily_revenue]
```

```yaml
# cron_schedule instance: owns the schedule, references the job above by name
type: dagster_community_components.CronScheduleComponent
attributes:
  schedule_name: nightly_etl_schedule
  cron_expression: "0 2 * * *"
  existing_job_name: nightly_etl_job
  default_status: RUNNING
```

Mutually exclusive with `asset_keys`, `asset_check_keys`, and `job_name` (those all
build a NEW job; `existing_job_name` instead targets one that already exists). Not
supported with `partition_type`/`partition_dimensions` (the partitioned-job path needs
this component's own partitions_def-aware job to resolve each tick's partition window)
or `cadence: once` (which builds its own one-shot job internally).

### Timezone caveat

`execution_timezone` is honored in the un-partitioned path but **silently ignored** in the partitioned path — Dagster uses the partitions_def's own timezone (it forbids passing `execution_timezone` when a time-partitioned partitions_def is present). Set the timezone on the partitions_def if needed.

## See also

- Sister component: [`interval_schedule`](../interval_schedule/README.md) — same shape but with `every: 15m` / `every: 1h` instead of full cron expressions. Same partition surface. Use when you don't need cron's expressiveness.

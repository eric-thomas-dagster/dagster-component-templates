# SQL Asset

Runs one or more SQL statements against **any already-registered database resource that exposes
`.get_connection()`** — one component instead of a dialect-specific `<dialect>_sql_asset` per
resource type.

## Which resources this works with

Any resource in this repo whose component already provides `.get_connection()` (returning a
DBAPI connection, directly or via its own `@contextmanager`):

`postgres_resource`, `mysql_resource`, `duckdb_resource`, `databricks_sql_resource`,
`mssql_resource`, `oracle_resource`, `db2_resource`, `doris_resource`, `starburst_resource`,
`starrocks_resource`, `timescaledb_resource`, `trino_resource`, `snowflake_resource`.

### Snowflake

Point `resource_key` at a [`snowflake_resource`](../../../resources/snowflake_resource/README.md).
Session overrides are `pre_sql` statements, and `num_statements: 0` hands a multi-statement `sql`
text to the Snowflake connector, which splits it itself (quote- and comment-aware). Parameters use
the connector's `%(name)s` pyformat style.

```yaml
type: dagster_community_components.SqlAssetComponent
attributes:
  asset_key: snowflake/transforms/rollup
  resource_key: snowflake
  pre_sql:
    - USE WAREHOUSE TRANSFORM_WH
    - USE DATABASE ANALYTICS
    - USE SCHEMA MARTS
    - USE ROLE TRANSFORMER
  sql: |
    CREATE OR REPLACE TABLE daily_rollup AS SELECT ...;
    GRANT SELECT ON daily_rollup TO ROLE REPORTING;
  num_statements: 0
  kinds: [snowflake]
```

`num_statements` is the driver's own keyword: other drivers reject it, so leave it unset for them
and use `sql_statements` or `split_statements` instead.

## What's intentionally driver-dependent, not invented

- **`parameters`** bind values are passed straight to `cursor.execute(stmt, parameters)`. The
  placeholder style in your SQL (`%(name)s`, `:name`, `?`, …) is whatever your driver's DBAPI
  paramstyle is — this component doesn't translate between them.
- **Multi-statement text in one `sql` string** works for drivers that happen to support it
  (e.g. psycopg2, duckdb) and silently runs only the first statement on drivers that don't. Use
  `sql_statements` (a list, one `execute()` call per entry) when you need multiple statements to
  reliably all run, regardless of driver.
- **Session setup** (`USE ...` / `SET ...`) is written by you via `pre_sql`, in your dialect's own
  syntax (Snowflake: `USE WAREHOUSE ...`, `USE ROLE ...`) — there's no structured
  warehouse/database/schema/role field set, because that shape is Snowflake-specific, not universal.

### Opt-in: `named_parameters`

`named_parameters: true` lets you write `:name` placeholders with a dict `parameters` on every
driver: each statement is compiled through SQLAlchemy `text()` to the driver's own paramstyle
(detected from the connection's DBAPI module; set `paramstyle` if detection fails). Write a
literal colon as `\:`. Off by default -- parameters pass through as-is.

```yaml
sql: "DELETE FROM staging WHERE load_date < :cutoff"
parameters: {cutoff: "2026-01-01"}
named_parameters: true
```

## `template_vars` — the run's partition / date in the SQL

Off by default (the SQL runs exactly as written). Turn it on with a partitioned asset:

```yaml
attributes:
  asset_key: warehouse/daily_orders
  connection_string_env_var: WAREHOUSE_URL
  partition_type: daily
  partition_start: "2024-01-01"
  template_vars: true
  sql: |
    DELETE FROM daily_orders WHERE order_date = '{ds}';
    INSERT INTO daily_orders SELECT * FROM staging_orders_{ds_nodash} WHERE order_date = '{ds}'
  split_statements: true
```

With `named_parameters: true` every name is also a bind parameter -- `:ds`, `:partition_key`,
`:run_id` -- bound by the driver instead of pasted into the text. Prefer binding for values and
keep `{name}` for identifiers (table / schema names), which can't be bound. Explicit `parameters`
win over a template value of the same name.

Write run-time values as single-brace `{name}`. Dagster renders every component string through
Jinja when the YAML **loads**, so a `{{ ds }}` would already be gone (rendered to an empty
string) by the time the run starts; `{ds}` survives to run time.

| Airflow macro (when migrating) | Here | Value |
|---|---|---|
| `{{ ds }}` | `{ds}` | `YYYY-MM-DD` of the logical date (the start of the run's partition window) |
| `{{ ds_nodash }}` | `{ds_nodash}` | `YYYYMMDD` |
| `{{ ts }}` | `{ts}` | ISO logical datetime, e.g. `2026-01-03T00:00:00+00:00` |
| `{{ ts_nodash }}` | `{ts_nodash}` | `YYYYMMDDTHHMMSS` |
| `{{ logical_date }}` | `{logical_date}` | ISO logical datetime (same as `{ts}`) |
| `{{ logical_date.strftime("%H") }}`, `{{ ts \| ... }}` | `{logical_date:%H}`, `{ts:%Y/%m/%d}`, `{data_interval_end:%Y%m%d%H}` | any date/time name with a strftime format after a colon (`ds`, `ts`, `logical_date`, `data_interval_start/_end`, `prev_ds`/`next_ds`, a time-based `partition_date`/`_start`/`_end`); on a non-date value (`run_id`, a non-date partition key) the run fails |
| `{{ data_interval_start }}` / `{{ data_interval_end }}` | `{data_interval_start}` / `{data_interval_end}` | ISO datetimes of the partition window |
| `{{ prev_ds }}` / `{{ next_ds }}` (+ `_nodash`) | `{prev_ds}` / `{next_ds}` (+ `_nodash`) | the calendar day before / after `ds` |
| `{{ ti.try_number }}` | `{try_number}` / `{retry_number}` | 1-based attempt / 0-based retry of this step (Control-M `%%RUNCOUNT`-style counters) |
| `{{ macros.ds_add(ds, -3) }}` | `{ds:-3d}`, `{ds_nodash:+1w}`, `{ts:-2h:%H}` | a date/time name shifted by days (`d`), hours (`h`) or weeks (`w`), keeping the name's own layout unless a strftime format follows (`{ds:-3d:%Y%m%d}`) |
| `{{ logical_date.in_timezone('America/New_York') }}` | `{ts@America/New_York}`, `{ts@America/New_York:%Y-%m-%d}`, `{ts@America/New_York:-1d:%Y%m%d}` | the moment in that time zone, then the offset and format; for `ts`, `logical_date` and `data_interval_start` / `_end` |
| `{{ run_id }}` | `{run_id}` | the Dagster run id |
| `{{ params.x }}` / `{{ dag_run.conf }}` | — | use run config / env vars instead |
| — | `{partition_key}` | the partition key (comma-joined for a single-run backfill range) |
| — | `{partition_date}`, `{partition_start}`, `{partition_end}` | time-window date / ISO bounds |
| — | `{partition_<dimension>}` | each dimension's key of a multi-partition |

- Only these names are replaced. Other braces -- JSON, awk's `'{print $1}'`, `{anything_else}` --
  and shell expansion `${ds}` are left exactly as written (no `str.format`).
- **Unpartitioned run:** `ds`/`ts` come from the schedule tick (the run's
  `dagster/scheduled_execution_time` tag), else the current UTC time, and `data_interval_start ==
  data_interval_end`. That is the tick's own date, not the previous interval -- partition the
  asset (or use `{prev_ds}`) for previous-interval semantics. A `{partition_*}` name in an unpartitioned
  run fails the run with a clear error instead of running with an empty value.
- **Pinning the logical date / cron data intervals (unpartitioned runs):** the run tag
  `template_vars/logical_date` (ISO date or datetime) overrides the schedule tick, e.g. to rerun a past
  business date by hand. The run tags `template_vars/interval_cron` (+ `template_vars/interval_timezone`,
  default UTC) set a cron data interval: `data_interval_end` is the tick,
  `data_interval_start` the cron's previous tick, and `ds` / `ts` / `logical_date` = `data_interval_start`.
  Set them through `cron_schedule`'s `tags`, e.g. `tags: {"template_vars/interval_cron": "30 4 * * 1-5"}`.
- A partition key that isn't time-based but reads as a date (`2026-01-03`, `20260103`,
  `2026-01-03-05:00`) is used as the logical date.

## `autocommit`

`autocommit: true` turns the DBAPI connection's autocommit on before anything runs, for statements that can't run in a transaction
(`VACUUM`, `CREATE DATABASE`, `CREATE INDEX CONCURRENTLY`). Each statement commits as it runs, so a
later failure no longer rolls back earlier statements. A driver with no autocommit switch logs a
warning and runs as before. Default `false`: one transaction committed at the end (or per statement
with `commit_per_statement`), unchanged.

## `pool` / retry policy / `timeout_seconds`

Standard retry and concurrency fields:

```yaml
pool: warehouse_concurrency      # Dagster's native named concurrency pool
retry_policy_max_retries: 3      # retries transient connection failures, warehouse resume delays, etc.
retry_policy_delay_seconds: 2
retry_policy_backoff: exponential  # or 'linear'
timeout_seconds: 300             # kills the step's wait (not the query itself) past this many seconds
```

`timeout_seconds` is enforced by a background-thread wrapper, not a driver-level query timeout:
the underlying query may keep running server-side past the deadline (Python threads can't be
forcibly killed, and this doesn't cancel the query), but the Dagster step fails and moves on.

## Connecting: `resource_key` (preferred) or `connection_string_env_var`

Use `resource_key` with a registered database resource: one connection setting shared by every
component that needs it. To connect without a resource, use `connection_string_env_var` (a
SQLAlchemy URL in an env var). `connection_env_var` and `connection_env` are older names for
`connection_string_env_var`: they still load, with a deprecation warning, but new YAML should not
use them.

## `connection_string_env_var` / `dry_run` — load/preview before the connection is wired up

`resource_key` needs an already-registered Dagster resource under that key -- and because
`context.resources` access requires declaring that key in `required_resource_keys`, Dagster
itself validates it's registered when the REPOSITORY loads (`dg check defs`, `dg dev`, any code
location load), not when the asset runs. A project that hasn't wired up that resource yet can't
load at all. Two ways around this, for exactly that situation:

```yaml
# Option 1: connect directly via a SQLAlchemy URL, no Dagster resource needed at all
connection_string_env_var: ANALYTICS_DB_URL   # env var holding e.g. 'postgresql://user:pass@host/db'

# Option 2: preview the SQL with no connection attempted at all
dry_run: true
```

`connection_string_env_var` never touches Dagster's resource system -- this asset's definitions always load
cleanly regardless of whether the env var is set yet; a missing/empty env var only fails at
materialization time, with a message naming the env var. `dry_run` logs the fully-resolved SQL
(`pre_sql` + the main statement(s)) and returns without opening any connection at all -- useful
to sanity-check a chain before any resource or `connection_string_env_var` is configured. Set exactly one of
`resource_key` / `connection_string_env_var` (unless `dry_run` is `true`, which needs neither).

**The constraint `resource_key` itself can't avoid** (confirmed against Dagster's own execution
model, not assumed): an op/asset can only read `context.resources.<key>` for a key it declared in
`required_resource_keys`, and Dagster never binds an unrequired resource into `context.resources`
at run time, even if one was passed to `resources=`. A fallback resource this component might
register under the same key, to paper over a not-yet-configured project, would instead COLLIDE
with the project's real one the moment it's configured (`Definitions.merge` raises on two
different resource defs sharing a key) -- worse than today's behavior, not better. So using
`resource_key` genuinely requires that resource registered for this asset's definitions to load,
full stop; `connection_string_env_var` or `dry_run` are the ways to defer that.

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

## `run_window` — skip cleanly, don't fail, outside a time window

```yaml
run_window: "09:00-17:00 America/New_York mon,tue,wed,thu,fri"
```

Checked once per materialization, before any statement runs. Outside the window, the asset
**skips cleanly** — no SQL runs, the run succeeds, and real downstream dependents skip too,
rather than failing or blocking the DAG. A malformed spec fails open (always runs) rather than
silently blocking the SQL forever. Unset (default): always runs.

**Sharing one `run_window` across several assets** instead of repeating the same literal string
in every component instance: Dagster's own `template_vars_module` mechanism (real, built-in --
not anything new here) lets several `defs.yaml` files reference one Python-defined value by
name. Define it once:

```python
# template_vars.py (sibling to the defs.yaml files that reference it)
import dagster as dg

@dg.template_var
def business_hours() -> str:
    return "09:00-17:00 America/New_York mon,tue,wed,thu,fri"
```

then in each asset's `defs.yaml`:

```yaml
template_vars_module: .template_vars   # relative to this defs.yaml; or an absolute module path
                                        # (e.g. my_project.shared.template_vars) to share across
                                        # defs.yaml files in different directories
attributes:
  run_window: "{{ business_hours }}"   # no parens -- business_hours() already returned the string at load time
```

Changing the window means editing one function, not every asset that uses it. (Confirmed from
Dagster's own `dagster.components.component.template_vars` docstring and source directly -- not
live-tested against a running `dg` project in this environment.)

## Calendar rules: `run_window_only_on`, holidays, business days

`run_window` covers hours and weekdays. For calendar days (month-end close, "last working day",
holidays) there are three more optional fields, the same in every component that has `run_window`:

```yaml
run_window: "00:00-24:00 Europe/Berlin"   # dates are judged in this timezone
run_window_only_on: [last_business_day]   # run only on these days
run_window_exclude_dates: [holiday]       # never on these days (wins over only_on)
run_window_holidays: ["2026-12-24"]       # your own holiday dates
run_window_holiday_calendar: "DE-BY"      # public holidays (needs `pip install holidays`)
```

Rules, used in both `run_window_only_on` and `run_window_exclude_dates`:

| Rule | Matches |
|---|---|
| `month_start` / `month_end` | the 1st / the last calendar day of the month |
| `first_business_day` / `last_business_day` | first / last business day of the month |
| `business_day` | Mon-Fri and not a holiday |
| `weekend` | Sat, Sun |
| `holiday` | a date in `run_window_holidays` or `run_window_holiday_calendar` |
| `mon` .. `sun` (or `monday` .. `sunday`) | that weekday |
| `day_of_month:N` | day N (1..31); negative counts from the month end: `-1` = last day, `-2` = the day before |
| `2026-12-24` | that date (in `run_window_only_on`: only that date) |

The checks run in this order, on the date in `run_window`'s timezone: (1) if `run_window_only_on` is set,
the date must match at least one entry; (2) it must not match any `run_window_exclude_dates` entry;
(3) the usual weekday list and `HH:MM-HH:MM` window. If any check fails, the run skips (it doesn't fail).

- **Holidays.** The holiday set is `run_window_holidays` plus the dates in `run_window_holiday_calendar`.
  `run_window_holiday_calendar` takes an ISO country code with an optional subdivision (`US`, `DE-BY`,
  `GB-ENG`) or a market (`NYSE`), from the optional `holidays` package, which is imported only when the field is set.
  With no holidays, business day means Mon-Fri, exactly as before. With holidays, `business_day`,
  `first_business_day` and `last_business_day` skip them: with `run_window_holidays: ["2026-12-31"]`,
  the last business day of December 2026 is the 30th.
- **`run_window_only_on` without `run_window`.** Setting `run_window_only_on` alone implies
  `run_window: "00:00-24:00 UTC"`: the whole day, with dates judged in UTC. Set `run_window`
  explicitly (for example `"00:00-24:00 Europe/Berlin"`) to judge dates in another timezone.
  `run_window_exclude_dates` and the holiday fields on their own (no `run_window`, no `run_window_only_on`)
  are still ignored, as before.
- **Validation.** An unknown rule name, a bad `day_of_month:N`, a bad holiday date, an unknown
  calendar code, or a missing `holidays` package fails when the component loads, and the error lists the
  supported rules. At run time the window still fails open: a malformed `run_window` never blocks a run,
  and a holiday calendar that can't be loaded falls back to `run_window_holidays`.

## `on_window_closed`: what a closed run window does to the assets after this one

By default (`on_window_closed: skip_downstream`) an asset whose run window is closed (`run_window`,
`run_window_only_on`, the exclude dates or holidays) does nothing and is **not materialized**, so
Dagster skips every asset that depends on it in the same run. `on_window_closed: continue` keeps the
chain going, as RunMyJobs does when a step's time window is closed: the asset still does no work,
but it **materializes**, with metadata `skipped: true`, `skip_reason: window_closed` and `run_window`
(plus `run_window_only_on` when set), so the assets after it run.

```yaml
attributes:
  run_window: "00:00-24:00 UTC"
  run_window_only_on: [month_end]
  on_window_closed: continue
```

With `expose_rows_as_output`, the skipped materialization hands downstream assets an empty row list (`[]`).

## Freshness: `freshness_max_lag_minutes` / `freshness_cron`

Same fields as `shell_command_asset` and `task_chain_asset`. `freshness_max_lag_minutes` puts a
freshness policy on the asset (a time window of that many minutes); with `freshness_cron` as well,
the policy is a cron deadline (`FreshnessPolicy.cron(deadline_cron=freshness_cron,
lower_bound_delta=freshness_max_lag_minutes)`). Unset (default): no freshness policy.

## `continue_on_failure` and `failure_check`

Same fields and names as `shell_command_asset`. `continue_on_failure: true` makes a failure of the SQL (a statement or connection error, a timeout)
still **materialize** the asset, with metadata `failed: true` and `failure_reason`, so the assets after
it run (RunMyJobs "mark completed on error"). `failure_check: warn` declares a non-blocking asset check
`tolerated_failure` that fails with WARN severity when the latest materialization recorded such a
failure, so it shows in the UI. Defaults: `continue_on_failure: false` (a failure fails the run),
`failure_check: none`.

```yaml
attributes:
  continue_on_failure: true
  failure_check: warn
```

With `return_rows` / `expose_rows_as_output`, a tolerated failure hands downstream assets `None` (`single`) or `[]`.

## `partition_rows`: row-valued static partitions

A RunMyJobs loop over a table feeds each iteration several columns of a row. `partition_rows` lists the
rows; each row's `key` becomes one static partition, and a run of a partition substitutes
`{partition.<column>}` with that row's value in pre_sql, the main SQL, `parameters` values and `script_variables` values, whether or not `template_vars` is on (`{partition.key}` is the key). Leave
`partition_type` unset (or `static`) and `partition_values` / `partition_dimensions` unset. A run must
target exactly one partition; a column the row doesn't have fails the run.

```yaml
attributes:
  partition_rows:
    - {key: "1", region: EU, cutoff: "2026-01-01"}
    - {key: "2", region: US, cutoff: "2026-02-01"}
  sql: "DELETE FROM staging WHERE region = '{partition.region}' AND d < :cutoff"
  parameters: {cutoff: "{partition.cutoff}"}
```

## `return_rows`: rows as the asset's value

SSIS Execute SQL Task's result set. `return_rows: single` makes the first row of the **last**
statement's result set (a dict, `{column: value}`) the asset's value; `return_rows: all` makes every row
(a list of dicts) the value. The value goes through the IO manager, so a downstream asset that takes this
one as an input receives it. Metadata gets `row_count`, `columns` and `rows_preview` (the first 20 rows).
The last statement must return a result set, else the run fails; `single` with no rows gives `None`
(and a warning). A dry run, a closed window with `on_window_closed: continue` and a tolerated failure
give `None` / `[]`. Not together with `expose_rows_as_output`. Default `none`: nothing is fetched.

Run config can supply `parameters` at launch:

```yaml
ops:
  <asset op name>:
    config:
      parameters: {region: EU}   # a dict is merged over the YAML parameters; a list replaces them
```

## `script_variables`: substitution into the SQL text

`parameters` only binds values; `script_variables` rewrites the SQL text itself before it runs, like a
Control-M SQLScript's parameters or sqlplus substitution variables. Each listed name is replaced where
written as `&name`, `&&name` or `${name}` (names match case-insensitively). As in sqlplus, a `.` straight
after the name ends it and is removed (`&schema..orders` becomes `SALES.orders`). Names that aren't
listed are left alone, so a literal like `'AT&T'` is safe. Values may use the `template_vars` run tokens
(`{ds}`, `{partition_key}`, `{run_id}`, ...; rendered whether or not `template_vars` is on) and
`{partition.<column>}`. The value is inserted as-is (no quoting): it is SQL text. Applied to `pre_sql`
and the main statements, after `template_vars` and `partition_rows`.

```yaml
attributes:
  sql_file: scripts/close_month.sql      # contains: DELETE FROM &&schema..ledger WHERE period = '&period'
  script_variables:
    schema: FINANCE
    period: "{ds:%Y%m}"
```

## Dry run with a missing `sql_file`

`dry_run: true` renders the SQL without connecting. When `sql_file` doesn't exist (e.g. scripts not yet
copied from the old scheduler's agent), the dry run logs a warning and materializes with metadata
`sql_file_missing: true` and `sql_file` instead of failing. A real run still fails on a missing file.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_key` | `str` | Dagster asset key (e.g. 'warehouse/transforms/rollup'). |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Key of a registered resource that exposes .get_connection() returning a DBAPI connection (directly, or via its own @contextmanager). Matches postgres_resource, mysql_resource, duckdb_resource, databricks_sql_resource, ms… _(full docs in schema.json + component README)_ |
| `connection_string_env_var` | `str` | — | Env var holding a SQLAlchemy connection URL (e.g. 'postgresql://user:pass@host/db'), read at RUN time and connected via sqlalchemy.create_engine(url).raw_connection() -- a plain DBAPI connection, same shape resource_key'… _(full docs in schema.json + component README)_ |
| `connection_env_var` | `str` | — | Deprecated alias of `connection_string_env_var` (kept so existing YAML loads). Use `connection_string_env_var`. |
| `connection_env` | `str` | — | Deprecated alias of `connection_string_env_var` (kept so existing YAML loads). Use `connection_string_env_var`. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `num_statements` | `int` | — | Only applies to `sql`/`sql_file`: pass `num_statements=<n>` to cursor.execute() so a driver that supports it runs every ;-separated statement of the text in one call. The Snowflake connector does (0 = any number of statements; it splits the text itself, quote- and comment-aware). Other drivers reject the keyword. Invalid together with `sql_statements` or `split_statements`. Unset (default): no keyword is passed. |
| `parameters` | `Union[Dict[str, Any], List[Any]]` | — | Bind parameters applied to every statement -- a dict for named placeholders, or a list/tuple for positional ones. Placeholder style is whatever the underlying driver's DBAPI paramstyle is (e.g. pyformat %(name)s for psyc… _(full docs in schema.json + component README)_ |
| `timeout_seconds` | `float` | — | Kill the wait and fail the run if the SQL hasn't finished after this many seconds. Enforced via a background-thread wrapper -- the underlying query may continue running past the deadline (Python threads can't be forcibly… _(full docs in schema.json + component README)_ |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `backfill_policy` | `str` | — | Backfill execution strategy for a partitioned asset: 'single_run' (a whole backfill range in one run; {partition_key} is then the comma-joined keys and {ds} / {data_interval_start} / {data_interval_end} span the range) o… _(full docs in schema.json + component README)_ |
| `group_name` | `str` | `"data_warehouse"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for lineage. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog (e.g. ['postgres']). Auto-includes 'sql' if empty. |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None for unpartitioned (default). Use with template_vars to put the run's partition into the SQL, e.g. WHERE d = '{ds}'. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron'. A cron expression restricting the date axis to a custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on Dagster's TimeWindowPartitionsDefinition(cron_schedule=...). |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule. |
| `partition_end_offset` | `int` | `0` | Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition. 0 (the Dagster default) means a time-based partition set only ever holds COMPLETED windows -- e.g. a daily set never includes today… _(full docs in schema.json + component README)_ |
| `partition_timezone` | `str` | — | IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default). |
| `partition_start` | `str` | — | Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types. |
| `partition_values` | `Union[str, List[str]]` | — | Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields. |
| `partition_rows` | `List[Dict[str, Any]]` | — | Row-valued static partitions (a loop over a table): [{key: ..., <column>: <value>, ...}]. One static partition per row's `key`; a run of a partition substitutes `{partition.<column>}` with that row's value in p… _(full docs in schema.json + component README)_ |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. Useful for transient connection failures, warehouse resume delays, etc. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `dry_run` | `bool` | `false` | Log the fully-resolved SQL (pre_sql + the main statement(s)) and skip actually running it -- no resource is looked up, no SQLAlchemy engine is created, no connection is opened at all. Output metadata always includes dry_… _(full docs in schema.json + component README)_ |
| `sql` | `str` | — | SQL text, run in a single cursor.execute() call unless split_statements is set. Whether multiple ;-separated statements run in one call is otherwise driver-dependent (works for psycopg2/duckdb; most other drivers run onl… _(full docs in schema.json + component README)_ |
| `sql_file` | `str` | — | Path (relative to the Dagster process working directory) to a .sql file, read and treated the same as `sql`. Set exactly one of sql / sql_file / sql_statements. |
| `sql_statements` | `List[str]` | — | Explicit list of statements, each run as its own cursor.execute() call -- the one way to run multiple statements that works regardless of driver. Set exactly one of sql / sql_file / sql_statements. |
| `split_statements` | `bool` | `false` | Only applies to `sql`/`sql_file` (a single string, possibly containing several semicolon-separated statements). When True, splits it into individual statements with `sqlparse.split()` (string-literal/comment aware, unlik… _(full docs in schema.json + component README)_ |
| `named_parameters` | `bool` | `false` | Opt-in: write placeholders as SQLAlchemy-style ':name' whatever the driver, with `parameters` as a dict. Each statement goes through SQLAlchemy text() and is compiled to the driver's own DBAPI paramstyle (detected from t… _(full docs in schema.json + component README)_ |
| `paramstyle` | `str` | — | With named_parameters: the driver's DBAPI paramstyle ('qmark', 'numeric', 'named', 'format', 'pyformat'), for a driver whose module doesn't expose one. Unset: detected. |
| `template_vars` | `bool` | `false` | Opt-in: substitute run-time values written as `{name}` into pre_sql and the main SQL when the run starts: {partition_key}, {partition_date}, {partition_start}, {partition_end}, {partition_<dimension>}, {ds}, {ds_nodash}… _(full docs in schema.json + component README)_ |
| `autocommit` | `bool` | `false` | Turn the DBAPI connection's autocommit on before any statement runs: each statement commits as it runs -- needed for statements that can't run inside a transaction (VACUUM… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |
| `pre_sql` | `List[str]` | — | Dialect-specific statements run before the main SQL, e.g. ['SET search_path TO analytics'] (Postgres) or ['USE mydb'] (MySQL) -- write whatever your dialect needs; this component doesn't guess it for you. |
| `commit_per_statement` | `bool` | `false` | Commit after EACH statement (pre_sql and main) instead of once at the end. Use this if a later statement's failure shouldn't roll back earlier statements that already committed (the default, single final commit, treats t… _(full docs in schema.json + component README)_ |
| `fetch_last_statement_rows` | `bool` | `false` | If the LAST statement run returns rows (cursor.description is not None after it -- e.g. a closing SELECT after some setup/DDL statements), fetch them with cursor.fetchall() and include them in this asset's metadata as `l… _(full docs in schema.json + component README)_ |
| `expose_rows_as_output` | `bool` | `false` | Requires `fetch_last_statement_rows: true`. When set, the captured rows (same list-of-dicts shape as `last_statement_rows` metadata, capped at 1000 rows) are ALSO yielded as this asset's real Output value -- not just met… _(full docs in schema.json + component README)_ |
| `return_rows` | `Literal['none', 'single', 'all']` | `"none"` | Result capture (SSIS Execute SQL Task's ResultSet). 'single': the first row of the LAST statement's result set, as a dict ({column: value}), becomes this asset's value -- None when it returned no rows (logged as a warnin… _(full docs in schema.json + component README)_ |
| `script_variables` | `Dict[str, Any]` | — | Script variables substituted into the SQL TEXT (pre_sql and the main statements) before it runs -- Control-M SQLScript `Parameters` / sqlplus substitution variables, unlike `parameters`, which only binds. {name: value}… _(full docs in schema.json + component README)_ |
| `on_window_closed` | `Literal['skip_downstream', 'continue']` | `"skip_downstream"` | What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does to the assets after this one. 'skip_downstream' (default): the asset is not materialized, so Dagster skips every asset that depen… _(full docs in schema.json + component README)_ |
| `continue_on_failure` | `bool` | `false` | If True, a failing run of the SQL (a statement error, a connection error, a timeout) still materializes the asset successfully, with metadata `failed: true` and `failure_reason`, so downstream assets keep running (RunMyJ… _(full docs in schema.json + component README)_ |
| `failure_check` | `Literal['none', 'warn']` | `"none"` | 'warn': declare an asset check `tolerated_failure` on this asset that fails with WARN severity when its latest materialization recorded a failure that continue_on_failure tolerated (metadata `failed: true`), so the carri… _(full docs in schema.json + component README)_ |
| `depends_on_past` | `bool` | `false` | Run a partition only after this asset's previous partition has materialized (time-window partitions only): backfills run in order, and a partition fails before doing any work when the previous one is not materialized… _(full docs in schema.json + component README)_ |
| `pool` | `str` | — | Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name, e.g. warehouse concurrency limits). The pool's own slot count is configured… _(full docs in schema.json + component README)_ |
| `resource_gate` | `Dict[str, Any]` | — | Hold units of named counters and shared/exclusive locks of a resource_gate_resource while this step runs (Control-M quantitative and control resources: several units, several resources, shared vs exclusive -- what `pool`… _(full docs in schema.json + component README)_ |
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of running or failing -- no SQL runs, and real downstream dependents skip too… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `run_window_only_on` | `List[str]` | — | Calendar days the asset may run on at all: the date (in run_window's timezone) must match at least one entry, else the run skips (not fails). Same vocabulary as run_window_exclude_dates: 'month_start', 'month_end', 'firs… _(full docs in schema.json + component README)_ |
| `run_window_holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with run_window_holiday_calendar's dates they make 'business_day', 'first_business_day' and 'last_business_day' skip holidays, and are what the 'holi… _(full docs in schema.json + component README)_ |
| `run_window_holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.SqlAssetComponent
attributes:
  asset_key: warehouse/transforms/customer_rollup
  resource_key: analytics_postgres
  sql_statements:
    - "DELETE FROM analytics.customer_rollup WHERE updated_at < NOW() - INTERVAL '1 day'"
    - "INSERT INTO analytics.customer_rollup SELECT * FROM raw.customers WHERE updated_at >= NOW() - INTERVAL '1 day'"
  pre_sql:
    - "SET search_path TO analytics"
  group_name: data_warehouse
```

`resource_key` must point to an already-registered resource component instance, e.g. a
`postgres_resource` elsewhere in the same project.

## Requirements

```
dagster
sqlalchemy
```

`sqlalchemy` is only imported when `connection_string_env_var` is actually used. Using `resource_key`
instead needs whatever driver that resource already requires (e.g. `psycopg2-binary` for
`postgres_resource`) — not an extra dependency of this component itself.

## See also

- [`database_query`](https://dagster-component-ui.vercel.app/c/database_query) — read-only SELECT-to-DataFrame source asset (SQLAlchemy URL based)

## Migrating from Airflow

- `{{ ds }}` and other macros in SQL → `template_vars` (table above); `depends_on_past` → `depends_on_past`.

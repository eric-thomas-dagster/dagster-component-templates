# Email Send Asset Component

Send one email as a Dagster asset materialization — a mid-chain notification step (the shape of RunMyJobs' `System_Mail_Send`: To, Subject, Text, JobFile), not a bulk per-row campaign tool. Use [`smtp_send_asset`](../smtp_send_asset/) for that instead (per-row/digest modes, templating, `max_send` caps).

Goes through an already-registered [`smtp_resource`](../../../resources/smtp_resource/) or [`sendgrid_resource`](../../../resources/sendgrid_resource/) — this is the first component in this repo that actually calls either resource's registered `send_email(...)`, rather than reimplementing SMTP from scratch the way `smtp_send_asset` and `email_approval_gate` both do.

## SMTP

```yaml
type: dagster_community_components.EmailSendAssetComponent
attributes:
  asset_key: notifications/nightly_close_complete
  provider: smtp
  resource_key: smtp_resource   # registered via SMTPResourceComponent
  to: [ops-team@example.com]
  subject: "Nightly close complete"
  body: "The nightly close chain finished successfully."
  deps: [sap/nightly_close]
```

`from_addr` defaults to the resource's own configured username when unset.

## SendGrid

```yaml
type: dagster_community_components.EmailSendAssetComponent
attributes:
  asset_key: notifications/report_ready
  provider: sendgrid
  resource_key: sendgrid   # registered via SendGridResourceComponent
  from_addr: reports@example.com   # required -- SendGrid has no default sender
  to: [finance@example.com]
  cc: [controller@example.com]
  subject: "Monthly report"
  body: "See attached."
  attachment_paths: ["/data/out/monthly_report.csv"]
```

SendGrid's `send_email` wraps its real `POST /v3/mail/send` transactional endpoint (not the Marketing contacts API `upsert_contacts_bulk` already uses) — not the same thing as `sendgrid_contact_upsert`, which manages bulk marketing contacts, not transactional sends.

## Attachments, HTML, Cc/Bcc

`attachment_paths` reads local files at materialization time, guessing MIME type from the extension. `html_body` sends a `multipart/alternative` message alongside the plain-text `body`; set `html_body` with no `body` for an HTML-only email. At least one of `body` / `html_body` must resolve. `bcc` recipients receive the message but are never added as a header, same as any real BCC.

## `run_window`, `pool`, `dry_run`

Same conventions as `sql_asset`/`task_chain_asset`: `run_window` skips cleanly outside a configured time window (e.g. don't page anyone at 2am), `pool` caps concurrent sends via Dagster's named concurrency pools, and `dry_run` logs what would be sent (recipients, subject, attachment paths) without looking up the resource or touching the network at all. To share one `run_window` value across several assets instead of repeating the same literal string in each component instance, see `task_chain_asset`'s README ("Sharing one `run_window` across several assets") for a `template_vars_module` example.

For calendar days (month-end, last business day, holidays), use `run_window_only_on`, `run_window_holidays` and `run_window_holiday_calendar`. They work the same as in `task_chain_asset`; see its README section "Calendar rules: `run_window_only_on`, holidays, business days".

## Recipients and subject from run config or an env var

`to` and `subject` are optional on the component itself -- useful when the real recipient/subject is only known at trigger time (e.g. a caller-supplied `to`/`subject` the way RunMyJobs' own `System_Mail_Send` works), not at component-config time. Resolved at materialization time with this precedence (highest first):

1. **Run config** -- `ops.<asset_name>.config.{to, cc, bcc, subject}`, e.g.:
   ```yaml
   # a RunRequest's run_config, or dg launch --config
   ops:
     notifications__nightly_report:
       config:
         to: ["finance@example.com"]
         subject: "Nightly report -- 2026-12-04"
   ```
2. **The static field** (`to`, `cc`, `bcc`, `subject`) -- the component's own YAML config, same as before.
3. **An `*_env_var`** (`to_env_var`, `cc_env_var`, `bcc_env_var`, `subject_env_var`) -- an env var holding a comma-separated address list (or the subject string), resolved only when neither of the above supplied a value.

At least one source must resolve `to` and `subject`, or the asset fails clearly at run time (not silently) naming exactly which one is missing and where it could come from.

## `template_vars` — the run's date / partition in subject and body

`template_vars: true` substitutes the vocabulary below into `subject`, `body`, `html_body` and
`attachment_paths` (after run-config / env-var resolution). Put the asset in a partitioned job
(e.g. a daily job downstream of daily assets) and the values are that run's partition -- or give
it its own partitions (below).

```yaml
attributes:
  asset_key: notifications/daily_load_done
  resource_key: smtp_resource
  to: [ops@example.com]
  deps: [warehouse/daily_orders]
  template_vars: true
  subject: "Daily load {ds} finished"
  body: "Run {run_id} loaded partition {partition_key}."
  attachment_paths: ["/data/out/report_{ds_nodash}.csv"]
```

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

## Partitions

The standard partition fields (`partition_type`, `partition_start`, `partition_values`,
`partition_cron_schedule`, `partition_end_offset`, `partition_timezone`, `dynamic_partition_name`,
`partition_dimensions`, `backfill_policy`) make the email asset itself partitioned. Dagster refuses a
partitioned schedule over only unpartitioned assets ("There is no PartitionsDefinition shared by all
the provided assets"), so a daily-partitioned pipeline of email / dbt / trigger steps needs this.
With `template_vars`, `{ds}` / `{partition_key}` are then the asset's own partition. Default: unpartitioned.

```yaml
attributes:
  asset_key: notifications/daily_load_done
  resource_key: smtp_resource
  to: [ops@example.com]
  partition_type: daily
  partition_start: "2026-01-01"
  template_vars: true
  subject: "Daily load {ds} finished at {data_interval_end:%H:%M}"
```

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

With `continue`, nothing is sent.

## Freshness: `freshness_max_lag_minutes` / `freshness_cron`

Same fields as `shell_command_asset` and `task_chain_asset`. `freshness_max_lag_minutes` puts a
freshness policy on the asset (a time window of that many minutes); with `freshness_cron` as well,
the policy is a cron deadline (`FreshnessPolicy.cron(deadline_cron=freshness_cron,
lower_bound_delta=freshness_max_lag_minutes)`). Unset (default): no freshness policy.

## `priority`

SSIS Send Mail Task's priority. `priority: high` sets `X-Priority: 1 (Highest)`,
`X-MSMail-Priority: High` and `Importance: High`; `priority: low` sets `X-Priority: 5 (Lowest)`,
`X-MSMail-Priority: Low` and `Importance: Low`. The headers go through the resource's `custom_headers`
(`smtp_resource` supports it). A resource whose `send_email` has no `custom_headers` (today's
`sendgrid_resource`) sends without them, logs a warning and records `priority_applied: false`.
Default `normal`: no priority headers.

## `continue_on_failure` and `failure_check`

Same fields and names as `shell_command_asset`. `continue_on_failure: true` makes a failure to send (the resource raised, an attachment could not be read)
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

## `partition_rows`: row-valued static partitions

A RunMyJobs loop over a table feeds each iteration several columns of a row. `partition_rows` lists the
rows; each row's `key` becomes one static partition, and a run of a partition substitutes
`{partition.<column>}` with that row's value in to / cc / bcc, subject, body, html_body and attachment_paths, whether or not `template_vars` is on (`{partition.key}` is the key). Leave
`partition_type` unset (or `static`) and `partition_values` / `partition_dimensions` unset. A run must
target exactly one partition; a column the row doesn't have fails the run.

```yaml
attributes:
  to: ["{partition.owner}@example.com"]
  subject: "Load {partition.table} finished"
  partition_rows:
    - {key: "1", table: orders, owner: ann}
    - {key: "2", table: invoices, owner: bob}
```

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
| `asset_key` | `str` | Dagster asset key (e.g. 'notifications/nightly_close_complete'). |
| `resource_key` | `str` | Key of the registered smtp_resource / sendgrid_resource (matching `provider`). |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"notifications"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for lineage (e.g. the chain step(s) this notification follows). |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. Auto-includes 'email' if empty. |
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
| `partition_rows` | `List[Dict[str, Any]]` | — | Row-valued static partitions (a RunMyJobs loop over a table): [{key: ..., <column>: <value>, ...}]. One static partition per row's `key`; a run of a partition substitutes `{partition.<column>}` with that row's value in t… _(full docs in schema.json + component README)_ |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `provider` | `Literal['smtp', 'sendgrid']` | `"smtp"` | Which registered resource's send_email(...) to call -- an SMTPResourceComponent's or a SendGridResourceComponent's resource_key. |
| `to` | `List[str]` | — | Recipient email addresses. Optional when run config or `to_env_var` supplies them instead -- see those fields. Resolution precedence at materialization time: run config (`ops.<asset>.config.to`) > this field > `to_env_va… _(full docs in schema.json + component README)_ |
| `cc` | `List[str]` | — | Cc recipient email addresses. Same run-config/env-var precedence as `to`, via `cc_env_var`. |
| `bcc` | `List[str]` | — | Bcc recipient email addresses -- receive the message, never added as a header. Same run-config/env-var precedence as `to`, via `bcc_env_var`. |
| `subject` | `str` | — | Email subject. Optional when run config or `subject_env_var` supplies it instead -- same resolution precedence as `to`. At least one must resolve, or the asset fails clearly at run time. |
| `to_env_var` | `str` | — | Env var holding a comma-separated recipient list -- used when `to` is unset and no run-config override is given. |
| `cc_env_var` | `str` | — | Env var holding a comma-separated Cc list -- used when `cc` is unset and no run-config override is given. |
| `bcc_env_var` | `str` | — | Env var holding a comma-separated Bcc list -- used when `bcc` is unset and no run-config override is given. |
| `subject_env_var` | `str` | — | Env var holding the subject -- used when `subject` is unset and no run-config override is given. |
| `body` | `str` | — | Plain-text email body. Optional when run config supplies it instead -- same run-config/static-field resolution precedence as `to`/`subject`, via `ops.<asset_name>.config.body`. Optional when `html_body` resolves (an HTML… _(full docs in schema.json + component README)_ |
| `html_body` | `str` | — | Optional HTML body: a multipart/alternative alongside `body`, or on its own when `body` is unset (HTML-only email). Same run-config override as `body`, via `ops.<asset_name>.config.html_body`. |
| `reply_to` | `str` | — | Reply-To address. |
| `priority` | `Literal['high', 'normal', 'low']` | `"normal"` | Message priority (SSIS Send Mail Task's Priority). 'high' sets the headers `X-Priority: 1 (Highest)`, `X-MSMail-Priority: High`, `Importance: High`; 'low' sets `X-Priority: 5 (Lowest)`, `X-MSMail-Priority: Low`, `Importa… _(full docs in schema.json + component README)_ |
| `from_addr` | `str` | — | Sender address. For provider='smtp', defaults to the resource's own configured username when unset. For provider='sendgrid', required (SendGrid has no notion of a default sender tied to API-key auth). |
| `attachment_paths` | `List[str]` | — | Local file paths to attach, read and attached at materialization time. MIME type is guessed from the file extension. |
| `template_vars` | `bool` | `false` | Opt-in: substitute run-time values written as `{name}` into subject, body, html_body and attachment_paths when the email is sent (after run-config / env-var resolution): {partition_key}, {partition_date}, {partition_star… _(full docs in schema.json + component README)_ |
| `dry_run` | `bool` | `false` | Log what would be sent (recipients, subject, attachment paths) and skip the actual send -- no resource is looked up, nothing goes over the network. Output metadata always includes dry_run so a materialization history sho… _(full docs in schema.json + component README)_ |
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of sending or failing -- no email goes out. Checked once per materialization… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `run_window_only_on` | `List[str]` | — | Calendar days the asset may run on at all: the date (in run_window's timezone) must match at least one entry, else the run skips (not fails). Same vocabulary as run_window_exclude_dates: 'month_start', 'month_end', 'firs… _(full docs in schema.json + component README)_ |
| `run_window_holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with run_window_holiday_calendar's dates they make 'business_day', 'first_business_day' and 'last_business_day' skip holidays, and are what the 'holi… _(full docs in schema.json + component README)_ |
| `run_window_holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |
| `pool` | `str` | — | Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name, e.g. an SMTP-server connection-rate cap). The pool's own slot count is conf… _(full docs in schema.json + component README)_ |
| `on_window_closed` | `Literal['skip_downstream', 'continue']` | `"skip_downstream"` | What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does to the assets after this one. 'skip_downstream' (default): the asset is not materialized, so Dagster skips every asset that depen… _(full docs in schema.json + component README)_ |
| `continue_on_failure` | `bool` | `false` | If True, a failed send (the resource raised: SMTP/SendGrid error, unreadable attachment, ...) still materializes the asset successfully, with metadata `failed: true` and `failure_reason`, so downstream assets keep runnin… _(full docs in schema.json + component README)_ |
| `failure_check` | `Literal['none', 'warn']` | `"none"` | 'warn': declare an asset check `tolerated_failure` on this asset that fails with WARN severity when its latest materialization recorded a failure that continue_on_failure tolerated (metadata `failed: true`), so the carri… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'. |
| `backfill_policy_max_partitions_per_run` | `int` | — | For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run). |

[//]: # (FIELDS:END)

## See also

- [`smtp_resource`](../../../resources/smtp_resource/) / [`sendgrid_resource`](../../../resources/sendgrid_resource/) — connection registration
- [`smtp_send_asset`](../smtp_send_asset/) — bulk per-row/digest email campaigns
- [`email_approval_gate`](../../ai/email_approval_gate/) — human-in-the-loop approval over email, not a plain send
- [`sendgrid_contact_upsert`](../../reverse_etl/sendgrid_contact_upsert/) — bulk marketing contact upsert, not transactional send

## Migrating from Airflow

- `EmailOperator` → this component (`html_content` with no plain text → `html_body` without `body`); `{{ ds }}` → `template_vars`; `depends_on_past` → `depends_on_past`.

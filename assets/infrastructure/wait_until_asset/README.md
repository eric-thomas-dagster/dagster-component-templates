# WaitUntilAsset

Hold a single Dagster step open until a condition becomes true (a Python callable, a command, a
file or object, an HTTP check, a time of day or a delay), polling *inside* one step rather than starting a separate run.

This is a different shape from `python_sensor`/`*_monitor`/`event_automation`: those react
from *outside* a run and start a *new* one. This component *is* the step itself, blocking the
run it's already part of, until its condition is met (or `timeout_seconds` elapses).

```yaml
type: dagster_community_components.WaitUntilAssetComponent
attributes:
  asset_name: wait_for_upstream_file
  condition: file_exists
  file_pattern: "/data/inbox/orders_*.csv"
  poll_seconds: 30
  timeout_seconds: 1800
```

## Conditions

| `condition` | Checks | Required field(s) |
|---|---|---|
| `callable` | `callable_path()` (no args) returns truthy | `callable_path` |
| `shell_exit_zero` | a shell command exits 0 | `command` (+ optional `retry_exit_code`) |
| `file_exists` | a glob pattern matches at least one path | `file_pattern` |
| `time_of_day` | today's wall-clock time (in `timezone`) has passed `time_of_day` | `time_of_day` |
| `delay` | `delay_seconds` have passed since the run's reference time | `delay_seconds` |
| `asset_updated` | `wait_for_asset` was made, for `wait_partition` and / or since `wait_since`. Works for assets of other code locations and for reported ones | `wait_for_asset`, + `wait_partition` or `wait_since` |
| `job_succeeded` | the same for a successful run of `wait_for_job` (with `asset_updated`: Airflow's `ExternalTaskSensor`; `execution_delta` is a negative `wait_since_offset_seconds`) | `wait_for_job`, + `wait_partition` or `wait_since` |
| `sftp_file_exists` | `sftp_path` exists on an SFTP server (checked via `stat`, not a glob) | `sftp_host_env_var`, `sftp_username_env_var`, `sftp_path`, + `sftp_password_env_var` or `sftp_private_key_env_var` |
| `s3_key_exists` | `s3_key` exists in `s3_bucket` (checked via `head_object`) | `s3_bucket`, `s3_key` |
| `gcs_object_exists` | `gcs_blob_name` exists in `gcs_bucket` | `gcs_bucket`, `gcs_blob_name` |
| `http_ok` | a `GET` to `http_url` returns a 2xx status (anything else, including a connection error, is "not yet met") | `http_url` |

## `sftp_file_exists` / `s3_key_exists` / `gcs_object_exists` / `http_ok`

Same auth conventions as this package's own ingestion components, not a new pattern:
`sftp_file_exists` mirrors `sftp_to_database_asset`'s `host_env_var`/`username_env_var`/
`password_env_var`/`private_key_env_var` (paramiko); `s3_key_exists` uses boto3's default
credential/region chain, same as `s3_to_database_asset`; `gcs_object_exists` mirrors
`gcs_to_database_asset`'s `credentials_env_var` (unset falls back to application-default
credentials); `http_ok` mirrors `per_row_http_fetcher`'s `auth_type` (`none`/`basic`/`bearer`
only here — no `oauth2_client_credentials`, since a poll check has no use for a short-lived
token refresh loop). `sftp_file_exists` checks an exact path via SFTP `stat`, not a glob —
SFTP has no native wildcard listing the way local `file_exists` does.

## `adls_path_exists` — Azure Blob / ADLS Gen2 (ADF Validation activity)

```yaml
attributes:
  asset_name: wait_for_landing
  condition: adls_path_exists
  azure_account_name: mystorageacct
  azure_container: landing
  azure_path: sales/2026-12-12/orders.csv
  minimum_size: 1          # only once the file is non-empty
  azure_sas_token_env_var: LANDING_SAS
  poll_seconds: 60
  timeout_seconds: 7200
```

Credentials, first match wins: `azure_connection_string_env_var`, `azure_account_key_env_var`,
`azure_sas_token_env_var`, a service principal (`azure_tenant_id_env_var` +
`azure_client_id_env_var` + `azure_client_secret_env_var`), else `DefaultAzureCredential` (managed
identity, `az login`, `AZURE_*` env vars). `azure_match_mode` works like the S3/GCS ones (`exact`,
`prefix`, `wildcard`). With `exact` and a folder path, `child_items: true` waits until the folder
has at least one item and `child_items: false` waits until it exists and is empty, like ADF's
`childItems`. `minimum_size` (bytes) applies to files, and also works with `file_exists`.

## `return_check_value` — the check's value becomes the asset value

With `condition: callable` and `return_check_value: true`, the value the callable returns when the
condition is met is stored as this asset's value, so downstream assets receive it as an input.
The callable may return:

| Return | Done when | Asset value |
|---|---|---|
| object with `is_done` / `xcom_value` | `is_done` | `xcom_value` |
| dict `{"is_done": ..., "xcom_value": ...}` | `is_done` | `xcom_value` |
| 2-tuple `(is_done, value)` (`is_done` a bool) | `is_done` | `value` |
| anything else | truthy | the return itself |

```yaml
condition: callable
callable_path: my_pkg.checks:find_ready_file   # returns PokeReturnValue(is_done, xcom_value=path)
return_check_value: true
```

Default `false`: the asset value is `None`, as before. An object with `is_done` is always judged
by `is_done` (never by its own truthiness), with or without this flag.

## `dry_run` and `pool`

`dry_run: true` logs the condition and returns at once: nothing is checked, no client is built,
nothing is waited on (metadata `dry_run: true`). `pool` puts the waiting step in a Dagster
concurrency pool, to cap how many waits hold run workers at once.

## `retry_exit_code` — a designated "not ready yet" exit code

A command can tell "keep polling" from "fail now" by a specific exit code.
Without `retry_exit_code` set, ANY non-zero exit fails the run immediately (no polling). With
it set, that one specific code keeps polling; every other non-zero code still fails immediately:

```yaml
condition: shell_exit_zero
command: check_export_ready.sh
retry_exit_code: 75   # EX_TEMPFAIL-style convention -- "not ready", not "broken"
```

## `delay`'s reference time

Priority 1: this run's `logical_date` tag (set by `cron_schedule`'s/`interval_schedule`'s
`add_logical_date_tag`/`add_interval_tags` — the same convention `python_callable_asset` and
`conditional_asset` use for their own date resolution). Priority 2: the time this step itself
started executing.

## `on_timeout`

`fail` (default): raises and fails the run. `skip`: a real Dagster structural skip — the output
is optional and is not yielded on timeout, so this asset and every asset downstream of it are
skipped, not materialized.

## Op (step) name

The op is named after the asset key (`asset_key.to_python_identifier()`, e.g. `fin_eod__wait` for
`fin_eod/wait`), like every other component, so `event_automation`'s `step_error` patterns and the
run log see the asset's own name. Earlier versions named it `_wait_until_<asset>` (the prefix only
made the name unique per instance, which the asset key already does); a step_error pattern written
for the old name must drop the `_wait_until_` prefix.

## `template_vars` — dated paths (`file_{ds_nodash}.csv`)

`template_vars: true` substitutes run-time values written as `{name}`, with the same names and rules
as `shell_command_asset`'s `template_vars` (`{ds}`, `{ds_nodash}`, `{ts}`, `{ts_nodash}`,
`{logical_date}`, `{data_interval_start}` / `{data_interval_end}`, `{prev_ds}` / `{next_ds}` (+
`_nodash`), `{partition_key}`, `{partition_date}`, `{partition_start}` / `{partition_end}`,
`{partition_<dimension>}`, `{run_id}`, and `{name:strftime}` such as `{ds:%Y/%m/%d}`), into
`file_pattern`, `command`, `sftp_path`, `s3_key`, `gcs_blob_name`, `http_url`, `http_headers` values
and `azure_path`. They are rendered once, at the start of the step. An unpartitioned run's `ds` is its
schedule tick (else now, UTC). Default `false`: strings are used as written.

`{ts@America/New_York:%Y-%m-%d}` reads the moment in a time zone first, for a run started by hand (whose time is UTC) or a schedule in another zone; it combines with an offset: `{ts@America/New_York:-1d:%Y%m%d}`.

Also: `{try_number}` / `{retry_number}`, day/hour/week offsets such as `{ds:-3d}` or `{ts:-2h:%H}`, and the
run tags `template_vars/logical_date` (pin the logical date of an unpartitioned run) and
`template_vars/interval_cron` / `template_vars/interval_timezone` (a data interval from the
schedule's cron); see shell_command_asset's README for the full table.

```yaml
condition: file_exists
file_pattern: "/data/inbox/gl_extract_{ds_nodash}.csv"
template_vars: true
```

## `min_age_seconds` / `max_age_seconds` (`file_exists`)

A file matching `file_pattern` only counts when its last modification time is at least
`min_age_seconds` ago (Control-M `MinimalAge`: the file has stopped growing) and at most
`max_age_seconds` ago (Control-M `MaximalAge`: an old file from a previous cycle is ignored). Either
can be set alone; unset means any age. Combines with `minimum_size`.

## Run window: `run_window`, `run_window_only_on`, `run_window_exclude_dates`, holidays, `on_window_closed`

The same fields, vocabulary and inlined checker as `shell_command_asset` (`run_window: "HH:MM-HH:MM
tz [days]"`, `run_window_only_on`, `run_window_exclude_dates`, `run_window_holidays`,
`run_window_holiday_calendar`). The window is checked once, at the start of the step, before
`dry_run` and the first poll; a wait that is already polling is not cut short when the window closes
(`timeout_seconds` bounds it). Outside the window nothing is checked or waited on, and
`on_window_closed` decides what follows:

- `skip_downstream` (default): the asset is not materialized, so its downstream assets skip.
- `continue`: the asset materializes with no wait (metadata `skipped: true`,
  `skip_reason: window_closed`, `run_window`), so the assets after it run.

With no window configured the output stays required, exactly as before.

## Retries: `retry_policy_max_retries` / `retry_policy_delay_seconds` / `retry_policy_backoff`

The same fields as the other asset components: a Dagster `RetryPolicy` on the step
(`fixed` (default) / `linear` / `exponential` backoff). A wait that fails (a timeout with
`on_timeout: fail`, or a hard condition error) is retried as a whole -- Control-M's rerun limit on a
file watcher. Unset (default): no retries.

## Freshness: `freshness_max_lag_minutes` / `freshness_cron`

Same fields as `shell_command_asset` and `task_chain_asset`. `freshness_max_lag_minutes` puts a
freshness policy on the asset (a time window of that many minutes); with `freshness_cron` as well,
the policy is a cron deadline (`FreshnessPolicy.cron(deadline_cron=freshness_cron,
lower_bound_delta=freshness_max_lag_minutes)`). Unset (default): no freshness policy.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Dagster asset name. |
| `condition` | `Literal['callable', 'shell_exit_zero', 'file_exists', 'time…` | 'callable': callable_path() returns truthy. 'shell_exit_zero': command exits 0. 'file_exists': a path matching file_pattern exists. 'time_of_day': now (in timezone) has passed time_of_day. 'delay': delay_seconds have pas… _(full docs in schema.json + component README)_ |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `poll_seconds` | `float` | `30` | Seconds between condition checks. |
| `timeout_seconds` | `float` | `3600` | Give up after this many seconds total. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"infrastructure"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for lineage. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. |

### Freshness

| Field | Type | Default | Description |
|---|---|---|---|
| `freshness_max_lag_minutes` | `int` | — | Maximum acceptable lag in minutes before the asset is considered stale. |
| `freshness_cron` | `str` | — | Cron schedule string for the freshness policy. |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in what it waits fo… _(full docs in schema.json + component README)_ |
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
| `retry_exit_code` | `int` | — | condition='shell_exit_zero' only: this exit code means 'not ready yet, keep polling'. Any OTHER non-zero exit code fails immediately instead of polling further. Unset: any non-zero exit code fails immediately. |
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `callable_path` | `str` | — | condition='callable' only (required then): 'module.path:function_name', called with no arguments each poll, returning truthy/falsy. An object with an `is_done` attribute is judged by `is_done`. |
| `return_check_value` | `bool` | `false` | condition='callable' only: when the condition is met, the callable's value becomes this asset's value, instead of None. The callable may return an object with `is_done` + `xcom_value` attributes, a dict {'is_done': … _(full docs in schema.json + component README)_ |
| `command` | `str` | — | condition='shell_exit_zero' only (required then): shell command run via bash -c each poll. |
| `file_pattern` | `str` | — | condition='file_exists' only (required then): a glob pattern (e.g. '/data/inbox/*.csv') checked each poll. |
| `time_of_day` | `str` | — | condition='time_of_day' only (required then): 'HH:MM' (24h) in `timezone`. Met once today's wall-clock time has passed it. |
| `delay_seconds` | `float` | — | condition='delay' only (required then): seconds after the run's reference time that must have passed. |
| `timezone` | `str` | — | IANA timezone for condition='time_of_day' (default UTC). |
| `wait_for_asset` | `str` | — | condition='asset_updated' only (required then): the asset's key, e.g. finance/orders. |
| `wait_for_job` | `str` | — | condition='job_succeeded' only (required then): the job's name. Any code location of this Dagster deployment. |
| `wait_partition` | `str` | — | condition='asset_updated' / 'job_succeeded': the partition that has to be there, e.g. '{partition_key}' with template_vars on. Set this, wait_since or both. |
| `wait_since` | `str` | — | condition='asset_updated' / 'job_succeeded': only what was made at or after this date or time counts (ISO format, UTC unless it says otherwise), e.g. '{data_interval_end}' with template_vars on. Older results don't. |
| `wait_since_offset_seconds` | `float` | `0` | Added to wait_since: -3600 is an hour earlier (Airflow's execution_delta). |
| `wait_fail_if_failed` | `bool` | `false` | condition='job_succeeded': fail at once when the newest matching run failed or was canceled (Airflow's failed_states), instead of waiting for another. |
| `sftp_resource_key` | `str` | — | condition='sftp_file_exists' only: name (resource_key) of an SFTP connection in this project (an sftp_resource component). Set this OR the host, username and password settings. |
| `sftp_host_env_var` | `str` | — | condition='sftp_file_exists' only (required then, without sftp_resource_key): env var with the SFTP host. Same convention as sftp_to_database_asset's host_env_var. |
| `sftp_username_env_var` | `str` | — | condition='sftp_file_exists' only (required then, without sftp_resource_key): env var with the SFTP username. |
| `sftp_password_env_var` | `str` | — | condition='sftp_file_exists': env var with the SFTP password. Set this OR sftp_private_key_env_var. |
| `sftp_private_key_env_var` | `str` | — | condition='sftp_file_exists': env var with a path to an SSH private key file. Set this OR sftp_password_env_var. |
| `sftp_port` | `int` | `22` | condition='sftp_file_exists': SFTP port. |
| `sftp_path` | `str` | — | condition='sftp_file_exists' only (required then): remote file path checked via SFTP each poll. Exact path for match_mode='exact'; for 'prefix'/'wildcard' this is the pattern matched against a directory listing (see sftp_match_mode). |
| `sftp_match_mode` | `Literal['exact', 'prefix', 'wildcard']` | `"exact"` | condition='sftp_file_exists': 'exact' stats sftp_path directly. 'prefix' lists sftp_path's directory and succeeds if any entry's name starts with sftp_path's basename. 'wildcard' lists the same directory and succeeds if… _(full docs in schema.json + component README)_ |
| `s3_bucket` | `str` | — | condition='s3_key_exists' only (required then): S3 bucket name. |
| `s3_key` | `str` | — | condition='s3_key_exists' only (required then): checked each poll. Exact object key for match_mode='exact'; for 'prefix'/'wildcard' this is the pattern matched via list_objects_v2. |
| `s3_match_mode` | `Literal['exact', 'prefix', 'wildcard']` | `"exact"` | condition='s3_key_exists': 'exact' calls head_object on s3_key directly. 'prefix' lists objects under s3_key as a prefix and succeeds if at least one exists. 'wildcard' lists objects under the portion of s3_key before it… _(full docs in schema.json + component README)_ |
| `aws_region` | `str` | — | condition='s3_key_exists': AWS region. Unset uses boto3's default credential/region chain. |
| `gcs_bucket` | `str` | — | condition='gcs_object_exists' only (required then): GCS bucket name. |
| `gcs_blob_name` | `str` | — | condition='gcs_object_exists' only (required then): checked each poll. Exact object name for match_mode='exact'; for 'prefix'/'wildcard' this is the pattern matched via list_blobs. |
| `gcs_match_mode` | `Literal['exact', 'prefix', 'wildcard']` | `"exact"` | condition='gcs_object_exists': 'exact' checks gcs_blob_name directly via blob.exists(). 'prefix' lists blobs under gcs_blob_name as a prefix and succeeds if at least one exists. 'wildcard' lists blobs under the portion o… _(full docs in schema.json + component README)_ |
| `gcs_credentials_env_var` | `str` | — | condition='gcs_object_exists': env var with a path to a GCP service account JSON key file. Unset uses application-default credentials. Same convention as gcs_to_database_asset's credentials_env_var. |
| `http_url` | `str` | — | condition='http_ok' only (required then): URL checked each poll. A response whose status is in http_success_status_codes (default 2xx) means met; anything else (including a connection error) means not yet met. |
| `http_method` | `str` | `"GET"` | condition='http_ok': HTTP method used for each poll (GET, POST, HEAD, ...). |
| `http_headers` | `Dict[str, str]` | — | condition='http_ok': extra headers sent with each poll request, on top of any auth header from http_auth_type. |
| `http_success_status_codes` | `List[int]` | — | condition='http_ok': explicit list of status codes that count as met (e.g. [200] if 202/404 should mean 'not yet' rather than success). Unset defaults to any 2xx status, matching prior behavior. |
| `http_auth_type` | `Literal['none', 'basic', 'bearer']` | `"none"` | condition='http_ok': auth to attach to the request. Same convention as per_row_http_fetcher's auth_type (oauth2 not offered here -- a poll check has no use for a short-lived token refresh loop). |
| `http_auth_username_env_var` | `str` | — | condition='http_ok', http_auth_type='basic' only (required then): env var with the basic-auth username. |
| `http_auth_password_env_var` | `str` | — | condition='http_ok', http_auth_type='basic' only (required then): env var with the basic-auth password. |
| `http_auth_token_env_var` | `str` | — | condition='http_ok', http_auth_type='bearer' only (required then): env var with the bearer token. |
| `http_timeout_seconds` | `float` | `10` | condition='http_ok': request timeout in seconds for each poll. |
| `azure_account_name` | `str` | — | condition='adls_path_exists': storage account name (the blob endpoint https://<name>.blob.core.windows.net is used; works for ADLS Gen2 accounts too). Required unless azure_connection_string_env_var is set. |
| `azure_container` | `str` | — | condition='adls_path_exists' only (required then): container (ADLS Gen2: file system) name. |
| `azure_path` | `str` | — | condition='adls_path_exists' only (required then): path inside the container -- a file or a folder for azure_match_mode='exact'; a prefix or fnmatch glob (e.g. 'landing/2026/*.csv') for 'prefix'/'wildcard'. |
| `azure_match_mode` | `Literal['exact', 'prefix', 'wildcard']` | `"exact"` | condition='adls_path_exists': 'exact' checks azure_path as a file, else as a folder (a directory blob or any blob under 'azure_path/'). 'prefix' succeeds if any file's name starts with azure_path. 'wildcard' lists under… _(full docs in schema.json + component README)_ |
| `azure_account_key_env_var` | `str` | — | condition='adls_path_exists': env var holding the storage account key. |
| `azure_connection_string_env_var` | `str` | — | condition='adls_path_exists': env var holding a storage connection string (takes precedence over every other credential field). |
| `azure_sas_token_env_var` | `str` | — | condition='adls_path_exists': env var holding a SAS token (with or without the leading '?'). |
| `azure_tenant_id_env_var` | `str` | — | condition='adls_path_exists': service principal -- env var with the Entra tenant id (set all three of tenant/client id/client secret). With no key, SAS, connection string or service principal, DefaultAzureCredential is u… _(full docs in schema.json + component README)_ |
| `azure_client_id_env_var` | `str` | — | condition='adls_path_exists': service principal -- env var with the application (client) id. |
| `azure_client_secret_env_var` | `str` | — | condition='adls_path_exists': service principal -- env var with the client secret. |
| `minimum_size` | `int` | — | condition='adls_path_exists' or 'file_exists': a matching FILE only counts once it is at least this many bytes (ADF Validation activity's minimumSize) -- e.g. wait until a file being uploaded is non-empty. Ignored for fo… _(full docs in schema.json + component README)_ |
| `child_items` | `bool` | — | condition='adls_path_exists' with azure_match_mode='exact', when azure_path is a folder (ADF Validation activity's childItems): true -- the folder must exist AND contain at least one item; false -- the folder must exist… _(full docs in schema.json + component README)_ |
| `template_vars` | `bool` | `false` | Opt-in: substitute run-time values written as `{name}` (the same names as shell_command_asset's template_vars: {ds}, {ds_nodash}, {ts}, {ts_nodash}, {logical_date}, {data_interval_start}, {data_interval_end}, {prev_ds}… _(full docs in schema.json + component README)_ |
| `min_age_seconds` | `float` | — | condition='file_exists' only: a matching file only counts once its last modification is at least this many seconds ago (Control-M's MinimalAge) -- e.g. wait until a file being written has stopped changing. Unset: any age. |
| `max_age_seconds` | `float` | — | condition='file_exists' only: a matching file only counts if its last modification is at most this many seconds ago (Control-M's MaximalAge) -- an old file left over from a previous cycle is ignored. Unset: any age. |
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of waiting or failing -- the condition is never checked, and real downstream… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `run_window_only_on` | `List[str]` | — | Calendar days the asset may run on at all: the date (in run_window's timezone) must match at least one entry, else the run skips (not fails). Same vocabulary as run_window_exclude_dates: 'month_start', 'month_end', 'firs… _(full docs in schema.json + component README)_ |
| `run_window_holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with run_window_holiday_calendar's dates they make 'business_day', 'first_business_day' and 'last_business_day' skip holidays, and are what the 'holi… _(full docs in schema.json + component README)_ |
| `run_window_holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |
| `on_window_closed` | `Literal['skip_downstream', 'continue']` | `"skip_downstream"` | What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does to the assets after this one. 'skip_downstream' (default): the asset is not materialized, so Dagster skips every asset that depen… _(full docs in schema.json + component README)_ |
| `dry_run` | `bool` | `false` | If True, log the condition that would be checked and return immediately as met -- no check is run, no client or connection is built, nothing is waited on. Output metadata always includes dry_run. |
| `resource_gate` | `Dict[str, Any]` | — | Hold units of named counters and shared/exclusive locks of a resource_gate_resource while this step runs (several units, several resources, shared vs exclusive -- what `pool` can't express). {resource_key: resource_gate… _(full docs in schema.json + component README)_ |
| `pool` | `str` | — | Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name), e.g. to cap how many waits hold a run worker at once. The pool's slot count is configured at the de… _(full docs in schema.json + component README)_ |
| `on_timeout` | `Literal['fail', 'skip']` | `"fail"` | 'fail' (default): raise and fail the run. 'skip': a real Dagster structural skip (AssetOut(is_required=False), the output is never yielded) -- this asset and every downstream asset depending on it are marked skipped, not… _(full docs in schema.json + component README)_ |
| `dynamic_partition_name` | `str` | — | Name of the dynamic partition set (partition_type='dynamic'). |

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
paramiko>=3.0.0
boto3>=1.26.0
google-cloud-storage>=2.0.0
requests
```

`paramiko` is only needed for `condition='sftp_file_exists'`, `boto3` only for
`'s3_key_exists'`, `google-cloud-storage` only for `'gcs_object_exists'`, and `requests`
only for `'http_ok'` — the other conditions (`callable`, `shell_exit_zero`, `file_exists`,
`time_of_day`, `delay`) need none of them.

## Migrating from Airflow

- Sensor-mode `PythonSensor`, `BashSensor`, `FileSensor`, `TimeSensor` and `TimeDeltaSensor` → this component's conditions.
- `PokeReturnValue(is_done=..., xcom_value=...)` → `return_check_value: true`; `BashSensor`'s retry exit code → `retry_exit_code`; `soft_fail` → the `skip` timeout behaviour.

# `SemanticModelRefreshAssetComponent`

Trigger a **Power BI / Fabric semantic model (dataset) refresh** and wait for it to finish. The
missing piece on the Fabric side of an ADF-style pipeline: ADF's `PBISemanticModelRefresh`
activity has no Dagster-component equivalent before this -- `fabric_workspace` only lists
`SemanticModel` items as external/observable (no trigger-and-wait).

## Verified against Microsoft's own REST API reference

Not guessed -- confirmed against learn.microsoft.com/rest/api/power-bi/datasets/refresh-dataset-in-group
and .../get-refresh-execution-details-in-group:

```
POST https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}/refreshes
GET  https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}/refreshes/{refreshId}
```

The polled `status` field is `"Unknown"` while in progress; terminal values are `"Completed"`,
`"Failed"`, `"Disabled"` (a selective/table-scoped refresh Fabric declined to run) -- all three
from Microsoft's own documented response schema.

## Basic vs. enhanced refresh

An **enhanced refresh** triggers only when a request payload OTHER than `notify_option` is set --
Power BI's own documented rule. Set any of `refresh_type` / `commit_mode` / `max_parallelism` /
`retry_count` / `objects` / `apply_refresh_policy` / `effective_date` / `request_timeout` for an
enhanced refresh (selective table/partition refresh, parallelism control, incremental-refresh
`effectiveDate` override, ...). `notify_option` and the enhanced-refresh fields are **mutually
exclusive on the wire** -- Power BI requires `notifyOption` be excluded from an enhanced-refresh
request body entirely, enforced here at config-validation time, not left to fail at the API.

```yaml
# Enhanced refresh: selective, one partition
attributes:
  asset_key: fabric/sales_semantic_model
  workspace_id: ...
  dataset_id: ...
  refresh_type: Full
  commit_mode: transactional
  objects:
    - table: Customer
      partition: Robert
```

```yaml
# Basic refresh: just a mail notification option
attributes:
  asset_key: fabric/sales_semantic_model
  workspace_id: ...
  dataset_id: ...
  notify_option: MailOnFailure
```

`workspace_id` and `dataset_id` are plain strings: write the GUIDs themselves (Fabric's
`PBISemanticModelRefresh` `groupId` / `datasetId`), or template them from the environment with
`"{{ env.FABRIC_WORKSPACE_ID }}"`. Neither is a secret.

A `{{ env.X }}` template is rendered when the definitions load, so an unset variable makes the
whole project fail `dg check defs`. To read the ids at **run time** instead, name the variables
with `workspace_id_env_var` / `dataset_id_env_var`: the definitions load with them unset, and only
a run that needs them fails, naming the missing variable (a dry run needs neither). A literal
`workspace_id` / `dataset_id` wins when both are set.

```yaml
attributes:
  asset_key: fabric/sales_semantic_model
  workspace_id_env_var: FABRIC_WORKSPACE_ID
  dataset_id_env_var: SALES_DATASET_ID
```

```yaml
attributes:
  asset_key: fabric/sales_semantic_model
  workspace_id: 9b5c1a2e-0d4f-4c3b-8a7e-1f2d3c4b5a60
  dataset_id: 3e2d1c0b-5a49-4f8e-9d7c-6b5a4f3e2d1c
```

## Auth

Service-principal auth, same env-var pattern as `fabric_pipeline_trigger_job`
(`tenant_id_env_var`/`client_id_env_var`/`client_secret_env_var`, falling back to
`DefaultAzureCredential` when unset) -- but a **different OAuth scope**:
`https://analysis.windows.net/powerbi/api/.default`, not the Fabric API's own
`https://api.fabric.microsoft.com/.default` that `fabric_workspace`/`fabric_pipeline_trigger_job`
use. This scope isn't documented on a single canonical Microsoft Learn page the way the endpoint
paths above are -- it's the scope Microsoft's own sample code and multiple independent community
sources consistently use for service-principal calls to `api.powerbi.com`.

The service principal also needs to be added as a **member or admin of the target workspace**, and
a Power BI admin must enable **"Allow service principals to use Power BI APIs"** in tenant
settings -- outside this component's control; see
[Microsoft's own service-principal setup guide](https://learn.microsoft.com/power-bi/developer/embedded/embed-service-principal).

## `dry_run` / `run_window`

`dry_run: true` logs what would be triggered and skips the real Fabric authentication + REST call
entirely -- no token is acquired. `run_window: 'HH:MM-HH:MM tz [day,...]'` skips cleanly (not
failing) outside a configured time window, same convention as `sap_job_trigger_asset`. To share
one `run_window` value across several assets instead of repeating the same literal string in
each component instance, see `task_chain_asset`'s README ("Sharing one `run_window` across
several assets") for a `template_vars_module` example.

For calendar days (month-end, last business day, holidays), use `run_window_only_on`, `run_window_holidays` and `run_window_holiday_calendar`. They work the same as in `task_chain_asset`; see its README section "Calendar rules: `run_window_only_on`, holidays, business days".

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_key` | `str` | Dagster asset key (e.g. 'fabric/sales_semantic_model'). |

### Connection

| Field | Type | Default | Description |
|---|---|---|---|
| `resource_key` | `str` | — | Name (resource_key) of a Microsoft Entra app login in this project (a service_login_resource component). It fills in whichever of these are left empty: tenant_id_env_var, client_id_env_var, client_secret_env_var. |
| `client_id_env_var` | `str` | — | Env var with the Azure AD app (client) ID. |
| `client_secret_env_var` | `str` | — | Env var with the Azure AD app client secret. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `wait_for_completion` | `bool` | `true` | If false, trigger the refresh and return without polling for completion. |
| `poll_interval_seconds` | `float` | `20.0` | Seconds between status polls. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | `"fabric"` | Dagster asset group name. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream Dagster asset keys for lineage. |
| `owners` | `List[str]` | — | Asset owners -- team names ('team:analytics') or email addresses. |
| `asset_tags` | `Union[Dict[str, Any], List[str]]` | — | Additional key-value tags applied to the asset in the Dagster catalog. |
| `kinds` | `List[str]` | — | Asset kinds for the catalog. Auto-includes 'powerbi' if empty. |

### Retry policy

| Field | Type | Default | Description |
|---|---|---|---|
| `retry_count` | `int` | — | Enhanced refresh only. Retries before failing (Power BI may still retry transient internal errors even at 0). |
| `retry_policy_max_retries` | `int` | — | Max retries on asset failure. Defines a RetryPolicy. |
| `retry_policy_delay_seconds` | `int` | — | Seconds between retries (default 1). |
| `retry_policy_backoff` | `str` | `"fixed"` | Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `workspace_id` | `str` | — | Power BI / Fabric workspace ID (GUID) -- the 'groupId' path segment. Set this or `workspace_id_env_var`; a literal value wins when both are set. |
| `dataset_id` | `str` | — | Power BI / Fabric semantic model (dataset) ID (GUID). Set this or `dataset_id_env_var`; a literal value wins when both are set. |
| `workspace_id_env_var` | `str` | — | Env var holding the workspace ID, read at RUN time (not when definitions load), so an unset variable fails only the run that needs it instead of `dg check defs`. |
| `dataset_id_env_var` | `str` | — | Env var holding the semantic model (dataset) ID, read at run time (see workspace_id_env_var). |
| `tenant_id_env_var` | `str` | — | Env var with the Azure AD tenant ID (service principal auth). Falls back to DefaultAzureCredential when unset. |
| `notify_option` | `Literal['NoNotification', 'MailOnFailure', 'MailOnCompletio…` | — | Mail notification option for a BASIC (non-enhanced) refresh. Mutually exclusive with every enhanced-refresh field below -- Power BI's own documented rule requires notifyOption be excluded from an enhanced-refresh request… _(full docs in schema.json + component README)_ |
| `refresh_type` | `Literal['Full', 'ClearValues', 'Calculate', 'DataOnly', 'Au…` | — | Enhanced refresh only. The type of processing to perform (Power BI's DatasetRefreshType). |
| `commit_mode` | `Literal['transactional', 'partialBatch']` | — | Enhanced refresh only. 'transactional' commits the whole refresh as one transaction; 'partialBatch' commits in batches (no transaction -- a failure can leave a partial/empty table). |
| `max_parallelism` | `int` | — | Enhanced refresh only. Max threads for parallel processing commands. |
| `objects` | `List[Dict[str, str]]` | — | Enhanced refresh only. Selective refresh targets: list of {table, partition?} dicts. Omit to refresh the whole model. |
| `apply_refresh_policy` | `bool` | — | Enhanced refresh only. Whether an incremental refresh policy is applied. |
| `effective_date` | `str` | — | Enhanced refresh only. ISO date-time overriding 'today' for an incremental refresh policy's effectiveDate. |
| `request_timeout` | `str` | — | Enhanced refresh only. Per-attempt timeout as 'HH:MM:SS' (Power BI's own `timeout` field -- caps each refresh ATTEMPT, distinct from this component's own max_wait_seconds, which caps the whole Dagster-side wait across retries). |
| `max_wait_seconds` | `int` | `3600` | Max seconds to wait for the refresh to finish before raising a timeout error (Dagster-side; distinct from request_timeout). |
| `dry_run` | `bool` | `false` | Log what would be triggered and skip opening a connection entirely -- no token is acquired, no REST call is made. |
| `run_window` | `str` | — | 'HH:MM-HH:MM tz [day,day,...]' (e.g. '22:00-05:00 Europe/Berlin mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of triggering -- no refresh is started, and real downstream dependents skip too… _(full docs in schema.json + component README)_ |
| `run_window_exclude_dates` | `List[str]` | — | Dates excluded from run_window even if the time-of-day/day-of-week otherwise matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a named recurring rule -- 'last_business_day', 'first_business_day… _(full docs in schema.json + component README)_ |
| `run_window_only_on` | `List[str]` | — | Calendar days the asset may run on at all: the date (in run_window's timezone) must match at least one entry, else the run skips (not fails). Same vocabulary as run_window_exclude_dates: 'month_start', 'month_end', 'firs… _(full docs in schema.json + component README)_ |
| `run_window_holidays` | `List[str]` | — | Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with run_window_holiday_calendar's dates they make 'business_day', 'first_business_day' and 'last_business_day' skip holidays, and are what the 'holi… _(full docs in schema.json + component README)_ |
| `run_window_holiday_calendar` | `str` | — | Public-holiday calendar by name, from the optional `holidays` package (pip install holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', 'GB-ENG') or a financial market ('NYSE'). Its dates are added… _(full docs in schema.json + component README)_ |
| `pool` | `str` | — | Dagster's native named concurrency pool -- a cap on concurrent refreshes sharing the same pool name. |

[//]: # (FIELDS:END)

## See also

- [`fabric_workspace`](../../../integrations/fabric_workspace) -- workspace-wide Fabric item import (SemanticModel items there are observe-only, no trigger)
- [`fabric_pipeline_trigger_job`](../../../jobs/fabric_pipeline_trigger_job) -- the equivalent op-job for Pipeline/Notebook/Dataflow items (different API surface and OAuth scope -- Fabric's own, not Power BI's)
- [`sap_job_trigger_asset`](../sap_job_trigger_asset) -- same trigger-and-poll-to-terminal-state shape, over SAP's XBP interface instead

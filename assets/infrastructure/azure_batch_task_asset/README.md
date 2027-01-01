# Azure Batch Task

Run one command as an **Azure Batch task** on an existing pool and wait for it: the ADF / Synapse
**Custom activity**.

## What it does

1. Job: with `job_id` the task goes into that existing job; otherwise a job `dagster-<run id>` is
   created on `pool_id` for this run and deleted afterwards (`delete_job_after`).
2. Adds a task with `command_line` (ADF `command`), `resource_files`, environment, constraints and
   an auto-user identity (`run_elevated` for admin).
3. Polls until the task is `completed` (or `timeout_seconds`, then the task is terminated), writes
   the tails of `stdout.txt` / `stderr.txt` to the run log, and fails on a non-zero exit code or a
   Batch failure (e.g. a resource file that could not be downloaded).

## Mapping from the Custom activity

| ADF | Here |
|---|---|
| `command` | `command_line` |
| linked Batch service: account, URL, key, `poolName` | `batch_account_name`, `batch_account_url`, `batch_account_key_env_var`, `pool_id` |
| `resourceLinkedService` + `folderPath` | `resource_files: [{storage_container_url_env_var: <SAS container URL var>, blob_prefix: <folder>/}]` |
| `extendedProperties` | `extended_properties`, passed as JSON in the task env var `ACTIVITY_EXTENDED_PROPERTIES` |
| `retentionTimeInDays` | `retention_days` |
| `referenceObjects` + the `activity.json` / `linkedServices.json` / `datasets.json` ADF writes | `reference_files` (opt-in, below) |

## ADF reference files (`reference_files`, opt-in)

ADF's Custom activity writes `activity.json`, `linkedServices.json` and `datasets.json` into the
task's working directory, and many custom programs read them. With `reference_files` set this
component does the same; unset, nothing changes (`extended_properties` still arrives as
`ACTIVITY_EXTENDED_PROPERTIES` either way).

```yaml
  reference_files:
    activity: true                    # activity.json (default true)
    activity_name: ScoreFiles         # its "name" (default: asset_name)
    linked_services:                  # linkedServices.json, written as declared
      - name: BlobStore
        properties:
          type: AzureBlobStorage
          typeProperties: {serviceEndpoint: "https://st.blob.core.windows.net"}
    datasets:                         # datasets.json, written as declared
      - name: InputFiles
        properties: {type: Binary, linkedServiceName: {referenceName: BlobStore, type: LinkedServiceReference}}
    upload_container_url_env_var: REFERENCE_FILES_SAS_URL   # optional, see delivery
    os: linux                         # command-line delivery only: linux | windows | auto
```

`activity.json` is ADF's shape, built from this component's fields:
`{"name", "type": "Custom", "typeProperties": {"command", "extendedProperties", "referenceObjects":
{"linkedServices": [...], "datasets": [...]}, "retentionTimeInDays"}}` (`referenceObjects` lists the
`name`s of the declared linked services / datasets; keys with nothing to say are left out).

**No secrets.** `linkedServices.json` / `datasets.json` hold only what you declare. A literal string
under a credential-looking property (`password`, `connectionString`, `accountKey`, `sasToken`,
`sasUri`, `servicePrincipalKey`, `secret`, `token`, ...) fails at load; a Key Vault reference object
is allowed. Real secret values reach the task through `environment_env_vars` (read from this
process's env vars at run time), and the program reads them from its environment.

Delivery:

- `upload_container_url_env_var` set: the env var holds a blob **container** URL with a SAS token
  allowing write + read. Each file is uploaded (Blob REST Put Blob, stdlib only) to
  `dagster-reference-files/<job id>/<task id>/<file>` and attached as a Batch `ResourceFile`
  (`http_url` = the blob URL with that SAS, `file_path` = the file name), so Batch downloads it into
  the working directory before the command starts. The blobs are left in place (a few KB per run;
  use a lifecycle rule to expire them).
- unset (default): no storage needed. The command line is wrapped so that it writes the files,
  base64-encoded inline, into the working directory and then runs `command_line`, exiting with its
  exit code. `os: linux` gives `/bin/sh -c '...printf %s <b64> | base64 -d > activity.json && <command>'`;
  `os: windows` gives `powershell.exe -EncodedCommand <...>` that writes the files and runs
  `cmd.exe /c <command>`. `os: auto` reads the pool from Batch when the task is added (the
  `pool_id` pool, or the pool of `job_id`, including an auto pool's specification) and picks
  `windows` when its node agent SKU is `batch.node.windows ...` (or it is a Cloud Services pool),
  `linux` otherwise; the result is logged and recorded as `pool_os` metadata. It needs the account
  key to allow reading pools, and fails if the pool has no node agent SKU. Keep the declared objects small (the command line is limited to a few
  tens of KB, less on Windows); use the upload delivery for large ones.

Resource file entries are Batch `ResourceFile` fields: one of `http_url`, `storage_container_url`,
`storage_container_url_env_var` (a URL carrying a SAS token, read at run time) or
`auto_storage_container_name`, plus `blob_prefix`, `file_path`, `file_mode`.

[//]: # (FIELDS:START - auto-generated by tools/regen_readme_fields.py)

## Fields

### Required

| Field | Type | Description |
|---|---|---|
| `asset_name` | `str` | Dagster asset key ('/' for a key path). |
| `batch_account_url` | `str` | Batch account URL, e.g. 'https://mybatch.eastus.batch.azure.com'. |
| `batch_account_name` | `str` | Batch account name. |
| `batch_account_key_env_var` | `str` | Env var with the Batch account's shared key. |
| `command_line` | `str` | The task's command line (ADF command), e.g. 'cmd /c run.bat' or '/bin/bash -c "python main.py"'. |

### Execution

| Field | Type | Default | Description |
|---|---|---|---|
| `poll_interval_seconds` | `float` | `15.0` | Seconds between task state polls. |
| `timeout_seconds` | `float` | `7 * 24 * 3600` | Give up waiting after this many seconds (ADF's activity default is 7 days); the task is terminated. |

### Catalog metadata

| Field | Type | Default | Description |
|---|---|---|---|
| `group_name` | `str` | — | Dagster asset group. |
| `description` | `str` | — | Asset description. |
| `deps` | `List[str]` | — | Upstream asset keys this task follows. |
| `owners` | `List[str]` | — | Asset owners. |
| `kinds` | `List[str]` | — | Asset kinds (default azure, batch). |

### Partitions

| Field | Type | Default | Description |
|---|---|---|---|
| `partition_type` | `str` | — | Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in command_line and environment. |
| `partition_start` | `str` | — | First partition date, e.g. '2026-01-01'. Needed for time-based partitions. |
| `partition_values` | `Union[str, List[str]]` | — | Values for static or multi partitions, e.g. 'north,south'. |
| `partition_dimensions` | `List[Dict[str, Any]]` | — | Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type. |
| `partition_cron_schedule` | `str` | — | Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only. |
| `partition_cron_fmt` | `str` | `"%Y-%m-%d"` | Format of the partition keys when partition_type='cron'. |
| `partition_end_offset` | `int` | `0` | 0 offers only finished periods (yesterday and before). 1 also offers the current one. |
| `partition_timezone` | `str` | — | Timezone of the partitions, e.g. 'America/New_York' (default UTC). |

### Sensor configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `job_id` | `str` | — | Existing job to add the task to. Unset: a job is created on pool_id for this run. |

### Other

| Field | Type | Default | Description |
|---|---|---|---|
| `pool_id` | `str` | — | Pool to run on (ADF poolName). Required unless job_id names an existing job. |
| `delete_job_after` | `bool` | `true` | Delete the job this component created once the task is done. |
| `task_id_prefix` | `str` | — | Prefix of the task id (default: the asset name); the run id is appended. |
| `resource_files` | `List[Dict[str, Any]]` | — | Batch resource files: [{http_url \| storage_container_url \| storage_container_url_env_var \| auto_storage_container_name, blob_prefix?, file_path?, file_mode?}]. |
| `environment` | `Dict[str, str]` | — | Literal environment variables for the task. |
| `environment_env_vars` | `Dict[str, str]` | — | Task environment variables taken from this process's env vars: {task variable: env var}. |
| `extended_properties` | `Dict[str, Any]` | — | ADF extendedProperties, passed as JSON in the task env var ACTIVITY_EXTENDED_PROPERTIES. |
| `reference_files` | `Dict[str, Any]` | — | Opt-in: write ADF's Custom-activity reference files into the task working directory. {activity: true (activity.json: name, type Custom, typeProperties command / extendedProperties / referenceObjects / retentionTimeInDays… _(full docs in schema.json + component README)_ |
| `run_elevated` | `bool` | `false` | Run as an admin auto-user (pool scope); default: a non-admin auto-user. |
| `max_wall_clock_seconds` | `int` | — | Task constraint: maximum run time. |
| `max_task_retry_count` | `int` | — | Task constraint: retries Batch makes on a non-zero exit. |
| `retention_days` | `float` | — | Task constraint: how long the task's files are kept on the node (ADF retentionTimeInDays). |
| `dry_run` | `bool` | `false` | Log the task; nothing is sent. |
| `dynamic_partition_name` | `str` | — | Name of the dynamic partition set (partition_type='dynamic'). |

[//]: # (FIELDS:END)

## Example

```yaml
type: dagster_community_components.AzureBatchTaskAssetComponent
attributes:
  asset_name: batch/score_files
  batch_account_url: https://mybatch.eastus.batch.azure.com
  batch_account_name: mybatch
  batch_account_key_env_var: BATCH_ACCOUNT_KEY
  pool_id: adf-pool
  command_line: /bin/bash -c "python score.py"
  resource_files:
    - storage_container_url_env_var: SCRIPTS_CONTAINER_SAS_URL
      blob_prefix: score/
  extended_properties: {run_date: "2026-12-14"}
```

## Validation

`component_only`: `tests/test_azure_batch_task_asset.py` runs the asset with azure-batch faked at
its boundary. The task parameter it builds was also validated against azure-batch 14.2's real
models (`TaskAddParameter.validate()`), and every client operation it calls exists there. Not run
against a live Batch account. Requires `azure-batch>=14,<15` (15.x is a different API).

`reference_files`: the upload delivery is tested with Put Blob faked (blob URLs, SAS kept, resource
files attached); the command-line delivery's wrapper is executed for real by the tests, with `sh`
(Linux form) and, on Windows, with `powershell.exe` (Windows form): files written byte-for-byte,
quoting kept, the command's exit code returned. Neither was run on a Batch node.

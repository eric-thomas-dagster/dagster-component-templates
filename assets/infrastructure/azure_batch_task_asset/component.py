"""Azure Batch task as an asset (ADF / Synapse Custom activity).

Adds one task with `command_line` to a job on an existing Batch pool, waits for it to complete,
and fails when its exit code is not 0 (or Batch reports a failure, e.g. a resource file that could
not be downloaded). The task's stdout / stderr tails are written to the run log.

- Job: `job_id` names an existing job on the pool; unset, a job `dagster-<run id>` is created on
  `pool_id` for this task and deleted afterwards (`delete_job_after`), much as ADF creates its
  own job on the pool.
- Resource files (ADF resourceLinkedService + folderPath): `resource_files` entries are Batch
  ResourceFiles -- `http_url`, `storage_container_url` (or `storage_container_url_env_var`, for a
  URL carrying a SAS token), or `auto_storage_container_name`, with `blob_prefix`, `file_path`,
  `file_mode`.
- ADF extendedProperties: `extended_properties` is passed to the task as JSON in the env var
  `ACTIVITY_EXTENDED_PROPERTIES`.
- ADF reference files (opt-in `reference_files`): `activity.json` (ADF's shape, built from
  command_line / extended_properties / retention_days), `linkedServices.json` and `datasets.json`
  (the declared lists, as written; credential-looking literal values are refused) are put in the
  task's working directory, as ADF's Custom activity does. Delivered either as Batch ResourceFiles
  (`upload_container_url_env_var`: a container SAS URL with write + read; each file is uploaded
  with Put Blob and referenced by its http_url) or, by default, by wrapping the command line so it
  writes the files (base64 inline) before running the command (`os`: linux -> /bin/sh, windows ->
  PowerShell -EncodedCommand).
- Auth: the Batch account's shared key from env vars.

Uses azure-batch 14.x (`BatchServiceClient`), imported only when the asset runs.
"""
import json
import os
import re
import time
from datetime import timedelta
from typing import Any, Dict, List, Optional

from dagster import (
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    Failure,
    MaterializeResult,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import Field


def batch_id(*parts: str) -> str:
    """A Batch job / task id: letters, digits, '-' and '_' only, at most 64 characters."""
    return re.sub(r"[^A-Za-z0-9_-]", "-", "-".join(p for p in parts if p))[:64].strip("-") or "dagster-task"


def _tail(data: bytes, limit: int = 4000) -> str:
    text = data.decode("utf-8", errors="replace")
    return text[-limit:]


# ── ADF reference files (activity.json / linkedServices.json / datasets.json) ──────────────────
_REFERENCE_FILE_KEYS = {"activity", "activity_name", "linked_services", "datasets", "upload_container_url_env_var", "os"}
# Property names whose literal string value would be a credential. A dict value (e.g. an ADF
# AzureKeyVaultSecret reference) is allowed; secrets reach the task through environment_env_vars.
_SECRET_KEYS = {
    "password", "secret", "clientsecret", "accountkey", "connectionstring", "sastoken", "sasuri",
    "serviceprincipalkey", "apikey", "accesstoken", "token", "encryptedcredential", "privatekey",
}


def find_secret_values(value: Any, path: str = "") -> List[str]:
    """Paths of literal string values under credential-looking keys (case-insensitive)."""
    found: List[str] = []
    if isinstance(value, dict):
        for k, v in value.items():
            p = f"{path}.{k}" if path else str(k)
            if str(k).lower() in _SECRET_KEYS and isinstance(v, str) and v:
                found.append(p)
            else:
                found.extend(find_secret_values(v, p))
    elif isinstance(value, list):
        for i, v in enumerate(value):
            found.extend(find_secret_values(v, f"{path}[{i}]"))
    return found


def _validate_reference_files(spec: Dict[str, Any]) -> None:
    unknown = set(spec) - _REFERENCE_FILE_KEYS
    if unknown:
        raise ValueError(f"azure_batch_task_asset: reference_files has unknown keys {sorted(unknown)}; allowed: {sorted(_REFERENCE_FILE_KEYS)}.")
    if spec.get("os", "linux") not in ("linux", "windows", "auto"):
        raise ValueError("azure_batch_task_asset: reference_files.os must be 'linux', 'windows' or 'auto'.")
    for key in ("linked_services", "datasets"):
        items = spec.get(key)
        if items is not None and not (isinstance(items, list) and all(isinstance(x, dict) for x in items)):
            raise ValueError(f"azure_batch_task_asset: reference_files.{key} must be a list of objects.")
    secrets_found = find_secret_values({k: spec.get(k) for k in ("linked_services", "datasets")})
    if secrets_found:
        raise ValueError(
            "azure_batch_task_asset: reference_files must not carry secrets, found literal values at "
            f"{secrets_found}. Pass them to the task with environment_env_vars instead."
        )


def _put_blob(url: str, data: bytes) -> None:
    """Put Block Blob over the Blob REST API (stdlib only; the SAS in `url` authorizes it)."""
    import urllib.request

    req = urllib.request.Request(url, data=data, method="PUT", headers={
        "x-ms-blob-type": "BlockBlob", "x-ms-version": "2021-08-06", "Content-Type": "application/json",
    })
    with urllib.request.urlopen(req, timeout=60) as resp:
        if resp.status not in (200, 201):
            raise Failure(description=f"azure_batch_task_asset: uploading a reference file returned {resp.status}.")


def _os_family_of_pool(pool) -> str:
    """'windows' or 'linux' from a Batch pool (or an auto-pool's pool specification): the node
    agent SKU names the OS family ('batch.node.windows amd64', 'batch.node.ubuntu 22.04', ...);
    a Cloud Services pool is always Windows."""
    vm = getattr(pool, "virtual_machine_configuration", None)
    sku = str(getattr(vm, "node_agent_sku_id", None) or "").strip().lower()
    if sku.startswith("batch.node.windows"):
        return "windows"
    if sku:
        return "linux"
    if getattr(pool, "cloud_service_configuration", None) is not None:
        return "windows"
    raise Failure(
        description="azure_batch_task_asset: reference_files.os is 'auto' but the pool's OS could not be read "
        "(no virtualMachineConfiguration.nodeAgentSKUId); set reference_files.os to linux or windows."
    )


def pool_os_family(client, pool_id: Optional[str] = None, job_id: Optional[str] = None) -> str:
    """The OS family of the pool a task will run on: pool_id's pool, or the pool of job_id (its
    poolInfo.poolId, or the pool specification of its auto pool)."""
    if not pool_id:
        info = getattr(client.job.get(job_id), "pool_info", None)
        pool_id = getattr(info, "pool_id", None)
        if not pool_id:
            auto = getattr(info, "auto_pool_specification", None)
            return _os_family_of_pool(getattr(auto, "pool", None))
    return _os_family_of_pool(client.pool.get(pool_id))


def wrap_command_line(command_line: str, files: Dict[str, bytes], os_family: str) -> str:
    """A command line that first writes `files` into the task working directory (base64 inline, so
    no quoting of the JSON is involved), then runs `command_line` and exits with its exit code."""
    import base64

    if os_family == "windows":
        lines = ["$ErrorActionPreference = 'Stop'", "$ProgressPreference = 'SilentlyContinue'"]
        for name, data in files.items():
            b64 = base64.b64encode(data).decode("ascii")
            lines.append(f"[IO.File]::WriteAllBytes((Join-Path (Get-Location) '{name}'), [Convert]::FromBase64String('{b64}'))")
        quoted = command_line.replace("'", "''")
        lines.append(f"$p = Start-Process -FilePath cmd.exe -ArgumentList ('/c ' + '{quoted}') -NoNewWindow -Wait -PassThru")
        lines.append("exit $p.ExitCode")
        encoded = base64.b64encode("\n".join(lines).encode("utf-16-le")).decode("ascii")
        return f"powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -EncodedCommand {encoded}"
    steps = [f"printf %s {base64.b64encode(data).decode('ascii')} | base64 -d > {name}" for name, data in files.items()]
    inner = " && ".join(steps + [command_line])
    return "/bin/sh -c '" + inner.replace("'", "'\\''") + "'"


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    # Both shapes set: ambiguous. Pick one.
    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")
# END partitions-def builder


# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper


class AzureBatchTaskAssetComponent(Component, Model, Resolvable):
    """Run one command as an Azure Batch task on an existing pool and wait for it.

    ```yaml
    type: dagster_community_components.AzureBatchTaskAssetComponent
    attributes:
      asset_name: batch/score_files
      batch_account_url: https://mybatch.eastus.batch.azure.com
      batch_account_name: mybatch
      batch_account_key_env_var: BATCH_ACCOUNT_KEY
      pool_id: adf-pool
      command_line: python score.py --date 2026-12-14
      resource_files:
        - storage_container_url_env_var: SCRIPTS_CONTAINER_SAS_URL
          blob_prefix: score/
    ```
    """

    asset_name: str = Field(description="Dagster asset key ('/' for a key path).")
    batch_account_url: str = Field(description="Batch account URL, e.g. 'https://mybatch.eastus.batch.azure.com'.")
    batch_account_name: str = Field(description="Batch account name.")
    batch_account_key_env_var: str = Field(description="Env var with the Batch account's shared key.", json_schema_extra={"ui:widget": "env_var"})
    pool_id: Optional[str] = Field(default=None, description="Pool to run on (ADF poolName). Required unless job_id names an existing job.")
    job_id: Optional[str] = Field(default=None, description="Existing job to add the task to. Unset: a job is created on pool_id for this run.")
    delete_job_after: bool = Field(default=True, description="Delete the job this component created once the task is done.")
    task_id_prefix: Optional[str] = Field(default=None, description="Prefix of the task id (default: the asset name); the run id is appended.")
    command_line: str = Field(description="The task's command line (ADF command), e.g. 'cmd /c run.bat' or '/bin/bash -c \"python main.py\"'.")
    resource_files: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Batch resource files: [{http_url | storage_container_url | storage_container_url_env_var | auto_storage_container_name, blob_prefix?, file_path?, file_mode?}].",
    )
    environment: Optional[Dict[str, str]] = Field(default=None, description="Literal environment variables for the task.")
    environment_env_vars: Optional[Dict[str, str]] = Field(default=None, description="Task environment variables taken from this process's env vars: {task variable: env var}.")
    extended_properties: Optional[Dict[str, Any]] = Field(default=None, description="ADF extendedProperties, passed as JSON in the task env var ACTIVITY_EXTENDED_PROPERTIES.")
    reference_files: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Opt-in: write ADF's Custom-activity reference files into the task working directory. "
            "{activity: true (activity.json: name, type Custom, typeProperties command / extendedProperties / referenceObjects / "
            "retentionTimeInDays), activity_name?: str (default the asset name), linked_services?: [linked service objects] "
            "(linkedServices.json), datasets?: [dataset objects] (datasets.json), upload_container_url_env_var?: env var with a "
            "blob container SAS URL (write + read) -> files uploaded and attached as Batch resource files; unset -> the command "
            "line is wrapped to write them first, os?: linux (default, /bin/sh) | windows (PowerShell) | auto (read the pool's OS from Batch at run time)}. Declared values only: "
            "literal secrets (password, connectionString, accountKey, ...) are refused; pass secrets with environment_env_vars."
        ),
    )
    run_elevated: bool = Field(default=False, description="Run as an admin auto-user (pool scope); default: a non-admin auto-user.")
    max_wall_clock_seconds: Optional[int] = Field(default=None, description="Task constraint: maximum run time.")
    max_task_retry_count: Optional[int] = Field(default=None, description="Task constraint: retries Batch makes on a non-zero exit.")
    retention_days: Optional[float] = Field(default=None, description="Task constraint: how long the task's files are kept on the node (ADF retentionTimeInDays).")
    poll_interval_seconds: float = Field(default=15.0, description="Seconds between task state polls.")
    timeout_seconds: float = Field(default=7 * 24 * 3600, description="Give up waiting after this many seconds (ADF's activity default is 7 days); the task is terminated.")
    dry_run: bool = Field(default=False, description="Log the task; nothing is sent.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in command_line and environment.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this task follows.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (default azure, batch).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, csv=('partition_values',), lists=("kinds", "owners", "deps"), strs=("environment",))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Azure Batch Task", editable=True)

    def client(self):
        from azure.batch import BatchServiceClient
        from azure.batch.batch_auth import SharedKeyCredentials

        key = os.environ.get(self.batch_account_key_env_var)
        if not key:
            raise Failure(description=f"azure_batch_task_asset: env var {self.batch_account_key_env_var!r} is not set.")
        return BatchServiceClient(SharedKeyCredentials(self.batch_account_name, key), batch_url=self.batch_account_url)

    def activity_json(self) -> Dict[str, Any]:
        """activity.json in ADF's Custom-activity shape, built from this component's fields."""
        spec = self.reference_files or {}
        type_properties: Dict[str, Any] = {"command": self.command_line}
        if self.extended_properties is not None:
            type_properties["extendedProperties"] = self.extended_properties
        refs = {
            "linkedServices": [{"referenceName": ls.get("name"), "type": "LinkedServiceReference"} for ls in spec.get("linked_services") or [] if ls.get("name")],
            "datasets": [{"referenceName": ds.get("name"), "type": "DatasetReference"} for ds in spec.get("datasets") or [] if ds.get("name")],
        }
        if refs["linkedServices"] or refs["datasets"]:
            type_properties["referenceObjects"] = refs
        if self.retention_days is not None:
            type_properties["retentionTimeInDays"] = self.retention_days
        return {"name": spec.get("activity_name") or self.asset_name, "type": "Custom", "typeProperties": type_properties}

    def reference_file_contents(self) -> Dict[str, bytes]:
        """{file name: bytes} for the reference files reference_files asks for."""
        spec = self.reference_files or {}
        out: Dict[str, bytes] = {}
        if spec.get("activity", True):
            out["activity.json"] = json.dumps(self.activity_json(), indent=2).encode("utf-8")
        if spec.get("linked_services") is not None:
            out["linkedServices.json"] = json.dumps(spec["linked_services"], indent=2).encode("utf-8")
        if spec.get("datasets") is not None:
            out["datasets.json"] = json.dumps(spec["datasets"], indent=2).encode("utf-8")
        return out

    def task_parameter(self, task_id: str, job_id: str = "", resolve_os=None):
        """resolve_os: a callable returning the pool's OS family, used when reference_files.os is 'auto'."""
        import azure.batch.models as bm

        files = []
        for spec in self.resource_files or []:
            spec = dict(spec)
            env_name = spec.pop("storage_container_url_env_var", None)
            if env_name:
                value = os.environ.get(env_name)
                if not value:
                    raise Failure(description=f"azure_batch_task_asset: env var {env_name!r} is not set.")
                spec["storage_container_url"] = value
            files.append(bm.ResourceFile(**spec))
        env = dict(self.environment or {})
        for name, env_var in (self.environment_env_vars or {}).items():
            value = os.environ.get(env_var)
            if value is None:
                raise Failure(description=f"azure_batch_task_asset: env var {env_var!r} is not set.")
            env[name] = value
        if self.extended_properties is not None:
            env["ACTIVITY_EXTENDED_PROPERTIES"] = json.dumps(self.extended_properties)
        command_line = self.command_line
        if self.reference_files is not None:
            contents = self.reference_file_contents()
            container_env = self.reference_files.get("upload_container_url_env_var")
            if container_env:
                container_url = os.environ.get(container_env)
                if not container_url:
                    raise Failure(description=f"azure_batch_task_asset: env var {container_env!r} is not set.")
                base, _, sas = container_url.partition("?")
                prefix = "/".join(p for p in ("dagster-reference-files", job_id, task_id) if p)
                for name, data in contents.items():
                    blob_url = f"{base.rstrip('/')}/{prefix}/{name}" + (f"?{sas}" if sas else "")
                    _put_blob(blob_url, data)
                    files.append(bm.ResourceFile(http_url=blob_url, file_path=name))
            elif contents:
                os_family = self.reference_files.get("os", "linux")
                if os_family == "auto":
                    if resolve_os is None:
                        raise Failure(description="azure_batch_task_asset: reference_files.os is 'auto' but no Batch client was given to read the pool's OS.")
                    os_family = resolve_os()
                command_line = wrap_command_line(command_line, contents, os_family)
        constraints = None
        if any(v is not None for v in (self.max_wall_clock_seconds, self.max_task_retry_count, self.retention_days)):
            constraints = bm.TaskConstraints(
                max_wall_clock_time=timedelta(seconds=self.max_wall_clock_seconds) if self.max_wall_clock_seconds else None,
                retention_time=timedelta(days=self.retention_days) if self.retention_days is not None else None,
                max_task_retry_count=self.max_task_retry_count,
            )
        user_identity = bm.UserIdentity(
            auto_user=bm.AutoUserSpecification(
                scope=bm.AutoUserScope.pool,
                elevation_level=bm.ElevationLevel.admin if self.run_elevated else bm.ElevationLevel.non_admin,
            )
        )
        return bm.TaskAddParameter(
            id=task_id,
            command_line=command_line,
            resource_files=files or None,
            environment_settings=[bm.EnvironmentSetting(name=k, value=v) for k, v in env.items()] or None,
            constraints=constraints,
            user_identity=user_identity,
        )

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if not self.pool_id and not self.job_id:
            raise ValueError("azure_batch_task_asset: set pool_id (a job is created) or job_id (an existing job).")
        if self.reference_files is not None:
            _validate_reference_files(self.reference_files)
        cfg = self

        @asset(
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            key=AssetKey.from_user_string(self.asset_name),
            group_name=self.group_name,
            description=self.description or f"Azure Batch task on {self.pool_id or self.job_id}",
            owners=self.owners or [],
            kinds=set(self.kinds or ["azure", "batch"]),
            deps=[AssetKey.from_user_string(d) for d in (self.deps or [])],
        )
        def azure_batch_task(context: AssetExecutionContext) -> MaterializeResult:
            # This run's own settings: partition tokens filled in, unchanged for an unpartitioned run.
            run_config = cfg.model_copy(update=_substitute_partition(
                {f: getattr(cfg, f) for f in ('command_line', 'environment', 'task_id_prefix')}, _partition_vars(context)))
            full_run_id = context.run.run_id
            run_id = full_run_id.split("-")[0]
            task_id = batch_id(run_config.task_id_prefix or run_config.asset_name, run_id)
            job_id = run_config.job_id or batch_id("dagster", full_run_id)
            md: Dict[str, Any] = {"job_id": MetadataValue.text(job_id), "task_id": MetadataValue.text(task_id)}
            if run_config.dry_run:
                context.log.info(f"[DRY RUN] would add task {task_id} to job {job_id}: {run_config.command_line}")
                return MaterializeResult(metadata={**md, "dry_run": MetadataValue.bool(True)})
            import azure.batch.models as bm

            client = run_config.client()
            created_job = False
            if not run_config.job_id:
                client.job.add(bm.JobAddParameter(id=job_id, pool_info=bm.PoolInformation(pool_id=run_config.pool_id)))
                created_job = True
            try:
                resolved = {}

                def _resolve_os():
                    if "os" not in resolved:
                        resolved["os"] = pool_os_family(client, run_config.pool_id, None if run_config.pool_id else job_id)
                        context.log.info(f"reference_files.os=auto: the pool runs {resolved['os']}")
                        md["pool_os"] = MetadataValue.text(resolved["os"])
                    return resolved["os"]

                client.task.add(job_id=job_id, task=run_config.task_parameter(task_id, job_id, resolve_os=_resolve_os))
                context.log.info(f"Batch task {task_id} added to job {job_id}")
                waited = 0.0
                while True:
                    task = client.task.get(job_id, task_id)
                    if str(getattr(task.state, "value", task.state)) == "completed":
                        break
                    if waited >= run_config.timeout_seconds:
                        client.task.terminate(job_id, task_id)
                        raise Failure(description=f"Batch task {task_id} did not complete in {run_config.timeout_seconds:.0f} s; terminated.")
                    time.sleep(run_config.poll_interval_seconds)
                    waited += run_config.poll_interval_seconds
                info = task.execution_info
                for name in ("stdout.txt", "stderr.txt"):
                    try:
                        data = b"".join(client.file.get_from_task(job_id, task_id, name))
                        if data:
                            context.log.info(f"{name} (tail):\n{_tail(data)}")
                    except Exception as e:  # a node gone / file missing must not hide the task result
                        context.log.warning(f"could not read {name}: {e}")
                exit_code = getattr(info, "exit_code", None)
                result = str(getattr(getattr(info, "result", None), "value", getattr(info, "result", "")))
                md["exit_code"] = MetadataValue.int(exit_code) if exit_code is not None else MetadataValue.text("none")
                failure = getattr(info, "failure_info", None)
                if exit_code != 0 or result == "failure":
                    msg = getattr(failure, "message", None) or f"exit code {exit_code}"
                    raise Failure(description=f"Batch task {task_id} failed: {msg}", metadata=md)
                return MaterializeResult(metadata=md)
            finally:
                if created_job and run_config.delete_job_after:
                    try:
                        client.job.delete(job_id)
                    except Exception as e:
                        context.log.warning(f"could not delete job {job_id}: {e}")

        return Definitions(assets=[azure_batch_task])

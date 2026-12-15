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
  `ACTIVITY_EXTENDED_PROPERTIES` (ADF writes it to activity.json; a program that reads that file
  needs a one-line wrapper).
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
    run_elevated: bool = Field(default=False, description="Run as an admin auto-user (pool scope); default: a non-admin auto-user.")
    max_wall_clock_seconds: Optional[int] = Field(default=None, description="Task constraint: maximum run time.")
    max_task_retry_count: Optional[int] = Field(default=None, description="Task constraint: retries Batch makes on a non-zero exit.")
    retention_days: Optional[float] = Field(default=None, description="Task constraint: how long the task's files are kept on the node (ADF retentionTimeInDays).")
    poll_interval_seconds: float = Field(default=15.0, description="Seconds between task state polls.")
    timeout_seconds: float = Field(default=7 * 24 * 3600, description="Give up waiting after this many seconds (ADF's activity default is 7 days); the task is terminated.")
    dry_run: bool = Field(default=False, description="Log the task; nothing is sent.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys this task follows.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (default azure, batch).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("kinds", "owners", "deps"), strs=("environment",))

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

    def task_parameter(self, task_id: str):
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
            command_line=self.command_line,
            resource_files=files or None,
            environment_settings=[bm.EnvironmentSetting(name=k, value=v) for k, v in env.items()] or None,
            constraints=constraints,
            user_identity=user_identity,
        )

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        if not self.pool_id and not self.job_id:
            raise ValueError("azure_batch_task_asset: set pool_id (a job is created) or job_id (an existing job).")
        cfg = self

        @asset(
            key=AssetKey.from_user_string(self.asset_name),
            group_name=self.group_name,
            description=self.description or f"Azure Batch task on {self.pool_id or self.job_id}",
            owners=self.owners or [],
            kinds=set(self.kinds or ["azure", "batch"]),
            deps=[AssetKey.from_user_string(d) for d in (self.deps or [])],
        )
        def azure_batch_task(context: AssetExecutionContext) -> MaterializeResult:
            full_run_id = context.run.run_id
            run_id = full_run_id.split("-")[0]
            task_id = batch_id(cfg.task_id_prefix or cfg.asset_name, run_id)
            job_id = cfg.job_id or batch_id("dagster", full_run_id)
            md: Dict[str, Any] = {"job_id": MetadataValue.text(job_id), "task_id": MetadataValue.text(task_id)}
            if cfg.dry_run:
                context.log.info(f"[DRY RUN] would add task {task_id} to job {job_id}: {cfg.command_line}")
                return MaterializeResult(metadata={**md, "dry_run": MetadataValue.bool(True)})
            import azure.batch.models as bm

            client = cfg.client()
            created_job = False
            if not cfg.job_id:
                client.job.add(bm.JobAddParameter(id=job_id, pool_info=bm.PoolInformation(pool_id=cfg.pool_id)))
                created_job = True
            try:
                client.task.add(job_id=job_id, task=cfg.task_parameter(task_id))
                context.log.info(f"Batch task {task_id} added to job {job_id}")
                waited = 0.0
                while True:
                    task = client.task.get(job_id, task_id)
                    if str(getattr(task.state, "value", task.state)) == "completed":
                        break
                    if waited >= cfg.timeout_seconds:
                        client.task.terminate(job_id, task_id)
                        raise Failure(description=f"Batch task {task_id} did not complete in {cfg.timeout_seconds:.0f} s; terminated.")
                    time.sleep(cfg.poll_interval_seconds)
                    waited += cfg.poll_interval_seconds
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
                if created_job and cfg.delete_job_after:
                    try:
                        client.job.delete(job_id)
                    except Exception as e:
                        context.log.warning(f"could not delete job {job_id}: {e}")

        return Definitions(assets=[azure_batch_task])

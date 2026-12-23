"""EnrichedDatabricksWorkspaceComponent -- dagster_databricks.DatabricksWorkspaceComponent
(0.29.31, verified against the installed package source directly) plus
per-task execution, partition-aware job parameters, and SQL-warehouse checks.

## Why

Confirmed by reading `dagster_databricks.components.databricks_workspace.component`
directly: the native `DatabricksWorkspaceComponent.build_defs_from_state` builds ONE
`@multi_asset` PER JOB (`databricks_job_{job.job_id}`), and its execution function calls
`client.jobs.run_now(job_id=..., only=tasks_to_run)` in a SINGLE step regardless of how
many tasks that job selection spans. Two real consequences:
  - A blocking check on one task's asset can't stop a downstream task in the SAME job,
    because they share one step.
  - A single task can't retry independently of the others in its job.
The native component also never passes `job_parameters` to `run_now` -- the mapped specs
accept a `partitions_def` (via `assets_by_job_task_key`'s `ResolvedAssetSpec` list), but
the partition value never reaches the actual Databricks job run. And there is no check
surface at all (no `@asset_check` anywhere in the native component).

This component is a TRUE Python subclass of the native `DatabricksWorkspaceComponent`
(not the wrap-and-delegate composition `enriched_powerbi_workspace` uses) -- the ask here
is to change HOW assets execute, not just add an observer alongside unchanged ones, so
reusing `get_asset_specs`/`write_state_to_path`/`defs_state_config` unmodified while
overriding `build_defs_from_state` is the right shape. The native `DatabricksWorkspaceComponent`
is itself `@preview`-marked upstream (dagster-databricks 0.29.31) -- this subclass inherits
that same instability.

## What this adds

- **`execution: per_job` (default, unchanged) | `per_task`**: `per_task` builds one
  `@multi_asset` (or `@asset` for a single spec) PER TASK instead of per job, so a
  blocking check on one task's asset can stop just that task's downstream, and each
  task retries independently via Dagster's own per-asset retry policy.
- **`partition_parameters`**: `{databricks_job_parameter_name: partition_dimension_name}`.
  For a single-axis `partitions_def`, the dimension name is ignored -- the plain
  `partition_key` string is used. For a `MultiPartitionsDefinition`, each dimension name
  must be real (`keys_by_dimension`). Passed to `run_now(..., job_parameters=...)` --
  confirmed a real, documented `run_now` kwarg (`Dict[str, str]`) via the installed
  `databricks.sdk.service.jobs.JobsAPI.run_now` signature.
- **`checks_by_asset`**: `{asset_key_str: {sql, sql_warehouse_id, blocking}}` -- a SQL
  query (its first row's first column a violation count) run via
  `WorkspaceClient.statement_execution.execute_statement` against a SQL warehouse,
  polled to completion the same way `aws_redshift`'s own Data API checks poll.
"""
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

import dagster as dg

from dagster_databricks import DatabricksWorkspaceComponent
from dagster_databricks.components.databricks_workspace.component import DatabricksWorkspaceData
from dagster_databricks.utils import build_job_run_url, snake_case
from dagster._core.errors import DagsterExecutionInterruptedError
from dagster._serdes import deserialize_value
from databricks.sdk.service.jobs import RunResultState
from databricks.sdk.service.sql import StatementState


def _resolve_partition_parameters(partition_parameters: Optional[Dict[str, str]], context) -> Optional[Dict[str, str]]:
    """{databricks_job_parameter_name: partition_dimension_name} -> {job_parameter_name: value},
    for run_now(job_parameters=...). Single-axis partitions_def: the dimension name is
    ignored, the plain partition_key string is used. MultiPartitionsDefinition: each
    dimension name must be real (checked against keys_by_dimension)."""
    if not partition_parameters or not context.has_partition_key:
        return None
    pk = context.partition_key
    keys_by_dimension = getattr(pk, "keys_by_dimension", None)
    resolved: Dict[str, str] = {}
    for job_param_name, dimension_name in partition_parameters.items():
        if keys_by_dimension:
            if dimension_name not in keys_by_dimension:
                raise ValueError(
                    f"partition_parameters: dimension {dimension_name!r} is not a real partition "
                    f"dimension (have: {sorted(keys_by_dimension)})."
                )
            resolved[job_param_name] = keys_by_dimension[dimension_name]
        else:
            resolved[job_param_name] = str(pk)
    return resolved


def _make_sql_warehouse_check(component: "EnrichedDatabricksWorkspaceComponent", asset_key: dg.AssetKey, check_cfg: Dict[str, Any]):
    """Factory function, not a default-argument trick inside the `checks_by_asset` loop
    -- a plain closure over loop variables would have every check share the LAST entry's
    config (the same late-binding bug this registry's other per-item factory functions
    already guard against)."""
    sql = check_cfg["sql"]
    warehouse_id = check_cfg.get("sql_warehouse_id")
    blocking = bool(check_cfg.get("blocking", False))

    @dg.asset_check(asset=asset_key, name="sql_warehouse_check", blocking=blocking)
    def _check(context: dg.AssetCheckExecutionContext):
        resolved_warehouse_id = warehouse_id
        if not resolved_warehouse_id and component.sql_warehouse_id_env_var:
            resolved_warehouse_id = os.environ.get(component.sql_warehouse_id_env_var, "")
        if not resolved_warehouse_id:
            raise ValueError(
                f"checks_by_asset[{asset_key.to_user_string()!r}]: sql_warehouse_id is required "
                "(set it directly on the check entry, or sql_warehouse_id_env_var on the component)."
            )
        client = component.workspace.get_client()
        response = client.statement_execution.execute_statement(
            statement=sql, warehouse_id=resolved_warehouse_id, wait_timeout="30s",
        )
        statement_id = response.statement_id
        status = response.status
        elapsed, poll_interval, max_wait = 0, 2, 600
        while status and status.state in (StatementState.PENDING, StatementState.RUNNING) and elapsed < max_wait:
            time.sleep(poll_interval)
            elapsed += poll_interval
            response = client.statement_execution.get_statement(statement_id)
            status = response.status
        if not status or status.state != StatementState.SUCCEEDED:
            raise Exception(f"sql_warehouse_check: statement did not succeed (status={status}).")
        data = response.result.data_array if response.result else None
        count = int(data[0][0]) if data and data[0] and data[0][0] is not None else 0
        return dg.AssetCheckResult(passed=(count == 0), metadata={"violation_count": count})

    return _check


@dataclass
class EnrichedDatabricksWorkspaceComponent(DatabricksWorkspaceComponent):
    """Subclass of `dagster_databricks.DatabricksWorkspaceComponent` adding
    per-task execution, partition-aware job parameters, and SQL-warehouse checks.

    Example:
        ```yaml
        type: dagster_community_components.EnrichedDatabricksWorkspaceComponent
        attributes:
          workspace:
            host: "{{ env.DATABRICKS_HOST }}"
            token: "{{ env.DATABRICKS_TOKEN }}"
          execution: per_task
          partition_parameters:
            site: site
            business_date: date
          checks_by_asset:
            silver/claims:
              sql: "SELECT COUNT(*) FROM silver.claims WHERE claim_id IS NULL"
              blocking: true
          sql_warehouse_id_env_var: DATABRICKS_SQL_WAREHOUSE_ID
        ```
    """

    execution: str = "per_job"
    partition_parameters: Optional[Dict[str, str]] = None
    checks_by_asset: Optional[Dict[str, Dict[str, Any]]] = None
    sql_warehouse_id_env_var: Optional[str] = None

    def build_defs_from_state(self, context: Any, state_path: Optional[Path]) -> dg.Definitions:
        if self.execution not in ("per_job", "per_task"):
            raise ValueError(f"EnrichedDatabricksWorkspaceComponent: execution must be 'per_job' or 'per_task', got {self.execution!r}.")
        if not state_path or not state_path.exists():
            return dg.Definitions()

        workspace_data = deserialize_value(state_path.read_text(encoding="utf-8"), DatabricksWorkspaceData)
        jobs_state = workspace_data.jobs

        assets: List[Any] = []
        for job in jobs_state:
            tasks = job.tasks or []
            if self.execution == "per_task":
                for task in tasks:
                    specs = self.get_asset_specs(task=task, job_name=job.name)
                    if specs:
                        assets.append(self._make_per_task_asset_def(job, task, specs))
            else:
                job_specs: List[Any] = []
                task_key_map: Dict[dg.AssetKey, str] = {}
                for task in tasks:
                    specs = self.get_asset_specs(task=task, job_name=job.name)
                    for spec in specs:
                        job_specs.append(spec)
                        task_key_map[spec.key] = task.task_key
                if job_specs:
                    assets.append(self._make_per_job_asset_def(job, job_specs, task_key_map))

        checks: List[Any] = []
        for asset_key_str, check_cfg in (self.checks_by_asset or {}).items():
            checks.append(_make_sql_warehouse_check(self, dg.AssetKey.from_user_string(asset_key_str), check_cfg))

        return dg.Definitions(assets=assets, asset_checks=checks or None)

    def _make_per_job_asset_def(self, job, specs: List[Any], task_key_map: Dict[dg.AssetKey, str]):
        """Same shape as the native component's own `_create_job_asset_def` --
        one step per JOB -- plus job_parameters from partition_parameters."""
        _self = self
        asset_name = f"databricks_job_{job.job_id}"

        @dg.multi_asset(name=asset_name, specs=specs, can_subset=True)
        def _execution_fn(context: dg.AssetExecutionContext):
            client = _self.workspace.get_client()
            selected_keys = context.selected_asset_keys
            job_task_mapping = (_self.assets_by_job_task_key or {}).get(job.name, {})
            tasks_to_run = [
                task_key for task_key, task_specs in job_task_mapping.items()
                if any(spec.key in selected_keys for spec in task_specs)
            ]
            job_parameters = _resolve_partition_parameters(_self.partition_parameters, context)
            context.log.info(f"Triggering Databricks job {job.job_id} for tasks: {tasks_to_run}")

            run = client.jobs.run_now(
                job_id=job.job_id, only=tasks_to_run if tasks_to_run else None,
                job_parameters=job_parameters,
            )
            run_url = build_job_run_url(_self.workspace.host, job.job_id, run.run_id)
            context.log.info(f"Run URL: {run_url}")

            try:
                client.jobs.wait_get_run_job_terminated_or_skipped(run.run_id)
            except DagsterExecutionInterruptedError:
                context.log.info(f"Run interrupted! Cancelling Databricks job {job.job_id} run {run.run_id}.")
                client.jobs.cancel_run(run.run_id)
                raise

            final_run = client.jobs.get_run(run.run_id)
            state_obj = final_run.state
            result_state = state_obj.result_state if state_obj else None
            if result_state != RunResultState.SUCCESS:
                status_str = result_state.value if result_state else "UNKNOWN"
                error_msg = f"Job {job.job_id} failed: {status_str}. URL: {run_url}"
                context.log.error(error_msg)
                raise Exception(error_msg)

            for spec in specs:
                if spec.key in selected_keys:
                    yield dg.MaterializeResult(
                        asset_key=spec.key,
                        metadata={
                            "dagster-databricks/job_id": dg.MetadataValue.int(job.job_id),
                            "dagster-databricks/run_id": dg.MetadataValue.int(run.run_id),
                            "dagster-databricks/run_url": dg.MetadataValue.url(run_url),
                            "dagster-databricks/task_key": task_key_map.get(spec.key, "unknown"),
                        },
                    )

        return _execution_fn

    def _make_per_task_asset_def(self, job, task, specs: List[Any]):
        """One step per TASK (execution: per_task) -- a blocking check on one
        task's asset stops just that task's downstream, and each task retries
        independently via Dagster's own per-asset retry policy, unlike the
        native per-job shape where every task in a job shares one step."""
        _self = self
        asset_name = f"databricks_job_{job.job_id}_task_{snake_case(task.task_key)}"

        @dg.multi_asset(name=asset_name, specs=specs, can_subset=True)
        def _execution_fn(context: dg.AssetExecutionContext):
            client = _self.workspace.get_client()
            job_parameters = _resolve_partition_parameters(_self.partition_parameters, context)
            context.log.info(f"Triggering Databricks job {job.job_id}, task {task.task_key!r} only")

            run = client.jobs.run_now(
                job_id=job.job_id, only=[task.task_key], job_parameters=job_parameters,
            )
            run_url = build_job_run_url(_self.workspace.host, job.job_id, run.run_id)
            context.log.info(f"Run URL: {run_url}")

            try:
                client.jobs.wait_get_run_job_terminated_or_skipped(run.run_id)
            except DagsterExecutionInterruptedError:
                context.log.info(f"Run interrupted! Cancelling Databricks job {job.job_id} run {run.run_id}.")
                client.jobs.cancel_run(run.run_id)
                raise

            final_run = client.jobs.get_run(run.run_id)
            run_task = next((t for t in (final_run.tasks or []) if t.task_key == task.task_key), None)
            task_state = run_task.state if run_task else None
            result_state = task_state.result_state if task_state else None
            if result_state != RunResultState.SUCCESS:
                status_str = result_state.value if result_state else "UNKNOWN"
                error_msg = f"Job {job.job_id} task {task.task_key!r} failed: {status_str}. URL: {run_url}"
                context.log.error(error_msg)
                raise Exception(error_msg)

            for spec in specs:
                yield dg.MaterializeResult(
                    asset_key=spec.key,
                    metadata={
                        "dagster-databricks/job_id": dg.MetadataValue.int(job.job_id),
                        "dagster-databricks/run_id": dg.MetadataValue.int(run.run_id),
                        "dagster-databricks/run_url": dg.MetadataValue.url(run_url),
                        "dagster-databricks/task_key": task.task_key,
                    },
                )

        return _execution_fn

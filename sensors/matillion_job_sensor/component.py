"""Matillion Job Sensor Component.

Polls the Matillion ETL REST API and triggers a Dagster job when a specified
Matillion job run completes successfully.

Matillion owns the schedule; Dagster reacts to completion.

Matillion ETL REST API: https://{instance}/rest/v1
"""
from typing import Optional
import dagster as dg
from dagster import RunRequest, SensorEvaluationContext, SensorResult, sensor
from dagster._core.definitions.sensor_definition import DefaultSensorStatus
from pydantic import Field


# BEGIN run settings helper (inlined per sensor; keep copies identical, see tests/test_sensor_starts_any_job.py)
def _for_any_job(request):
    """The run request, with settings any job can take.

    Without an op_name, what happened was put on an op called "config". Dagster allows no op of that name, so every such
    run failed before it started. The run gets the same values as JSON in its tag "sensor/event" instead. A tag has to be
    short, so past 4,000 characters the longest values are left out and named in "left_out"."""
    import json

    settings = dict(request.run_config or {})
    ops = dict(settings.get("ops") or {})
    if "config" not in ops:
        return request
    event = ops.pop("config")
    event = event.get("config", event) if isinstance(event, dict) else event
    settings = {**settings, "ops": ops} if ops else {k: v for k, v in settings.items() if k != "ops"}
    text, left_out = json.dumps(event, default=str), []
    while len(text) > 4000 and isinstance(event, dict) and event:
        longest = max(event, key=lambda name: len(json.dumps(event[name], default=str)))
        event = {name: value for name, value in event.items() if name != longest}
        left_out.append(longest)
        text = json.dumps({**event, "left_out": left_out}, default=str)
    return type(request)(
        run_key=request.run_key,
        run_config=settings,
        tags={**request.tags, "sensor/event": text[:4000]},
        job_name=request.job_name,
        partition_key=request.partition_key,
    )
# END run settings helper


class MatillionJobSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a Dagster job when a Matillion ETL job run completes.

    Example:
        ```yaml
        type: dagster_community_components.MatillionJobSensorComponent
        attributes:
          sensor_name: matillion_orders_done
          project: MyProject
          version: default
          job_name: Load Orders
          instance_url_env_var: MATILLION_INSTANCE_URL
          username_env_var: MATILLION_USERNAME
          password_env_var: MATILLION_PASSWORD
          job_name_dagster: downstream_job
        ```
    """

    sensor_name: str = Field(description="Unique sensor name")
    project: str = Field(description="Matillion project name")
    version: str = Field(default="default", description="Matillion project version name")
    job_name: str = Field(description="Matillion job name to monitor")
    job_name_dagster: str = Field(description="Dagster job to trigger when Matillion run completes")
    instance_url_env_var: Optional[str] = Field(default=None, description="Env var with Matillion instance URL", json_schema_extra={"ui:widget": "env_var"})
    username_env_var: Optional[str] = Field(default=None, description="Env var with Matillion username", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with Matillion password", json_schema_extra={"ui:widget": "env_var"})
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a Matillion connection in this project. Its login is used instead of the connection settings here.")
    minimum_interval_seconds: int = Field(default=60, description="Seconds between polls")
    default_status: str = Field(default="running", description="running or stopped")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Matillion Job Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        required_resource_keys = {self.resource_key} if self.resource_key else set()
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running"
            else DefaultSensorStatus.STOPPED
        )

        @sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.minimum_interval_seconds,
            default_status=default_status,
            job_name=_self.job_name_dagster,
            required_resource_keys=required_resource_keys,
        )
        def matillion_job_sensor(context: SensorEvaluationContext, **_resources):
            import os, base64
            try:
                import requests
            except ImportError:
                return SensorResult(skip_reason="requests not installed")

            if _self.resource_key:
                resource = getattr(context.resources, _self.resource_key)
                try:
                    latest = resource.get_latest_run(_self.project, _self.version, _self.job_name)
                except Exception as e:
                    return SensorResult(skip_reason=f"Matillion API error: {e}")
            else:
                instance_url = os.environ.get(_self.instance_url_env_var or "", "").rstrip("/")
                username = os.environ.get(_self.username_env_var or "", "")
                password = os.environ.get(_self.password_env_var or "", "")
                credentials = base64.b64encode(f"{username}:{password}".encode()).decode()
                headers = {"Authorization": f"Basic {credentials}", "Accept": "application/json"}
                try:
                    resp = requests.get(
                        f"{instance_url}/rest/v1/project/name/{_self.project}/version/name/{_self.version}/job/name/{_self.job_name}/runs",
                        headers=headers,
                        params={"limit": 1},
                        timeout=30,
                    )
                    resp.raise_for_status()
                    runs = resp.json()
                    latest = (runs if isinstance(runs, list) else runs.get("runs", [None]))[0] if runs else None
                except Exception as e:
                    return SensorResult(skip_reason=f"Matillion API error: {e}")

            if not latest:
                return SensorResult(skip_reason="No runs found for this job")

            run_id = str(latest.get("id", ""))
            status = (latest.get("state") or latest.get("status") or "").upper()

            cursor = context.cursor or ""
            if status == "SUCCESS" and run_id != cursor:
                return SensorResult(
                    run_requests=[_for_any_job(RunRequest(
                        run_key=run_id,
                        run_config={"ops": {"config": {
                            "project": _self.project,
                            "job_name": _self.job_name,
                            "run_id": run_id,
                        }}},
                    ))],
                    cursor=run_id,
                )

            return SensorResult(skip_reason=f"Run {run_id} status: {status}")

        return dg.Definitions(sensors=[matillion_job_sensor])

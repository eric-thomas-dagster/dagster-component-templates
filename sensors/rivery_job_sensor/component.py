"""Rivery Job Sensor Component.

Polls the Rivery API and triggers a Dagster job when a specified river run
completes successfully. Rivery owns the schedule; Dagster reacts to completion.

Rivery API: https://{region}.rivery.io/api/v1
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


class RiveryJobSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a Dagster job when a Rivery river run completes.

    Example:
        ```yaml
        type: dagster_community_components.RiveryJobSensorComponent
        attributes:
          sensor_name: rivery_salesforce_done
          river_id: "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
          api_token_env_var: RIVERY_API_TOKEN
          job_name: downstream_job
        ```
    """

    sensor_name: str = Field(description="Unique sensor name")
    river_id: str = Field(description="Rivery river (pipeline) ID to monitor")
    job_name: str = Field(description="Dagster job to trigger when river run completes")
    api_token_env_var: Optional[str] = Field(default=None, description="Env var with Rivery API token", json_schema_extra={"ui:widget": "env_var"})
    region: str = Field(default="us2", description="Rivery region (e.g. us2, eu1, ap1)")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of a Rivery connection in this project. Its login is used instead of the connection settings here.")
    minimum_interval_seconds: int = Field(default=60, description="Seconds between polls")
    default_status: str = Field(default="running", description="running or stopped")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Rivery Job Sensor', editable=True)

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
            job_name=_self.job_name,
            required_resource_keys=required_resource_keys,
        )
        def rivery_job_sensor(context: SensorEvaluationContext, **_resources):
            import os
            try:
                import requests
            except ImportError:
                return SensorResult(skip_reason="requests not installed")

            if _self.resource_key:
                resource = getattr(context.resources, _self.resource_key)
                base = resource._base()
                headers = resource._headers()
            else:
                token = os.environ.get(_self.api_token_env_var or "", "")
                base = f"https://{_self.region}.rivery.io/api/v1"
                headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}

            try:
                resp = requests.get(f"{base}/rivers/{_self.river_id}/runs", headers=headers, params={"limit": 1}, timeout=30)
                resp.raise_for_status()
                data = resp.json()
                runs = data.get("runs", data if isinstance(data, list) else [])
                latest = runs[0] if runs else None
            except Exception as e:
                return SensorResult(skip_reason=f"Rivery API error: {e}")

            if not latest:
                return SensorResult(skip_reason="No runs found for this river")

            run_id = str(latest.get("runId", latest.get("id", "")))
            status = (latest.get("status") or latest.get("state") or "").lower()

            cursor = context.cursor or ""
            if status in ("success", "succeeded", "completed") and run_id != cursor:
                return SensorResult(
                    run_requests=[_for_any_job(RunRequest(
                        run_key=run_id,
                        run_config={"ops": {"config": {
                            "river_id": _self.river_id,
                            "run_id": run_id,
                        }}},
                    ))],
                    cursor=run_id,
                )

            return SensorResult(skip_reason=f"Run {run_id} status: {status}")

        return dg.Definitions(sensors=[rivery_job_sensor])

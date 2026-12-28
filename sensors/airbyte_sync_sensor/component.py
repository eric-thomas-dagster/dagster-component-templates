"""Airbyte Sync Sensor Component.

Polls the Airbyte API and triggers a Dagster job when a connection
sync job completes successfully.

Two different Airbyte products, two different poll paths:

  - No resource_key (default): self-hosted/OSS Airbyte's Config API
    (`airbyte_url` + optional Basic auth), polling the single latest job
    for connection_id via `/api/v1/jobs/list`.
  - resource_key set: Airbyte CLOUD via a registered AirbyteResourceComponent
    -- a real `dagster_airbyte.AirbyteCloudWorkspace`. Its client's
    get_jobs_for_connection(connection_id, created_after=cursor) supports a
    genuine incremental filter the OSS Config API doesn't expose, so this
    path can emit one RunRequest per newly-succeeded job since the cursor
    instead of only ever checking the single latest job.

Previously resource_key was declared and wired into required_resource_keys
but never actually read, so setting it silently had no effect and the
sensor always fell back to the OSS Config API path regardless.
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


class AirbyteSyncSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a job when an Airbyte connection sync completes.

    Example:
        ```yaml
        type: dagster_community_components.AirbyteSyncSensorComponent
        attributes:
          sensor_name: airbyte_orders_sync_done
          connection_id: aaaabbbb-cccc-dddd-eeee-ffffffffffff
          airbyte_url: http://localhost:8000
          job_name: process_synced_orders_job
        ```
    """

    sensor_name: str = Field(description="Unique sensor name")
    connection_id: str = Field(description="Airbyte connection UUID")
    airbyte_url: str = Field(default="http://localhost:8000", description="Airbyte server URL")
    username_env_var: Optional[str] = Field(default=None, description="Env var with Airbyte username (Cloud)", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with Airbyte password (Cloud)", json_schema_extra={"ui:widget": "env_var"})
    job_name: str = Field(description="Job to trigger when sync completes")
    minimum_interval_seconds: int = Field(default=60, description="Seconds between polls")
    default_status: str = Field(default="running", description="running or stopped")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional resource key registered by an AirbyteResourceComponent (Airbyte Cloud). "
            "When set, polls run via that resource's real get_jobs_for_connection(connection_id, "
            "created_after=cursor) instead of the inline airbyte_url/username_env_var/"
            "password_env_var OSS Config API path below -- and, since that call supports a real "
            "incremental filter, can emit one RunRequest per newly-succeeded job instead of only "
            "ever checking the single latest one."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Airbyte Sync Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        resource_key = self.resource_key
        required_resource_keys = {resource_key} if resource_key else set()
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
        def airbyte_sync_sensor(context: SensorEvaluationContext, **_resources):
            if resource_key:
                from datetime import datetime, timezone

                _res = getattr(context.resources, resource_key, None)
                if _res is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")

                cursor = context.cursor or ""
                created_after = None
                if cursor:
                    try:
                        created_after = datetime.fromisoformat(cursor)
                    except ValueError:
                        created_after = None

                try:
                    jobs = _res.get_client().get_jobs_for_connection(_self.connection_id, created_after=created_after)
                except Exception as e:
                    return SensorResult(skip_reason=f"Airbyte API error (via resource '{resource_key}'): {e}")

                succeeded = [j for j in jobs if j.status == "succeeded"]
                if not succeeded:
                    return SensorResult(skip_reason=f"No newly-succeeded jobs for connection {_self.connection_id}")

                latest_time = created_after or datetime.fromtimestamp(0, tz=timezone.utc)
                run_requests = []
                for job in succeeded:
                    job_id = str(job.id)
                    run_requests.append(_for_any_job(RunRequest(
                        run_key=job_id,
                        run_config={"ops": {"config": {
                            "connection_id": _self.connection_id,
                            "airbyte_job_id": job_id,
                            "created_at": job.start_time.isoformat() if job.start_time else "",
                        }}},
                    )))
                    ts = job.last_updated_at or job.start_time
                    if ts and ts > latest_time:
                        latest_time = ts
                return SensorResult(run_requests=run_requests, cursor=latest_time.isoformat())

            import os
            try:
                import requests
            except ImportError:
                return SensorResult(skip_reason="requests not installed")

            auth = None
            if _self.username_env_var and _self.password_env_var:
                user = os.environ.get(_self.username_env_var, "")
                pwd = os.environ.get(_self.password_env_var, "")
                auth = (user, pwd)

            try:
                resp = requests.get(
                    f"{_self.airbyte_url}/api/v1/jobs/list",
                    json={"configTypes": ["sync"], "configId": _self.connection_id,
                          "includingJobId": 0, "pagination": {"pageSize": 1}},
                    auth=auth,
                    timeout=30,
                )
                resp.raise_for_status()
                jobs = resp.json().get("jobs", [])
            except Exception as e:
                return SensorResult(skip_reason=f"Airbyte API error: {e}")

            if not jobs:
                return SensorResult(skip_reason="No jobs found for this connection")

            job = jobs[0]
            job_info = job.get("job", {})
            job_id = str(job_info.get("id", ""))
            status = job_info.get("status", "")
            created_at = str(job_info.get("createdAt", ""))

            cursor = context.cursor or ""
            if status == "succeeded" and job_id != cursor:
                return SensorResult(
                    run_requests=[_for_any_job(RunRequest(
                        run_key=job_id,
                        run_config={"ops": {"config": {
                            "connection_id": _self.connection_id,
                            "airbyte_job_id": job_id,
                            "created_at": created_at,
                        }}},
                    ))],
                    cursor=job_id,
                )

            return SensorResult(skip_reason=f"Job {job_id} status: {status}")

        return dg.Definitions(sensors=[airbyte_sync_sensor])

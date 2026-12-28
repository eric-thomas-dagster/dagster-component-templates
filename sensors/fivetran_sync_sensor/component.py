"""Fivetran Sync Sensor Component.

Polls the Fivetran REST API and triggers a Dagster job when a specified
connector's sync completes successfully.

resource_key, when set, genuinely drives the poll via a registered
FivetranResourceComponent's own (real, dagster-fivetran) FivetranWorkspace
-- get_client().get_connector_details(connector_id) returns the exact same
parsed `data` dict shape this sensor already builds by hand from the raw
REST response. Previously resource_key was declared and wired into
required_resource_keys but never actually read, so setting it silently had
no effect and the sensor always fell back to its own inline Basic-auth
requests call using api_key_env_var/api_secret_env_var regardless.
"""
from typing import Optional
import dagster as dg
from dagster import RunRequest, SensorEvaluationContext, SensorResult, sensor
from dagster._core.definitions.sensor_definition import DefaultSensorStatus
from pydantic import Field, model_validator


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


class FivetranSyncSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a job when a Fivetran connector sync completes.

    Example:
        ```yaml
        type: dagster_community_components.FivetranSyncSensorComponent
        attributes:
          sensor_name: fivetran_orders_sync_done
          connector_id: my_connector_id
          api_key_env_var: FIVETRAN_API_KEY
          api_secret_env_var: FIVETRAN_API_SECRET
          job_name: process_synced_orders_job
        ```
    """

    sensor_name: str = Field(description="Unique sensor name")
    connector_id: str = Field(description="Fivetran connector ID")
    api_key_env_var: Optional[str] = Field(default=None, description="Env var containing the Fivetran API key. Required unless resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    api_secret_env_var: Optional[str] = Field(default=None, description="Env var containing the Fivetran API secret. Required unless resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    job_name: str = Field(description="Job to trigger when sync completes")
    minimum_interval_seconds: int = Field(default=60, description="Seconds between polls")
    default_status: str = Field(default="running", description="running or stopped")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional resource key registered by a FivetranResourceComponent. When set, polls "
            "run via that resource's own get_client().get_connector_details(...) method instead "
            "of the inline api_key_env_var/api_secret_env_var below."
        ),
    )

    @model_validator(mode="after")
    def _check_credentials(self):
        if not self.resource_key and not (self.api_key_env_var and self.api_secret_env_var):
            raise ValueError(
                "FivetranSyncSensorComponent: supply resource_key (a registered "
                "FivetranResourceComponent) OR both api_key_env_var and api_secret_env_var."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Fivetran Sync Sensor', editable=True)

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
        def fivetran_sync_sensor(context: SensorEvaluationContext, **_resources):
            if resource_key:
                _res = getattr(context.resources, resource_key, None)
                if _res is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    data = _res.get_client().get_connector_details(_self.connector_id)
                except Exception as e:
                    return SensorResult(skip_reason=f"Fivetran API error (via resource '{resource_key}'): {e}")
            else:
                import os, base64
                try:
                    import requests
                except ImportError:
                    return SensorResult(skip_reason="requests not installed")

                api_key = os.environ.get(_self.api_key_env_var, "")
                api_secret = os.environ.get(_self.api_secret_env_var, "")
                credentials = base64.b64encode(f"{api_key}:{api_secret}".encode()).decode()

                try:
                    resp = requests.get(
                        f"https://api.fivetran.com/v1/connectors/{_self.connector_id}",
                        headers={"Authorization": f"Basic {credentials}"},
                        timeout=30,
                    )
                    resp.raise_for_status()
                    data = resp.json()["data"]
                except Exception as e:
                    return SensorResult(skip_reason=f"Fivetran API error: {e}")

            status = data.get("status", {})
            sync_state = status.get("sync_state", "")
            last_sync = data.get("succeeded_at") or data.get("status", {}).get("last_sync")

            # Cursor tracks the last succeeded_at we processed
            cursor = context.cursor or ""
            if sync_state == "scheduled" and last_sync and last_sync != cursor:
                return SensorResult(
                    run_requests=[_for_any_job(RunRequest(
                        run_key=last_sync,
                        run_config={"ops": {"config": {
                            "connector_id": _self.connector_id,
                            "succeeded_at": last_sync,
                        }}},
                    ))],
                    cursor=last_sync,
                )

            return SensorResult(skip_reason=f"No new sync. State: {sync_state}, last: {last_sync}")

        return dg.Definitions(sensors=[fivetran_sync_sensor])

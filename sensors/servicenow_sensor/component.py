"""ServiceNow Sensor Component.

Polls the ServiceNow Table API and triggers a Dagster job when records
in a specified table reach a target state (e.g., a change ticket is approved).

resource_key, when set, genuinely drives the poll via a registered
ServiceNowResourceComponent's own list_records(...) method (shared
credentials + instance across servicenow_ingestion / servicenow_record_upsert
/ this sensor) -- previously this field was declared and wired into
required_resource_keys but never actually read, so setting it silently had
no effect and the sensor always fell back to instance_env_var/username_env_var/
password_env_var regardless.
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


class ServiceNowSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a job when ServiceNow records match a target state.

    Example:
        ```yaml
        type: dagster_community_components.ServiceNowSensorComponent
        attributes:
          sensor_name: snow_change_approved_sensor
          instance_env_var: SNOW_INSTANCE
          username_env_var: SNOW_USERNAME
          password_env_var: SNOW_PASSWORD
          table: change_request
          sysparm_query: "state=approved^assignment_group=data_engineering"
          job_name: execute_approved_change_job
        ```
    """

    sensor_name: str = Field(description="Unique sensor name")
    instance_env_var: Optional[str] = Field(default=None, description="Env var with ServiceNow instance name (e.g. mycompany). Required unless resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    username_env_var: Optional[str] = Field(default=None, description="Env var with ServiceNow username. Required unless resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with ServiceNow password. Required unless resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    table: str = Field(description="ServiceNow table to query (e.g. change_request, incident)")
    sysparm_query: str = Field(description="ServiceNow encoded query string to filter records")
    job_name: str = Field(description="Job to trigger when matching records are found")
    sysparm_fields: str = Field(
        default="sys_id,number,state,short_description,sys_updated_on",
        description="Comma-separated fields to return",
    )
    minimum_interval_seconds: int = Field(default=120, description="Seconds between polls")
    default_status: str = Field(default="running", description="running or stopped")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional resource key registered by a ServiceNowResourceComponent. When set, "
            "polls run via that resource's own list_records(...) method instead of the inline "
            "instance_env_var/username_env_var/password_env_var below -- shares one ServiceNow "
            "credential with servicenow_ingestion and servicenow_record_upsert."
        ),
    )

    @model_validator(mode="after")
    def _check_credentials(self):
        if not self.resource_key and not (self.instance_env_var and self.username_env_var and self.password_env_var):
            raise ValueError(
                "ServiceNowSensorComponent: supply resource_key (a registered "
                "ServiceNowResourceComponent) OR all of instance_env_var/username_env_var/password_env_var."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Service Now Sensor', editable=True)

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
        def snow_sensor(context: SensorEvaluationContext, **_resources):
            cursor = context.cursor or ""
            # Append sys_updated_on > cursor to the query if we have a cursor
            query = _self.sysparm_query
            if cursor:
                query += f"^sys_updated_on>{cursor}"
            fields = [f.strip() for f in _self.sysparm_fields.split(",") if f.strip()]

            if resource_key:
                _res = getattr(context.resources, resource_key, None)
                if _res is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    records = _res.list_records(
                        _self.table,
                        query=query,
                        fields=fields,
                        limit=100,
                    )
                except Exception as e:
                    return SensorResult(skip_reason=f"ServiceNow API error (via resource '{resource_key}'): {e}")
            else:
                import os
                try:
                    import requests
                except ImportError:
                    return SensorResult(skip_reason="requests not installed")

                instance = os.environ.get(_self.instance_env_var, "")
                username = os.environ.get(_self.username_env_var, "")
                password = os.environ.get(_self.password_env_var, "")

                try:
                    resp = requests.get(
                        f"https://{instance}.service-now.com/api/now/table/{_self.table}",
                        auth=(username, password),
                        params={
                            "sysparm_query": query,
                            "sysparm_fields": _self.sysparm_fields,
                            "sysparm_limit": 100,
                            "sysparm_order_by": "sys_updated_on",
                        },
                        headers={"Accept": "application/json"},
                        timeout=30,
                    )
                    resp.raise_for_status()
                    records = resp.json().get("result", [])
                except Exception as e:
                    return SensorResult(skip_reason=f"ServiceNow API error: {e}")

            if not records:
                return SensorResult(skip_reason="No matching records found")

            latest_updated = cursor
            run_requests = []
            for record in records:
                sys_id = record.get("sys_id", "")
                updated = record.get("sys_updated_on", "")
                run_requests.append(_for_any_job(RunRequest(
                    run_key=f"{sys_id}-{updated}",
                    run_config={"ops": {"config": {
                        "table": _self.table,
                        "sys_id": sys_id,
                        "number": record.get("number", ""),
                        "state": record.get("state", ""),
                        "short_description": record.get("short_description", ""),
                        "sys_updated_on": updated,
                    }}},
                )))
                if updated > latest_updated:
                    latest_updated = updated

            return SensorResult(run_requests=run_requests, cursor=latest_updated)

        return dg.Definitions(sensors=[snow_sensor])

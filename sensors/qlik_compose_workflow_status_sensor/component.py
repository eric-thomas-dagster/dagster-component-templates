"""Qlik Compose Workflow Status Sensor Component.

Polls the Compose REST API and triggers a Dagster job when a workflow
transitions to a target state.
"""
from typing import List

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


class QlikComposeWorkflowStatusSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a Dagster job when a Compose workflow hits a target state.

    Example:

        ```yaml
        type: dagster_community_components.QlikComposeWorkflowStatusSensorComponent
        attributes:
          sensor_name: finance_dw_done
          project: FinanceDW
          workflow: FullBuildAndPopulate
          target_states: [COMPLETED]
          job_name: refresh_downstream_marts
          resource_key: qlik_compose_resource
        ```
    """

    sensor_name: str = Field(description="Unique sensor name.")
    project: str = Field(description="Compose project.")
    workflow: str = Field(description="Compose workflow.")
    target_states: List[str] = Field(default_factory=lambda: ["COMPLETED"])
    job_name: str = Field(description="Job to trigger.")
    resource_key: str = Field(default="qlik_compose_resource")
    minimum_interval_seconds: int = Field(default=60)
    default_status: str = Field(default="running")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Qlik Compose Workflow Status Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        required_resource_keys = {self.resource_key}
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running"
            else DefaultSensorStatus.STOPPED
        )
        target_upper = {s.upper() for s in self.target_states}

        @sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.minimum_interval_seconds,
            default_status=default_status,
            job_name=_self.job_name,
            required_resource_keys=required_resource_keys,
        )
        def qlik_compose_workflow_status_sensor(context: SensorEvaluationContext, **_resources):
            try:
                import requests
            except ImportError:
                return SensorResult(skip_reason="requests not installed")

            resource = getattr(context.resources, _self.resource_key)
            session = requests.Session()
            session.verify = resource.verify_ssl
            headers = resource.get_auth_headers()

            login_body = resource.login_body()
            if login_body is not None:
                try:
                    r = session.post(f"{resource.api_base}/login", json=login_body, timeout=30)
                    if r.status_code >= 300:
                        return SensorResult(skip_reason=f"Compose login failed: {r.status_code}")
                except Exception as e:
                    return SensorResult(skip_reason=f"Compose login error: {e}")

            try:
                resp = session.get(resource.workflow_url(_self.project, _self.workflow), headers=headers, timeout=30)
                resp.raise_for_status()
                body = resp.json() or {}
            except Exception as e:
                return SensorResult(skip_reason=f"Compose workflow lookup error: {e}")

            wf = body.get("workflow") or body
            state = (wf.get("state") or "").upper()
            last_completion = wf.get("last_completion_time") or wf.get("last_run_time") or ""

            if state not in target_upper:
                return SensorResult(skip_reason=f"State {state!r} not in target set {sorted(target_upper)}")

            cursor = context.cursor or ""
            fingerprint = f"{state}|{last_completion}"
            if fingerprint == cursor:
                return SensorResult(skip_reason=f"Already processed {fingerprint}")

            return SensorResult(
                run_requests=[
                    _for_any_job(RunRequest(
                        run_key=fingerprint,
                        run_config={
                            "ops": {
                                "config": {
                                    "qlik_project": _self.project,
                                    "qlik_workflow": _self.workflow,
                                    "state": state,
                                    "completion_time": last_completion,
                                }
                            }
                        },
                    ))
                ],
                cursor=fingerprint,
            )

        return dg.Definitions(sensors=[qlik_compose_workflow_status_sensor])

"""TM1 Process Status Sensor Component.

Polls TM1's ActiveThreads / process execution history and triggers a Dagster
job when a TI process transitions to a target status (e.g. CompletedSuccessfully,
Aborted, HasMinorErrors).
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


class TM1ProcessStatusSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a Dagster job when a TM1 process hits a target status.

    TM1 exposes recent process executions via a queryable log; the sensor
    polls, filters to the target `process_name`, and fires on new records
    matching `target_statuses`. Cursor = last processed execution ID so
    we never re-fire on the same run.

    Common statuses:
      - CompletedSuccessfully
      - CompletedWithMessages
      - HasMinorErrors
      - Aborted
      - QuitCalled

    Example (alert on any error):

        ```yaml
        type: dagster_community_components.TM1ProcessStatusSensorComponent
        attributes:
          sensor_name: gl_load_error_alert
          process_name: LoadActualsFromGL
          target_statuses: [HasMinorErrors, Aborted, QuitCalled]
          job_name: page_oncall_tm1_error
          resource_key: tm1_resource
        ```
    """

    sensor_name: str = Field(description="Unique sensor name.")
    process_name: str = Field(description="TI process name to watch.")
    target_statuses: List[str] = Field(
        default_factory=lambda: ["CompletedSuccessfully"],
        description="Statuses that should trigger the job. Common: CompletedSuccessfully, HasMinorErrors, Aborted, QuitCalled.",
    )
    job_name: str = Field(description="Job to trigger on status match.")
    resource_key: str = Field(default="tm1_resource", description="Resource key to look up.")
    minimum_interval_seconds: int = Field(default=60, description="Seconds between polls.")
    default_status: str = Field(default="running", description="running | stopped")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='TM 1 Process Status Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        required_resource_keys = {self.resource_key}
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running"
            else DefaultSensorStatus.STOPPED
        )
        target_upper = {s for s in self.target_statuses}

        @sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.minimum_interval_seconds,
            default_status=default_status,
            job_name=_self.job_name,
            required_resource_keys=required_resource_keys,
        )
        def tm1_process_status_sensor(context: SensorEvaluationContext, **_resources):
            try:
                import requests
            except ImportError:
                return SensorResult(skip_reason="requests not installed")

            resource = getattr(context.resources, _self.resource_key)
            session = requests.Session()
            session.verify = resource.verify_ssl
            headers = resource.get_auth_headers()

            # TM1 v11.4+ exposes process execution logs via TransactionLog / MessageLog.
            # We use the process detail endpoint's history sub-collection.
            url = f"{resource.process_url(_self.process_name)}?$expand=LastMessage,ExecutionCounts"
            try:
                resp = session.get(url, headers=headers, timeout=30)
                resp.raise_for_status()
                body = resp.json() or {}
            except Exception as e:
                return SensorResult(skip_reason=f"TM1 process lookup error: {e}")

            last_msg = body.get("LastMessage") or {}
            status = last_msg.get("Status") or last_msg.get("StatusCode") or ""
            execution_id = last_msg.get("ExecutionID") or last_msg.get("ID") or ""

            if status not in target_upper:
                return SensorResult(skip_reason=f"Status {status!r} not in target set {sorted(target_upper)}")

            cursor = context.cursor or ""
            fingerprint = f"{status}|{execution_id}"
            if fingerprint == cursor:
                return SensorResult(skip_reason=f"Already processed {fingerprint}")

            return SensorResult(
                run_requests=[
                    _for_any_job(RunRequest(
                        run_key=fingerprint,
                        run_config={
                            "ops": {
                                "config": {
                                    "tm1_process": _self.process_name,
                                    "status": status,
                                    "execution_id": execution_id,
                                }
                            }
                        },
                    ))
                ],
                cursor=fingerprint,
            )

        return dg.Definitions(sensors=[tm1_process_status_sensor])

"""PagerDutyIncidentSensorComponent.

Polls PagerDuty's REST API for incidents. Triggers a RunRequest per new incident since the cursor (incident `created_at`). Token-authed.
"""
from typing import Dict, List, Optional

import dagster as dg
from dagster import (
    AssetKey,
    AssetSelection,
    DefaultSensorStatus,
    RunRequest,
    SensorDefinition,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    sensor,
)
from pydantic import Field


class PagerDutyIncidentSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a run when PagerDuty incidents are created or change state."""

    sensor_name: str = Field(description="Unique sensor name.")
    asset_keys: List[str] = Field(description="Slash-separated asset keys to materialize when an event matches.")
    minimum_interval_seconds: int = Field(default=60, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="'RUNNING' or 'STOPPED'.")
    api_key_env_var: str = Field(default="PAGERDUTY_API_KEY", description="Env var with the PagerDuty REST API key.", json_schema_extra={"ui:widget": "env_var"})
    statuses: List[str] = Field(default=["triggered", "acknowledged"], description="Incident statuses to listen for.")
    urgencies: List[str] = Field(default=["high"], description="Incident urgencies to listen for.")
    dynamic_partitions_name: Optional[str] = Field(
        default=None,
        description=(
            "Opt-in. Name of a dynamic partitions definition. When set, each new incident ID is added as a "
            "partition and its run targets that partition, so every incident gets its own partition (and an "
            "audit or triage asset can be read back per incident). The target assets must be partitioned by "
            "this same dynamic partitions definition."
        ),
    )
    incident_tags: bool = Field(
        default=False,
        description=(
            "Opt-in. Add per-incident run tags: pagerduty/incident_id, pagerduty/incident_number, "
            "pagerduty/summary, pagerduty/url and pagerduty/service. Agents read them with {tag.pagerduty/incident_id} "
            "in their prompt; the status, urgency and service tags are always set."
        ),
    )


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Pager Duty Incident Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        targets = [AssetKey.from_user_string(k) for k in self.asset_keys]

        def sensor_fn(context: SensorEvaluationContext, **_resources):
            import os
            try:
                import requests
            except ImportError:
                return SkipReason("requests not installed")
            tok = os.environ.get(_self.api_key_env_var, "")
            if not tok:
                return SkipReason(f"{_self.api_key_env_var} not set")
            params = [("limit", 100)]
            for s in _self.statuses:
                params.append(("statuses[]", s))
            for u in _self.urgencies:
                params.append(("urgencies[]", u))
            if context.cursor:
                params.append(("since", context.cursor))
            try:
                resp = requests.get(
                    "https://api.pagerduty.com/incidents",
                    headers={"Authorization": f"Token token={tok}", "Accept": "application/vnd.pagerduty+json;version=2"},
                    params=params, timeout=30,
                )
                resp.raise_for_status()
            except Exception as e:
                return SkipReason(f"PagerDuty error: {e}")
            incidents = resp.json().get("incidents", [])
            if not incidents:
                return SkipReason("no new incidents")
            latest = max(i["created_at"] for i in incidents)
            context.update_cursor(latest)
            return _build_result(incidents, targets, _self.dynamic_partitions_name, _self.incident_tags)


        sensor_def = SensorDefinition(
            name=self.sensor_name,
            evaluation_fn=sensor_fn,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else DefaultSensorStatus.STOPPED,
            asset_selection=AssetSelection.assets(*targets),
        )
        return dg.Definitions(sensors=[sensor_def])


def _incident_tags(incident: Dict, include_incident: bool) -> Dict[str, str]:
    """Run tags for one incident. Dagster tag values must be strings, so missing fields become ''."""
    service = (incident.get("service") or {}).get("summary") or ""
    tags = {"status": str(incident.get("status") or ""), "urgency": str(incident.get("urgency") or ""), "service": service[:80]}
    if include_incident:
        tags.update({
            "pagerduty/incident_id": str(incident.get("id") or ""),
            "pagerduty/incident_number": str(incident.get("incident_number") or ""),
            "pagerduty/summary": str(incident.get("title") or incident.get("summary") or "")[:200],
            "pagerduty/url": str(incident.get("html_url") or ""),
            "pagerduty/service": service[:200],
        })
    return tags


def _build_result(incidents: List[Dict], targets: List[AssetKey], dynamic_partitions_name: Optional[str], include_incident: bool) -> SensorResult:
    """One RunRequest per incident (run_key = incident ID, so an incident never runs twice). With
    dynamic_partitions_name set, the incident IDs are registered as partitions in the same tick and
    each run targets its incident's partition."""
    from dagster import AddDynamicPartitionsRequest

    run_requests = [
        RunRequest(
            run_key=i["id"],
            asset_selection=targets,
            partition_key=i["id"] if dynamic_partitions_name else None,
            tags=_incident_tags(i, include_incident),
        )
        for i in incidents
    ]
    dynamic_requests = (
        [AddDynamicPartitionsRequest(partitions_def_name=dynamic_partitions_name, partition_keys=sorted({i["id"] for i in incidents}))]
        if dynamic_partitions_name
        else []
    )
    return SensorResult(run_requests=run_requests, dynamic_partitions_requests=dynamic_requests)

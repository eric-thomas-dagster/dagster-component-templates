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


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class PagerDutyIncidentSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a run when PagerDuty incidents are created or change state."""

    sensor_name: str = Field(description="Unique sensor name.")
    asset_keys: Optional[List[str]] = Field(default=None, description="Slash-separated asset keys to materialize when an event matches. Set this or job_name.")
    job_name: Optional[str] = Field(default=None, description="Name of the job to run instead. Set this or asset_keys.")
    minimum_interval_seconds: int = Field(default=60, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="'RUNNING' or 'STOPPED'.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a PagerDuty connection in this project (a pagerduty_resource component). It fills in whichever of these are left empty: api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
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
        self = _use_connection(self, context, {"api_key_env_var": "api_token_env_var"})
        _self = self
        if bool(self.job_name) == bool(self.asset_keys):
            raise ValueError(f"{type(self).__name__} {self.sensor_name!r}: set {'only one of' if self.job_name else 'either'} job_name or asset_keys.")
        targets = [AssetKey.from_user_string(k) for k in self.asset_keys] if self.asset_keys else None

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
            **({"job_name": self.job_name} if self.job_name else {"asset_selection": AssetSelection.assets(*targets)}),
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

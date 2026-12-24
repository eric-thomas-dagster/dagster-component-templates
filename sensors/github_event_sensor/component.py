"""GithubEventSensorComponent.

Polls the GitHub Events API for a repo and triggers a RunRequest for each new event of the specified types. Cursor stored as last-seen event ID. Personal access token used via env var.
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
def _use_connection(component, context, settings, required=()):
    """Fill the settings a step leaves empty from the connection its `resource_key` names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {component.resource_key!r} reads {match.group(1)}, which isn't set.")
        return value

    if component.resource_key:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        found, others = None, []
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
                key = attributes.get("resource_key")
                if not key:  # left out: the connection goes by its component's default name
                    module, _, name = doc["type"].rpartition(".")
                    try:
                        key = getattr(importlib.import_module(module), name).model_fields["resource_key"].default
                    except (ImportError, AttributeError, KeyError, ValueError):
                        continue
                others.append(str(key))
                if key == component.resource_key:
                    found = attributes
        if found is None:
            raise ValueError(
                f"resource_key={component.resource_key!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        updates = {}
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
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or resource_key to a connection that has it.")
    return component
# END connection helper


class GithubEventSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a run when a GitHub repo has new events (PRs opened/merged, pushes, issues)."""

    sensor_name: str = Field(description="Unique sensor name.")
    asset_keys: List[str] = Field(description="Slash-separated asset keys to materialize when an event matches.")
    minimum_interval_seconds: int = Field(default=60, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="'RUNNING' or 'STOPPED'.")
    repo: str = Field(description="GitHub repo in 'owner/name' form.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a GitHub connection in this project (a github_resource component). It fills in whichever of these are left empty: token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    token_env_var: str = Field(default="GITHUB_TOKEN", description="Env var with a GitHub PAT (or unset for public repos with rate-limited unauthed access).", json_schema_extra={"ui:widget": "env_var"})
    event_types: List[str] = Field(default=["PullRequestEvent", "PushEvent", "IssuesEvent"], description="GitHub event_type names to listen for.")


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Github Event Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"token_env_var": "token_env_var"})
        _self = self
        targets = [AssetKey.from_user_string(k) for k in self.asset_keys]

        def sensor_fn(context: SensorEvaluationContext, **_resources):
            import os
            try:
                import requests
            except ImportError:
                return SkipReason("requests not installed")
            url = f"https://api.github.com/repos/{_self.repo}/events"
            headers = {"Accept": "application/vnd.github+json"}
            tok = os.environ.get(_self.token_env_var, "")
            if tok:
                headers["Authorization"] = f"Bearer {tok}"
            try:
                resp = requests.get(url, headers=headers, timeout=30)
                resp.raise_for_status()
            except Exception as e:
                return SkipReason(f"GitHub error: {e}")
            events = resp.json()
            last_seen = context.cursor or ""
            new_events = []
            for e in events:
                if e["id"] == last_seen:
                    break
                if e["type"] in _self.event_types:
                    new_events.append(e)
            if not new_events:
                return SkipReason("no new matching events")
            context.update_cursor(events[0]["id"])
            return SensorResult(run_requests=[
                RunRequest(run_key=e["id"], asset_selection=targets, tags={"event_type": e["type"], "actor": e.get("actor", {}).get("login", "")[:80]})
                for e in new_events
            ])


        sensor_def = SensorDefinition(
            name=self.sensor_name,
            evaluation_fn=sensor_fn,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else DefaultSensorStatus.STOPPED,
            asset_selection=AssetSelection.assets(*targets),
        )
        return dg.Definitions(sensors=[sensor_def])

"""ZendeskTicketSensorComponent.

Uses Zendesk's Incremental Tickets export API to find tickets created or updated since the cursor. Triggers a RunRequest per new ticket. Token-authed.

Opt-in per-event mode (`per_event_runs: true`) tags each run with the ticket's id, URL, subject,
status and priority, and hands the ticket itself to the run -- as JSON in the `agentic/input` run
tag that agentic_pipeline reads as `{input}`, as op config, and/or as a dynamic partition keyed by
the ticket id (`event_payload_target`). Unset, nothing changes.
"""
import json
from typing import Dict, List, Literal, Optional

import dagster as dg
from dagster import (
    AddDynamicPartitionsRequest,
    AssetKey,
    AssetSelection,
    DefaultSensorStatus,
    RunRequest,
    SensorDefinition,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
)
from pydantic import Field


# BEGIN event payload helpers -- the same block (same field names, same behavior) lives in
# webhook_inbox_sensor, zendesk_ticket_sensor and jira_issue_sensor; keep them in step.
EVENT_PAYLOAD_TARGETS = ("tag", "run_config", "dynamic_partition")
MIN_PAYLOAD_TAG_CHARS = 256


def _dotted_get(obj, dotted_path: str):
    """(value, found) for a dotted path ('fields.status.name') into nested dicts."""
    current = obj
    for part in dotted_path.split("."):
        if not isinstance(current, dict) or part not in current:
            return None, False
        current = current[part]
    return current, True


def project_payload_fields(event, payload_fields):
    """Keep only `payload_fields` (dotted paths) of `event`, nested as in the original. A path the
    event lacks is left out. No fields -> the whole event."""
    if not payload_fields:
        return event
    out: dict = {}
    for path in payload_fields:
        value, found = _dotted_get(event, path)
        if not found:
            continue
        parts = path.split(".")
        node = out
        for part in parts[:-1]:
            child = node.get(part)
            if not isinstance(child, dict):
                child = node[part] = {}
            node = child
        node[parts[-1]] = value
    return out


def payload_tag_value(payload, event_id: str, pointer, max_chars: int) -> str:
    """The event as compact JSON for a run tag. Over `max_chars` it becomes a smaller, still-valid
    JSON envelope instead: {event_id, truncated: true, original_chars, full_event_at: <pointer>,
    preview: <start of the JSON text>}, so the run knows it holds a partial event and where the
    whole one is."""
    full = json.dumps(payload, default=str, separators=(",", ":"))
    if len(full) <= max_chars:
        return full
    envelope = {"event_id": event_id, "truncated": True, "original_chars": len(full), "full_event_at": pointer}
    bare = json.dumps(envelope, default=str, separators=(",", ":"))
    preview = full[: max(max_chars - len(bare) - len(',"preview":""'), 0)]
    while preview:
        candidate = json.dumps({**envelope, "preview": preview}, default=str, separators=(",", ":"))
        if len(candidate) <= max_chars:
            return candidate
        # JSON escaping grew it (quotes, backslashes): cut by the overshoot and retry.
        preview = preview[: len(preview) - (len(candidate) - max_chars)]
    return bare


def check_event_options(per_event_runs, targets, op_name, partition_name, max_chars):
    """Load-time validation of the per-event options. Returns the de-duplicated target list."""
    targets = list(dict.fromkeys(targets or []))
    unknown = [t for t in targets if t not in EVENT_PAYLOAD_TARGETS]
    if unknown:
        raise ValueError(f"event_payload_target: unknown value(s) {unknown}; allowed: {list(EVENT_PAYLOAD_TARGETS)}")
    if targets and not per_event_runs:
        raise ValueError("event_payload_target is set but per_event_runs is false; set per_event_runs: true")
    if "run_config" in targets and not op_name:
        raise ValueError("event_payload_target 'run_config' needs event_payload_op (the op/asset op name to configure)")
    if "dynamic_partition" in targets and not partition_name:
        raise ValueError("event_payload_target 'dynamic_partition' needs dynamic_partition_name")
    if max_chars < MIN_PAYLOAD_TAG_CHARS:
        raise ValueError(f"max_payload_tag_chars must be >= {MIN_PAYLOAD_TAG_CHARS}, got {max_chars}")
    return targets


def event_run_parts(targets, *, event_id, payload, pointer, payload_tag, op_name, max_chars):
    """(tags, run_config, partition_key) carrying one event to its run, per `targets`."""
    tags, run_config, partition_key = {}, {}, None
    if "tag" in targets:
        tags[payload_tag] = payload_tag_value(payload, event_id, pointer, max_chars)
    if "run_config" in targets:
        run_config = {"ops": {op_name: {"config": {"event_id": event_id, "event": payload}}}}
    if "dynamic_partition" in targets:
        partition_key = event_id
    return tags, run_config, partition_key
# END event payload helpers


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


class ZendeskTicketSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a run when Zendesk has new or updated tickets matching a query. With per_event_runs, each run is tagged zendesk/ticket_id, zendesk/url, zendesk/subject, zendesk/status, zendesk/priority and carries the ticket itself (event_payload_target)."""

    sensor_name: str = Field(description="Unique sensor name.")
    asset_keys: Optional[List[str]] = Field(default=None, description="Slash-separated asset keys to materialize when an event matches. Set this or job_name.")
    job_name: Optional[str] = Field(default=None, description="Name of the job to run instead. Set this or asset_keys.")
    minimum_interval_seconds: int = Field(default=60, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="'RUNNING' or 'STOPPED'.")
    subdomain: Optional[str] = Field(default=None, description="Zendesk subdomain (e.g. 'mycompany' for mycompany.zendesk.com).")
    email: Optional[str] = Field(default=None, description="Zendesk user email used with the API token.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Zendesk connection in this project (a zendesk_resource component). It fills in whichever of these are left empty: subdomain, email, api_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_token_env_var: str = Field(default="ZENDESK_API_TOKEN", description="Env var with the Zendesk API token.", json_schema_extra={"ui:widget": "env_var"})
    statuses: Optional[List[str]] = Field(default=None, description="Optional ticket statuses to filter on (e.g. ['new', 'open']).")
    retrigger_on_update: Optional[bool] = Field(
        default=None,
        description="Whether a ticket updated later launches again. false / unset (this sensor's existing behavior): "
                    "run_key = ticket id, one run per ticket ever. true: run_key = ticket id + its updated_at.",
    )
    # --- per-event options (opt-in; all unset = the sensor behaves exactly as before) ---
    per_event_runs: bool = Field(
        default=False,
        description="Turn on per-event mode: one RunRequest per ticket, run_key = its stable id, tagged with the "
                    "ticket's identifiers, and carrying the ticket itself as event_payload_target says. Needed "
                    "for event_payload_target.",
    )
    event_payload_target: List[Literal["tag", "run_config", "dynamic_partition"]] = Field(
        default_factory=list,
        description="Where the full ticket goes on its run (any combination; needs per_event_runs): 'tag' -- as JSON "
                    "in the event_payload_tag run tag (default 'agentic/input', which agentic_pipeline reads as {input}); "
                    "'run_config' -- as {'ops': {event_payload_op: {'config': {'event_id', 'event'}}}}; "
                    "'dynamic_partition' -- the ticket id is added to dynamic_partition_name and that partition is "
                    "requested.",
    )
    event_payload_tag: str = Field(
        default="agentic/input",
        description="Run tag that holds the ticket JSON for target 'tag'. The default is agentic_pipeline's "
                    "run_input_tag default, so `{input}` in that pipeline's prompts becomes the ticket.",
    )
    event_payload_op: Optional[str] = Field(
        default=None,
        description="Op name (an asset's op name) that receives the ticket as config for target 'run_config'. That "
                    "op must declare config fields event_id and event, or the run is rejected.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="DynamicPartitionsDefinition name for target 'dynamic_partition' -- the same name as the target "
                    "asset's (agentic_pipeline: partition_type dynamic + dynamic_partition_name).",
    )
    payload_fields: Optional[List[str]] = Field(
        default=None,
        description="Dotted paths of the ticket to keep in the payload (e.g. ['id', 'subject', 'description', 'status']); others are dropped. Unset "
                    "= the whole ticket. Use it to stay under max_payload_tag_chars.",
    )
    max_payload_tag_chars: int = Field(
        default=4000,
        description="Longest event_payload_tag value. A larger ticket is replaced by a valid JSON envelope "
                    "{event_id, truncated: true, original_chars, full_event_at, preview} pointing at the whole ticket "
                    "(the ticket's REST URL). Minimum 256. run_config is not truncated.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Zendesk Ticket Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"subdomain": "subdomain", "email": "email", "api_token_env_var": "api_token_env_var"}, required=["subdomain", "email"])
        _self = self
        if bool(self.job_name) == bool(self.asset_keys):
            raise ValueError(f"{type(self).__name__} {self.sensor_name!r}: set {'only one of' if self.job_name else 'either'} job_name or asset_keys.")
        targets = [AssetKey.from_user_string(k) for k in self.asset_keys] if self.asset_keys else None
        payload_targets = check_event_options(
            self.per_event_runs, self.event_payload_target, self.event_payload_op,
            self.dynamic_partition_name, self.max_payload_tag_chars,
        )
        retrigger = bool(self.retrigger_on_update)

        def sensor_fn(context: SensorEvaluationContext, **_resources):
            import os
            try:
                import requests
            except ImportError:
                return SkipReason("requests not installed")
            tok = os.environ.get(_self.api_token_env_var, "")
            if not tok:
                return SkipReason(f"{_self.api_token_env_var} not set")
            start_time = int(context.cursor or 0)
            url = f"https://{_self.subdomain}.zendesk.com/api/v2/incremental/tickets.json"
            try:
                resp = requests.get(url, params={"start_time": start_time}, auth=(f"{_self.email}/token", tok), timeout=30)
                resp.raise_for_status()
            except Exception as e:
                return SkipReason(f"Zendesk error: {e}")
            data = resp.json()
            tickets = data.get("tickets", [])
            if _self.statuses:
                tickets = [t for t in tickets if t.get("status") in _self.statuses]
            if not tickets:
                return SkipReason("no new tickets")
            context.update_cursor(str(data.get("end_time", start_time)))

            def _run_key(t: dict) -> str:
                return f"{t['id']}:{t.get('updated_at', '')}" if retrigger else str(t["id"])

            def _tags(t: dict) -> Dict[str, str]:
                return {"status": t.get("status", ""), "priority": t.get("priority", "") or "none"}

            if not _self.per_event_runs:
                return SensorResult(run_requests=[
                    RunRequest(run_key=_run_key(t), asset_selection=targets, tags=_tags(t))
                    for t in tickets
                ])

            base = f"https://{_self.subdomain}.zendesk.com"
            run_requests, new_partitions = [], []
            for t in tickets:
                ticket_id = str(t["id"])
                tags = {
                    **_tags(t),
                    "zendesk/ticket_id": ticket_id,
                    "zendesk/url": f"{base}/agent/tickets/{ticket_id}",
                    "zendesk/subject": str(t.get("subject") or "")[:200],
                    "zendesk/status": str(t.get("status") or ""),
                    "zendesk/priority": str(t.get("priority") or ""),
                    "zendesk/updated_at": str(t.get("updated_at") or ""),
                }
                extra_tags, run_config, partition_key = event_run_parts(
                    payload_targets, event_id=ticket_id, payload=project_payload_fields(t, _self.payload_fields),
                    pointer=f"{base}/api/v2/tickets/{ticket_id}.json", payload_tag=_self.event_payload_tag,
                    op_name=_self.event_payload_op, max_chars=_self.max_payload_tag_chars,
                )
                tags.update(extra_tags)
                if partition_key is not None:
                    new_partitions.append(partition_key)
                run_requests.append(RunRequest(
                    run_key=_run_key(t), asset_selection=targets, tags=tags,
                    run_config=run_config, partition_key=partition_key,
                ))
            dynamic_requests = (
                [AddDynamicPartitionsRequest(partitions_def_name=_self.dynamic_partition_name,
                                             partition_keys=list(dict.fromkeys(new_partitions)))]
                if new_partitions else []
            )
            return SensorResult(run_requests=run_requests, dynamic_partitions_requests=dynamic_requests)


        sensor_def = SensorDefinition(
            name=self.sensor_name,
            evaluation_fn=sensor_fn,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else DefaultSensorStatus.STOPPED,
            **({"job_name": self.job_name} if self.job_name else {"asset_selection": AssetSelection.assets(*targets)}),
        )
        return dg.Definitions(sensors=[sensor_def])

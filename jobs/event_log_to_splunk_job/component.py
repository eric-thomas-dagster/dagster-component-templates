"""EventLogToSplunkJobComponent.

Op-shaped job that ships new Dagster event log entries to Splunk via
the HTTP Event Collector (HEC). Complements `dagster_plus_to_siem_job`
(which is Dagster+ audit-log specific and multi-destination) — this
one is Dagster OSS event-log specific and Splunk-only, simpler shape.

Splunk HEC: POST https://<host>:8088/services/collector/event with
Authorization: Splunk <hec-token>.
"""

import json
import os
import time
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


CURSOR_TAG = "event_log_to_splunk/last_storage_id"

DEFAULT_EVENT_TYPES = [
    dg.DagsterEventType.PIPELINE_START,
    dg.DagsterEventType.PIPELINE_SUCCESS,
    dg.DagsterEventType.PIPELINE_FAILURE,
    dg.DagsterEventType.STEP_FAILURE,
    dg.DagsterEventType.ASSET_MATERIALIZATION,
    dg.DagsterEventType.ASSET_OBSERVATION,
    dg.DagsterEventType.ASSET_CHECK_EVALUATION,
]


def _hec_event(rec, sourcetype: str, index: Optional[str]) -> Dict[str, Any]:
    e = rec.event_log_entry
    de = e.dagster_event
    body: Dict[str, Any] = {
        "time": e.timestamp,
        "source": "dagster",
        "sourcetype": sourcetype,
        "event": {
            "storage_id": rec.storage_id,
            "run_id": e.run_id,
            "job_name": e.job_name,
            "event_type": de.event_type_value if de else None,
            "step_key": e.step_key,
            "asset_key": de.asset_key.to_user_string() if de and de.asset_key else None,
            "message": e.message[:2000] if e.message else None,
        },
    }
    if index:
        body["index"] = index
    return body



# BEGIN event log reader (inlined per component; keep copies identical, see tests/test_event_log_jobs.py)
def _new_events(context, job_name, cursor_tag, event_types, lookback_hours, limit):
    """What happened since this job's last good run, oldest first, and the tags that tell the next run where to go on.

    The place is the event's number. Dagster's own log on a laptop keeps one file per run, where that number means
    nothing and can't be searched by: there the place is a time."""
    import time

    import dagster as dg

    by_time = bool(getattr(context.instance.event_log_storage, "is_run_sharded", False))
    tag = cursor_tag.rsplit("/", 1)[0] + "/last_event_time" if by_time else cursor_tag
    place = None
    for run in context.instance.get_runs(filters=dg.RunsFilter(job_name=job_name, statuses=[dg.DagsterRunStatus.SUCCESS]), limit=5):
        if run.run_id != context.run_id and (run.tags or {}).get(tag):
            place = float(run.tags[tag]) if by_time else int(run.tags[tag])
            break
    if by_time or place is None:
        since = {"after_timestamp": place if place is not None else time.time() - lookback_hours * 3600.0}
    else:
        since = {"after_cursor": place}
    records = []
    for event_type in event_types:  # a failure stops the run: going on would skip events that were never sent
        records.extend(context.instance.get_event_records(
            dg.EventRecordsFilter(event_type=event_type, **since), limit=None if by_time else limit, ascending=True,
        ))
    where = (lambda r: r.event_log_entry.timestamp) if by_time else (lambda r: r.storage_id)
    records = sorted(records, key=where)[:limit]
    last = where(records[-1]) if records else place
    return records, ({tag: repr(last)} if last is not None else {})
# END event log reader


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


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


class EventLogToSplunkJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Op-shaped job that ships new Dagster event log entries to
    Splunk via HEC."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default="*/5 * * * *", description="Cron schedule; default every 5min.")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Splunk HEC login in this project (a service_login_resource component). It fills in whichever of these are left empty: hec_url, hec_token_env.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    hec_url: str = Field(
        default="https://splunk.example.com:8088/services/collector/event",
        description="Splunk HEC endpoint URL.",
    )
    hec_token_env: str = Field(
        default="SPLUNK_HEC_TOKEN",
        description="Env var holding the HEC token (sent as 'Authorization: Splunk <token>').",
    )
    sourcetype: str = Field(default="dagster:event", description="Splunk sourcetype for indexed events.")
    index: Optional[str] = Field(default=None, description="Optional Splunk index (falls back to HEC default).")
    verify_ssl: bool = Field(default=True, description="Verify TLS cert (False for self-signed dev Splunk).")

    initial_lookback_hours: int = Field(default=6, ge=1, description="On first run, pull events from last N hours.")
    batch_limit: int = Field(default=5000, ge=1, description="Max events per tick.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Event Log To Splunk Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"hec_url": "$base_url_env_var", "hec_token_env": "secret_env_var"}, service="Splunk HEC")
        _self = self

        @dg.op(name=f"{self.job_name}_op")
        def _export(context: dg.OpExecutionContext):
            import requests
            token = os.environ.get(_self.hec_token_env)
            if not token:
                raise RuntimeError(f"Missing {_self.hec_token_env} env var")

            records, place = _new_events(context, _self.job_name, CURSOR_TAG, DEFAULT_EVENT_TYPES, _self.initial_lookback_hours, _self.batch_limit)

            if not records:
                context.log.info("No new events since last run.")
                if place:
                    context.instance.add_run_tags(context.run_id, place)
                return {"posted": 0, "last_storage_id": None}

            headers = {"Authorization": f"Splunk {token}", "Content-Type": "application/json"}
            # HEC accepts newline-delimited events in a single POST body.
            body = "\n".join(json.dumps(_hec_event(r, _self.sourcetype, _self.index)) for r in records)
            resp = requests.post(
                _self.hec_url, headers=headers, data=body.encode("utf-8"),
                timeout=30, verify=_self.verify_ssl,
            )
            resp.raise_for_status()

            new_cursor = records[-1].storage_id
            context.instance.add_run_tags(context.run_id, place)
            context.log.info(f"Posted {len(records)} events to Splunk HEC (sourcetype={_self.sourcetype})")
            return {"posted": len(records), "last_storage_id": new_cursor}

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _export()

        defs_kwargs: Dict[str, Any] = {"jobs": [_the_job]}
        if self.schedule:
            defs_kwargs["schedules"] = [dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule,
                job=_the_job,
                default_status=(
                    dg.DefaultScheduleStatus.STOPPED
                    if self.default_status.upper() == "STOPPED"
                    else dg.DefaultScheduleStatus.RUNNING
                ),
            )]
        return dg.Definitions(**defs_kwargs)

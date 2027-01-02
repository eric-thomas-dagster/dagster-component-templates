"""StitchSyncTriggerJobComponent.

Trigger a Stitch (Talend's -- now Qlik's, post-2023-acquisition -- managed
ELT product) replication job via the Stitch Connect API, and optionally poll
it to completion.

This is distinct from `talend_cloud_workspace`, which drives Talend Cloud's
own Data Fabric jobs/pipelines -- a different product with a different API.
Stitch has always been operated as a separate product/brand even through
two ownership changes (Talend -> Qlik's 2023 Talend acquisition), and its
Connect API is still live and documented today (confirmed 2026-10 against
https://www.stitchdata.com/docs/developers/stitch-connect/api -- not a stale
blog post): Bearer-token auth, `POST /v4/sources/{source_id}/sync` to start
a replication job, `DELETE /v4/sources/{source_id}/sync` to stop one, and
`GET /v4/{client_id}/extractions` to list recent extraction job history for
an account (rate-limited to 30 requests / 10 minutes).

Caveat (be honest about this, don't paper over it): Stitch's current public
docs describe the extraction-job *resource* only at a high level and do not
spell out its full field schema the way Airbyte's or Meltano Cloud's job
objects are documented. There is no single "sync run id" returned by the
trigger call to poll directly. So `wait_for_completion` here is inherently
best-effort: it re-lists `/v4/{client_id}/extractions` after triggering and
matches the most recent record for `source_id`, checking several plausible
field-name variants (`job_finished_at`/`end_time`/`finished_at` for
completion, `tap_exit_status`/`extractor_exit_status` and
`target_exit_status`/`loader_exit_status` for success/failure) rather than
assuming one exact shape. `wait_for_completion` defaults to False for this
reason -- verify the real field names against your own account's response
before relying on it in production. Triggering itself (the documented,
simple part) is solid.
"""

import time
from typing import Any, Dict, List, Optional

import dagster as dg
import requests
from pydantic import Field

_START_FIELD_CANDIDATES = ("job_started_at", "start_time", "started_at")
_END_FIELD_CANDIDATES = ("job_finished_at", "end_time", "finished_at")
_TAP_EXIT_CANDIDATES = ("tap_exit_status", "extractor_exit_status")
_TARGET_EXIT_CANDIDATES = ("target_exit_status", "loader_exit_status")


def _auth_headers(token_env: str) -> Dict[str, str]:
    import os

    token = os.environ.get(token_env)
    if not token:
        raise RuntimeError(f"Missing {token_env} environment variable")
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def _trigger_sync(base_url: str, source_id: str, headers: Dict[str, str]) -> Dict[str, Any]:
    r = requests.post(f"{base_url}/v4/sources/{source_id}/sync", headers=headers, timeout=60)
    if r.status_code >= 300:
        raise Exception(f"stitch sync trigger failed: {r.status_code} {r.text[:200]}")
    try:
        return r.json()
    except Exception:
        return {}


def _list_extractions(base_url: str, client_id: str, headers: Dict[str, str]) -> List[Dict[str, Any]]:
    r = requests.get(f"{base_url}/v4/{client_id}/extractions", headers=headers, timeout=30)
    if r.status_code >= 300:
        raise Exception(f"stitch extractions list failed: {r.status_code} {r.text[:200]}")
    body = r.json()
    if isinstance(body, list):
        return body
    if isinstance(body, dict):
        for key in ("data", "extractions", "results"):
            if isinstance(body.get(key), list):
                return body[key]
    return []


def _first_present(record: Dict[str, Any], keys) -> Any:
    for k in keys:
        if k in record and record[k] is not None:
            return record[k]
    return None


def _matches_source(record: Dict[str, Any], source_id: str) -> bool:
    candidate = record.get("source_id", record.get("integration_id"))
    return candidate is not None and str(candidate) == str(source_id)


def _is_finished(record: Dict[str, Any]) -> bool:
    return _first_present(record, _END_FIELD_CANDIDATES) is not None


def _is_successful(record: Dict[str, Any]) -> bool:
    tap = _first_present(record, _TAP_EXIT_CANDIDATES)
    target = _first_present(record, _TARGET_EXIT_CANDIDATES)
    if tap is None and target is None:
        # Neither exit-status field is present -- Stitch's public docs don't
        # guarantee one, so "finished" is the clearest signal we have.
        return True
    return tap in (0, None) and target in (0, None)


def _find_latest_matching_extraction(records: List[Dict[str, Any]], source_id: str) -> Optional[Dict[str, Any]]:
    candidates = [r for r in records if _matches_source(r, source_id)]
    if not candidates:
        return None
    candidates.sort(key=lambda r: _first_present(r, _START_FIELD_CANDIDATES) or "", reverse=True)
    return candidates[0]


def _poll_until_terminal(
    base_url: str,
    client_id: str,
    source_id: str,
    headers: Dict[str, str],
    poll_interval_seconds: int,
    timeout_seconds: int,
    log,
) -> Dict[str, Any]:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        records = _list_extractions(base_url, client_id, headers)
        record = _find_latest_matching_extraction(records, source_id)
        if record is not None and _is_finished(record):
            if not _is_successful(record):
                raise Exception(f"stitch extraction for source {source_id} failed: {record}")
            return record
        log.info(f"poll: stitch source={source_id} extraction not yet finished")
        time.sleep(poll_interval_seconds)
    raise Exception(f"timed out waiting for stitch extraction on source {source_id}")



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


class StitchSyncTriggerJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a Stitch (Talend/Qlik) replication job via the Stitch Connect API."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule)")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    stitch_api_url: str = Field(default="https://api.stitchdata.com", description="Stitch Connect API base URL")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Stitch login in this project (a service_login_resource component). It fills in whichever of these are left empty: client_id, api_token_env.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    client_id: Optional[str] = Field(default=None, description="Stitch client ID (stitch_client_id), used to list extraction history for polling")
    source_id: str = Field(description="Stitch source/integration ID to sync")
    api_token_env: str = Field(
        default="STITCH_API_TOKEN",
        description="Env var holding the Stitch Connect API access token (Bearer; generated in Stitch account settings, does not expire)",
    )
    wait_for_completion: bool = Field(
        default=False,
        description="Poll Stitch's extraction history until this source's sync finishes. Best-effort -- see module docstring; Stitch's API gives no single run-id to poll directly.",
    )
    poll_interval_seconds: int = Field(
        default=30,
        description="Seconds between polls. Stitch rate-limits extraction endpoints to 30 requests/10 minutes -- keep this >= 20",
    )
    timeout_seconds: int = Field(default=3600, description="Max seconds to wait before giving up")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Stitch Sync Trigger Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"client_id": "$client_id_env_var", "api_token_env": "secret_env_var"}, required=["client_id"], service="Stitch")
        _self = self

        @dg.op(name=f"{self.job_name}_op")
        def _the_op(context: dg.OpExecutionContext):
            self = _self  # so body can use `self.<field>`
            headers = _auth_headers(self.api_token_env)
            _trigger_sync(self.stitch_api_url, self.source_id, headers)
            context.log.info(f"triggered stitch sync for source {self.source_id}")
            if self.wait_for_completion:
                record = _poll_until_terminal(
                    self.stitch_api_url,
                    self.client_id,
                    self.source_id,
                    headers,
                    self.poll_interval_seconds,
                    self.timeout_seconds,
                    context.log,
                )
                context.log.info(f"stitch extraction finished for source {self.source_id}: {record}")

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _the_op()

        defs_kwargs: Dict[str, Any] = {"jobs": [_the_job]}
        if self.schedule:
            sched = dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule,
                job=_the_job,
                default_status=dg.DefaultScheduleStatus.STOPPED if self.default_status.upper() == "STOPPED" else dg.DefaultScheduleStatus.RUNNING,
            )
            defs_kwargs["schedules"] = [sched]
        return dg.Definitions(**defs_kwargs)

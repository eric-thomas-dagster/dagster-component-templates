"""MeltanoSyncTriggerJobComponent.

Trigger a Meltano Cloud pipeline run via Meltano Cloud's REST API and
(optionally) poll it to completion.

Meltano itself is open-source and self-hosted by default -- it's run via its
own `meltano` CLI/orchestrator, not a single global SaaS API, so there is no
generic "remote-trigger a self-hosted Meltano project" surface to wrap here
(a self-hosted install would need `subprocess`-invoking the CLI on whatever
host it's installed on, which this component does not assume). Meltano
*Cloud* (meltano.com's managed, hosted offering) is different: it exposes a
real, documented REST API at `https://app.meltano.com/api` with Bearer-token
auth, a `POST /pipelines/{pipeline-id}/jobs` endpoint to start a run, and a
`GET /jobs/{job-id}` endpoint to poll it (status one of QUEUED / RUNNING /
COMPLETE / ERROR / STOPPED), plus `PUT /jobs/{job-id}/stopped` to cancel.
That's the real, triggerable surface this component wraps -- confirmed
against https://docs.meltano.com/reference/cloud/api/resources/jobs/ and
.../pipelines (2026-10). Meltano Cloud's own docs also note only a single
pipeline can run at a time per project -- a 4xx from the trigger call may
mean another pipeline run is already in flight, not a config error.

Logic lives in module-level functions (not inlined in the op closure) so it
can be unit-tested directly, same pattern as castordoc_export_job.
"""

import time
from typing import Any, Dict, Optional

import dagster as dg
import requests
from pydantic import Field

_TERMINAL_STATUSES = {"COMPLETE", "ERROR", "STOPPED"}


def _auth_headers(token_env: str) -> Dict[str, str]:
    import os

    token = os.environ.get(token_env)
    if not token:
        raise RuntimeError(f"Missing {token_env} environment variable")
    return {"Authorization": f"Bearer {token}"}


def _trigger_pipeline_job(base_url: str, pipeline_id: str, headers: Dict[str, str]) -> Dict[str, Any]:
    r = requests.post(f"{base_url}/pipelines/{pipeline_id}/jobs", headers=headers, timeout=60)
    if r.status_code >= 300:
        raise Exception(f"meltano cloud trigger failed: {r.status_code} {r.text[:200]}")
    return r.json()


def _get_job(base_url: str, job_id: str, headers: Dict[str, str]) -> Dict[str, Any]:
    r = requests.get(f"{base_url}/jobs/{job_id}", headers=headers, timeout=30)
    if r.status_code >= 300:
        raise Exception(f"meltano cloud job lookup failed: {r.status_code} {r.text[:200]}")
    return r.json()


def _stop_job(base_url: str, job_id: str, headers: Dict[str, str]) -> None:
    try:
        requests.put(f"{base_url}/jobs/{job_id}/stopped", headers=headers, timeout=30)
    except Exception:
        pass


def _poll_until_terminal(
    base_url: str,
    job_id: str,
    headers: Dict[str, str],
    poll_interval_seconds: int,
    timeout_seconds: int,
    log,
    cancel_on_timeout: bool = False,
) -> Dict[str, Any]:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        job = _get_job(base_url, job_id, headers)
        status = job.get("status")
        log.info(f"poll: job={job_id} status={status}")
        if status in _TERMINAL_STATUSES:
            if status != "COMPLETE":
                raise Exception(
                    f"meltano cloud job {job_id} ended with status={status} exitCode={job.get('exitCode')}"
                )
            return job
        time.sleep(poll_interval_seconds)
    if cancel_on_timeout:
        _stop_job(base_url, job_id, headers)
    raise Exception(f"timed out waiting for meltano cloud job {job_id}")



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


class MeltanoSyncTriggerJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a Meltano Cloud pipeline run via REST API -- fire-and-forget or wait for completion."""

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule)")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    meltano_cloud_api_url: str = Field(
        default="https://app.meltano.com/api",
        description="Meltano Cloud API base URL",
    )
    pipeline_id: str = Field(description="Meltano Cloud pipeline UUID to run (see `meltano cloud pipeline list` or the Cloud UI)")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Meltano Cloud login in this project (a service_login_resource component). It fills in whichever of these are left empty: api_token_env.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_token_env: str = Field(
        default="MELTANO_CLOUD_API_TOKEN",
        description="Env var holding the Meltano Cloud API bearer token (create one via the Cloud UI's API Keys page or `POST /api/apikeys`)",
    )
    wait_for_completion: bool = Field(default=False, description="Poll the triggered job until COMPLETE/ERROR/STOPPED")
    poll_interval_seconds: int = Field(default=15, description="Seconds between polls when wait_for_completion is true")
    timeout_seconds: int = Field(default=3600, description="Max seconds to wait before giving up")
    cancel_on_timeout: bool = Field(
        default=False,
        description="If the timeout is reached, PUT /jobs/{job-id}/stopped to cancel the still-running Meltano Cloud job before raising",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Meltano Sync Trigger Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"api_token_env": "secret_env_var"}, service="Meltano Cloud")
        _self = self

        @dg.op(name=f"{self.job_name}_op")
        def _the_op(context: dg.OpExecutionContext):
            self = _self  # so body can use `self.<field>`
            headers = _auth_headers(self.api_token_env)
            job = _trigger_pipeline_job(self.meltano_cloud_api_url, self.pipeline_id, headers)
            job_id = job.get("id")
            context.log.info(f"triggered meltano cloud pipeline {self.pipeline_id}: job_id={job_id} status={job.get('status')}")
            if self.wait_for_completion and job_id:
                final = _poll_until_terminal(
                    self.meltano_cloud_api_url,
                    job_id,
                    headers,
                    self.poll_interval_seconds,
                    self.timeout_seconds,
                    context.log,
                    cancel_on_timeout=self.cancel_on_timeout,
                )
                context.log.info(f"meltano cloud job {job_id} completed: exitCode={final.get('exitCode')}")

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

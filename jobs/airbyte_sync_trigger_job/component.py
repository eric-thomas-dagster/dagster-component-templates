"""AirbyteSyncTriggerJobComponent.

Trigger an Airbyte connection sync via REST API — fire-and-forget or wait for completion.
"""

import os
from typing import Optional

import dagster as dg
from pydantic import Field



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


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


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


class AirbyteSyncTriggerJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger an Airbyte connection sync via REST API — fire-and-forget or wait for completion."""

    job_name: Optional[str] = Field(default=None, description="Dagster job name. Required unless `asset_name` is set.")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule). Ignored when `asset_name` is set.")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an Airbyte (self-hosted) login in this project (a service_login_resource component). It fills in whichever of these are left empty: airbyte_url, username_env, password_env.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    airbyte_url: Optional[str] = Field(default=None, description="Airbyte server URL (e.g. 'https://airbyte.acme.com')")
    connection_id: str = Field(description="Connection UUID to sync")
    username_env: Optional[str] = Field(default="AIRBYTE_USER")
    password_env: Optional[str] = Field(default="AIRBYTE_PASSWORD")
    wait_for_completion: bool = Field(default=False)
    poll_interval_seconds: int = Field(default=15)
    timeout_seconds: int = Field(default=3600)

    asset_name: Optional[str] = Field(
        default=None,
        description="If set, this component emits a real materializable `@dg.asset` (with "
        "`deps`) instead of a plain op-job, returning the real Airbyte job id in metadata. "
        "`job_name`/`schedule` are ignored when this is set. For connections managed by a "
        "declared Airbyte workspace, `integrations/airbyte_assets` (the official "
        "`dagster_airbyte` wrapper) is usually the better fit -- this component is for "
        "triggering a self-hosted/legacy Airbyte instance directly via its basic-auth "
        "`/api/v1/` REST endpoints, which is a different auth/API surface.",
    )
    deps: Optional[List[str]] = Field(default=None, description="Upstream asset keys. Only used when `asset_name` is set.")
    group_name: Optional[str] = Field(default=None, description="Asset group name. Only used when `asset_name` is set.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps',), csv=(), tags=('tags',))

    @model_validator(mode="after")
    def _require_job_name_or_asset_name(self):
        if not self.asset_name and not self.job_name:
            raise ValueError("Set either `job_name` (op-job shape) or `asset_name` (asset shape).")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Airbyte Sync Trigger Job', editable=True)

    def _sync_and_wait(self, context) -> Dict[str, Any]:
        """Trigger the sync, optionally poll to completion; return a metadata dict.
        Shared by the op-job shape and the asset shape."""
        import requests, time
        auth = (_require_env(self.username_env), _require_env(self.password_env)) if self.username_env else None
        r = requests.post(f"{self.airbyte_url}/api/v1/connections/sync",
                          json={"connectionId": self.connection_id}, auth=auth, timeout=60)
        if r.status_code >= 300:
            raise Exception(f"airbyte sync failed: {r.status_code} {r.text[:200]}")
        job_id = r.json().get("job", {}).get("id")
        context.log.info(f"started job {job_id}")
        status = "started"
        if self.wait_for_completion and job_id:
            deadline = time.time() + self.timeout_seconds
            while time.time() < deadline:
                jr = requests.post(f"{self.airbyte_url}/api/v1/jobs/get",
                                   json={"id": job_id}, auth=auth, timeout=30)
                status = jr.json().get("job", {}).get("status")
                context.log.info(f"poll: status={status}")
                if status in ("succeeded", "failed", "cancelled"):
                    if status != "succeeded":
                        raise Exception(f"airbyte job {job_id} {status}")
                    break
                time.sleep(self.poll_interval_seconds)
            else:
                raise Exception(f"timed out waiting for {job_id}")
        return {"airbyte/job_id": job_id, "airbyte/connection_id": self.connection_id, "airbyte/status": status}

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"airbyte_url": "base_url", "username_env": "username_env_var", "password_env": "password_env_var"}, required=["airbyte_url"], service="Airbyte (self-hosted)")
        _self = self

        if self.asset_name:
            @dg.asset(
                key=dg.AssetKey.from_user_string(self.asset_name),
                group_name=self.group_name,
                deps=[dg.AssetKey.from_user_string(d) for d in (self.deps or [])],
                description=f"Triggers an Airbyte sync for connection {self.connection_id}.",
            )
            def _airbyte_trigger_asset(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
                metadata = _self._sync_and_wait(context)
                return dg.MaterializeResult(metadata=metadata)

            return dg.Definitions(assets=[_airbyte_trigger_asset])

        @dg.op(name=f"{self.job_name}_op")
        def _the_op(context: dg.OpExecutionContext):
            context.add_output_metadata(_self._sync_and_wait(context))

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _the_op()

        defs_kwargs = {"jobs": [_the_job]}
        if self.schedule:
            sched = dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule, job=_the_job,
                default_status=dg.DefaultScheduleStatus.STOPPED if self.default_status.upper() == "STOPPED" else dg.DefaultScheduleStatus.RUNNING,
            )
            defs_kwargs["schedules"] = [sched]
        return dg.Definitions(**defs_kwargs)

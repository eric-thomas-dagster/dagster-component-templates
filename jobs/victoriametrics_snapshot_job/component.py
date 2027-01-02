"""VictoriaMetricsSnapshotJobComponent.

Create a VictoriaMetrics snapshot (point-in-time copy) via the
`/snapshot/create` HTTP endpoint, with optional retention-based cleanup
of older snapshots via `/snapshot/delete`. Snapshots are hardlink-cheap
on disk and are the canonical way to back up VM single-node before a
destructive op or scheduled offsite copy.

Endpoints used:
  - POST {base_url}/snapshot/create        → {"status":"ok","snapshot":"<id>"}
  - GET  {base_url}/snapshot/list          → {"status":"ok","snapshots":[...]}
  - POST {base_url}/snapshot/delete        → {"status":"ok"} (per-id)

Snapshot IDs are timestamp-prefixed strings like
``20260528T100000Z-AB1234567890ABCD`` so retention math is exact-string,
no clock-skew between Dagster and VM.

Docs:
  https://docs.victoriametrics.com/single-server-victoriametrics/#how-to-work-with-snapshots

Note: snapshot endpoints are gated behind `-snapshotAuthKey` on the VM
server. The component accepts an optional ``snapshot_auth_key_env_var``
that supplies the key as a query parameter.
"""
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Optional

import dagster as dg
from pydantic import Field


# Snapshot IDs look like 20210123T173400Z-AB1234567890ABCD (vmstorage format,
# UTC, T-separated) or 20260528100000-AB1234567890ABCD (older vmsingle format).
# Accept both shapes — pull the YYYYMMDD(T?)HHMMSS prefix.
_SNAPSHOT_TS_RE = re.compile(r"^(\d{8})T?(\d{6})Z?-")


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



def _parse_snapshot_age(snapshot_id: str) -> Optional[datetime]:
    m = _SNAPSHOT_TS_RE.match(snapshot_id)
    if not m:
        return None
    try:
        return datetime.strptime(m.group(1) + m.group(2), "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return None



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


class VictoriaMetricsSnapshotJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run VictoriaMetrics `/snapshot/create` as a Dagster job, optionally with retention cleanup.

    Example (daily snapshot, keep 7 days):

        ```yaml
        type: dagster_community_components.VictoriaMetricsSnapshotJobComponent
        attributes:
          job_name: vm_daily_snapshot
          schedule: "0 3 * * *"
          base_url_env_var: VM_BASE_URL
          retention_hours: 168          # 7 days
          group_name: victoriametrics
        ```
    """

    job_name: str = Field(description="Dagster job name")
    schedule: Optional[str] = Field(default=None, description="Cron schedule (None = no schedule)")
    default_status: str = Field(default="STOPPED", description="STOPPED | RUNNING")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Dagster job tags")

    base_url_env_var: str = Field(
        default="VM_BASE_URL",
        description="Env var with VictoriaMetrics base URL (e.g. http://localhost:8428).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    snapshot_auth_key_env_var: Optional[str] = Field(
        default=None,
        description="Env var with VM `-snapshotAuthKey` value (sent as ?authKey=…). Required when the VM server is started with -snapshotAuthKey.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a VictoriaMetrics connection in this project (a victoriametrics_resource component). It fills in whichever of these are left empty: bearer_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    bearer_token_env_var: Optional[str] = Field(
        default=None,
        description="Env var with bearer token (for vmauth-fronted clusters).",
        json_schema_extra={"ui:widget": "env_var"},
    )

    retention_hours: Optional[int] = Field(
        default=None,
        description="If set, after creating the new snapshot, delete any existing snapshots older than this many hours. Leave None to never auto-delete.",
    )

    request_timeout_seconds: int = Field(default=60, ge=1)
    group_name: Optional[str] = Field(default="victoriametrics", description="Asset/op group name (op naming only — this is a job).")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Victoria Metrics Snapshot Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"bearer_token_env_var": "bearer_token_env_var"})
        _self = self

        @dg.op(name=f"{self.job_name}_op")
        def _snapshot_op(context: dg.OpExecutionContext):
            try:
                import requests
            except ImportError:
                raise ImportError(
                    "victoriametrics_snapshot_job requires `requests`; "
                    "install it into the project (uv add requests)."
                )

            base_url = os.environ.get(_self.base_url_env_var, "")
            if not base_url:
                raise RuntimeError(
                    f"Set {_self.base_url_env_var} to the VictoriaMetrics base URL "
                    "(e.g. http://localhost:8428)."
                )
            base_url = base_url.rstrip("/")

            params: dict = {}
            if _self.snapshot_auth_key_env_var and os.environ.get(_self.snapshot_auth_key_env_var):
                params["authKey"] = _require_env(_self.snapshot_auth_key_env_var)
            headers: dict = {}
            if _self.bearer_token_env_var and os.environ.get(_self.bearer_token_env_var):
                headers["Authorization"] = f"Bearer {_require_env(_self.bearer_token_env_var)}"

            # 1) Create the new snapshot.
            create_resp = requests.post(
                f"{base_url}/snapshot/create",
                params=params,
                headers=headers,
                timeout=_self.request_timeout_seconds,
            )
            create_resp.raise_for_status()
            body = create_resp.json()
            if body.get("status") != "ok":
                raise RuntimeError(f"snapshot/create returned non-OK: {body}")
            new_snapshot = body.get("snapshot")
            context.log.info(f"VM snapshot created: {new_snapshot}")

            deleted: list = []
            kept: list = []
            # 2) Retention sweep (optional).
            if _self.retention_hours is not None:
                cutoff = datetime.now(timezone.utc) - timedelta(hours=_self.retention_hours)
                list_resp = requests.get(
                    f"{base_url}/snapshot/list",
                    params=params,
                    headers=headers,
                    timeout=_self.request_timeout_seconds,
                )
                list_resp.raise_for_status()
                existing = list_resp.json().get("snapshots", [])
                for snap in existing:
                    if snap == new_snapshot:
                        kept.append(snap)
                        continue
                    snap_dt = _parse_snapshot_age(snap)
                    if snap_dt is None:
                        # Unparseable — be conservative, keep it.
                        kept.append(snap)
                        continue
                    if snap_dt < cutoff:
                        del_resp = requests.post(
                            f"{base_url}/snapshot/delete",
                            params={**params, "snapshot": snap},
                            headers=headers,
                            timeout=_self.request_timeout_seconds,
                        )
                        if del_resp.ok and del_resp.json().get("status") == "ok":
                            deleted.append(snap)
                            context.log.info(f"VM snapshot deleted (retention): {snap}")
                        else:
                            context.log.warning(
                                f"VM snapshot delete failed for {snap}: {del_resp.status_code} {del_resp.text[:200]}"
                            )
                    else:
                        kept.append(snap)

            context.add_output_metadata({
                "vm/snapshot_id": new_snapshot,
                "vm/snapshots_deleted": len(deleted),
                "vm/snapshots_kept": len(kept),
                "vm/deleted_ids": deleted,
            })

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _snapshot_op()

        defs_kwargs = {"jobs": [_the_job]}
        if self.schedule:
            sched = dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule,
                job=_the_job,
                default_status=(
                    dg.DefaultScheduleStatus.RUNNING
                    if self.default_status.upper() == "RUNNING"
                    else dg.DefaultScheduleStatus.STOPPED
                ),
            )
            defs_kwargs["schedules"] = [sched]
        return dg.Definitions(**defs_kwargs)

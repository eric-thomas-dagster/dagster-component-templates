"""SentryAlertJobComponent.

Fire a Sentry event on a schedule (or on-demand) — no asset materialized.
Typical use: heartbeat that Sentry watches; or a scheduled report event
that on-call sees in the Sentry inbox.
"""

import os
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


_VALID_LEVELS = {"debug", "info", "warning", "error", "fatal"}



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


class SentryAlertJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Fire a Sentry event as a job — heartbeats, scheduled status reports,
    fire-and-forget notifications. No asset materialized."""

    job_name: str = Field(description="Dagster job name.")
    schedule: Optional[str] = Field(
        default=None,
        description="Cron schedule (None = no schedule; can still trigger manually).",
    )
    default_status: str = Field(
        default="STOPPED",
        description="'STOPPED' or 'RUNNING' — controls the schedule's default status on load.",
    )
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Dagster job tags (not Sentry tags — see sentry_tags for that).",
    )

    # --- Sentry event fields -------------------------------------------------

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Sentry DSN login in this project (a service_login_resource component). It fills in whichever of these are left empty: dsn_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    dsn_env_var: str = Field(
        default="SENTRY_DSN",
        description="Env var holding the Sentry DSN.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    message: str = Field(
        description=(
            "Event message text. Supports simple string.format placeholders — "
            "'{now}' is replaced with the current UTC ISO timestamp before send."
        ),
    )
    level: str = Field(
        default="info",
        description="Sentry level: one of debug|info|warning|error|fatal.",
    )
    environment: Optional[str] = Field(
        default=None,
        description="Sentry environment tag (e.g. 'prod').",
    )
    release: Optional[str] = Field(
        default=None,
        description="Sentry release tag (e.g. app version or git SHA).",
    )
    sentry_tags: Optional[Dict[str, str]] = Field(
        default=None,
        description="Searchable Sentry tags applied to the event.",
    )
    sentry_extras: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Extra context (non-indexed) attached to the event.",
    )
    fingerprint: Optional[List[str]] = Field(
        default=None,
        description="Sentry fingerprint (grouping key). Default is Sentry's auto-grouping.",
    )
    fail_on_error: bool = Field(
        default=True,
        description=(
            "If True (default) the job step fails when sentry-sdk raises. Set False for "
            "fire-and-forget heartbeats that must not break the schedule if Sentry is down."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=(), csv=(), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Sentry Alert Job', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"dsn_env_var": "secret_env_var"}, service="Sentry DSN")
        _self = self

        @dg.op(name=f"{self.job_name}_op")
        def _sentry_op(context: dg.OpExecutionContext):
            from datetime import datetime, timezone
            try:
                import sentry_sdk
            except ImportError as e:
                if _self.fail_on_error:
                    raise ImportError(
                        "sentry-sdk not installed. `uv add sentry-sdk` or `pip install sentry-sdk`."
                    ) from e
                context.log.warning("sentry-sdk not installed; skipping send")
                return

            dsn = os.environ.get(_self.dsn_env_var)
            if not dsn:
                _err = (
                    f"{_self.dsn_env_var!r} env var not set. Get your DSN at "
                    f"Sentry → Project Settings → Client Keys (DSN)."
                )
                if _self.fail_on_error:
                    raise RuntimeError(_err)
                context.log.warning(_err + " (fail_on_error=False, continuing)")
                return

            _lvl = (_self.level or "info").lower()
            if _lvl not in _VALID_LEVELS:
                _lvl = "info"

            _now = datetime.now(timezone.utc).isoformat()
            _msg = str(_self.message).format(now=_now)

            init_kwargs: Dict[str, Any] = {"dsn": dsn}
            if _self.environment:
                init_kwargs["environment"] = _self.environment
            if _self.release:
                init_kwargs["release"] = _self.release
            client = sentry_sdk.Client(**init_kwargs)
            hub = sentry_sdk.Hub(client)

            try:
                with hub.push_scope() as scope:
                    scope.level = _lvl
                    if _self.sentry_tags:
                        for _k, _v in _self.sentry_tags.items():
                            scope.set_tag(str(_k), str(_v))
                    if _self.sentry_extras:
                        for _k, _v in _self.sentry_extras.items():
                            scope.set_extra(str(_k), _v)
                    if _self.fingerprint:
                        scope.fingerprint = list(_self.fingerprint)
                    hub.capture_message(_msg, level=_lvl)
                client.flush(timeout=5)
                context.log.info(f"Sent Sentry event: level={_lvl} msg={_msg[:120]!r}")
            except Exception as _e:  # noqa: BLE001
                if _self.fail_on_error:
                    raise
                context.log.warning(f"Sentry send failed (fail_on_error=False): {_e}")

        @dg.job(name=self.job_name, tags=self.tags or None)
        def _the_job():
            _sentry_op()

        defs_kwargs: Dict[str, Any] = {"jobs": [_the_job]}
        if self.schedule:
            _default = (
                dg.DefaultScheduleStatus.RUNNING
                if str(self.default_status).upper() == "RUNNING"
                else dg.DefaultScheduleStatus.STOPPED
            )
            sched = dg.ScheduleDefinition(
                name=f"{self.job_name}_schedule",
                cron_schedule=self.schedule,
                job=_the_job,
                default_status=_default,
            )
            defs_kwargs["schedules"] = [sched]
        return dg.Definitions(**defs_kwargs)

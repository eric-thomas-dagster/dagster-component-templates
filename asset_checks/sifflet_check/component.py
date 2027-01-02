"""Sifflet Asset Check Component.

Triggers a Sifflet monitor run on demand via the Sifflet REST API,
polls for completion, and surfaces results as a Dagster asset check.

Sifflet owns the monitor logic; Dagster triggers execution and surfaces results —
the same pattern as Soda, Great Expectations, and Monte Carlo.

API: https://{tenant}.siffletdata.com/api/v1
"""
import time
from typing import Optional
import dagster as dg
from dagster import AssetCheckResult, AssetCheckSeverity, AssetKey, asset_check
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


class SiffletCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a Sifflet monitor run and surface results as a Dagster asset check.

    Calls the Sifflet API to run a specific monitor on demand, waits for it
    to complete, and returns pass/fail/warn as an AssetCheckResult.

    Example:
        ```yaml
        type: dagster_community_components.SiffletCheckComponent
        attributes:
          asset_key: warehouse/orders
          sifflet_tenant_env_var: SIFFLET_TENANT
          api_token_env_var: SIFFLET_API_TOKEN
          monitor_id: "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
          # severity_override: WARN  # optional, defaults to ERROR
        ```
    """

    asset_key: str = Field(description="Asset key to attach this check to")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Sifflet login in this project (a service_login_resource component). It fills in whichever of these are left empty: sifflet_tenant_env_var, api_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    sifflet_tenant_env_var: Optional[str] = Field(default=None, 
        description="Env var with Sifflet tenant name (e.g. 'mycompany' from mycompany.siffletdata.com)",
        json_schema_extra={"ui:widget": "env_var"},
    )
    api_token_env_var: Optional[str] = Field(default=None, description="Env var with Sifflet API token", json_schema_extra={"ui:widget": "env_var"})
    monitor_id: str = Field(
        description="UUID of the Sifflet monitor to run. Find in Sifflet UI: Monitor → Details → ID."
    )
    poll_interval_seconds: float = Field(default=5.0, description="Seconds between status polls")
    timeout_seconds: int = Field(default=300, description="Max seconds to wait for monitor run")
    blocking: bool = Field(
        default=False,
        description="Stop the run when this check doesn't pass: the steps after the asset don't run and the run fails, like a failed Airflow check task. Off: the result is recorded and the run goes on.",
    )
    severity_override: Optional[str] = Field(
        default=None,
        description="Optional — 'WARN' or 'ERROR'. Defaults to ERROR.",
    )

    check_name: Optional[str] = Field(
        default=None,
        description="Name of the asset check (default 'sifflet_check'). Set it to put two of these checks on one asset.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Sifflet Check', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"sifflet_tenant_env_var": "base_url_env_var", "api_token_env_var": "secret_env_var"}, required=["sifflet_tenant_env_var", "api_token_env_var"], service="Sifflet")
        _self = self
        asset_key = dg.AssetKey(self.asset_key.split("/"))
        severity = (
            AssetCheckSeverity.WARN
            if self.severity_override and self.severity_override.upper() == "WARN"
            else AssetCheckSeverity.ERROR
        )

        @asset_check(
            blocking=self.blocking,
            name=self.check_name or "sifflet_check",
            asset=asset_key,
            description=f"Run Sifflet monitor {self.monitor_id} and surface results",
        )
        def sifflet_check(context):
            import os
            try:
                import requests
            except ImportError:
                return AssetCheckResult(
                    passed=False, severity=severity,
                    metadata={"error": "requests not installed"},
                )

            tenant = os.environ.get(_self.sifflet_tenant_env_var, "")
            token = os.environ.get(_self.api_token_env_var, "")
            base_url = f"https://{tenant}.siffletdata.com/api/v1"
            headers = {"Authorization": f"Bearer {token}", "accept": "application/json"}

            # Trigger the monitor run
            try:
                resp = requests.post(
                    f"{base_url}/monitors/{_self.monitor_id}/run",
                    headers=headers,
                    timeout=30,
                )
                resp.raise_for_status()
                run_data = resp.json()
                run_id = run_data.get("runId", run_data.get("id", ""))
            except Exception as e:
                return AssetCheckResult(
                    passed=False, severity=severity,
                    metadata={"error": f"Failed to trigger Sifflet monitor: {e}"},
                )

            context.log.info(f"Sifflet monitor triggered. run_id={run_id}")

            # Poll for completion
            elapsed = 0.0
            while elapsed < _self.timeout_seconds:
                time.sleep(_self.poll_interval_seconds)
                elapsed += _self.poll_interval_seconds
                try:
                    status_resp = requests.get(
                        f"{base_url}/monitors/{_self.monitor_id}/runs/{run_id}",
                        headers=headers,
                        timeout=30,
                    )
                    status_resp.raise_for_status()
                    run_status = status_resp.json()
                    status = run_status.get("status", "").upper()
                except Exception as e:
                    context.log.warning(f"Poll error: {e}")
                    continue

                if status == "SUCCESS":
                    return AssetCheckResult(
                        passed=True,
                        severity=severity,
                        metadata={
                            "run_id": run_id,
                            "monitor_id": _self.monitor_id,
                            "status": status,
                            "checks_passed": run_status.get("checksPassed", 0),
                        },
                    )
                elif status in ("FAILED", "ERROR", "PARTIALLY_FAILED"):
                    return AssetCheckResult(
                        passed=False,
                        severity=severity,
                        metadata={
                            "run_id": run_id,
                            "monitor_id": _self.monitor_id,
                            "status": status,
                            "checks_failed": run_status.get("checksFailed", 0),
                            "checks_passed": run_status.get("checksPassed", 0),
                            "failure_details": run_status.get("failureDetails", ""),
                        },
                    )
                # RUNNING / PENDING — keep polling

            return AssetCheckResult(
                passed=False, severity=severity,
                metadata={"error": f"Timed out after {_self.timeout_seconds}s", "run_id": run_id},
            )

        return dg.Definitions(asset_checks=[sifflet_check])

"""Acceldata Asset Check Component.

Triggers an Acceldata rule execution on demand via the Acceldata REST API,
polls for completion, and surfaces results as a Dagster asset check.

Acceldata owns the rule logic; Dagster triggers execution and surfaces results —
the same pattern as Soda, Great Expectations, Monte Carlo, and Sifflet.

API: https://{tenant}.acceldata.io/api
"""
import time
from typing import Optional
import dagster as dg
from dagster import AssetCheckResult, AssetCheckSeverity, asset_check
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


class AcceldataCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger an Acceldata rule execution and surface results as a Dagster asset check.

    Calls the Acceldata API to run a specific data quality rule on demand, waits
    for it to complete, and returns pass/fail/warn as an AssetCheckResult.

    Example:
        ```yaml
        type: dagster_community_components.AcceldataCheckComponent
        attributes:
          asset_key: warehouse/orders
          api_url_env_var: ACCELDATA_API_URL
          api_token_env_var: ACCELDATA_API_TOKEN
          rule_id: "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
          # severity_override: WARN  # optional, defaults to ERROR
        ```
    """

    asset_key: str = Field(description="Asset key to attach this check to")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an Acceldata login in this project (a service_login_resource component). It fills in whichever of these are left empty: api_url_env_var, api_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_url_env_var: Optional[str] = Field(default=None, 
        description="Env var with Acceldata API base URL (e.g. https://mycompany.acceldata.io)",
        json_schema_extra={"ui:widget": "env_var"},
    )
    api_token_env_var: Optional[str] = Field(default=None, description="Env var with Acceldata API token", json_schema_extra={"ui:widget": "env_var"})
    rule_id: str = Field(
        description="ID of the Acceldata DQ rule to execute. Find in Acceldata UI: Rules → Rule Details → ID."
    )
    poll_interval_seconds: float = Field(default=5.0, description="Seconds between status polls")
    timeout_seconds: int = Field(default=300, description="Max seconds to wait for rule execution")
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
        description="Name of the asset check (default 'acceldata_check'). Set it to put two of these checks on one asset.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Acceldata Check', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"api_url_env_var": "base_url_env_var", "api_token_env_var": "secret_env_var"}, required=["api_url_env_var", "api_token_env_var"], service="Acceldata")
        _self = self
        asset_key = dg.AssetKey(self.asset_key.split("/"))
        severity = (
            AssetCheckSeverity.WARN
            if self.severity_override and self.severity_override.upper() == "WARN"
            else AssetCheckSeverity.ERROR
        )

        @asset_check(
            blocking=self.blocking,
            name=self.check_name or "acceldata_check",
            asset=asset_key,
            description=f"Run Acceldata rule {self.rule_id} and surface results",
        )
        def acceldata_check(context):
            import os
            try:
                import requests
            except ImportError:
                return AssetCheckResult(
                    passed=False, severity=severity,
                    metadata={"error": "requests not installed"},
                )

            api_url = os.environ.get(_self.api_url_env_var, "").rstrip("/")
            token = os.environ.get(_self.api_token_env_var, "")
            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            }

            # Trigger the rule execution
            try:
                resp = requests.post(
                    f"{api_url}/api/v1/rules/{_self.rule_id}/execute",
                    headers=headers,
                    timeout=30,
                )
                resp.raise_for_status()
                exec_data = resp.json()
                execution_id = exec_data.get("executionId", exec_data.get("id", ""))
            except Exception as e:
                return AssetCheckResult(
                    passed=False, severity=severity,
                    metadata={"error": f"Failed to trigger Acceldata rule: {e}"},
                )

            context.log.info(f"Acceldata rule triggered. execution_id={execution_id}")

            # Poll for completion
            elapsed = 0.0
            while elapsed < _self.timeout_seconds:
                time.sleep(_self.poll_interval_seconds)
                elapsed += _self.poll_interval_seconds
                try:
                    status_resp = requests.get(
                        f"{api_url}/api/v1/rules/{_self.rule_id}/executions/{execution_id}",
                        headers=headers,
                        timeout=30,
                    )
                    status_resp.raise_for_status()
                    exec_result = status_resp.json()
                    status = exec_result.get("status", "").upper()
                except Exception as e:
                    context.log.warning(f"Poll error: {e}")
                    continue

                if status in ("SUCCESS", "PASSED"):
                    return AssetCheckResult(
                        passed=True,
                        severity=severity,
                        metadata={
                            "execution_id": execution_id,
                            "rule_id": _self.rule_id,
                            "status": status,
                            "passed_count": exec_result.get("passedCount", 0),
                            "total_count": exec_result.get("totalCount", 0),
                        },
                    )
                elif status in ("FAILED", "ERROR", "VIOLATION"):
                    return AssetCheckResult(
                        passed=False,
                        severity=severity,
                        metadata={
                            "execution_id": execution_id,
                            "rule_id": _self.rule_id,
                            "status": status,
                            "failed_count": exec_result.get("failedCount", 0),
                            "passed_count": exec_result.get("passedCount", 0),
                            "total_count": exec_result.get("totalCount", 0),
                            "violation_details": exec_result.get("violationDetails", ""),
                        },
                    )
                # RUNNING / PENDING / QUEUED — keep polling

            return AssetCheckResult(
                passed=False, severity=severity,
                metadata={"error": f"Timed out after {_self.timeout_seconds}s", "execution_id": execution_id},
            )

        return dg.Definitions(asset_checks=[acceldata_check])

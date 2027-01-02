"""Monte Carlo Asset Check Component.

Triggers a Monte Carlo rule execution on demand via the pycarlo SDK,
waits for the result, and surfaces it as a Dagster asset check.

Monte Carlo owns the rule logic; Dagster triggers execution and surfaces results —
the same pattern as Soda, Great Expectations, and the enhanced_data_quality_checks.

SDK: https://github.com/monte-carlo-data/pycarlo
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


class MonteCarloCheckComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a Monte Carlo custom rule or monitor run and surface results as a Dagster asset check.

    Monte Carlo's Custom SQL Rules and Field Health monitors can be triggered
    on demand via the pycarlo SDK. This component triggers the rule, waits for
    it to complete, and returns pass/fail as an AssetCheckResult.

    Example:
        ```yaml
        type: dagster_community_components.MonteCarloCheckComponent
        attributes:
          asset_key: warehouse/orders
          mcd_id_env_var: MCD_ID
          mcd_token_env_var: MCD_TOKEN
          rule_uuid: "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
          # severity_override: WARN  # optional, defaults to ERROR
        ```
    """

    asset_key: str = Field(description="Asset key to attach this check to")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Monte Carlo login in this project (a service_login_resource component). It fills in whichever of these are left empty: mcd_id_env_var, mcd_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    mcd_id_env_var: Optional[str] = Field(default=None, description="Env var with Monte Carlo API key ID", json_schema_extra={"ui:widget": "env_var"})
    mcd_token_env_var: Optional[str] = Field(default=None, description="Env var with Monte Carlo API token", json_schema_extra={"ui:widget": "env_var"})
    rule_uuid: str = Field(
        description="UUID of the Monte Carlo Custom SQL Rule to execute. "
                    "Find in Monte Carlo UI: Monitors → Custom SQL Rule → Settings."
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
        description="Name of the asset check (default 'monte_carlo_check'). Set it to put two of these checks on one asset.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Monte Carlo Check', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"mcd_id_env_var": "client_id_env_var", "mcd_token_env_var": "secret_env_var"}, required=["mcd_id_env_var", "mcd_token_env_var"], service="Monte Carlo")
        _self = self
        asset_key = dg.AssetKey(self.asset_key.split("/"))
        severity = (
            AssetCheckSeverity.WARN
            if self.severity_override and self.severity_override.upper() == "WARN"
            else AssetCheckSeverity.ERROR
        )

        @asset_check(
            blocking=self.blocking,
            name=self.check_name or "monte_carlo_check",
            asset=asset_key,
            description=f"Run Monte Carlo rule {self.rule_uuid} and surface results",
        )
        def monte_carlo_check(context):
            import os
            try:
                from pycarlo.core import Client, Mutation, Query
            except ImportError:
                return AssetCheckResult(
                    passed=False, severity=severity,
                    metadata={"error": "pycarlo not installed. Run: pip install pycarlo"},
                )

            mcd_id = os.environ.get(_self.mcd_id_env_var, "")
            mcd_token = os.environ.get(_self.mcd_token_env_var, "")

            try:
                client = Client(mcd_id=mcd_id, mcd_token=mcd_token)

                # Trigger the custom rule execution
                mutation = Mutation()
                mutation.trigger_custom_rule(rule_id=_self.rule_uuid).__fields__(
                    "execution_id", "status"
                )
                trigger_result = client(mutation)
                execution_id = trigger_result.trigger_custom_rule.execution_id
            except Exception as e:
                return AssetCheckResult(
                    passed=False, severity=severity,
                    metadata={"error": f"Failed to trigger Monte Carlo rule: {e}"},
                )

            context.log.info(f"Monte Carlo rule triggered. execution_id={execution_id}")

            # Poll for completion
            elapsed = 0.0
            while elapsed < _self.timeout_seconds:
                time.sleep(_self.poll_interval_seconds)
                elapsed += _self.poll_interval_seconds
                try:
                    query = Query()
                    query.get_custom_rule_execution(
                        execution_id=execution_id
                    ).__fields__("execution_id", "status", "result", "breach_count", "error_message")
                    result = client(query)
                    exec_result = result.get_custom_rule_execution
                    status = (exec_result.status or "").lower()
                except Exception as e:
                    context.log.warning(f"Poll error: {e}")
                    continue

                if status in ("success", "passed", "no_breach"):
                    return AssetCheckResult(
                        passed=True,
                        severity=severity,
                        metadata={
                            "execution_id": execution_id,
                            "rule_uuid": _self.rule_uuid,
                            "status": status,
                            "breach_count": exec_result.breach_count or 0,
                        },
                    )
                elif status in ("breach", "failed", "error"):
                    return AssetCheckResult(
                        passed=False,
                        severity=severity,
                        metadata={
                            "execution_id": execution_id,
                            "rule_uuid": _self.rule_uuid,
                            "status": status,
                            "breach_count": exec_result.breach_count or 0,
                            "error_message": exec_result.error_message or "",
                        },
                    )
                # Still running — keep polling

            return AssetCheckResult(
                passed=False, severity=severity,
                metadata={"error": f"Timed out after {_self.timeout_seconds}s", "execution_id": execution_id},
            )

        return dg.Definitions(asset_checks=[monte_carlo_check])

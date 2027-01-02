"""AirliftDagAssetsComponent.

Wraps `dagster-airlift` (Airflow ↔ Dagster bridge). Imports an Airflow DAG's tasks as Dagster assets, letting you incrementally migrate workflows or run side-by-side. The official path for Airflow→Dagster migrations.
"""
import logging
from typing import Dict, List, Optional

import dagster as dg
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


class AirliftDagAssetsComponent(dg.Component, dg.Model, dg.Resolvable):
    """Mirror an Airflow DAG as Dagster assets via dagster-airlift."""

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an Airflow login in this project (a service_login_resource component). It fills in whichever of these are left empty: airflow_url, auth_user_env_var, auth_pass_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    airflow_url: Optional[str] = Field(default=None, description="Airflow webserver URL.")
    auth_user_env_var: str = Field(default="AIRFLOW_USERNAME", description="Env var with Airflow username.", json_schema_extra={"ui:widget": "env_var"})
    auth_pass_env_var: str = Field(default="AIRFLOW_PASSWORD", description="Env var with Airflow password.", json_schema_extra={"ui:widget": "env_var"})
    dag_id: str = Field(description="Airflow DAG ID to mirror.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Airlift Dag Assets', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"airflow_url": "base_url", "auth_user_env_var": "username_env_var", "auth_pass_env_var": "password_env_var"}, required=["airflow_url"], service="Airflow")
        username = dg.EnvVar(self.auth_user_env_var).get_value()
        password = dg.EnvVar(self.auth_pass_env_var).get_value()
        if not username or not password:
            logging.getLogger(__name__).warning(
                f"{self.auth_user_env_var} and/or {self.auth_pass_env_var} are not set; "
                "skipping Airflow DAG discovery. No assets will be created for this component "
                "until both env vars are set and the code location is reloaded."
            )
            return dg.Definitions()
        from dagster_airlift.core import AirflowInstance, BasicAuthBackend, build_defs_from_airflow_instance
        airflow_instance = AirflowInstance(
            auth_backend=BasicAuthBackend(
                webserver_url=self.airflow_url,
                username=username,
                password=password,
            ),
            name="airflow",
        )
        return build_defs_from_airflow_instance(airflow_instance=airflow_instance)


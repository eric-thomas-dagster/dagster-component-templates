"""AirbyteAssetsComponent.

Wraps `dagster-airbyte`'s `load_assets_from_airbyte_instance` (or `AirbyteCloudWorkspace`) to materialize one Dagster asset per Airbyte connection. Pair with `airbyte_sync_sensor` (already in the registry) to trigger Dagster runs when an Airbyte sync completes.
"""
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


class AirbyteAssetsComponent(dg.Component, dg.Model, dg.Resolvable):
    """Import each Airbyte connection as a Dagster external asset via dagster-airbyte."""

    workspace_id: Optional[str] = Field(default=None, description="Airbyte Cloud workspace ID.")
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Airbyte connection in this project (a airbyte_resource component). It fills in whichever of these are left empty: workspace_id, client_id_env_var, client_secret_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    client_id_env_var: str = Field(default="AIRBYTE_CLIENT_ID", description="Env var with the Airbyte client_id.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: str = Field(default="AIRBYTE_CLIENT_SECRET", description="Env var with the Airbyte client_secret.", json_schema_extra={"ui:widget": "env_var"})
    connection_filter: Optional[List[str]] = Field(default=None, description="Optional list of connection_ids to include.")
    group_name: str = Field(default="airbyte", description="Asset group for the imported connections.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Airbyte Assets', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"workspace_id": "workspace_id", "client_id_env_var": "client_id_env_var", "client_secret_env_var": "client_secret_env_var"}, required=["workspace_id"])
        from dagster_airbyte import AirbyteCloudWorkspace, build_airbyte_assets_definitions
        workspace = AirbyteCloudWorkspace(
            workspace_id=self.workspace_id,
            client_id=dg.EnvVar(self.client_id_env_var),
            client_secret=dg.EnvVar(self.client_secret_env_var),
        )
        assets_defs = build_airbyte_assets_definitions(
            workspace=workspace,
            connection_selector_fn=(lambda c: c.id in self.connection_filter) if self.connection_filter else None,
        )
        return dg.Definitions(assets=assets_defs)


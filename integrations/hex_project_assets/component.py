"""HexProjectAssetsComponent.

Wraps `dagster-hex` to model a single Hex project as a Dagster asset —
materializing the Dagster asset triggers a Hex project run via the Hex API.

Builds the asset directly rather than via `dagster_hex.assets.build_hex_asset`:
confirmed by reading the installed `dagster-hex` (0.1.10) source that
`build_hex_asset` calls `resource.get_project(project_id)` INSIDE itself at
definitions-build time (a real HTTP call on every code-location load), and
its real signature (`project_id, resource, inputs=None, update_cache=False,
notifications=None, deps=None, tags=None`) has no `name`/`group_name`
parameters at all -- this component's previous version called it with both,
and imported it from `dagster_hex.asset_defs`, a module that does not exist
in 0.1.10 (the real location is `dagster_hex.assets`). Both would crash
immediately; there was no test coverage catching it.

For a multi-project workspace with partitioning and an observation sensor,
see `hex_workspace` instead.
"""
from typing import Optional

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


class HexProjectAssetsComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a Hex project on materialization via dagster-hex."""

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Hex login in this project (a service_login_resource component). It fills in whichever of these are left empty: api_key_env_var, hex_instance_url.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: str = Field(default="HEX_API_KEY", description="Env var with the Hex API key.", json_schema_extra={"ui:widget": "env_var"})
    project_id: str = Field(description="Hex project UUID to run on materialization.")
    asset_name: str = Field(description="Dagster asset name to expose in the catalog.")
    group_name: str = Field(default="hex", description="Asset group name.")
    hex_instance_url: str = Field(default="https://app.hex.tech", description="Hex instance base URL (self-hosted/EU instances differ from the default).")
    deps: Optional[list] = Field(default=None, description="Upstream Dagster asset keys.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Hex Project Assets', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"api_key_env_var": "secret_env_var", "hex_instance_url": "base_url"}, service="Hex")
        _self = self

        @dg.asset(
            name=self.asset_name,
            group_name=self.group_name,
            deps=[dg.AssetKey.from_user_string(d) for d in (self.deps or [])],
            kinds={"hex"},
        )
        def hex_project_asset(context: dg.AssetExecutionContext):
            import os
            from dagster_hex.resources import HexResource

            api_key = os.environ.get(_self.api_key_env_var, "")
            if not api_key:
                raise ValueError(
                    f"{_self.asset_name}: {_self.api_key_env_var} is not set. If it's templated "
                    "from an environment variable (e.g. \"{{ env.YOUR_VAR }}\"), make sure that "
                    "variable has a value before this asset runs."
                )
            hex_resource = HexResource(api_key=api_key, base_url=_self.hex_instance_url)
            output = hex_resource.run_and_poll(project_id=_self.project_id, inputs=None)
            return dg.MaterializeResult(
                metadata={
                    "hex/project_id": _self.project_id,
                    "hex/run_id": output.run_response["runId"],
                    "hex/run_url": dg.MetadataValue.url(output.run_response["runUrl"]),
                    "hex/elapsed_time_seconds": output.status_response.get("elapsedTime"),
                }
            )

        return dg.Definitions(assets=[hex_project_asset])


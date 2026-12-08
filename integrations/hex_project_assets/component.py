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


class HexProjectAssetsComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a Hex project on materialization via dagster-hex."""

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


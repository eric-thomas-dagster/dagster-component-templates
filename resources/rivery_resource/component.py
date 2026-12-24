"""Rivery Resource component: one Rivery login, set up once and used by other components through `resource_key`."""
import dagster as dg
from pydantic import Field


class RiveryResource(dg.ConfigurableResource):
    """Rivery login."""

    api_token: str
    region: str = 'us2'

    def _base(self) -> str:
        return f"https://{self.region}.rivery.io/api/v1"

    def _headers(self) -> dict:
        return {"Authorization": f"Bearer {self.api_token}", "Accept": "application/json", "Content-Type": "application/json"}

    def run_river(self, river_id: str) -> str:
        """Trigger a river run and return the run ID."""
        import requests
        resp = requests.post(f"{self._base()}/rivers/{river_id}/run", headers=self._headers(), timeout=30)
        resp.raise_for_status()
        data = resp.json()
        return str(data.get("runId", data.get("id", "")))

    def get_run_status(self, river_id: str, run_id: str) -> dict:
        import requests
        resp = requests.get(f"{self._base()}/rivers/{river_id}/runs/{run_id}", headers=self._headers(), timeout=30)
        resp.raise_for_status()
        return resp.json()

    def get_latest_run(self, river_id: str) -> dict | None:
        import requests
        resp = requests.get(f"{self._base()}/rivers/{river_id}/runs", headers=self._headers(), params={"limit": 1}, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        runs = data.get("runs", data if isinstance(data, list) else [])
        return runs[0] if runs else None


class RiveryResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Rivery connection that other components use through `resource_key`."""

    resource_key: str = Field(default="rivery_resource", description="Name of this connection. Other components choose it in their resource_key.")
    api_token_env_var: str = Field(description="Environment variable holding the Rivery API token.", json_schema_extra={"ui:widget": "env_var"})
    region: str = Field(default="us2", description="Rivery region, e.g. us2, eu1 or ap1.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Rivery Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = RiveryResource(
            api_token=dg.EnvVar(self.api_token_env_var) if self.api_token_env_var else "",
            region=self.region,
        )
        return dg.Definitions(resources={self.resource_key: resource})

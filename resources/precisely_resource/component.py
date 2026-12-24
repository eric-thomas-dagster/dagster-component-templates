"""Precisely Connect Resource component: one Precisely Connect login, set up once and used by other components through `resource_key`."""
import dagster as dg
from pydantic import Field


class PreciselyResource(dg.ConfigurableResource):
    """Precisely Connect login."""

    host: str
    api_token: str

    def _base(self) -> str:
        return self.host.rstrip("/")

    def _headers(self) -> dict:
        return {"Authorization": f"Bearer {self.api_token}", "Accept": "application/json"}

    def get_run_status(self, job_run_id: str) -> str:
        """Fetch the current status of a Connect ETL job run.

        Returns one of: WAITING | RUNNING | COMPLETED | COMPLETED_WITH_WARNINGS |
        COMPLETED_WITH_ERRORS | CANCELLED | ERRORED | LOST_CONTACT.
        Endpoint returns plain text, not JSON.
        """
        import requests
        resp = requests.get(
            f"{self._base()}/projects/{job_run_id}/status",
            headers=self._headers(),
            timeout=30,
        )
        resp.raise_for_status()
        return resp.text.strip().upper()


class PreciselyResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Precisely Connect connection that other components use through `resource_key`."""

    resource_key: str = Field(default="precisely_resource", description="Name of this connection. Other components choose it in their resource_key.")
    host: str = Field(description="Address of Precisely Connect ETL, e.g. 'https://precisely.mycompany.com'.")
    api_token_env_var: str = Field(description="Environment variable holding the Precisely Connect API token.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Precisely Connect Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = PreciselyResource(
            host=self.host,
            api_token=dg.EnvVar(self.api_token_env_var) if self.api_token_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

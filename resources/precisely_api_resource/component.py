"""Precisely APIs Resource component: one Precisely APIs login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


class PreciselyApiResource(dg.ConfigurableResource):
    """Precisely APIs login."""

    client_id: str
    client_secret: str
    token_url: str = ""

    def get_token(self, token_url: str = "https://api.precisely.com/oauth/token", timeout: int = 30) -> str:
        """Sign in and return an access token. `token_url` is used when the connection doesn't have its own."""
        import requests

        response = requests.post(
            self.token_url or token_url,
            data={"grant_type": "client_credentials"},
            auth=(self.client_id, self.client_secret),
            timeout=timeout,
        )
        response.raise_for_status()
        return response.json()["access_token"]


class PreciselyApiResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Precisely APIs connection that other components use through `resource_key`."""

    resource_key: str = Field(default="precisely_api_resource", description="Name of this connection. Other components choose it in their resource_key.")
    client_id_env_var: str = Field(description="Environment variable holding the Precisely client ID.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: str = Field(description="Environment variable holding the Precisely client secret.", json_schema_extra={"ui:widget": "env_var"})
    token_url: Optional[str] = Field(default=None, description="Address to sign in at. Leave empty for the usual one of each service.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Precisely APIs Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = PreciselyApiResource(
            client_id=dg.EnvVar(self.client_id_env_var) if self.client_id_env_var else "",
            client_secret=dg.EnvVar(self.client_secret_env_var) if self.client_secret_env_var else "",
            token_url=self.token_url or "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

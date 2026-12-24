"""Apache Pulsar Resource component: one Apache Pulsar login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


class PulsarResource(dg.ConfigurableResource):
    """Apache Pulsar login."""

    service_url: str
    admin_url: str = ""
    jwt_token: str = ""

    def get_client(self, **kwargs):
        """A pulsar.Client."""
        import pulsar

        if self.jwt_token:
            kwargs.setdefault("authentication", pulsar.AuthenticationToken(self.jwt_token))
        return pulsar.Client(self.service_url, **kwargs)


class PulsarResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Apache Pulsar connection that other components use through `resource_key`."""

    resource_key: str = Field(default="pulsar_resource", description="Name of this connection. Other components choose it in their resource_key.")
    service_url: str = Field(description="Pulsar service address, e.g. 'pulsar://localhost:6650' or 'pulsar+ssl://host:6651'.")
    admin_url: Optional[str] = Field(default=None, description="Pulsar admin address, used to read topic statistics, e.g. 'http://localhost:8080'. Leave empty to work it out from the service address.")
    jwt_token_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Pulsar access token (JWT).", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Apache Pulsar Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = PulsarResource(
            service_url=self.service_url,
            admin_url=self.admin_url or "",
            jwt_token=dg.EnvVar(self.jwt_token_env_var) if self.jwt_token_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

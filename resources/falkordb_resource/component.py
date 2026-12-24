"""FalkorDB Resource component: one FalkorDB login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


class FalkorDBResource(dg.ConfigurableResource):
    """FalkorDB login."""

    host: str
    port: int = 6379
    username: str = ""
    password: str = ""

    def get_client(self):
        """A falkordb.FalkorDB client."""
        from falkordb import FalkorDB

        return FalkorDB(host=self.host, port=self.port, username=self.username or None, password=self.password or None)


class FalkorDBResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a FalkorDB connection that other components use through `resource_key`."""

    resource_key: str = Field(default="falkordb_resource", description="Name of this connection. Other components choose it in their resource_key.")
    host: str = Field(description="Address of the FalkorDB server, e.g. 'localhost'.")
    port: int = Field(default=6379, description="Port of the FalkorDB server.")
    username_env_var: Optional[str] = Field(default=None, description="Environment variable holding the FalkorDB username, if it asks for one.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the FalkorDB password, if it asks for one.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="FalkorDB Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = FalkorDBResource(
            host=self.host,
            port=self.port,
            username=dg.EnvVar(self.username_env_var) if self.username_env_var else "",
            password=dg.EnvVar(self.password_env_var) if self.password_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

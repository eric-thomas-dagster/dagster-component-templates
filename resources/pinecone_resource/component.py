"""Pinecone Resource component: one Pinecone login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


class PineconeResource(dg.ConfigurableResource):
    """Pinecone login."""

    api_key: str

    def get_client(self):
        """A pinecone.Pinecone client."""
        from pinecone import Pinecone

        return Pinecone(api_key=self.api_key)


class PineconeResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Pinecone connection that other components use through `resource_key`."""

    resource_key: str = Field(default="pinecone_resource", description="Name of this connection. Other components choose it in their resource_key.")
    api_key_env_var: str = Field(description="Environment variable holding the Pinecone API key.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Pinecone Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = PineconeResource(
            api_key=dg.EnvVar(self.api_key_env_var) if self.api_key_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

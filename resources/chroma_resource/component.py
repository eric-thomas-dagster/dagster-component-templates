"""Chroma Resource component."""
from typing import Optional
import dagster as dg
from pydantic import Field


class ChromaResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a dagster-chroma ChromaResource for use by other components."""

    resource_key: str = Field(default="chroma_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    host: Optional[str] = Field(default=None, description="Address of a Chroma server, e.g. 'localhost' or 'https://api.trychroma.com'. Leave empty for a folder on this machine.")
    port: Optional[int] = Field(default=None, description="Port of the Chroma server. Chroma Cloud and other https addresses use 443. Empty means 8000, or 443 for https.")
    api_key_env_var: Optional[str] = Field(default=None, description="Environment variable holding the API key, for Chroma Cloud or a server that asks for one.", json_schema_extra={"ui:widget": "env_var"})
    local_path: Optional[str] = Field(default=None, description="Folder that holds the Chroma data, when there is no server. Empty means './chroma_db'.")
    tenant: Optional[str] = Field(default=None, description="Chroma Cloud tenant. Leave empty for a server of your own.")
    database: Optional[str] = Field(default=None, description="Chroma Cloud database. Leave empty for a server of your own.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Chroma Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from dagster_chroma import ChromaResource, HttpConfig, LocalConfig

        if self.host:
            scheme, _, address = self.host.rpartition("://")
            host, _, port = address.rstrip("/").partition(":")
            ssl = scheme == "https"
            connection = HttpConfig(
                host=host,
                port=self.port or int(port or (443 if ssl else 8000)),
                ssl=ssl,
                headers={"x-chroma-token": dg.EnvVar(self.api_key_env_var)} if self.api_key_env_var else {},
            )
        else:
            connection = LocalConfig(persistence_path=self.local_path or "./chroma_db")
        scope = {k: v for k, v in (("tenant", self.tenant), ("database", self.database)) if v}
        resource = ChromaResource(connection_config=connection, **scope)
        return dg.Definitions(resources={self.resource_key: resource})

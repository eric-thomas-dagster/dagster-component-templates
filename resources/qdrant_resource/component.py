"""Qdrant Resource component."""
from typing import Optional
import dagster as dg
from pydantic import Field


class QdrantResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a dagster-qdrant QdrantResource for use by other components."""

    resource_key: str = Field(default="qdrant_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    url: Optional[str] = Field(default=None, description="Qdrant URL, e.g. 'https://xyz.qdrant.io' or 'http://localhost:6333'")
    host: Optional[str] = Field(default=None, description="Qdrant host (alternative to url)")
    port: int = Field(default=6333, description="Qdrant REST port")
    api_key_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Qdrant API key (for Qdrant Cloud)", json_schema_extra={"ui:widget": "env_var"})
    local_path: Optional[str] = Field(default=None, description="Folder that holds the Qdrant data, when there is no server.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Qdrant Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from dagster_qdrant import QdrantConfig, QdrantResource

        where = {k: v for k, v in (("url", self.url), ("host", self.host), ("path", self.local_path)) if v}
        if len(where) > 1:
            raise ValueError(f"qdrant_resource: fill in only one of url, host and local_path (got {', '.join(where)}).")
        login = {"api_key": dg.EnvVar(self.api_key_env_var)} if self.api_key_env_var else {}
        resource = QdrantResource(config=QdrantConfig(**(where or {"host": "localhost"}), port=self.port, **login))
        return dg.Definitions(resources={self.resource_key: resource})

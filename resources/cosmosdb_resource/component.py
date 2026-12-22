"""Azure Cosmos DB Resource component."""

from typing import TYPE_CHECKING, Any

import dagster as dg
from dagster import ConfigurableResource
from pydantic import Field, PrivateAttr

if TYPE_CHECKING:
    from azure.cosmos import CosmosClient


class CosmosDBResource(ConfigurableResource):
    endpoint: str
    key: str
    database_name: str = ""

    _client: Any = PrivateAttr(default=None)

    def get_client(self) -> "CosmosClient":
        """A NEW CosmosClient, owned by the caller (`close()` it, or use it in a `with`)."""
        from azure.cosmos import CosmosClient

        return CosmosClient(self.endpoint, credential=self.key)

    def get_database(self):
        """DatabaseProxy for `database_name`, backed by ONE CosmosClient this resource
        reuses across calls and closes in `teardown_after_execution` (so the proxy stays
        usable for the rest of the run)."""
        if self._client is None:
            self._client = self.get_client()
        return self._client.get_database_client(self.database_name)

    def teardown_after_execution(self, context: dg.InitResourceContext) -> None:
        """Close the shared CosmosClient behind `get_database()`. Runs even when a step
        fails; a no-op when `get_database()` was never called; never raises."""
        client, self._client = self._client, None
        if client is not None:
            try:
                client.close()
            except Exception as e:  # cleanup must never fail the run
                (getattr(context, "log", None) or dg.get_dagster_logger()).warning(
                    f"cosmosdb_resource: error closing the shared CosmosClient: {e}"
                )


class CosmosDBResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register an Azure Cosmos DB resource for use by other components."""

    resource_key: str = Field(default="cosmosdb_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    endpoint: str = Field(description="Cosmos DB account endpoint, e.g. 'https://my-account.documents.azure.com:443/'")
    key_env_var: str = Field(description="Environment variable holding the Cosmos DB account key", json_schema_extra={"ui:widget": "env_var"})
    database_name: str = Field(default="", description="Default database name (optional — can also be passed per-call)")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Cosmos DB Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        key = dg.EnvVar(self.key_env_var) if self.key_env_var else ""
        resource = CosmosDBResource(
            endpoint=self.endpoint,
            key=key,
            database_name=self.database_name,
        )
        return dg.Definitions(resources={self.resource_key: resource})

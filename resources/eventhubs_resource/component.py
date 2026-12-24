"""Azure Event Hubs Resource component: one Azure Event Hubs login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


class EventHubsResource(dg.ConfigurableResource):
    """Azure Event Hubs login."""

    connection_string: str = ""
    fully_qualified_namespace: str = ""
    tenant_id: str = ""
    client_id: str = ""
    client_secret: str = ""

    def _namespace(self) -> str:
        name = self.fully_qualified_namespace
        return name if "." in name else f"{name}.servicebus.windows.net"

    def _credential(self):
        from azure.identity import ClientSecretCredential, DefaultAzureCredential

        if self.tenant_id and self.client_id and self.client_secret:
            return ClientSecretCredential(self.tenant_id, self.client_id, self.client_secret)
        return DefaultAzureCredential()

    def _open(self, client_class, eventhub_name: str, **kwargs):
        if self.connection_string:
            return client_class.from_connection_string(self.connection_string, eventhub_name=eventhub_name, **kwargs)
        return client_class(
            fully_qualified_namespace=self._namespace(), eventhub_name=eventhub_name, credential=self._credential(), **kwargs)

    def get_consumer_client(self, eventhub_name: str, consumer_group: str = "$Default", **kwargs):
        """An EventHubConsumerClient for one event hub."""
        from azure.eventhub import EventHubConsumerClient

        return self._open(EventHubConsumerClient, eventhub_name, consumer_group=consumer_group, **kwargs)

    def get_producer_client(self, eventhub_name: str, **kwargs):
        """An EventHubProducerClient for one event hub."""
        from azure.eventhub import EventHubProducerClient

        return self._open(EventHubProducerClient, eventhub_name, **kwargs)


class EventHubsResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Azure Event Hubs connection that other components use through `resource_key`."""

    resource_key: str = Field(default="eventhubs_resource", description="Name of this connection. Other components choose it in their resource_key.")
    connection_string_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Event Hubs connection string. Use this, or the namespace below.", json_schema_extra={"ui:widget": "env_var"})
    fully_qualified_namespace: Optional[str] = Field(default=None, description="Event Hubs namespace, e.g. 'mynamespace' or 'mynamespace.servicebus.windows.net'. Signs in with the service principal below, or with the Azure identity Dagster runs as.")
    tenant_id_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Entra tenant ID, to sign in as a service principal. Needs the client ID and secret too.", json_schema_extra={"ui:widget": "env_var"})
    client_id_env_var: Optional[str] = Field(default=None, description="Environment variable holding the service principal's client ID.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, description="Environment variable holding the service principal's client secret.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Azure Event Hubs Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if not (self.connection_string_env_var or self.fully_qualified_namespace):
            raise ValueError("eventhubs_resource: fill in connection_string_env_var or fully_qualified_namespace.")
        resource = EventHubsResource(
            connection_string=dg.EnvVar(self.connection_string_env_var) if self.connection_string_env_var else "",
            fully_qualified_namespace=self.fully_qualified_namespace or "",
            tenant_id=dg.EnvVar(self.tenant_id_env_var) if self.tenant_id_env_var else "",
            client_id=dg.EnvVar(self.client_id_env_var) if self.client_id_env_var else "",
            client_secret=dg.EnvVar(self.client_secret_env_var) if self.client_secret_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

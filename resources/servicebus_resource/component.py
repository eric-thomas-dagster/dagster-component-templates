"""Azure Service Bus Resource component: one Azure Service Bus login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


class ServiceBusResource(dg.ConfigurableResource):
    """Azure Service Bus login."""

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

    def _open(self, client_class):
        if self.connection_string:
            return client_class.from_connection_string(self.connection_string)
        return client_class(fully_qualified_namespace=self._namespace(), credential=self._credential())

    def get_client(self):
        """A ServiceBusClient, to send and receive messages."""
        from azure.servicebus import ServiceBusClient

        return self._open(ServiceBusClient)

    def get_admin_client(self):
        """A ServiceBusAdministrationClient, to read message counts. Needs the Manage right."""
        from azure.servicebus.management import ServiceBusAdministrationClient

        return self._open(ServiceBusAdministrationClient)


class ServiceBusResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Azure Service Bus connection that other components use through `resource_key`."""

    resource_key: str = Field(default="servicebus_resource", description="Name of this connection. Other components choose it in their resource_key.")
    connection_string_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Service Bus connection string. Use this, or the namespace below.", json_schema_extra={"ui:widget": "env_var"})
    fully_qualified_namespace: Optional[str] = Field(default=None, description="Service Bus namespace, e.g. 'mynamespace' or 'mynamespace.servicebus.windows.net'. Signs in with the service principal below, or with the Azure identity Dagster runs as.")
    tenant_id_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Entra tenant ID, to sign in as a service principal. Needs the client ID and secret too.", json_schema_extra={"ui:widget": "env_var"})
    client_id_env_var: Optional[str] = Field(default=None, description="Environment variable holding the service principal's client ID.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, description="Environment variable holding the service principal's client secret.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Azure Service Bus Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if not (self.connection_string_env_var or self.fully_qualified_namespace):
            raise ValueError("servicebus_resource: fill in connection_string_env_var or fully_qualified_namespace.")
        resource = ServiceBusResource(
            connection_string=dg.EnvVar(self.connection_string_env_var) if self.connection_string_env_var else "",
            fully_qualified_namespace=self.fully_qualified_namespace or "",
            tenant_id=dg.EnvVar(self.tenant_id_env_var) if self.tenant_id_env_var else "",
            client_id=dg.EnvVar(self.client_id_env_var) if self.client_id_env_var else "",
            client_secret=dg.EnvVar(self.client_secret_env_var) if self.client_secret_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

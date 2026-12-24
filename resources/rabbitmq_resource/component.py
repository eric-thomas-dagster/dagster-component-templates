"""RabbitMQ Resource component: one RabbitMQ login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


class RabbitMQResource(dg.ConfigurableResource):
    """RabbitMQ login."""

    host: str
    port: int = 5672
    virtual_host: str = "/"
    username: str = ""
    password: str = ""
    use_tls: bool = False

    def get_connection(self, **kwargs):
        """An open pika.BlockingConnection. Close it when done."""
        import ssl

        import pika

        return pika.BlockingConnection(pika.ConnectionParameters(**{
            "host": self.host,
            "port": self.port,
            "virtual_host": self.virtual_host,
            "credentials": pika.PlainCredentials(self.username or "guest", self.password or "guest"),
            "ssl_options": pika.SSLOptions(ssl.create_default_context(), self.host) if self.use_tls else None,
            **kwargs,
        }))


class RabbitMQResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a RabbitMQ connection that other components use through `resource_key`."""

    resource_key: str = Field(default="rabbitmq_resource", description="Name of this connection. Other components choose it in their resource_key.")
    host: str = Field(description="Address of the RabbitMQ server, e.g. 'rabbitmq.example.com'.")
    port: int = Field(default=5672, description="Port of the RabbitMQ server: usually 5672, or 5671 with TLS.")
    virtual_host: str = Field(default="/", description="RabbitMQ virtual host.")
    username_env_var: Optional[str] = Field(default=None, description="Environment variable holding the RabbitMQ username. Leave empty for 'guest'.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the RabbitMQ password. Leave empty for 'guest'.", json_schema_extra={"ui:widget": "env_var"})
    use_tls: bool = Field(default=False, description="Whether to connect over TLS.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="RabbitMQ Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = RabbitMQResource(
            host=self.host,
            port=self.port,
            virtual_host=self.virtual_host,
            username=dg.EnvVar(self.username_env_var) if self.username_env_var else "",
            password=dg.EnvVar(self.password_env_var) if self.password_env_var else "",
            use_tls=self.use_tls,
        )
        return dg.Definitions(resources={self.resource_key: resource})

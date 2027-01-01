"""MQTT Resource component: one MQTT login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


class MQTTResource(dg.ConfigurableResource):
    """MQTT login."""

    broker_host: str
    broker_port: int = 1883
    username: str = ""
    password: str = ""
    use_tls: bool = False

    def get_client(self, client_id: str = "", keep_messages: bool = False):
        """A paho-mqtt client with this login. `keep_messages` asks the broker to hold messages for `client_id` while it is away. Not connected yet: set its callbacks, then call connect(client)."""
        import paho.mqtt.client as mqtt

        client = mqtt.Client(client_id=client_id, clean_session=not keep_messages)
        if self.use_tls:
            client.tls_set()
        if self.username:
            client.username_pw_set(self.username, self.password or None)
        return client

    def connect(self, client, keepalive: int = 60):
        client.connect(self.broker_host, self.broker_port, keepalive=keepalive)


class MQTTResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a MQTT connection that other components use through `resource_key`."""

    resource_key: str = Field(default="mqtt_resource", description="Name of this connection. Other components choose it in their resource_key.")
    broker_host: str = Field(description="Address of the MQTT broker, e.g. 'mqtt.example.com'.")
    broker_port: int = Field(default=1883, description="Port of the MQTT broker: usually 1883, or 8883 with TLS.")
    username_env_var: Optional[str] = Field(default=None, description="Environment variable holding the MQTT username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the MQTT password.", json_schema_extra={"ui:widget": "env_var"})
    use_tls: bool = Field(default=False, description="Whether to connect over TLS.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="MQTT Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = MQTTResource(
            broker_host=self.broker_host,
            broker_port=self.broker_port,
            username=dg.EnvVar(self.username_env_var) if self.username_env_var else "",
            password=dg.EnvVar(self.password_env_var) if self.password_env_var else "",
            use_tls=self.use_tls,
        )
        return dg.Definitions(resources={self.resource_key: resource})

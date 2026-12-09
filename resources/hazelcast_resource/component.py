"""Hazelcast Resource component."""
from typing import List, Optional

import dagster as dg
from dagster import ConfigurableResource
from pydantic import Field


class HazelcastResource(ConfigurableResource):
    cluster_members: List[str] = []
    cluster_name: str = "dev"
    username: str = ""
    password: str = ""
    ssl_enabled: bool = False
    ssl_cafile: str = ""
    ssl_certfile: str = ""
    ssl_keyfile: str = ""
    ssl_password: str = ""
    cluster_connect_timeout: float = -1

    def get_client(self):
        import hazelcast

        kwargs = dict(
            cluster_members=list(self.cluster_members),
            cluster_name=self.cluster_name,
            cluster_connect_timeout=self.cluster_connect_timeout,
        )
        if self.username:
            kwargs["creds_username"] = self.username
        if self.password:
            kwargs["creds_password"] = self.password
        if self.ssl_enabled:
            kwargs["ssl_enabled"] = True
            if self.ssl_cafile:
                kwargs["ssl_cafile"] = self.ssl_cafile
            if self.ssl_certfile:
                kwargs["ssl_certfile"] = self.ssl_certfile
            if self.ssl_keyfile:
                kwargs["ssl_keyfile"] = self.ssl_keyfile
            if self.ssl_password:
                kwargs["ssl_password"] = self.ssl_password
        return hazelcast.HazelcastClient(**kwargs)


class HazelcastResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Hazelcast resource for use by other components.

    Hazelcast is a distributed in-memory data grid: clients connect to a
    cluster of member nodes (``cluster_members``, host:port strings — at
    least one, more for discovery resilience) identified by a
    ``cluster_name``. Needs `pip install hazelcast-python-client`.
    """

    resource_key: str = Field(default="hazelcast_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    cluster_members: List[str] = Field(
        default_factory=list,
        description="Seed member addresses, e.g. ['10.0.0.1:5701', '10.0.0.2:5701']. The client discovers the rest of the cluster from these; list more than one for resilience if a specific member is down when the client starts.",
    )
    cluster_name: str = Field(default="dev", description="Hazelcast cluster name (the cluster rejects a client whose cluster_name doesn't match).")
    username_env_var: Optional[str] = Field(default=None, description="Environment variable holding the cluster username (Hazelcast Enterprise username/password authentication).", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the cluster password.", json_schema_extra={"ui:widget": "env_var"})
    ssl_enabled: bool = Field(default=False, description="Enable TLS to the cluster.")
    ssl_cafile: Optional[str] = Field(default=None, description="Path to a CA certificate file to verify the cluster's TLS certificate. Ignored unless ssl_enabled.")
    ssl_certfile: Optional[str] = Field(default=None, description="Path to this client's certificate file, for mutual TLS. Ignored unless ssl_enabled.")
    ssl_keyfile: Optional[str] = Field(default=None, description="Path to this client's private key file, for mutual TLS. Ignored unless ssl_enabled.")
    ssl_key_password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the passphrase for an encrypted ssl_keyfile. Ignored unless ssl_enabled.", json_schema_extra={"ui:widget": "env_var"})
    cluster_connect_timeout_seconds: Optional[float] = Field(default=None, description="Seconds to wait for the initial cluster connection before raising. Hazelcast's own default (-1) retries indefinitely.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Hazelcast Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        username = dg.EnvVar(self.username_env_var) if self.username_env_var else ""
        password = dg.EnvVar(self.password_env_var) if self.password_env_var else ""
        ssl_password = dg.EnvVar(self.ssl_key_password_env_var) if self.ssl_key_password_env_var else ""
        resource = HazelcastResource(
            cluster_members=list(self.cluster_members or []),
            cluster_name=self.cluster_name,
            username=username,
            password=password,
            ssl_enabled=self.ssl_enabled,
            ssl_cafile=self.ssl_cafile or "",
            ssl_certfile=self.ssl_certfile or "",
            ssl_keyfile=self.ssl_keyfile or "",
            ssl_password=ssl_password,
            cluster_connect_timeout=self.cluster_connect_timeout_seconds if self.cluster_connect_timeout_seconds is not None else -1,
        )
        return dg.Definitions(resources={self.resource_key: resource})

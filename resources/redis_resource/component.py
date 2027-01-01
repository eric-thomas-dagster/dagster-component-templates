"""Redis Resource component."""
from typing import Optional

import dagster as dg
import redis
from dagster import ConfigurableResource
from pydantic import Field


class RedisResource(ConfigurableResource):
    host: str = "localhost"
    port: int = 6379
    db: int = 0
    password: str = ""
    ssl: bool = False
    url: str = ""

    def get_client(self) -> redis.Redis:
        if self.url:
            return redis.from_url(self.url)
        return redis.Redis(
            host=self.host,
            port=self.port,
            db=self.db,
            password=self.password or None,
            ssl=self.ssl,
        )

    def client_settings(self) -> dict:
        """Everything redis-py needs to connect: address, login and TLS, also when they come from a URL.

        For code that opens its own client: `redis.StrictRedis(**store.client_settings())`.
        It holds the password, so don't log it."""
        pool = self.get_client().connection_pool
        settings = {k: pool.connection_kwargs[k] for k in ("host", "port", "db", "username", "password", "path") if pool.connection_kwargs.get(k) is not None}
        if "path" in settings:  # a unix:// URL
            settings["unix_socket_path"] = settings.pop("path")
        if issubclass(pool.connection_class, redis.SSLConnection):
            settings.update({k: v for k, v in pool.connection_kwargs.items() if k.startswith("ssl_") and v is not None}, ssl=True)
        return settings


class RedisResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Redis resource for use by other components."""

    resource_key: str = Field(default="redis_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    host: str = Field(default="localhost", description="Redis host (ignored if url_env_var is set)")
    port: int = Field(default=6379, description="Redis port (ignored if url_env_var is set)")
    db: int = Field(default=0, description="Redis logical database index")
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Redis password", json_schema_extra={"ui:widget": "env_var"})
    ssl: bool = Field(default=False, description="Enable TLS (use rediss:// in url for managed services)")
    url_env_var: Optional[str] = Field(default=None, description="Environment variable holding a full redis:// or rediss:// URL. When set, takes precedence over host/port/password.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Redis Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        url = dg.EnvVar(self.url_env_var) if self.url_env_var else ""
        password = dg.EnvVar(self.password_env_var) if self.password_env_var else ""
        resource = RedisResource(
            host=self.host,
            port=self.port,
            db=self.db,
            password=password,
            ssl=self.ssl,
            url=url,
        )
        return dg.Definitions(resources={self.resource_key: resource})

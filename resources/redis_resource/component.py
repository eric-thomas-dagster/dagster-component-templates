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
    username: str = ""
    ssl_ca_file: str = ""
    ssl_cert_file: str = ""
    ssl_key_file: str = ""
    cluster: bool = False

    def _connect(self, kind):
        """A client of this kind (redis.Redis or redis.RedisCluster) for the address, login and certificates."""
        files = {"ssl_ca_certs": self.ssl_ca_file, "ssl_certfile": self.ssl_cert_file, "ssl_keyfile": self.ssl_key_file}
        files = {k: v for k, v in files.items() if v}
        if self.url:
            return kind.from_url(self.url, **(files if self.url.startswith("rediss://") else {}))
        settings = {"host": self.host, "port": self.port, "password": self.password or None, "ssl": self.ssl}
        if self.username:
            settings["username"] = self.username
        if kind is redis.Redis:
            settings["db"] = self.db  # a cluster has only database 0
        return kind(**settings, **(files if self.ssl else {}))

    def get_client(self):
        return self._connect(redis.RedisCluster if self.cluster else redis.Redis)

    def client_settings(self) -> dict:
        """Everything redis-py needs to connect: address, login and TLS, also when they come from a URL.

        For code that opens its own client: `redis.StrictRedis(**store.client_settings())`, or `redis.RedisCluster(...)`.
        It holds the password, so don't log it."""
        pool = self._connect(redis.Redis).connection_pool  # makes no connection yet
        settings = {k: pool.connection_kwargs[k] for k in ("host", "port", "db", "username", "password", "path") if pool.connection_kwargs.get(k) is not None}
        if self.cluster:
            settings.pop("db", None)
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
    username_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Redis user name, for servers with their own users (ACL). Unset: the default user.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Redis password", json_schema_extra={"ui:widget": "env_var"})
    ssl: bool = Field(default=False, description="Enable TLS (use rediss:// in url for managed services)")
    ssl_ca_file: Optional[str] = Field(default=None, description="File with the certificate authority that signed the server's certificate (PEM), for TLS with a private one. Unset: the system's own list.")
    ssl_cert_file: Optional[str] = Field(default=None, description="File with this client's certificate (PEM), for servers that ask for one")
    ssl_key_file: Optional[str] = Field(default=None, description="File with the private key of ssl_cert_file (PEM)")
    cluster: bool = Field(default=False, description="The address is one node of a Redis Cluster (also AWS ElastiCache and MemoryDB with cluster mode on). The client finds the other nodes itself. Without it, keys on other nodes fail with 'MOVED'.")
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
            username=dg.EnvVar(self.username_env_var) if self.username_env_var else "",
            ssl_ca_file=self.ssl_ca_file or "",
            ssl_cert_file=self.ssl_cert_file or "",
            ssl_key_file=self.ssl_key_file or "",
            cluster=self.cluster,
        )
        return dg.Definitions(resources={self.resource_key: resource})

"""Weaviate Resource component."""
from typing import Optional, Dict
import dagster as dg
from pydantic import Field


class WeaviateResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a dagster-weaviate WeaviateResource for use by other components."""

    resource_key: str = Field(default="weaviate_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    connection_params: Optional[Dict] = Field(default=None, description="Settings for weaviate.connect_to_custom(), for a server the other settings can't describe: http_host, http_port, http_secure, grpc_host, grpc_port, grpc_secure.")
    url: Optional[str] = Field(default=None, description="Weaviate instance URL for cloud or local, e.g. 'https://my-cluster.weaviate.cloud' or 'http://localhost:8080'. Empty means a Weaviate on this machine.")
    api_key_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Weaviate API key (for Weaviate Cloud)", json_schema_extra={"ui:widget": "env_var"})
    grpc_port: int = Field(default=50051, description="gRPC port of a Weaviate server of your own.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Weaviate Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from contextlib import contextmanager
        from urllib.parse import urlsplit

        from dagster_weaviate import CloudConfig, LocalConfig, WeaviateResource

        key_env_var = self.api_key_env_var

        class SignedInWeaviateResource(WeaviateResource):
            """Reads the key when the client is opened: Dagster doesn't look up variables inside auth_credentials."""

            def _weaviate_auth_credentials(self):
                from weaviate.classes.init import Auth

                return Auth.api_key(dg.EnvVar(key_env_var).get_value()) if key_env_var else None

        address = urlsplit(self.url if "://" in (self.url or "") else f"http://{self.url or 'localhost:8080'}")
        host, secure = address.hostname or "localhost", address.scheme == "https"
        if self.connection_params or (secure and not host.endswith((".weaviate.cloud", ".weaviate.network"))):
            # dagster-weaviate only knows Weaviate Cloud and plain http.
            params = {
                "http_host": host, "http_port": address.port or (443 if secure else 8080), "http_secure": secure,
                "grpc_host": host, "grpc_port": self.grpc_port, "grpc_secure": secure, **(self.connection_params or {}),
            }

            class CustomWeaviateResource(SignedInWeaviateResource):
                @contextmanager
                def get_client(self):
                    import weaviate

                    client = weaviate.connect_to_custom(
                        **params, headers=self.headers, skip_init_checks=self.skip_init_checks,
                        auth_credentials=self._weaviate_auth_credentials(),
                    )
                    try:
                        yield client
                    finally:
                        client.close()

            resource = CustomWeaviateResource(connection_config=LocalConfig())
        elif host.endswith((".weaviate.cloud", ".weaviate.network")):
            resource = SignedInWeaviateResource(connection_config=CloudConfig(cluster_url=self.url))
        else:
            resource = SignedInWeaviateResource(
                connection_config=LocalConfig(host=host, port=address.port or 8080, grpc_port=self.grpc_port))
        return dg.Definitions(resources={self.resource_key: resource})

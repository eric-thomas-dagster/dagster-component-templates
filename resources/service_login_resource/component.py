"""Service Login Resource component.

One login for a service that has no connection type of its own (PayPal, Zoom, Jenkins, Hugging Face, ...), set up once and
used by every step that works with that service.

Steps read these settings while the project loads: each takes the ones it needs and refuses a login for another service. Keys
and passwords stay in the environment variables named here. Your own Python code can use the resource too:

    context.resources.zoom.secret
"""
import os
from typing import Optional

import dagster as dg
from pydantic import Field


def _env_field(description: str):
    return Field(default=None, description=description, json_schema_extra={"ui:widget": "env_var"})


class ServiceLoginResource(dg.ConfigurableResource):
    """What a service needs to sign in. Values kept in environment variables are read when they are asked for."""

    service: str
    secret_env_var: Optional[str] = None
    client_id_env_var: Optional[str] = None
    refresh_token_env_var: Optional[str] = None
    username_env_var: Optional[str] = None
    password_env_var: Optional[str] = None
    tenant_id_env_var: Optional[str] = None
    base_url_env_var: Optional[str] = None
    base_url: Optional[str] = None
    account: Optional[str] = None
    region: Optional[str] = None
    state_key: Optional[str] = None

    def _read(self, setting: str) -> str:
        name = getattr(self, setting)
        if not name:
            raise ValueError(f"The {self.service} login has no {setting}.")
        value = os.environ.get(name)
        if not value:
            raise ValueError(f"The {self.service} login reads {name}, which isn't set.")
        return value

    @property
    def secret(self) -> str:
        return self._read("secret_env_var")

    @property
    def client_id(self) -> str:
        return self._read("client_id_env_var")

    @property
    def refresh_token(self) -> str:
        return self._read("refresh_token_env_var")

    @property
    def username(self) -> str:
        return self._read("username_env_var")

    @property
    def password(self) -> str:
        return self._read("password_env_var")

    @property
    def tenant_id(self) -> str:
        return self._read("tenant_id_env_var")

    @property
    def address(self) -> str:
        return self.base_url or self._read("base_url_env_var")


class ServiceLoginResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """A login for one service, set up once and shared by the steps that use that service.

    Example:
        ```yaml
        type: dagster_community_components.ServiceLoginResourceComponent
        attributes:
          resource_key: paypal
          service: PayPal
          client_id_env_var: PAYPAL_CLIENT_ID
          secret_env_var: PAYPAL_CLIENT_SECRET
        ```
    """

    resource_key: str = Field(default="service_login", description="The connection's name. Steps refer to it by this name.")
    service: str = Field(description="The service this login is for. Only steps that use this service accept it.")
    base_url: Optional[str] = Field(default=None, description="Address of the service. Leave empty to use the one each step has by default.")
    base_url_env_var: Optional[str] = _env_field("Environment variable that holds the address of the service.")
    account: Optional[str] = Field(default=None, description="Your account, subdomain or domain at the service.")
    region: Optional[str] = Field(default=None, description="Region your account is in. Leave empty to use the one each step has by default.")
    tenant_id_env_var: Optional[str] = _env_field("Environment variable that holds the tenant (directory) ID.")
    client_id_env_var: Optional[str] = _env_field("Environment variable that holds the client ID, or the ID that goes with the key.")
    secret_env_var: Optional[str] = _env_field("Environment variable that holds the API key, access token or client secret.")
    refresh_token_env_var: Optional[str] = _env_field("Environment variable that holds the refresh token.")
    state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. Needed when the service replaces the refresh token at each renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    username_env_var: Optional[str] = _env_field("Environment variable that holds the user name.")
    password_env_var: Optional[str] = _env_field("Environment variable that holds the password.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Service Login", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        settings = {name: getattr(self, name) for name in type(self).model_fields if name != "resource_key"}
        return dg.Definitions(resources={self.resource_key: ServiceLoginResource(**settings)})

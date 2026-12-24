"""LiteLLM Resource component: one LiteLLM login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


class LiteLLMResource(dg.ConfigurableResource):
    """LiteLLM login."""

    api_key: str = ""
    api_base: str = ""
    api_version: str = ""

    def login(self) -> dict:
        """What to pass to any LiteLLM call: litellm.completion(model=..., messages=..., **login())."""
        login = {"api_key": self.api_key, "api_base": self.api_base, "api_version": self.api_version}
        return {k: v for k, v in login.items() if v}


class LiteLLMResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a LiteLLM connection that other components use through `resource_key`."""

    resource_key: str = Field(default="litellm_resource", description="Name of this connection. Other components choose it in their resource_key.")
    api_key_env_var: Optional[str] = Field(default=None, description="Environment variable holding the key of the AI provider, or of your LiteLLM proxy.", json_schema_extra={"ui:widget": "env_var"})
    api_base: Optional[str] = Field(default=None, description="Address to send requests to, for a LiteLLM proxy, a self-hosted model or Azure OpenAI, e.g. 'http://localhost:4000'. Leave empty for the provider's own.")
    api_version: Optional[str] = Field(default=None, description="API version. Only Azure OpenAI needs one, e.g. '2024-10-21'.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="LiteLLM Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if not (self.api_key_env_var or self.api_base):
            raise ValueError("litellm_resource: fill in api_key_env_var or api_base.")
        resource = LiteLLMResource(
            api_key=dg.EnvVar(self.api_key_env_var) if self.api_key_env_var else "",
            api_base=self.api_base or "",
            api_version=self.api_version or "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

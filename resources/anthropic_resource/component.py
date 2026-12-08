"""Anthropic Resource component."""
import dagster as dg
from pydantic import Field


class AnthropicResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a dagster-anthropic AnthropicResource for use by other components."""

    resource_key: str = Field(default="anthropic_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    api_key_env_var: str = Field(default="ANTHROPIC_API_KEY", description="Environment variable holding the Anthropic API key", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Anthropic Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from dagster_anthropic import AnthropicResource
        resource = AnthropicResource(api_key=dg.EnvVar(self.api_key_env_var))
        return dg.Definitions(resources={self.resource_key: resource})

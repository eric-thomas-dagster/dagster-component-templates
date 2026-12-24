"""Google Gemini Resource component."""
import dagster as dg
from pydantic import Field


class GeminiResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a dagster-gemini GeminiResource for use by other components."""

    resource_key: str = Field(default="gemini_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    api_key_env_var: str = Field(default="GEMINI_API_KEY", description="Environment variable holding the Google Gemini API key", json_schema_extra={"ui:widget": "env_var"})
    model: str = Field(default="gemini-2.5-flash", description="Gemini model used by code that asks this connection for a model. Most components name their own model.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Gemini Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from dagster_gemini import GeminiResource
        resource = GeminiResource(api_key=dg.EnvVar(self.api_key_env_var), generative_model_name=self.model)
        return dg.Definitions(resources={self.resource_key: resource})

"""Datadog Resource component."""
from typing import Optional
import dagster as dg
from pydantic import Field


class DatadogResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a dagster-datadog DatadogResource for use by other components."""

    resource_key: str = Field(default="datadog_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    api_key_env_var: str = Field(description="Environment variable holding the Datadog API key", json_schema_extra={"ui:widget": "env_var"})
    app_key_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Datadog application key", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Datadog Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from dagster_datadog import DatadogResource
        resource = DatadogResource(
            api_key=dg.EnvVar(self.api_key_env_var),
            app_key=dg.EnvVar(self.app_key_env_var) if self.app_key_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

"""Ollama Resource component: one Ollama login, set up once and used by other components through `resource_key`."""
from typing import Optional

import dagster as dg
from pydantic import Field


class OllamaResource(dg.ConfigurableResource):
    """Ollama login."""

    host: str
    api_key: str = ""

    def headers(self) -> dict:
        """What to send along with each request."""
        return {"Authorization": f"Bearer {self.api_key}"} if self.api_key else {}

    def generate(self, model: str, prompt: str, system: Optional[str] = None, timeout: int = 120, **options) -> str:
        """Ask one question and return the answer."""
        import requests

        payload: dict = {"model": model, "prompt": prompt, "stream": False, "options": options}
        if system:
            payload["system"] = system
        response = requests.post(f"{self.host.rstrip('/')}/api/generate", json=payload, headers=self.headers(), timeout=timeout)
        response.raise_for_status()
        return response.json()["response"]


class OllamaResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Ollama connection that other components use through `resource_key`."""

    resource_key: str = Field(default="ollama_resource", description="Name of this connection. Other components choose it in their resource_key.")
    host: str = Field(description="Address of the Ollama server, e.g. 'http://localhost:11434'.")
    api_key_env_var: Optional[str] = Field(default=None, description="Environment variable holding an API key, for Ollama Cloud or a server behind a login. A local Ollama needs none.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Ollama Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = OllamaResource(
            host=self.host,
            api_key=dg.EnvVar(self.api_key_env_var) if self.api_key_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

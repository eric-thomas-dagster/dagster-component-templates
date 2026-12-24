"""GCS Resource component."""
from typing import Optional
import dagster as dg
from pydantic import Field


class GCSResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a dagster-gcp GCSResource for use by other components."""

    resource_key: str = Field(default="gcs_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    project: str = Field(description="GCP project ID")
    gcp_credentials_env_var: Optional[str] = Field(default=None, description="Env var containing GCP service account JSON string", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='GCS Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from dagster_gcp import GCSResource
        if not self.gcp_credentials_env_var:
            return dg.Definitions(resources={self.resource_key: GCSResource(project=self.project)})

        class GCSKeyResource(GCSResource):
            """dagster-gcp's GCSResource only uses the machine's own login; this one signs in with a service account key."""

            gcp_credentials: str

            def get_client(self):
                import json

                from google.cloud import storage

                return storage.Client.from_service_account_info(json.loads(self.gcp_credentials), project=self.project)

        resource = GCSKeyResource(project=self.project, gcp_credentials=dg.EnvVar(self.gcp_credentials_env_var))
        return dg.Definitions(resources={self.resource_key: resource})

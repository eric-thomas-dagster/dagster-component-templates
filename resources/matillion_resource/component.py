"""Matillion Resource component: one Matillion login, set up once and used by other components through `resource_key`."""
import dagster as dg
from pydantic import Field


class MatillionResource(dg.ConfigurableResource):
    """Matillion login."""

    instance_url: str
    username: str
    password: str

    def _headers(self) -> dict:
        import base64
        credentials = base64.b64encode(f"{self.username}:{self.password}".encode()).decode()
        return {"Authorization": f"Basic {credentials}", "Accept": "application/json"}

    def run_job(self, project: str, version: str, job_name: str, variables: dict | None = None) -> int:
        """Trigger a job run and return the run ID."""
        import requests
        base = self.instance_url.rstrip("/")
        resp = requests.post(
            f"{base}/rest/v1/project/name/{project}/version/name/{version}/job/name/{job_name}/run",
            headers={**self._headers(), "Content-Type": "application/json"},
            json={"variables": variables or {}},
            timeout=30,
        )
        resp.raise_for_status()
        return resp.json().get("id", resp.json())  # returns run ID (int)

    def get_run_status(self, project: str, version: str, job_name: str, run_id: int) -> dict:
        """Return status dict for a specific run."""
        import requests
        base = self.instance_url.rstrip("/")
        resp = requests.get(
            f"{base}/rest/v1/project/name/{project}/version/name/{version}/job/name/{job_name}/run/id/{run_id}",
            headers=self._headers(),
            timeout=30,
        )
        resp.raise_for_status()
        return resp.json()

    def get_latest_run(self, project: str, version: str, job_name: str) -> dict | None:
        """Return the most recent run for a job."""
        import requests
        base = self.instance_url.rstrip("/")
        resp = requests.get(
            f"{base}/rest/v1/project/name/{project}/version/name/{version}/job/name/{job_name}/runs",
            headers=self._headers(),
            params={"limit": 1},
            timeout=30,
        )
        resp.raise_for_status()
        runs = resp.json()
        if isinstance(runs, list) and runs:
            return runs[0]
        return runs.get("runs", [None])[0] if isinstance(runs, dict) else None


class MatillionResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Matillion connection that other components use through `resource_key`."""

    resource_key: str = Field(default="matillion_resource", description="Name of this connection. Other components choose it in their resource_key.")
    instance_url: str = Field(description="Address of the Matillion instance, e.g. 'https://matillion.mycompany.com'.")
    username_env_var: str = Field(description="Environment variable holding the Matillion username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: str = Field(description="Environment variable holding the Matillion password.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Matillion Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = MatillionResource(
            instance_url=self.instance_url,
            username=dg.EnvVar(self.username_env_var) if self.username_env_var else "",
            password=dg.EnvVar(self.password_env_var) if self.password_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

"""Ab Initio Resource component: one Ab Initio login, set up once and used by other components through `resource_key`."""
import dagster as dg
from pydantic import Field


class AbInitioResource(dg.ConfigurableResource):
    """Ab Initio login."""

    eme_url: str
    username: str
    password: str

    def _headers(self) -> dict:
        import base64
        credentials = base64.b64encode(f"{self.username}:{self.password}".encode()).decode()
        return {"Authorization": f"Basic {credentials}", "Accept": "application/json"}

    def get_latest_run(self, job_path: str) -> dict | None:
        import requests, urllib.parse
        encoded = urllib.parse.quote(job_path, safe="")
        resp = requests.get(
            f"{self.eme_url.rstrip('/')}/abinitio/eme-rest-api/v1/jobs/{encoded}/runs",
            headers=self._headers(),
            params={"limit": 1, "sort": "-startTime"},
            timeout=30,
        )
        resp.raise_for_status()
        data = resp.json()
        runs = data.get("runs", data if isinstance(data, list) else [])
        return runs[0] if runs else None

    def trigger_job(self, job_path: str, parameters: dict | None = None) -> str:
        """Trigger a job run and return the run ID."""
        import requests, urllib.parse
        encoded = urllib.parse.quote(job_path, safe="")
        body = parameters or {}
        resp = requests.post(
            f"{self.eme_url.rstrip('/')}/abinitio/eme-rest-api/v1/jobs/{encoded}/runs",
            headers={**self._headers(), "Content-Type": "application/json"},
            json=body,
            timeout=30,
        )
        resp.raise_for_status()
        data = resp.json()
        return str(data.get("runId", data.get("id", "")))

    def get_run_status(self, job_path: str, run_id: str) -> dict:
        """Return the status dict for a specific run."""
        import requests, urllib.parse
        encoded = urllib.parse.quote(job_path, safe="")
        resp = requests.get(
            f"{self.eme_url.rstrip('/')}/abinitio/eme-rest-api/v1/jobs/{encoded}/runs/{run_id}",
            headers=self._headers(),
            timeout=30,
        )
        resp.raise_for_status()
        return resp.json()


class AbInitioResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a Ab Initio connection that other components use through `resource_key`."""

    resource_key: str = Field(default="abinitio_resource", description="Name of this connection. Other components choose it in their resource_key.")
    eme_url: str = Field(description="Address of the Ab Initio EME, e.g. 'https://eme.mycompany.com'.")
    username_env_var: str = Field(description="Environment variable holding the Ab Initio username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: str = Field(description="Environment variable holding the Ab Initio password.", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Ab Initio Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = AbInitioResource(
            eme_url=self.eme_url,
            username=dg.EnvVar(self.username_env_var) if self.username_env_var else "",
            password=dg.EnvVar(self.password_env_var) if self.password_env_var else "",
        )
        return dg.Definitions(resources={self.resource_key: resource})

"""NiFiResourceComponent.

Register a reusable `NiFiResource` for driving Apache NiFi's REST API
(`/nifi-api/`) directly -- the Airflow `apache-airflow-providers-apache-nifi`-
style use case: start/stop a process group's components and read its status
from a Dagster asset/op body.

Distinct from `external_assets/external_snowflake_openflow_flow` and
`sensors/snowflake_openflow_status_sensor`: those two are Snowflake-specific
-- they poll Snowflake's own `SNOWFLAKE.TELEMETRY.EVENTS` table for
`openflow_metric` activity on a named flow running inside Snowflake's managed
Openflow service (which happens to be built on Apache NiFi under the hood,
but is never addressed as a NiFi instance directly). This resource instead
talks to the real NiFi REST API of ANY NiFi instance -- self-hosted, or any
other NiFi deployment -- independent of Snowflake entirely.

Everything below is confirmed against a real, locally self-hosted
`apache/nifi` 2.13.0 Docker instance, not guessed from NiFi's docs alone (its
REST API has real, undocumented-until-you-hit-them sharp edges):

- Token auth: `POST /nifi-api/access/token` (form-encoded `username`/
  `password`, single-user auth mode) returns a bare JWT string (not JSON) in
  the response body, used as a `Bearer` token on every subsequent call.
- A NiFi instance accessed through a mapped/proxied host+port (e.g. Docker's
  `-p 9443:8443`, so the client's `Host` header reads `localhost:9443` while
  NiFi's own Jetty listener binds to the container's hostname:8443) returns
  `421 Invalid Port Requested` on EVERY endpoint unless that external host:
  port is added to NiFi's own allowlist via the `NIFI_WEB_PROXY_HOST` env var
  (`nifi.web.proxy.host` property) -- a real, non-obvious deployment
  requirement, not an auth or component bug. Documented in this component's
  README so a user hitting the same wall doesn't mistake it for a client bug.
- `GET /nifi-api/flow/process-groups/{id}/status` returns real-time
  queue/throughput counters for everything inside that process group.
- `PUT /nifi-api/flow/process-groups/{id}` with body
  `{"id": <id>, "state": "RUNNING"|"STOPPED"}` starts/stops every component
  inside that process group in one call -- confirmed this endpoint does NOT
  require the process group's own `revision` object (unlike a full
  process-group-entity PUT, which does use optimistic locking via
  `revision.version`) -- this is the real Airflow-operator-equivalent action
  (start/stop a flow), not a full process-group rename/move/edit.
- The root process group's id is itself a real UUID (not the literal string
  `"root"` once you also want its id as plain data) -- `GET
  /nifi-api/flow/process-groups/root/status` (literal `"root"`) is the one
  endpoint that accepts the `"root"` alias; `process_group_id=None` on this
  resource's methods uses that alias for status reads, and NiFi's state PUT
  endpoint also accepts the literal `"root"` id directly (confirmed).
"""
from typing import Any, Dict, Optional

import dagster as dg
from pydantic import Field


class NiFiResource(dg.ConfigurableResource):
    """Start/stop a NiFi process group's components and read its status via NiFi's real REST API."""

    base_url: str = Field(description="NiFi instance base URL, e.g. 'https://localhost:9443'. No trailing slash.")
    username: Optional[str] = Field(default=None, description="NiFi single-user-auth username. Set this OR username_env_var.")
    username_env_var: Optional[str] = Field(default=None, description="Env var containing the NiFi username. Set this OR username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: str = Field(description="Env var holding the NiFi single-user-auth password, exchanged for a bearer token via POST /nifi-api/access/token.", json_schema_extra={"ui:widget": "env_var"})
    verify_ssl: bool = Field(
        default=True,
        description=(
            "Verify the NiFi instance's TLS certificate (default True). NiFi defaults to "
            "HTTPS with a self-signed cert on a fresh/self-hosted install -- set this False "
            "for a local/dev instance with an untrusted cert. Leave True against any NiFi "
            "instance with a real, CA-signed certificate."
        ),
    )
    timeout_seconds: int = Field(default=30, description="HTTP request timeout in seconds for every call this resource makes.")

    def _resolve_username(self) -> str:
        if self.username:
            return self.username
        if self.username_env_var:
            value = dg.EnvVar(self.username_env_var).get_value()
            if value:
                return value
        raise KeyError("Set username or username_env_var (to a real env var that is actually set) on NiFiResource.")

    def _get_token(self) -> str:
        import requests

        password = dg.EnvVar(self.password_env_var).get_value()
        if not password:
            raise KeyError(
                f"Environment variable {self.password_env_var!r} is not set. Set it in the "
                "environment of the Dagster code location (or point password_env_var at one that is)."
            )
        resp = requests.post(
            f"{self.base_url}/nifi-api/access/token",
            data={"username": self._resolve_username(), "password": password},
            verify=self.verify_ssl,
            timeout=self.timeout_seconds,
        )
        resp.raise_for_status()
        # NiFi returns the bare JWT string as the response body, not JSON.
        return resp.text

    def _headers(self) -> Dict[str, str]:
        return {"Authorization": f"Bearer {self._get_token()}"}

    def get_process_group_status(self, process_group_id: Optional[str] = None) -> Dict[str, Any]:
        """GET /nifi-api/flow/process-groups/{id}/status. process_group_id=None reads the root
        process group (NiFi's own "root" alias)."""
        import requests

        pgid = process_group_id or "root"
        resp = requests.get(
            f"{self.base_url}/nifi-api/flow/process-groups/{pgid}/status",
            headers=self._headers(), verify=self.verify_ssl, timeout=self.timeout_seconds,
        )
        resp.raise_for_status()
        return resp.json()

    def _set_state(self, process_group_id: Optional[str], state: str) -> Dict[str, Any]:
        import requests

        pgid = process_group_id or "root"
        resp = requests.put(
            f"{self.base_url}/nifi-api/flow/process-groups/{pgid}",
            headers={**self._headers(), "Content-Type": "application/json"},
            json={"id": pgid, "state": state},
            verify=self.verify_ssl, timeout=self.timeout_seconds,
        )
        resp.raise_for_status()
        return resp.json()

    def start_process_group(self, process_group_id: Optional[str] = None) -> Dict[str, Any]:
        """Starts every component inside the process group (process_group_id=None -> root)."""
        return self._set_state(process_group_id, "RUNNING")

    def stop_process_group(self, process_group_id: Optional[str] = None) -> Dict[str, Any]:
        """Stops every component inside the process group (process_group_id=None -> root)."""
        return self._set_state(process_group_id, "STOPPED")


class NiFiResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a `NiFiResource` for use by any op/asset in this code location.

    Call `context.resources.<resource_key>.start_process_group(...)` /
    `.get_process_group_status(...)` from your own asset/op body -- this is the
    reusable Airflow-NiFi-operator-equivalent action (start/stop a flow, read its
    queue/throughput status). Talks directly to NiFi's own REST API; unrelated to
    `external_snowflake_openflow_flow`/`snowflake_openflow_status_sensor`, which are
    specific to Snowflake's managed Openflow service.
    """

    resource_key: str = Field(default="nifi_resource", description="Key used to register this resource. Other components/assets reference it via resource_key.")
    base_url: str = Field(description="NiFi instance base URL, e.g. 'https://localhost:9443'. No trailing slash.")
    username: Optional[str] = Field(default=None, description="NiFi single-user-auth username. Set this OR username_env_var.")
    username_env_var: Optional[str] = Field(default=None, description="Env var containing the NiFi username. Set this OR username.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: str = Field(description="Env var holding the NiFi single-user-auth password, exchanged for a bearer token via POST /nifi-api/access/token.", json_schema_extra={"ui:widget": "env_var"})
    verify_ssl: bool = Field(
        default=True,
        description=(
            "Verify the NiFi instance's TLS certificate (default True). Set False for a "
            "local/dev instance with a self-signed cert."
        ),
    )
    timeout_seconds: int = Field(default=30, description="HTTP request timeout in seconds for every call this resource makes.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="NiFi Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = NiFiResource(
            base_url=self.base_url,
            username=self.username,
            username_env_var=self.username_env_var,
            password_env_var=self.password_env_var,
            verify_ssl=self.verify_ssl,
            timeout_seconds=self.timeout_seconds,
        )
        return dg.Definitions(resources={self.resource_key: resource})

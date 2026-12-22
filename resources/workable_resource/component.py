"""Workable Resource component.

Bearer-token wrapper over the Workable SPI v3 REST API with convenience
methods for the candidate-sourcing/reverse-ETL flow (search by email,
create in a job pipeline or the account-wide talent pool, update, and
advance pipeline stage).

Base URL: https://{subdomain}.workable.com/spi/v3
Auth header: Authorization: Bearer <api_token>

Drop to `.get_client()` for anything not covered -- returns an
authenticated `requests.Session`.
"""
import os

from typing import Any

import dagster as dg
from dagster import ConfigurableResource
from pydantic import Field, PrivateAttr


class WorkableResource(ConfigurableResource):
    """Dagster resource wrapping the Workable SPI v3 REST API."""

    api_token_env_var: str = Field(description="Env var holding the Workable API token.", json_schema_extra={"ui:widget": "env_var"})
    subdomain: str = Field(description="Workable subdomain (e.g. 'your-company' from your-company.workable.com).")

    @property
    def base_url(self) -> str:
        return f"https://{self.subdomain}.workable.com/spi/v3"

    def get_client(self):
        """Return an authenticated `requests.Session`. Escape hatch."""
        import requests

        token = os.environ.get(self.api_token_env_var)
        session = requests.Session()
        session.headers.update({
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        })
        return session

    # ONE requests.Session per resource instance, shared by this resource's own
    # helpers (connection reuse) and closed in teardown_after_execution, which
    # Dagster calls at the end of a run even when a step fails. Outside a run it
    # is released at garbage collection. get_client() still returns a NEW session
    # on every call -- that one belongs to the caller.
    _cached_session: Any = PrivateAttr(default=None)

    def _session(self):
        """This resource's cached session, built lazily by get_client()."""
        if self._cached_session is None:
            self._cached_session = self.get_client()
        return self._cached_session

    def teardown_after_execution(self, context: dg.InitResourceContext) -> None:
        """Close the cached session. No-op if no helper ever ran; a close error
        is logged as a warning, never raised."""
        session, self._cached_session = self._cached_session, None
        if session is not None:
            try:
                session.close()
            except Exception as e:  # cleanup must never fail the run
                log = getattr(context, "log", None)
                if log is not None:
                    log.warning(f"workable_resource: error closing the HTTP session: {e}")
        super().teardown_after_execution(context)

    def find_candidate_by_email(self, email: str) -> list:
        """GET /candidates?email={email} -- exact-match candidate filter."""
        resp = self._session().get(f"{self.base_url}/candidates", params={"email": email})
        resp.raise_for_status()
        return resp.json().get("candidates", [])

    def create_job_candidate(self, shortcode: str, body: dict) -> dict:
        """POST /jobs/{shortcode}/candidates -- create a candidate attached to a specific job."""
        resp = self._session().post(f"{self.base_url}/jobs/{shortcode}/candidates", json=body)
        resp.raise_for_status()
        return resp.json().get("candidate", {})

    def create_talent_pool_candidate(self, body: dict) -> dict:
        """POST /talent_pool/candidates -- create a candidate in the account-wide talent pool (no job)."""
        resp = self._session().post(f"{self.base_url}/talent_pool/candidates", json=body)
        resp.raise_for_status()
        return resp.json().get("candidate", {})

    def update_candidate(self, candidate_id: str, body: dict) -> dict:
        """PATCH /candidates/{id} -- partial update of an existing candidate's fields."""
        resp = self._session().patch(f"{self.base_url}/candidates/{candidate_id}", json=body)
        resp.raise_for_status()
        return resp.json()

    def move_candidate(self, candidate_id: str, member_id: str, target_stage: str) -> dict:
        """POST /candidates/{id}/move -- advance a candidate to another pipeline stage.

        `member_id` identifies the acting Workable account member and is
        REQUIRED by this endpoint -- not optional.
        """
        resp = self._session().post(
            f"{self.base_url}/candidates/{candidate_id}/move",
            json={"member_id": member_id, "target_stage": target_stage},
        )
        resp.raise_for_status()
        return resp.json()


class WorkableResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a WorkableResource for use by other components.

    Example:
        ```yaml
        type: dagster_community_components.WorkableResourceComponent
        attributes:
          resource_key: workable_resource
          api_token_env_var: WORKABLE_API_TOKEN
          subdomain: my-company
        ```
    """

    resource_key: str = Field(
        default="workable_resource",
        description="Key used to register this resource. Other components reference it via resource_key.",
    )
    api_token_env_var: str = Field(
        description="Env var holding the Workable API token.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    subdomain: str = Field(
        description="Workable subdomain (e.g. 'your-company' from your-company.workable.com).",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Workable Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = WorkableResource(
            api_token_env_var=self.api_token_env_var,
            subdomain=self.subdomain,
        )
        return dg.Definitions(resources={self.resource_key: resource})

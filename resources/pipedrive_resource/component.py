"""Pipedrive Resource component."""
import os
from typing import Any, Optional
import dagster as dg
from dagster import ConfigurableResource
from pydantic import Field, PrivateAttr


class PipedriveResource(ConfigurableResource):
    """Dagster resource for the Pipedrive API."""

    api_token_env_var: str = Field(description="Env var holding Pipedrive API token", json_schema_extra={"ui:widget": "env_var"})
    company_domain: Optional[str] = Field(
        default=None,
        description="Company domain e.g. 'mycompany'",
    )

    def get_client(self):
        import requests

        api_token = os.environ.get(self.api_token_env_var)
        domain = self.company_domain or "api"
        base_url = f"https://{domain}.pipedrive.com/api/v1"

        session = requests.Session()
        session.params = {"api_token": api_token}  # type: ignore[assignment]
        session.headers.update({"Content-Type": "application/json"})
        # Store base_url as a convenience attribute
        session.base_url = base_url  # type: ignore[attr-defined]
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
                    log.warning(f"pipedrive_resource: error closing the HTTP session: {e}")
        super().teardown_after_execution(context)

    def upsert_person(self, key_field: str, key_value: str, fields: dict) -> dict:
        """Pipedrive has no native upsert: searches `/persons/search` by
        `key_field` (e.g. 'email' or a custom field key), then PUTs the
        match or POSTs a new person.
        """
        session = self._session()
        base_url = session.base_url  # type: ignore[attr-defined]
        search_resp = session.get(
            f"{base_url}/persons/search",
            params={"term": key_value, "fields": key_field, "exact_match": "true"},
            timeout=60,
        )
        search_resp.raise_for_status()
        items = (search_resp.json().get("data") or {}).get("items") or []
        if items:
            person_id = items[0]["item"]["id"]
            resp = session.put(f"{base_url}/persons/{person_id}", json=fields, timeout=60)
        else:
            resp = session.post(f"{base_url}/persons", json=fields, timeout=60)
        resp.raise_for_status()
        return resp.json()


class PipedriveResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a PipedriveResource for use by other components."""

    resource_key: str = Field(
        default="pipedrive_resource",
        description="Key used to register this resource. Other components reference it via resource_key.",
    )
    api_token_env_var: str = Field(
        description="Env var holding Pipedrive API token",
        json_schema_extra={"ui:widget": "env_var"},
    )
    company_domain: Optional[str] = Field(
        default=None,
        description="Company domain e.g. 'mycompany'",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Pipedrive Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = PipedriveResource(
            api_token_env_var=self.api_token_env_var,
            company_domain=self.company_domain,
        )
        return dg.Definitions(resources={self.resource_key: resource})

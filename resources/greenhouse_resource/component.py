"""Greenhouse Resource component.

Harvest API key wrapper (HTTP Basic, key as username, blank password) with
an ergonomic write convenience method so Dagster assets can call
`context.resources.greenhouse.update_candidate(candidate_id, tags=[...])`
without touching HTTP.

Drop to `.get_client()` for anything not covered -- returns an
authenticated `requests.Session`.
"""
from typing import Any, Dict, List, Optional

import dagster as dg
from dagster import ConfigurableResource
from pydantic import Field, PrivateAttr


class GreenhouseResource(ConfigurableResource):
    """Dagster resource wrapping the Greenhouse Harvest API."""

    api_key: str = Field(description="Greenhouse Harvest API key (HTTP Basic username, blank password).")
    on_behalf_of_user_id: str = Field(
        description=(
            "Greenhouse user ID to attribute write operations to. Greenhouse's Harvest "
            "API requires the On-Behalf-Of header on every POST/PATCH/PUT -- the named "
            "user's permissions are checked server-side, so this must be a real user ID "
            "with appropriate access, not an arbitrary value."
        ),
    )

    _BASE: str = "https://harvest.greenhouse.io/v1"

    def get_client(self):
        """Return an authenticated `requests.Session`. Escape hatch."""
        import requests
        session = requests.Session()
        session.auth = (self.api_key, "")
        session.headers.update({"Content-Type": "application/json", "On-Behalf-Of": str(self.on_behalf_of_user_id)})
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
                    log.warning(f"greenhouse_resource: error closing the HTTP session: {e}")
        super().teardown_after_execution(context)

    def update_candidate(
        self,
        candidate_id: str,
        tags: Optional[List[str]] = None,
        custom_fields: Optional[Dict[str, Any]] = None,
    ) -> dict:
        """PATCH /v1/candidates/{id} -- update a candidate's tags and/or
        custom fields. `custom_fields` keys must be the custom field's
        internal name (not its display label) -- check your Greenhouse
        account's field configuration if updates silently no-op.
        """
        body: dict = {}
        if tags is not None:
            body["tags"] = tags
        if custom_fields:
            body["custom_fields"] = custom_fields
        if not body:
            raise ValueError("update_candidate requires tags and/or custom_fields.")
        session = self._session()
        resp = session.patch(f"{self._BASE}/candidates/{candidate_id}", json=body, timeout=60)
        resp.raise_for_status()
        return resp.json()


class GreenhouseResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a GreenhouseResource for use by other components.

    Example:
        ```yaml
        type: dagster_community_components.GreenhouseResourceComponent
        attributes:
          resource_key: greenhouse
          api_key_env_var: GREENHOUSE_API_KEY
          on_behalf_of_user_id: "4223"
        ```
    """

    resource_key: str = Field(
        default="greenhouse",
        description="Key used to register this resource. Other components reference it via resource_key.",
    )
    api_key_env_var: str = Field(
        default="GREENHOUSE_API_KEY",
        description="Env var holding a Greenhouse Harvest API key.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    on_behalf_of_user_id: str = Field(
        description="Greenhouse user ID to attribute write operations to (required by the Harvest API's On-Behalf-Of header).",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Greenhouse Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = GreenhouseResource(
            api_key=dg.EnvVar(self.api_key_env_var),
            on_behalf_of_user_id=self.on_behalf_of_user_id,
        )
        return dg.Definitions(resources={self.resource_key: resource})

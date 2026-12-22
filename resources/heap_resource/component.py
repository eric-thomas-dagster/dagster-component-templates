"""Heap Resource component.

Heap's public API is write-only (track / identify / add_user_properties) --
there is no bulk read/list endpoint, so Heap has no ingestion counterpart
in this repo. This resource exists purely to support reverse-ETL: pushing
computed user properties from a warehouse INTO Heap for analysis
segmentation.

Drop to `.get_client()` for anything not covered -- returns an
authenticated `requests.Session`.
"""
from typing import Any, Dict

import dagster as dg
from dagster import ConfigurableResource
from pydantic import Field, PrivateAttr


class HeapResource(ConfigurableResource):
    """Dagster resource wrapping Heap's write-only Data API."""

    app_id: str = Field(description="Heap environment ID (App ID), included in every request body.")

    def get_client(self):
        """Return an authenticated `requests.Session`. Escape hatch."""
        import requests
        session = requests.Session()
        session.headers.update({"Content-Type": "application/json"})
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
                    log.warning(f"heap_resource: error closing the HTTP session: {e}")
        super().teardown_after_execution(context)

    def add_user_properties(self, identity: str, properties: Dict[str, Any]) -> None:
        """POST https://heapanalytics.com/api/add_user_properties --
        attaches/overwrites custom properties on a user identified by
        `identity` (whatever value your Heap `heap.identify()` calls use
        -- typically an email or internal user ID).
        """
        session = self._session()
        resp = session.post(
            "https://heapanalytics.com/api/add_user_properties",
            json={"app_id": self.app_id, "identity": identity, "properties": properties},
            timeout=60,
        )
        resp.raise_for_status()


class HeapResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a HeapResource for use by other components.

    Example:
        ```yaml
        type: dagster_community_components.HeapResourceComponent
        attributes:
          resource_key: heap
          app_id_env_var: HEAP_APP_ID
        ```
    """

    resource_key: str = Field(
        default="heap",
        description="Key used to register this resource. Other components reference it via resource_key.",
    )
    app_id_env_var: str = Field(
        default="HEAP_APP_ID",
        description="Env var holding your Heap environment ID (App ID).",
        json_schema_extra={"ui:widget": "env_var"},
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Heap Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = HeapResource(app_id=dg.EnvVar(self.app_id_env_var))
        return dg.Definitions(resources={self.resource_key: resource})

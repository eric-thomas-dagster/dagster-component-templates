"""LaunchDarkly Resource component.

API token wrapper over the LaunchDarkly REST API with an ergonomic write
convenience method so Dagster assets can call
`context.resources.launchdarkly.add_segment_targets(...)` without
touching HTTP.

LaunchDarkly segment membership updates use a "semantic patch" --
`PATCH /api/v2/segments/{projKey}/{envKey}/{segmentKey}` with a
`addContextTargets`/`removeContextTargets` instruction and a special
content type -- rather than a plain JSON Merge Patch.

Drop to `.get_client()` for anything not covered -- returns an
authenticated `requests.Session`.
"""
from typing import Any, List, Optional

import dagster as dg
from dagster import ConfigurableResource
from pydantic import Field, PrivateAttr


class LaunchDarklyResource(ConfigurableResource):
    """Dagster resource wrapping the LaunchDarkly REST API."""

    api_token: str = Field(description="LaunchDarkly API access token, sent raw in the Authorization header (no 'Bearer ' prefix).")

    def get_client(self):
        """Return an authenticated `requests.Session`. Escape hatch."""
        import requests
        session = requests.Session()
        session.headers.update({"Authorization": self.api_token, "Content-Type": "application/json"})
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
                    log.warning(f"launchdarkly_resource: error closing the HTTP session: {e}")
        super().teardown_after_execution(context)

    def add_segment_targets(
        self,
        project_key: str,
        env_key: str,
        segment_key: str,
        add_keys: Optional[List[str]] = None,
        remove_keys: Optional[List[str]] = None,
        context_kind: str = "user",
        comment: Optional[str] = None,
    ) -> dict:
        """Add/remove context keys from a segment's target list via a
        semantic patch. Requires the special
        `application/json; domain-model=launchdarkly.semanticpatch`
        content type -- a plain JSON Merge Patch is rejected by this
        endpoint.
        """
        instructions = []
        if add_keys:
            instructions.append({"kind": "addContextTargets", "contextKind": context_kind, "values": add_keys})
        if remove_keys:
            instructions.append({"kind": "removeContextTargets", "contextKind": context_kind, "values": remove_keys})
        if not instructions:
            raise ValueError("add_segment_targets requires add_keys and/or remove_keys.")

        body = {"instructions": instructions}
        if comment:
            body["comment"] = comment

        # Per-request header: the session is shared by every helper, so the
        # semantic-patch Content-Type must not stick to it.
        resp = self._session().patch(
            f"https://app.launchdarkly.com/api/v2/segments/{project_key}/{env_key}/{segment_key}",
            json=body,
            headers={"Content-Type": "application/json; domain-model=launchdarkly.semanticpatch"},
            timeout=60,
        )
        resp.raise_for_status()
        return resp.json()


class LaunchDarklyResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a LaunchDarklyResource for use by other components.

    Example:
        ```yaml
        type: dagster_community_components.LaunchDarklyResourceComponent
        attributes:
          resource_key: launchdarkly
          api_token_env_var: LAUNCHDARKLY_API_TOKEN
        ```
    """

    resource_key: str = Field(
        default="launchdarkly",
        description="Key used to register this resource. Other components reference it via resource_key.",
    )
    api_token_env_var: str = Field(
        default="LAUNCHDARKLY_API_TOKEN",
        description="Env var holding a LaunchDarkly API access token.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Launch Darkly Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = LaunchDarklyResource(api_token=dg.EnvVar(self.api_token_env_var))
        return dg.Definitions(resources={self.resource_key: resource})

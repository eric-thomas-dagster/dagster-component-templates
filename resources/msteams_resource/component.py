"""MSTeamsResourceComponent.

Registers a Teams resource so any asset / op can post messages to a Teams channel via an
incoming webhook. Pair with hooks (failure_hook, etc.) for run-status notifications.

Two resource types:

- `dagster_msteams` (default): `dagster-msteams`'s `MSTeamsResource`.
- `webhook`: `TeamsWebhookResource`, defined here, with a `post_message(text, title=...)`
  method; needs only `requests`, not `dagster-msteams`.

`post_teams_message(text, webhook_url=... | webhook_url_env_var=...)` posts one message from
any code (an asset body, a sensor, a script) without a resource at all, and is exported as
`dagster_community_components.post_teams_message`.
"""
import os
from typing import Any, Dict, Literal, Optional

import dagster as dg
from pydantic import Field


def _teams_payload(
    text: str,
    title: Optional[str] = None,
    theme_color: Optional[str] = None,
    payload: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """The body sent to the webhook: `payload` as given (an Adaptive Card message, a
    MessageCard with sections, ...), else a MessageCard with the title and text, the body
    incoming webhooks accept."""
    if payload is not None:
        return payload
    card: Dict[str, Any] = {
        "@type": "MessageCard",
        "@context": "https://schema.org/extensions",
        "summary": (title or text or "Message")[:200],
        "text": text,
    }
    if title:
        card["title"] = title
    if theme_color:
        card["themeColor"] = theme_color.lstrip("#")
    return card


def post_teams_message(
    text: str = "",
    *,
    webhook_url: Optional[str] = None,
    webhook_url_env_var: Optional[str] = None,
    title: Optional[str] = None,
    theme_color: Optional[str] = None,
    payload: Optional[Dict[str, Any]] = None,
    timeout_seconds: float = 60,
) -> int:
    """Post ONE message to a Teams incoming webhook and return the HTTP status code.

    The URL is `webhook_url`, or read from the env var named by `webhook_url_env_var` (the
    URL embeds a secret, so prefer the env var). `payload` replaces the default MessageCard
    body entirely. Raises on a non-2xx response; the error names the status, never the URL.
    Needs only `requests`."""
    import requests

    url = webhook_url
    if not url and webhook_url_env_var:
        url = os.environ.get(webhook_url_env_var)
        if not url:
            raise ValueError(f"Teams webhook URL missing: env var {webhook_url_env_var!r} is unset or empty.")
    if not url:
        raise ValueError("post_teams_message needs webhook_url or webhook_url_env_var.")
    if not text and payload is None:
        raise ValueError("post_teams_message needs text or payload.")
    resp = requests.post(url, json=_teams_payload(text, title, theme_color, payload), timeout=timeout_seconds)
    if resp.status_code >= 300:
        body = (getattr(resp, "text", "") or "")[:500]
        raise RuntimeError(f"Teams webhook returned HTTP {resp.status_code}: {body}")
    return resp.status_code


class TeamsWebhookResource(dg.ConfigurableResource):
    """Posts messages to one Teams incoming webhook with `requests` (no dagster-msteams)."""

    webhook_url: str = Field(description="Incoming-webhook URL (bind it with dg.EnvVar; it embeds a secret).")
    timeout_seconds: float = Field(default=60, description="HTTP timeout.")

    def post_message(
        self,
        text: str = "",
        title: Optional[str] = None,
        theme_color: Optional[str] = None,
        payload: Optional[Dict[str, Any]] = None,
    ) -> int:
        """Post one message; returns the HTTP status code, raises on a non-2xx response."""
        return post_teams_message(
            text,
            webhook_url=self.webhook_url,
            title=title,
            theme_color=theme_color,
            payload=payload,
            timeout_seconds=self.timeout_seconds,
        )


class MSTeamsResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Microsoft Teams notification resource (dagster-msteams, or a plain webhook client)."""

    webhook_url_env_var: str = Field(default="MSTEAMS_WEBHOOK_URL", description="Env var with the incoming-webhook URL.", json_schema_extra={"ui:widget": "env_var"})
    timeout_seconds: int = Field(default=60, description="HTTP timeout.")
    resource_key: str = Field(default="msteams", description="Dagster resource key.")
    resource_type: Literal["dagster_msteams", "webhook"] = Field(
        default="dagster_msteams",
        description=(
            "dagster_msteams (default): dagster-msteams's MSTeamsResource. webhook: TeamsWebhookResource, "
            "whose post_message(text, title=..., theme_color=..., payload=...) posts one message with "
            "requests alone (dagster-msteams not needed)."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='MS Teams Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        if self.resource_type == "webhook":
            resource = TeamsWebhookResource(
                webhook_url=dg.EnvVar(self.webhook_url_env_var),
                timeout_seconds=self.timeout_seconds,
            )
            return dg.Definitions(resources={self.resource_key: resource})
        from dagster_msteams import MSTeamsResource
        resource = MSTeamsResource(
            hook_url=dg.EnvVar(self.webhook_url_env_var),
            timeout=self.timeout_seconds,
        )
        return dg.Definitions(resources={self.resource_key: resource})

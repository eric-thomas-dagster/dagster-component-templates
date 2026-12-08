"""DiscordResourceComponent -- post messages to a Discord channel via an incoming webhook.

Discord has no bot-token "post as this app" equivalent as simple as Slack's `chat.postMessage`
for a plain webhook-style integration -- Discord's own incoming-webhook model is the direct
analog of Airflow's `discord_webhook` provider (Airflow's `DiscordWebhookHook`/`DiscordWebhookOperator`
post to exactly this same endpoint). Payload shape (`content`, `username`, `avatar_url`, `embeds`,
`tts`) confirmed via Discord's own documented webhook-execute API and corroborated by multiple
independent implementations (the `discord-webhook` PyPI package, Airflow's own
`airflow.providers.discord.hooks.discord_webhook`, and Discord's community API reference at
https://gist.github.com/Birdie0/78ee79402a4301b1faf412ab5f1cdcf9) -- not guessed.

Discord's webhook endpoint returns `204 No Content` on success by default (fire-and-forget --
no confirmation the message was actually created), or `200 OK` with the created message object
when `?wait=true` is appended to the URL. `wait=True` is exposed here since silently treating a
`204` as "delivered" gives weaker guarantees than Slack's webhook path (which returns a body);
callers that need delivery confirmation should set it.
"""
from typing import Any, Dict, List, Optional

import dagster as dg
from pydantic import Field


class DiscordPostResource(dg.ConfigurableResource):
    """Post messages to a Discord channel via an incoming-webhook URL."""

    webhook_url: Optional[str] = None

    def post_message(
        self,
        content: Optional[str] = None,
        *,
        username: Optional[str] = None,
        avatar_url: Optional[str] = None,
        embeds: Optional[List[Dict[str, Any]]] = None,
        tts: bool = False,
        wait: bool = False,
        webhook_url: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Post one message. Discord requires at least one of `content` or `embeds`.

        `wait=False` (default) -- fire-and-forget, Discord returns `204 No Content` with no
        body. `wait=True` -- Discord returns `200 OK` with the created message object (JSON),
        returned here as `{"ok": True, "message": <message object>}`.
        """
        url = webhook_url or self.webhook_url
        if not url:
            raise ValueError("discord_resource: post_message() requires a webhook_url (param or configured).")
        if content is None and not embeds:
            raise ValueError("discord_resource: post_message() requires at least one of `content` or `embeds`.")

        import requests

        payload: Dict[str, Any] = {}
        if content is not None:
            payload["content"] = content
        if username is not None:
            payload["username"] = username
        if avatar_url is not None:
            payload["avatar_url"] = avatar_url
        if embeds is not None:
            payload["embeds"] = embeds
        if tts:
            payload["tts"] = True

        resp = requests.post(url, json=payload, params={"wait": "true"} if wait else None, timeout=30)
        if resp.status_code not in (200, 204):
            raise RuntimeError(f"Discord webhook post failed: {resp.status_code} {resp.text!r}")
        if wait:
            try:
                return {"ok": True, "message": resp.json()}
            except Exception:  # noqa: BLE001
                return {"ok": True, "message": None}
        return {"ok": True}


class DiscordResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a DiscordPostResource (incoming-webhook posting) for use by other components,
    ops, or assets.

    ```yaml
    type: dagster_community_components.DiscordResourceComponent
    attributes:
      resource_key: discord_resource
      webhook_url_env_var: DISCORD_WEBHOOK_URL
    ```
    """

    resource_key: str = Field(default="discord_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    webhook_url_env_var: Optional[str] = Field(default=None, description="Environment variable holding a Discord incoming-webhook URL (https://discord.com/api/webhooks/{id}/{token}).", json_schema_extra={"ui:widget": "env_var"})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Discord Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        webhook_url: Any = dg.EnvVar(self.webhook_url_env_var) if self.webhook_url_env_var else None
        resource = DiscordPostResource(webhook_url=webhook_url)
        return dg.Definitions(resources={self.resource_key: resource})

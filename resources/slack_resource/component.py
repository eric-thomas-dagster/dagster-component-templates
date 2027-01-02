"""Slack Resource component."""
import json
from typing import Any, Dict, Optional

import dagster as dg
from pydantic import Field


# BEGIN slack functions (inlined per component; keep copies identical, see tests/test_slack_functions.py)
class SlackError(RuntimeError):
    """Slack refused a call. `error` is Slack's own word for why, such as "channel_not_found"."""

    def __init__(self, method: str, error: str, detail: str = ""):
        self.method, self.error = method, error
        super().__init__(f"Slack {method} failed: {error}{detail}")


class SlackRateLimited(SlackError):
    """Slack asked for a longer pause than the caller is willing to wait. `retry_after` is in seconds."""

    def __init__(self, method: str, retry_after: float):
        self.retry_after = retry_after
        super().__init__(method, "ratelimited", f" (retry after {retry_after:g}s)")


class SlackFunctions:
    """What a pipeline does with Slack, the same everywhere: the Slack connection offers these, and each Slack step uses them.

    They raise SlackError when Slack says no. When Slack asks for a pause of up to `longest_wait` seconds they wait and
    try once more; for a longer one they raise SlackRateLimited. Anything else Slack's API takes can be given by name."""

    longest_wait = 30
    # Slack posts to a channel by its name, but for these it only takes the id.
    _by_id = frozenset({"conversations_history", "conversations_replies", "reactions_add", "reactions_get", "reactions_remove", "chat_update", "files_upload_v2"})
    _known_channels = {}

    def get_client(self):
        raise NotImplementedError

    def call(self, method: str, **arguments) -> dict:
        """Any method of slack_sdk's WebClient, by name."""
        import time

        arguments = {k: v for k, v in arguments.items() if v is not None}
        if method in self._by_id and arguments.get("channel"):
            arguments["channel"] = self.channel_id(arguments["channel"])
        for k in ("oldest", "latest"):
            if len(str(arguments.get(k, "")).partition(".")[2]) > 6:   # Slack finds nothing, and doesn't say why
                arguments[k] = f"{float(arguments[k]):.6f}"
        client = self.get_client()
        for attempt in (1, 2):
            headers, answer = {}, {}
            try:
                response = getattr(client, method)(**arguments)
                data = getattr(response, "data", None)
                answer = data if isinstance(data, dict) else (response or {})
                if answer.get("ok", True) and not answer.get("error"):
                    return answer
                headers = getattr(response, "headers", None) or {}
                error = answer.get("error") or "no reason given"
            except Exception as e:  # noqa: BLE001 -- slack_sdk raises for any answer that isn't ok; the answer is on the exception
                refused = getattr(e, "response", None)
                if refused is None:
                    raise
                data = getattr(refused, "data", None)
                answer = data if isinstance(data, dict) else refused if isinstance(refused, dict) else {}
                headers = getattr(refused, "headers", None) or {}
                error = "ratelimited" if getattr(refused, "status_code", None) == 429 else answer.get("error") or str(e)
            if error != "ratelimited":
                needed = answer.get("needed")
                raise SlackError(method, error, f" (the app needs the {needed} scope)" if needed else "")
            try:
                pause = float(headers.get("Retry-After") or (answer.get("response_metadata") or {}).get("retry_after") or 1)
            except (TypeError, ValueError):
                pause = 1.0
            if attempt == 2 or pause > self.longest_wait:
                raise SlackRateLimited(method, pause)
            time.sleep(pause)

    def channel_id(self, channel: str) -> str:
        """The id of a channel given by its name. An id is returned as it is. Only channels the app is in are looked at: it can't read others."""
        import re

        name = str(channel).strip().lstrip("#")
        if re.fullmatch(r"[CDGUW][A-Z0-9]*", name):
            return name
        known = (getattr(self.get_client(), "token", None), name.lower())
        if known not in self._known_channels:
            unread, cursor = "", None
            types = "public_channel,private_channel"
            while True:
                try:
                    answer = self.call("users_conversations", types=types, exclude_archived=True, limit=200, cursor=cursor)
                except SlackError as e:
                    if e.error != "missing_scope":
                        raise
                    if types == "public_channel":
                        raise SlackError("users_conversations", "missing_scope", f": to find {channel} by its name, the app needs the channels:read scope (groups:read for a private channel). Or give the channel's id.") from e
                    types, cursor, unread = "public_channel", None, " For a private channel, the app also needs the groups:read scope."
                    continue
                for c in answer.get("channels") or []:
                    if c.get("name"):
                        self._known_channels[(known[0], c["name"].lower())] = c["id"]
                cursor = (answer.get("response_metadata") or {}).get("next_cursor")
                if known in self._known_channels or not cursor:
                    break
            if known not in self._known_channels:
                raise SlackError("users_conversations", "channel_not_found", f": the app isn't in a channel called {channel}. Invite it there, or give the channel's id.{unread}")
        return self._known_channels[known]

    def same_channel(self, one: str, other: str) -> bool:
        """Whether both are the same channel, each by its name or its id."""
        try:
            return bool(one and other) and (one == other or self.channel_id(one) == self.channel_id(other))
        except SlackError:
            return False

    def post_message(self, channel: str, text: str = None, **more) -> dict:
        """Returns Slack's answer: `ts` identifies the message and `channel` is the channel's id."""
        return self.call("chat_postMessage", channel=channel, text=text, **more)

    def reply(self, channel: str, thread_ts: str, text: str = None, **more) -> dict:
        """Post in a message's thread."""
        return self.post_message(channel, text, thread_ts=thread_ts, **more)

    def update_message(self, channel: str, ts: str, text: str = None, **more) -> dict:
        return self.call("chat_update", channel=channel, ts=ts, text=text, **more)

    def iter_channel(self, channel: str, oldest: str = None, limit: int = 200, max_pages: int = None, **more):
        """A channel's own messages (no thread replies), newest first, asking Slack for the next page only when it is needed.
        `oldest` leaves out that message and any before it. `limit` is per page."""
        page, cursor = 0, None
        while max_pages is None or page < max(max_pages, 1):
            answer = self.call("conversations_history", channel=channel, oldest=oldest, limit=min(max(limit, 1), 200), cursor=cursor, **more)
            yield from answer.get("messages") or []
            page, cursor = page + 1, (answer.get("response_metadata") or {}).get("next_cursor")
            if not cursor:
                return

    def read_channel(self, channel: str, oldest: str = None, limit: int = 200, max_pages: int = 10, **more) -> list:
        """The same as iter_channel, as a list of at most `max_pages` pages."""
        return list(self.iter_channel(channel, oldest, limit, max_pages, **more))

    def read_thread(self, channel: str, thread_ts: str, oldest: str = None, limit: int = 200, **more) -> list:
        """One page of a thread, oldest first. Slack always includes the message the thread started from."""
        return self.call("conversations_replies", channel=channel, ts=thread_ts, oldest=oldest, limit=min(max(limit, 1), 200), **more).get("messages") or []

    def read_message(self, channel: str, ts: str, thread_ts: str = None):
        """One message, or None when it is gone. A reply also needs the `thread_ts` it is in."""
        if thread_ts and thread_ts != ts:
            found = self.read_thread(channel, thread_ts, oldest=ts, limit=2, latest=ts, inclusive=True)
        else:
            found = self.read_channel(channel, oldest=ts, limit=1, max_pages=1, latest=ts, inclusive=True)
        return next((m for m in found if m.get("ts") == ts), None)

    def add_reaction(self, channel: str, ts: str, emoji: str) -> None:
        """Nothing happens if this bot already reacted with it."""
        try:
            self.call("reactions_add", channel=channel, timestamp=ts, name=emoji.strip(":"))
        except SlackError as e:
            if e.error != "already_reacted":
                raise

    def remove_reaction(self, channel: str, ts: str, emoji: str) -> None:
        """Nothing happens if this bot hadn't reacted with it."""
        try:
            self.call("reactions_remove", channel=channel, timestamp=ts, name=emoji.strip(":"))
        except SlackError as e:
            if e.error != "no_reaction":
                raise

    def reactions(self, channel: str, ts: str) -> dict:
        """{emoji: [user id, ...]} on one message."""
        message = self.call("reactions_get", channel=channel, timestamp=ts, full=True).get("message") or {}
        return {r["name"]: r.get("users") or [] for r in message.get("reactions") or []}

    def user(self, user_id: str) -> dict:
        return self.call("users_info", user=user_id).get("user") or {}

    def user_email(self, user_id: str):
        """None when it can't be had, for instance without the users:read.email scope."""
        try:
            return (self.user(user_id).get("profile") or {}).get("email")
        except Exception:  # noqa: BLE001
            return None

    def user_name(self, user_id: str) -> str:
        """The name people see in Slack, or the id when it can't be had."""
        try:
            profile = self.user(user_id).get("profile") or {}
            return profile.get("display_name") or profile.get("real_name") or user_id
        except Exception:  # noqa: BLE001
            return user_id

    def find_user(self, email: str):
        """The id of the person with this email address, or None."""
        try:
            return (self.call("users_lookupByEmail", email=email).get("user") or {}).get("id")
        except SlackError as e:
            if e.error != "users_not_found":
                raise
            return None

    def bot_user_id(self):
        """This bot's own user id, or None when it can't be had."""
        try:
            return self.call("auth_test").get("user_id")
        except Exception:  # noqa: BLE001
            return None

    def upload_file(self, channel: str, path: str, name: str = None, thread_ts: str = None, comment: str = None, **more) -> dict:
        """`channel` has to be the channel's id: Slack doesn't take a name here."""
        return self.call("files_upload_v2", channel=channel, file=path, filename=name, thread_ts=thread_ts, initial_comment=comment, **more)
# END slack functions


class SlackPostResource(SlackFunctions, dg.ConfigurableResource):
    """A Slack connection. With a bot token it offers everything in SlackFunctions: posting, replying, reading channels and
    threads, reactions, looking people up, uploading files. With only an incoming-webhook URL it can post to that webhook's
    channel. `get_client()` gives the raw `slack_sdk.WebClient`, same as `dagster_slack.SlackResource`."""

    token: Optional[str] = None
    webhook_url: Optional[str] = None

    def get_client(self):
        """Returns a real `slack_sdk.WebClient` built from the configured token."""
        from slack_sdk import WebClient
        if not self.token:
            raise ValueError("slack_resource: get_client() requires a bot token; none configured.")
        return WebClient(token=self.token)

    def post_message(
        self,
        channel: Optional[str] = None,
        text: Optional[str] = None,
        blocks: Optional[Any] = None,
        webhook_url: Optional[str] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """Post one message. Uses `webhook_url` (param, falling back to the configured one) if
        set, else the real Slack `chat.postMessage` Web API via a `slack_sdk.WebClient` built
        from the configured bot token. With both configured, naming a `channel` uses the token. `channel` is required for the token path. Modern,
        app-based incoming webhooks are bound to one fixed channel and have no JSON-payload
        channel override (that only existed for Slack's now-deprecated legacy webhooks), so
        `channel` must be omitted on the webhook path -- passing it raises rather than
        silently having no effect."""
        url = webhook_url or (None if channel and self.token else self.webhook_url)
        if url:
            if channel:
                raise ValueError(
                    "slack_resource: `channel` has no effect when posting via an incoming "
                    "webhook -- modern Slack app-based webhooks are bound to one fixed channel "
                    "and do not support a per-request channel override (that capability only "
                    "existed for Slack's legacy webhooks, which are deprecated). Omit `channel`, "
                    "or post via a bot token (chat.postMessage) instead."
                )
            import requests
            payload: Dict[str, Any] = {}
            if text is not None:
                payload["text"] = text
            if blocks is not None:
                payload["blocks"] = blocks
            payload.update(kwargs)
            resp = requests.post(url, json=payload, timeout=30)
            if resp.status_code != 200 or resp.text != "ok":
                raise RuntimeError(f"Slack webhook post failed: {resp.status_code} {resp.text!r}")
            return {"ok": True, "via": "webhook"}

        if not channel:
            raise ValueError("slack_resource: post_message() requires `channel` when posting via a bot token.")
        return dict(super().post_message(channel, text, blocks=blocks, **kwargs))


def _parse_connection_json(value: str) -> Dict[str, Optional[str]]:
    """Slack's sign-in kept as JSON: '{"token": "xoxb-..."}' or '{"webhook_url": "https://..."}'."""
    data = json.loads(value)
    return {"token": data.get("token"), "webhook_url": data.get("webhook_url")}


class SlackResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a SlackPostResource (bot-token `chat.postMessage`, or an incoming-webhook URL)
    for use by other components, ops, or assets. `get_client()` still returns a real
    `slack_sdk.WebClient`, same contract as the official `dagster_slack.SlackResource`."""

    resource_key: str = Field(default="slack_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    token_env_var: Optional[str] = Field(default=None, description="Environment variable holding the Slack bot token (xoxb-...). Omit if using webhook_url_env_var instead.", json_schema_extra={"ui:widget": "env_var"})
    webhook_url_env_var: Optional[str] = Field(default=None, description="Environment variable holding a Slack incoming-webhook URL. Omit if using token_env_var instead.", json_schema_extra={"ui:widget": "env_var"})
    connection_uri_env_var: Optional[str] = Field(default=None, description="Older setting, still read so that projects made before library 0.10.281 keep working: an environment variable holding the sign-in as JSON ({\"token\": ...} or {\"webhook_url\": ...}). Use token_env_var or webhook_url_env_var instead; whatever they say wins.", json_schema_extra={"ui:widget": "env_var", "ui:hidden": True})

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Slack Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        token: Any = dg.EnvVar(self.token_env_var) if self.token_env_var else None
        webhook_url: Any = dg.EnvVar(self.webhook_url_env_var) if self.webhook_url_env_var else None
        if self.connection_uri_env_var:
            blob_value = dg.EnvVar(self.connection_uri_env_var).get_value()
            if blob_value:
                parsed = _parse_connection_json(blob_value)
                if token is None and parsed["token"]:
                    token = parsed["token"]
                if webhook_url is None and parsed["webhook_url"]:
                    webhook_url = parsed["webhook_url"]
        resource = SlackPostResource(token=token, webhook_url=webhook_url)
        return dg.Definitions(resources={self.resource_key: resource})

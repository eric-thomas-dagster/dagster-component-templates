"""MSTeamsResourceComponent.

Registers a Teams resource so any asset / op can post messages to a Teams channel via an
incoming webhook. Pair with hooks (failure_hook, etc.) for run-status notifications.

With an app login (`tenant_id_env_var`, `client_id_env_var`, `secret_env_var`, `refresh_token_env_var`) it is a
`TeamsResource`, which has everything in `TeamsFunctions`: post to any channel, reply, read, react, upload.

With only a webhook there are two resource types:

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
from pydantic import Field, PrivateAttr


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


# BEGIN teams functions (inlined per component; keep copies identical, see tests/test_teams_functions.py)
class TeamsError(RuntimeError):
    """Microsoft refused a Teams call. `status` is the HTTP status and `code` its own word for why, such as "Forbidden"."""

    def __init__(self, doing: str, status: int, code: str = "", detail: str = ""):
        self.status, self.code = status, code
        super().__init__(f"Teams could not {doing}: {code or 'HTTP'} ({status})" + (f": {detail}" if detail else ""))


class TeamsRateLimited(TeamsError):
    """Teams asked for a longer pause than the caller is willing to wait. `retry_after` is in seconds."""

    def __init__(self, doing: str, retry_after: float):
        self.retry_after = retry_after
        super().__init__(doing, 429, "TooManyRequests", f"retry after {retry_after:g}s")


def _teams_sign_in(tenant_id: str, client_id: str, client_secret: str, refresh_token: str) -> dict:
    """Trade the refresh token for an access token. Microsoft lets an account post to a channel, but not an app by itself,
    so somebody signs in once as that account and this keeps it signed in. The answer can hold a new refresh_token."""
    import requests

    r = requests.post(
        f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token",
        data={"client_id": client_id, "client_secret": client_secret, "grant_type": "refresh_token", "refresh_token": refresh_token,
              "scope": "https://graph.microsoft.com/.default offline_access"},
        timeout=30,
    )
    if r.status_code >= 300:
        try:
            body = r.json()
        except ValueError:
            body = {}
        raise TeamsError("sign in", r.status_code, body.get("error") or "", (body.get("error_description") or "").split("\r\n")[0])
    return r.json()


class TeamsFunctions:
    """What a pipeline does with Microsoft Teams, the same everywhere: the Teams connection offers these, and each Teams step
    uses them.

    They raise TeamsError when Microsoft says no. When it asks for a pause of up to `longest_wait` seconds they wait and try
    once more; for a longer one they raise TeamsRateLimited. A message is HTML: `to_html` turns plain text into it."""

    longest_wait = 30

    def get_token(self) -> str:
        raise NotImplementedError

    def call(self, method: str, path: str, doing: str = "do that", headers: dict = None, **arguments) -> dict:
        """Any Microsoft Graph request: call("get", "/teams/<id>/channels"). `arguments` go to requests (json, params, data)."""
        import time

        import requests

        graph = "https://graph.microsoft.com/"
        url = path if path.startswith(graph) else f"{graph}v1.0/{path.lstrip('/')}"
        for attempt in (1, 2):
            r = getattr(requests, method)(url, headers={"Authorization": f"Bearer {self.get_token()}", **(headers or {})}, timeout=60, **arguments)
            if r.status_code < 300:
                return {} if r.status_code == 204 else r.json()
            if r.status_code != 429:
                try:
                    error = r.json().get("error") or {}
                except ValueError:
                    error = {}
                raise TeamsError(doing, r.status_code, error.get("code") or "", error.get("message") or "")
            try:
                pause = float(r.headers.get("Retry-After") or 1)
            except ValueError:
                pause = 1.0
            if attempt == 2 or pause > self.longest_wait:
                raise TeamsRateLimited(doing, pause)
            time.sleep(pause)

    def _pages(self, path: str, doing: str, page_size: int, max_pages: int):
        params = {"$top": min(max(page_size, 1), 50)}  # 50 is Microsoft's limit
        for _ in range(max(max_pages, 1)):
            body = self.call("get", path, doing, params=params)
            yield from body.get("value") or []
            path, params = body.get("@odata.nextLink"), None
            if not path:
                return

    @staticmethod
    def _messages(team_id: str, channel_id: str, *more: str) -> str:
        return "/".join((f"/teams/{team_id}/channels/{channel_id}/messages", *more))

    @staticmethod
    def to_html(text: str) -> str:
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\n", "<br>")

    def post_to_channel(self, team_id: str, channel_id: str, html: str, attachments: list = None) -> dict:
        """Start a conversation. The answer has its `id`, which `reply` and the rest take, and its `webUrl`."""
        message = {"body": {"contentType": "html", "content": html}, **({"attachments": attachments} if attachments else {})}
        return self.call("post", self._messages(team_id, channel_id), "post to the channel", json=message)

    def reply(self, team_id: str, channel_id: str, message_id: str, html: str, attachments: list = None) -> dict:
        message = {"body": {"contentType": "html", "content": html}, **({"attachments": attachments} if attachments else {})}
        return self.call("post", self._messages(team_id, channel_id, message_id, "replies"), "reply", json=message)

    def update_reply(self, team_id: str, channel_id: str, message_id: str, reply_id: str, html: str) -> None:
        """Change a reply. Needs the ChannelMessage.ReadWrite permission, where posting needs only ChannelMessage.Send."""
        self.call("patch", self._messages(team_id, channel_id, message_id, "replies", reply_id), "change the reply",
                  json={"body": {"contentType": "html", "content": html}})

    def iter_channel(self, team_id: str, channel_id: str, hours: float = None, page_size: int = 50, max_pages: int = 10):
        """The channel's messages, newest first, without their replies. `hours` stops at the first one older than that."""
        import re
        from datetime import datetime, timedelta, timezone

        since = datetime.now(timezone.utc) - timedelta(hours=hours) if hours is not None else None
        for message in self._pages(self._messages(team_id, channel_id), "read the channel", page_size, max_pages):
            created = message.get("createdDateTime")
            if since and created:
                # Microsoft writes 7 digits after the seconds. Python before 3.11 reads exactly 3 or 6.
                created = re.sub(r"\.(\d+)", lambda m: "." + (m.group(1) + "000000")[:6], created.replace("Z", "+00:00"), count=1)
                if datetime.fromisoformat(created) < since:
                    return
            yield message

    def read_channel(self, team_id: str, channel_id: str, page_size: int = 50, max_pages: int = 10) -> list:
        return list(self.iter_channel(team_id, channel_id, None, page_size, max_pages))

    def read_message(self, team_id: str, channel_id: str, message_id: str) -> dict:
        return self.call("get", self._messages(team_id, channel_id, message_id), "read the message")

    def read_replies(self, team_id: str, channel_id: str, message_id: str, page_size: int = 50, max_pages: int = 10) -> list:
        return list(self._pages(self._messages(team_id, channel_id, message_id, "replies"), "read the replies", page_size, max_pages))

    def _react(self, action: str, doing: str, team_id: str, channel_id: str, message_id: str, reaction: str, parent_id: str) -> None:
        message = (parent_id, "replies", message_id) if parent_id else (message_id,)
        self.call("post", self._messages(team_id, channel_id, *message, action), doing, json={"reactionType": reaction})

    def add_reaction(self, team_id: str, channel_id: str, message_id: str, reaction: str, parent_id: str = None) -> None:
        """`reaction` is an emoji, or like, heart, laugh, surprised, sad or angry. `parent_id` is for a reply: the message it's under."""
        self._react("setReaction", "add the reaction", team_id, channel_id, message_id, reaction, parent_id)

    def remove_reaction(self, team_id: str, channel_id: str, message_id: str, reaction: str, parent_id: str = None) -> None:
        self._react("unsetReaction", "remove the reaction", team_id, channel_id, message_id, reaction, parent_id)

    @staticmethod
    def reactions(message: dict) -> dict:
        """{reaction: [ids of who gave it]} of a message or reply that was read."""
        given = {}
        for r in message.get("reactions") or []:
            who = ((r.get("user") or {}).get("user") or {}).get("id")
            if who:
                given.setdefault(r.get("reactionType") or "", []).append(who)
        return given

    def user_email(self, user_id: str):
        """None when it can't be looked up. Needs the User.Read.All permission."""
        try:
            user = self.call("get", f"/users/{user_id}", "look up a person", params={"$select": "mail,userPrincipalName"})
        except Exception:  # noqa: BLE001 -- a message is worth handling without knowing its sender's address
            return None
        return user.get("mail") or user.get("userPrincipalName")

    def files_folder(self, team_id: str, channel_id: str) -> dict:
        """Where the channel's Files tab keeps its files, for `upload_file`."""
        return self.call("get", f"/teams/{team_id}/channels/{channel_id}/filesFolder", "find the channel's files")

    def upload_file(self, folder: dict, path: str, name: str = None, media_type: str = None) -> dict:
        """Put a file of up to 250 MB in a channel's `files_folder`. The answer has its `webUrl`, to link to in a message.
        Needs the Files.ReadWrite permission."""
        import os
        from urllib.parse import quote

        with open(path, "rb") as f:
            data = f.read()
        where = f"/drives/{folder['parentReference']['driveId']}/items/{folder['id']}:/{quote(name or os.path.basename(path))}:/content"
        return self.call("put", where, "upload the file", headers={"Content-Type": media_type or "application/octet-stream"}, data=data)
# END teams functions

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

    def get_client(self):
        """dagster-msteams's client for the webhook, same as its MSTeamsResource has."""
        from dagster_msteams.client import TeamsClient

        return TeamsClient(hook_url=self.webhook_url, timeout=self.timeout_seconds)


# BEGIN kept sign-in (inlined per component; keep copies identical, see tests/test_kept_sign_in.py)
import threading as _threading

_SIGN_INS: dict = {}  # what was renewed in this process, for when there is nowhere else to keep it
_SIGN_IN_LOCK = _threading.RLock()
_SIGN_IN_PAUSE = 2.0  # seconds between looks at the storage; has to be longer than a write to it takes


def _stay_signed_in(ask, first_token, state_key=None, how=None, log=None, force=False):
    """Get an access token with the newest refresh token there is, for services that replace it at each renewal.

    `ask(refresh_token)` calls the service and returns its answer. `first_token`, from the environment variable, is the
    starting point. With a `state_key` the newest one is kept in Dagster's defs state storage, and
    an access token with more than half its life left is shared instead of renewed. `how` says how to renew without a
    secret in it, for mcp_token_refresher. `force` renews even when the access token is still good.

    One run at a time renews: it leaves a note in the storage first, and the others wait for its result. The storage has no
    real lock, so a run that is refused looks once more for a newer token before it gives up."""
    import hashlib
    import json
    import tempfile
    import time
    import uuid
    from pathlib import Path

    from dagster import DagsterInstance, get_dagster_logger

    log = log or get_dagster_logger()
    given = hashlib.sha256(first_token.encode("utf-8")).hexdigest()[:16] if first_token else None
    key, claim_key, me, began = state_key or given, f"{state_key}--renewing", uuid.uuid4().hex, time.time()
    storage = instance = None  # the storage needs its instance to stay alive
    if state_key:
        try:
            from dagster._core.storage.defs_state.base import DefsStateStorage
            storage = DefsStateStorage.get()
            if storage is None:  # another thread than the run's own
                instance = DagsterInstance.get()
                storage = instance.defs_state_storage
        except Exception:  # noqa: BLE001 -- an older Dagster, or no instance here
            storage = None
        if storage is None:
            log.warning(
                f"state_key={state_key!r}: this Dagster instance has no defs_state_storage, so a replaced refresh token is kept only "
                "until this process ends and the next run may have to sign in again. Dagster+ has one, and so does a local "
                "instance with DAGSTER_HOME set; runs on several machines need defs_state_storage in dagster.yaml."
            )

    def load(name):
        if storage is None:
            return _SIGN_INS.get(name) or {}
        version = storage.get_latest_version(name)
        if version is None:
            return {}
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state.json"
            storage.download_state_to_path(name, version, path)
            return json.loads(path.read_text(encoding="utf-8"))

    def save(name, value):
        if storage is None:
            _SIGN_INS[name] = value
            return
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state.json"
            path.write_text(json.dumps(value), encoding="utf-8")
            storage.upload_state_from_path(name, uuid.uuid4().hex, path)

    def shared(kept):
        """The kept access token, when it is good for a while yet and comes from this sign-in."""
        left = kept.get("expires_at", 0) - time.time()
        if not state_key or (given and kept.get("started_from") != given) or not kept.get("access_token"):
            return None
        if force and kept.get("renewed_at", 0) < began:
            return None
        if left <= max(300, kept.get("lifetime", 0) / 2):
            return None
        return {"access_token": kept["access_token"], "refresh_token": kept["refresh_token"], "expires_in": int(left)}

    with _SIGN_IN_LOCK:
        kept = load(key)
        if shared(kept):
            return shared(kept)
        claimed = False
        try:
            # Also proves that the storage can be written to, before a token that works only once is used up.
            while storage is not None and time.time() < began + 60:
                claim = load(claim_key)
                if claim.get("by") == me:
                    claimed = True
                    break
                if claim.get("until", 0) <= time.time():
                    save(claim_key, {"by": me, "until": time.time() + 60})
                time.sleep(_SIGN_IN_PAUSE)
            kept = load(key)
            if shared(kept):
                return shared(kept)

            tokens = [kept.get("refresh_token"), first_token]
            if given and kept.get("started_from") not in (None, given):
                tokens.reverse()  # somebody signed in again and changed the variable
            tokens = [t for t in dict.fromkeys(tokens) if t]
            answer = refused = None
            while tokens and answer is None:
                token = tokens.pop(0)
                try:
                    answer = ask(token)
                    break
                except Exception as e:  # noqa: BLE001 -- sorted out below
                    status = getattr(e, "status", None) or getattr(getattr(e, "response", None), "status_code", None)
                    if not state_key or status not in (400, 401):
                        raise
                    refused = e
                for _ in range(5 if storage is not None else 0):  # did another run get there first?
                    newer = load(key)
                    if newer.get("refresh_token") != kept.get("refresh_token"):
                        if shared(newer):
                            return shared(newer)
                        kept = newer
                        tokens.insert(0, newer["refresh_token"])
                        break
                    time.sleep(_SIGN_IN_PAUSE)
            if answer is None:
                detail = getattr(getattr(refused, "response", None), "text", "") or str(refused or "there is no refresh token")
                raise RuntimeError(
                    f"The sign-in kept under state_key={state_key!r} no longer works ({detail[:200]}). Sign in to the service "
                    "again and put the new refresh token in this connection's environment variable: it is then used by itself."
                ) from refused

            lifetime = float(answer.get("expires_in") or 0)
            new = {
                "refresh_token": answer.get("refresh_token") or token,
                "access_token": answer.get("access_token"),
                "expires_at": time.time() + lifetime,
                "lifetime": lifetime,
                "renewed_at": time.time(),
                "started_from": given or kept.get("started_from"),
                "how": how or kept.get("how"),
            }
            for attempt in range(4):  # writers of other keys can undo this one, so look whether it is there
                try:
                    save(key, new)
                    if storage is not None:
                        time.sleep(_SIGN_IN_PAUSE / 4)
                    if load(key).get("renewed_at", 0) >= new["renewed_at"]:
                        break
                except Exception as e:  # noqa: BLE001 -- the access token still works, so this run can go on
                    log.warning(f"Keeping the new refresh token under state_key={state_key!r} failed, attempt {attempt + 1}: {e}")
                    time.sleep(_SIGN_IN_PAUSE)
            else:
                log.error(f"The new refresh token for state_key={state_key!r} could not be kept. The next run may need a new sign-in.")
            return answer
        finally:
            if claimed:
                try:
                    save(claim_key, {"by": None, "until": 0})
                except Exception:  # noqa: BLE001 -- it runs out by itself
                    pass
# END kept sign-in


class TeamsResource(TeamsFunctions, TeamsWebhookResource):
    """A Teams connection signed in as an account, through an app registration. It offers everything in TeamsFunctions:
    posting to any channel the account is in, replying, reading channels and replies, reactions, looking people up, uploading
    files. With a webhook too, `post_message` and `get_client()` post to that webhook's channel."""

    tenant_id: str = Field(description="Microsoft Entra tenant id.")
    client_id: str = Field(description="The app registration's client id.")
    client_secret: str = Field(description="The app registration's client secret.")
    refresh_token: str = Field(description="Refresh token of the account that posts, from signing in once.")
    webhook_url: Optional[str] = Field(default=None, description="Incoming-webhook URL, for `post_message`.")
    state_key: Optional[str] = Field(default=None, description="Name to keep the newest refresh token under, in Dagster's defs state storage.")
    client_secret_env_var: Optional[str] = Field(default=None, description="Where client_secret comes from, so a scheduled renewal can read it too.")
    _signed_in: Optional[Dict[str, Any]] = PrivateAttr(default=None)

    def get_token(self) -> str:
        """An access token, kept until shortly before it runs out."""
        import time

        kept = self._signed_in or {}
        if kept.get("until", 0) < time.time():
            answer = _stay_signed_in(
                lambda newest: _teams_sign_in(self.tenant_id, self.client_id, self.client_secret, newest),
                self.refresh_token, self.state_key,
                how={"token_endpoint": f"https://login.microsoftonline.com/{self.tenant_id}/oauth2/v2.0/token", "auth": "form",
                     "client_id": self.client_id, "client_secret_env_var": self.client_secret_env_var, "needs_secret": True,
                     "extra": {"scope": "https://graph.microsoft.com/.default offline_access"}},
            )
            self._signed_in = {**kept, **answer, "until": time.time() + float(answer.get("expires_in") or 3600) - 300}
        return self._signed_in["access_token"]


class MSTeamsResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """A Microsoft Teams connection: a webhook that posts to one channel, or an app login that works with any channel."""

    webhook_url_env_var: str = Field(default="MSTEAMS_WEBHOOK_URL", description="Env var with the incoming-webhook URL.", json_schema_extra={"ui:widget": "env_var"})
    timeout_seconds: int = Field(default=60, description="HTTP timeout.")
    resource_key: str = Field(default="msteams", description="Dagster resource key.")
    resource_type: Literal["dagster_msteams", "webhook"] = Field(
        default="dagster_msteams",
        description=(
            "dagster_msteams (default): dagster-msteams's MSTeamsResource. webhook: TeamsWebhookResource, "
            "whose post_message(text, title=..., theme_color=..., payload=...) posts one message with "
            "requests alone (dagster-msteams not needed). Not used with an app login."
        ),
    )
    tenant_id_env_var: Optional[str] = Field(default=None, description="App login: env var with the Microsoft Entra tenant id. Set all four to post to any channel, reply, read and react, which a webhook can't.", json_schema_extra={"ui:widget": "env_var"})
    client_id_env_var: Optional[str] = Field(default=None, description="App login: env var with the app registration's client id.", json_schema_extra={"ui:widget": "env_var"})
    secret_env_var: Optional[str] = Field(default=None, description="App login: env var with the app registration's client secret.", json_schema_extra={"ui:widget": "env_var"})
    refresh_token_env_var: Optional[str] = Field(default=None, description="App login: env var with the refresh token of the account that posts, from signing in once (see the README).", json_schema_extra={"ui:widget": "env_var"})
    state_key: Optional[str] = Field(default=None, description="App login: optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='MS Teams Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        login = {name: getattr(self, name) for name in ("tenant_id_env_var", "client_id_env_var", "secret_env_var", "refresh_token_env_var")}
        if any(login.values()):
            missing = [name for name, value in login.items() if not value]
            if missing:
                raise ValueError(f"MSTeamsResourceComponent: an app login needs {', '.join(missing)} too.")
            return dg.Definitions(resources={self.resource_key: TeamsResource(
                tenant_id=dg.EnvVar(self.tenant_id_env_var),
                client_id=dg.EnvVar(self.client_id_env_var),
                client_secret=dg.EnvVar(self.secret_env_var),
                refresh_token=dg.EnvVar(self.refresh_token_env_var),
                state_key=self.state_key,
                client_secret_env_var=self.secret_env_var,
                webhook_url=dg.EnvVar(self.webhook_url_env_var) if "webhook_url_env_var" in self.model_fields_set else None,
                timeout_seconds=self.timeout_seconds,
            )})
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

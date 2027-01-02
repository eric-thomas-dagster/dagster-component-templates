"""ScheduledSlackAgentSensorComponent.

A scheduled agent run that announces itself in Slack. Every `period_hours` it posts
`announce_text` to a channel, then starts the agent run tagged `slack/channel`,
`slack/thread_ts` (the ts of the message it just posted) and `slack/message_ts`, so a downstream
`slack_reply` asset answers in that thread.

This is the scheduled counterpart of `slack_agent_request_sensor`: same run tags, but the trigger
is the clock instead of a person's message.

## Timing

The sensor keeps `last_started_ts` in its cursor. A tick inside the period skips and says how long
is left. On the very first tick the period starts at "now": the first run is
`first_run_delay_hours` later (default: one full period), so activating the sensor or deploying
never fires a run immediately. Set `first_run_delay_hours: 0` to fire on the first tick.

## Post before launch, record only after Slack accepts

The announcement is posted first, because the run needs its ts. If Slack rejects the post, no run
is started and the cursor does not move, so the next tick retries. Once the post succeeded the
cursor is advanced in the same tick as the RunRequest, and the run_key is derived from the posted ts,
so a run is never started twice for one announcement.
"""
import json
import os
import time
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, model_validator


# BEGIN sibling defs (skip self)
def _build_sibling_defs(context, search_path):
    """Build the components in `search_path` except the one being built now (and any folder that
    contains it). `context.build_defs(parent)` would build this component again from inside its
    own build and recurse until RecursionError, which surfaced only as "matched no assets"."""
    from pathlib import Path as _P
    import dagster as _dg
    import logging as _logging
    search_path = _P(search_path)
    if not search_path.is_dir():
        return context.build_defs(search_path)
    own = _P(context.path).resolve()
    # Components that look around them build each other. Dagster keeps what it has built, but not what it is still building, so
    # those are left out; the list is on the project's own tree, where every component of this kind sees it.
    tree = getattr(context, "component_tree", None)
    building = vars(tree).setdefault("_looking_at_siblings", []) if hasattr(tree, "__dict__") else []
    parts = []
    for child in sorted(search_path.iterdir()):
        if child.name.startswith(("_", ".")) or child.name in ("defs.yaml", "component.yaml"):
            continue
        if not (child.is_dir() or child.suffix in (".py", ".yaml", ".yml")):
            continue
        r = child.resolve()
        if any(r == one or r in one.parents for one in (own, *building)):
            continue
        building.append(own)
        try:
            d = context.build_defs(child)
        except Exception as _exc:  # one broken sibling must not hide the others
            _logging.getLogger(__name__).warning(f"Skipping sibling {child.name} during asset discovery ({type(_exc).__name__}: {_exc})")
            continue
        finally:
            building.pop()
        if d is not None:
            parts.append(d)
    return _dg.Definitions.merge(*parts) if parts else None
# END sibling defs (skip self)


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


# BEGIN slack login (inlined per component; keep copies identical, see tests/test_slack_functions.py)
def _get_slack_client(bot_token_env_var: str):
    import os

    try:
        from slack_sdk import WebClient
    except ImportError as e:
        raise ImportError("Slack steps need slack_sdk: pip install 'slack_sdk>=3.0'") from e
    token = os.environ.get(bot_token_env_var)
    if not token:
        raise RuntimeError(
            f"Slack bot token env var {bot_token_env_var!r} not set. Create an app at https://api.slack.com/apps with the scopes "
            "this component's README lists, install it to your workspace, invite it to the channel, and put its `xoxb-...` token there."
        )
    return WebClient(token=token)


def _slack(bot_token_env_var: str, longest_wait: float = 30) -> SlackFunctions:
    """The connection's functions, signed in with the token in this variable. A sensor has a minute per tick, so it waits less."""
    signed_in = _get_slack_client(bot_token_env_var)
    slack = SlackFunctions()
    slack.longest_wait, slack.get_client = longest_wait, lambda: signed_in
    return slack
# END slack login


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


# BEGIN teams login (inlined per component; keep copies identical, see tests/test_teams_functions.py)
def _oauth_state_path(state) -> str:
    return state.path(".teams_oauth_state.json")


def _get_teams_bearer(state, tenant_id_env: str, client_id_env: str, client_secret_env: str, refresh_token_env: str,
                      state_key=None) -> str:
    """Sign in with what these variables hold. Microsoft can hand out a new refresh token on any sign-in: Dagster's storage keeps it
    under `state_key`, or else `state`, the step's own folder when it has one. If the kept one stops working, the variable's is tried."""
    import os
    from datetime import datetime, timezone

    names = (tenant_id_env, client_id_env, client_secret_env, refresh_token_env)
    tenant_id, client_id, client_secret, given = (os.environ.get(n) for n in names)
    missing = [n for n in names if not os.environ.get(n)]
    if missing:
        raise RuntimeError(
            f"Teams auth env vars not all set: {', '.join(missing)} missing. Register an app at https://portal.azure.com (Entra ID, "
            "App registrations) and sign in once as the account that posts: the README of teams_run_request_sensor, 'Auth', has the steps."
        )
    tokens = [given]
    if state is not None:
        try:
            kept = state.read_json(_oauth_state_path(state)).get("refresh_token") if state.exists(_oauth_state_path(state)) else None
        except Exception:  # noqa: BLE001 -- an unreadable file is as good as none
            kept = None
        if kept and kept != given:
            tokens.insert(0, kept)
    if state_key:
        def ask(newest):
            try:
                return _teams_sign_in(tenant_id, client_id, client_secret, newest)
            except TeamsError:
                if newest != given or len(tokens) == 1:
                    raise
                return _teams_sign_in(tenant_id, client_id, client_secret, tokens[0])  # the folder's, from before there was a state_key

        return _stay_signed_in(ask, given, state_key, how={
            "token_endpoint": f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token", "auth": "form",
            "client_id": client_id, "client_secret_env_var": client_secret_env, "needs_secret": True,
            "extra": {"scope": "https://graph.microsoft.com/.default offline_access"},
        })["access_token"]
    for token in tokens:
        try:
            answer = _teams_sign_in(tenant_id, client_id, client_secret, token)
            break
        except TeamsError:
            if token == given:
                raise
    new = answer.get("refresh_token")
    if state is not None and new and new != token:
        state.write_json(_oauth_state_path(state), {"refresh_token": new, "rotated_at": datetime.now(timezone.utc).isoformat()})
    return answer["access_token"]


def _teams(tenant_id_env: str, client_id_env: str, client_secret_env: str, refresh_token_env: str, state=None,
           longest_wait: float = 30, state_key=None) -> TeamsFunctions:
    """The connection's functions, signed in with what these variables hold. A sensor has a minute per tick, so it waits less."""
    bearer = _get_teams_bearer(state, tenant_id_env, client_id_env, client_secret_env, refresh_token_env, state_key)
    teams = TeamsFunctions()
    teams.longest_wait, teams.get_token = longest_wait, lambda: bearer
    return teams
# END teams login

# BEGIN announcement notifier (inlined per component; keep copies identical -- see
# tests/test_announcement_notifier_drift.py). Posts one announcement to either Slack or Microsoft
# Teams and returns the thread-identifying tags the matching reply asset (slack_reply / teams_reply)
# already reads -- platform dispatch only, no new auth: Slack uses slack_sdk's WebClient (unchanged
# from this component's own prior behavior); Teams uses the same delegated-OAuth2 refresh-token
# Graph bearer flow teams_agent_request_sensor/teams_approval_gate already use, minus refresh-token-
# rotation persistence (an announcement-only sensor has no existing state directory to put it in --
# a rotated token is simply re-derived from the seed on the next call, same as teams_approval_gate's
# own behavior when no approval_dir is configured).
class AnnouncementPostError(Exception):
    pass


def post_announcement(
    platform: str, text: str, *,
    slack_channel: Optional[str] = None, slack_bot_token_env_var: str = "SLACK_BOT_TOKEN",
    teams_team_id: Optional[str] = None, teams_channel_id: Optional[str] = None,
    teams_tenant_id_env_var: str = "TEAMS_TENANT_ID", teams_client_id_env_var: str = "TEAMS_CLIENT_ID",
    teams_client_secret_env_var: str = "TEAMS_CLIENT_SECRET", teams_refresh_token_env_var: str = "TEAMS_REFRESH_TOKEN",
    teams_state_key: Optional[str] = None,
) -> Dict[str, str]:
    """Posts one announcement via the given platform's client and returns the thread-identifying
    tags the matching reply asset (slack_reply / teams_reply) reads. Raises AnnouncementPostError
    with a platform-specific message on any failure."""
    if platform == "teams":
        if not (teams_team_id and teams_channel_id):
            raise AnnouncementPostError("platform='teams' requires teams_team_id and teams_channel_id.")
        try:
            teams = _teams(teams_tenant_id_env_var, teams_client_id_env_var, teams_client_secret_env_var, teams_refresh_token_env_var,
                           longest_wait=5, state_key=teams_state_key)
            posted = teams.post_to_channel(teams_team_id, teams_channel_id, teams.to_html(text))
        except Exception as e:  # noqa: BLE001
            raise AnnouncementPostError(f"Teams post failed: {e}") from e
        return {"teams/team_id": teams_team_id, "teams/channel_id": teams_channel_id, "teams/thread_id": posted["id"]}

    if not slack_channel:
        raise AnnouncementPostError("platform='slack' requires slack_channel.")
    try:
        posted = _slack(slack_bot_token_env_var, longest_wait=5).post_message(slack_channel, text)
    except Exception as e:  # noqa: BLE001
        raise AnnouncementPostError(f"Slack post failed: {e}") from e
    return {"slack/channel": posted["channel"], "slack/thread_ts": posted["ts"]}
# END announcement notifier


def _discover_sibling_assets(context):
    keys: List[str] = []
    sibling_defs: Optional[dg.Definitions] = None
    try:
        parent_path = context.path.parent if hasattr(context, "path") and hasattr(context.path, "parent") else None
        if parent_path:
            sibling_defs = _build_sibling_defs(context, parent_path)
            if sibling_defs and sibling_defs.assets:
                for assets_def in sibling_defs.assets:
                    for key in assets_def.keys:
                        keys.append(key.to_user_string())
    except Exception as _exc:
        import logging
        logging.getLogger(__name__).warning(f"Could not discover sibling assets ({type(_exc).__name__}: {_exc})")
    return keys, sibling_defs


def _resolve_selection(selection: Union[str, List[str]], discovered_keys: List[str], sibling_defs: Optional[dg.Definitions]) -> List[str]:
    import fnmatch

    if isinstance(selection, list):
        return selection
    # Plain asset keys ("a", "a,b", "prefix/a, b") are an explicit list: use them as-is. Discovery
    # only sees assets in this component's own folder, so it can't resolve keys defined elsewhere.
    import re as _re_sel
    if _re_sel.fullmatch(r"\s*[A-Za-z0-9_][\w/\-]*(\s*,\s*[A-Za-z0-9_][\w/\-]*)*\s*", selection):
        return [s.strip() for s in selection.split(",")]
    if not discovered_keys:
        return []
    if selection == "*":
        return list(discovered_keys)
    if sibling_defs is not None:
        try:
            graph = sibling_defs.resolve_asset_graph()
            matched = dg.AssetSelection.from_string(selection).resolve(graph)
            if matched:
                return sorted(k.to_user_string() for k in matched)
        except Exception as _exc:
            import logging
            logging.getLogger(__name__).warning(f"Could not resolve the asset selection ({type(_exc).__name__}: {_exc})")
    return [k for k in discovered_keys if fnmatch.fnmatch(k, selection)]


def _humanize(seconds: float) -> str:
    seconds = max(0, int(seconds))
    d, rem = divmod(seconds, 86400)
    h, rem = divmod(rem, 3600)
    m = rem // 60
    parts = [f"{d}d" if d else "", f"{h}h" if h else "", f"{m}m" if m or not (d or h) else ""]
    return " ".join(p for p in parts if p)


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class ScheduledSlackAgentSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    sensor_name: str = Field(description="Unique sensor name.")
    platform: Literal["slack", "teams"] = Field(
        default="slack",
        description=(
            "Chat platform to announce each scheduled run on. 'teams' posts via Microsoft Graph "
            "instead of Slack and tags the run teams/team_id + teams/channel_id + teams/thread_id "
            "instead of slack/channel + slack/thread_ts + slack/message_ts, so teams_reply answers "
            "in it instead of slack_reply."
        ),
    )
    slack_channel_id: Optional[str] = Field(default=None, description="platform='slack' (required then). Channel ID to announce in (e.g. 'C0123ABCDEF') -- the real id, not '#name'.")
    teams_team_id: Optional[str] = Field(default=None, description="platform='teams' (required then). Teams team id (Teams client -> team -> ... -> Get link).")
    teams_channel_id: Optional[str] = Field(default=None, description="platform='teams' (required then). Teams channel id inside the team (e.g. '19:xxx@thread.tacv2').")
    teams_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Teams connection with an app login in this project (a msteams_resource component). It fills in whichever of these are left empty: teams_tenant_id_env_var, teams_client_id_env_var, teams_client_secret_env_var, teams_refresh_token_env_var, teams_state_key.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    teams_tenant_id_env_var: str = Field(default="TEAMS_TENANT_ID", description="platform='teams'. Env var holding the Azure AD tenant id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_id_env_var: str = Field(default="TEAMS_CLIENT_ID", description="platform='teams'. Env var holding the Azure AD app registration client id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_secret_env_var: str = Field(default="TEAMS_CLIENT_SECRET", description="platform='teams'. Env var holding the Azure AD app registration client secret.", json_schema_extra={"ui:widget": "env_var"})
    teams_refresh_token_env_var: str = Field(default="TEAMS_REFRESH_TOKEN", description="platform='teams'. Env var holding the OAuth refresh token.", json_schema_extra={"ui:widget": "env_var"})
    teams_state_key: Optional[str] = Field(default=None, description="platform='teams': optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    asset_selection: Union[str, List[str]] = Field(
        description=(
            "The agent asset (and anything downstream, e.g. a slack_reply asset) to run each period: explicit key "
            "list, the Dagster selection DSL, '*', or a bare fnmatch glob, resolved against sibling assets."
        ),
    )
    announce_text: str = Field(
        default=":bar_chart: Scheduled agent run started",
        description="Text of the top-level Slack message posted when a run starts. The agent's reply lands in this message's thread.",
    )
    period_hours: float = Field(default=168.0, description="Hours between runs (168 = weekly).")
    first_run_delay_hours: Optional[float] = Field(
        default=None,
        description=(
            "Hours after the first tick before the first run. Unset = one full period, so the period starts at "
            "'now' and a deploy never fires a run right away. 0 = fire on the first tick."
        ),
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Slack connection in this project (a slack_resource component). It fills in whichever of these are left empty: slack_bot_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    slack_bot_token_env_var: str = Field(default="SLACK_BOT_TOKEN", description="Env var holding the bot's 'xoxb-...' token (needs chat:write; invite the bot to the channel).", json_schema_extra={"ui:widget": "env_var"})
    extra_tags: Optional[Dict[str, str]] = Field(default=None, description="Additional run tags, e.g. {'team': 'data-eng'}. slack/* tags are set by the sensor and win on a clash.")
    set_isolation_disabled_tag: bool = Field(default=False, description="Tag each run dagster/isolation: disabled (run in-process on the code server). Off by default: a scheduled run is not latency-sensitive.")
    minimum_interval_seconds: int = Field(default=60, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="'RUNNING' or 'STOPPED' -- initial status of the sensor.")
    skip_in_branch_deployments: bool = Field(
        default=True,
        description="Skip every tick inside a Dagster+ branch deployment (DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT=1), which would otherwise announce and run a second copy.",
    )

    @model_validator(mode="after")
    def _validate_platform_fields(self):
        if self.platform == "teams":
            if not (self.teams_team_id and self.teams_channel_id):
                raise ValueError("ScheduledSlackAgentSensorComponent: platform='teams' requires teams_team_id and teams_channel_id.")
        elif not self.slack_channel_id:
            raise ValueError("ScheduledSlackAgentSensorComponent: platform='slack' requires slack_channel_id.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Scheduled Slack Agent Sensor", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"slack_bot_token_env_var": "token_env_var"})
        self = _use_connection(self, context, {"teams_tenant_id_env_var": "tenant_id_env_var", "teams_client_id_env_var": "client_id_env_var", "teams_client_secret_env_var": "secret_env_var", "teams_refresh_token_env_var": "refresh_token_env_var", "teams_state_key": "state_key"}, key="teams_resource_key")
        if self.default_status.upper() not in ("RUNNING", "STOPPED"):
            raise ValueError(f"ScheduledSlackAgentSensorComponent {self.sensor_name!r}: default_status must be 'RUNNING' or 'STOPPED'.")
        if self.period_hours <= 0:
            raise ValueError(f"ScheduledSlackAgentSensorComponent {self.sensor_name!r}: period_hours must be > 0.")
        if self.first_run_delay_hours is not None and self.first_run_delay_hours < 0:
            raise ValueError(f"ScheduledSlackAgentSensorComponent {self.sensor_name!r}: first_run_delay_hours must be >= 0.")

        import re as _re_plain
        if isinstance(self.asset_selection, list) or _re_plain.fullmatch(
            r"\s*[A-Za-z0-9_][\w/\-]*(\s*,\s*[A-Za-z0-9_][\w/\-]*)*\s*", self.asset_selection
        ):
            # Already an explicit key list (a YAML list, or plain keys like "a,b") -- _resolve_selection returns it as-is, so skip
            # discovery entirely (avoids a noisy "Could not discover sibling assets" warning,
            # e.g. a RecursionError, for a config that never needed discovery in the first place).
            discovered_keys, sibling_defs = [], None
        else:
            discovered_keys, sibling_defs = _discover_sibling_assets(context)
        keys = _resolve_selection(self.asset_selection, discovered_keys, sibling_defs)
        if not keys:
            raise ValueError(
                f"ScheduledSlackAgentSensorComponent {self.sensor_name!r}: asset_selection {self.asset_selection!r} "
                f"matched no assets (discovered {len(discovered_keys)} sibling asset(s))."
            )

        sensor_name = self.sensor_name
        platform = self.platform
        channel_id = self.slack_channel_id
        teams_team_id = self.teams_team_id
        teams_channel_id = self.teams_channel_id
        teams_tenant_id_env_var = self.teams_tenant_id_env_var
        teams_client_id_env_var = self.teams_client_id_env_var
        teams_client_secret_env_var = self.teams_client_secret_env_var
        teams_refresh_token_env_var = self.teams_refresh_token_env_var
        teams_state_key = self.teams_state_key
        announce_text = self.announce_text
        period_seconds = self.period_hours * 3600.0
        first_delay_seconds = (self.first_run_delay_hours if self.first_run_delay_hours is not None else self.period_hours) * 3600.0
        bot_token_env_var = self.slack_bot_token_env_var
        extra_tags = dict(self.extra_tags or {})
        set_isolation_disabled_tag = self.set_isolation_disabled_tag
        skip_in_branch_deployments = self.skip_in_branch_deployments
        default_status = dg.DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else dg.DefaultSensorStatus.STOPPED
        sensor_asset_selection = [dg.AssetKey(k.split("/")) for k in sorted(set(keys))]

        def sensor_fn(context: dg.SensorEvaluationContext):
            if teams_state_key:
                context.instance  # opens Dagster's storage in this thread: the sign-in is kept there
            if skip_in_branch_deployments and os.environ.get("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT") == "1":
                return dg.SkipReason("branch deployment -- skipping (skip_in_branch_deployments=True)")

            now = time.time()
            state: Dict[str, Any] = {}
            if context.cursor:
                try:
                    state = json.loads(context.cursor)
                except ValueError:
                    state = {}
            # `due_at` is when the next run may start. Stored (not derived) so changing period_hours
            # or first_run_delay_hours never re-fires a run that already happened.
            if "due_at" not in state:
                due_at = now + first_delay_seconds
                state = {"due_at": due_at, "last_ts": None}
                if first_delay_seconds > 0:
                    return dg.SensorResult(
                        cursor=json.dumps(state),
                        skip_reason=f"First tick: period starts now, first run in {_humanize(first_delay_seconds)}.",
                    )
            due_at = float(state["due_at"])
            if now < due_at:
                return dg.SkipReason(f"Within the period: next run in {_humanize(due_at - now)}.")

            try:
                thread_tags = post_announcement(
                    platform, announce_text,
                    slack_channel=channel_id, slack_bot_token_env_var=bot_token_env_var,
                    teams_team_id=teams_team_id, teams_channel_id=teams_channel_id,
                    teams_tenant_id_env_var=teams_tenant_id_env_var, teams_client_id_env_var=teams_client_id_env_var,
                    teams_client_secret_env_var=teams_client_secret_env_var, teams_refresh_token_env_var=teams_refresh_token_env_var,
                    teams_state_key=teams_state_key,
                )
            except AnnouncementPostError as e:
                return dg.SkipReason(f"Announcement not posted, will retry next tick: {e}")

            ts = thread_tags.get("slack/thread_ts") or thread_tags.get("teams/thread_id")
            tags = dict(extra_tags)
            tags.update(thread_tags)
            if platform == "slack":
                tags["slack/message_ts"] = ts
            if set_isolation_disabled_tag:
                tags["dagster/isolation"] = "disabled"
            new_state = {"due_at": now + period_seconds, "last_ts": ts}
            return dg.SensorResult(
                run_requests=[dg.RunRequest(run_key=f"{sensor_name}:{ts}", asset_selection=sensor_asset_selection, tags=tags)],
                cursor=json.dumps(new_state),
            )

        sensor = dg.sensor(
            name=sensor_name,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=default_status,
            asset_selection=sensor_asset_selection,
        )(sensor_fn)
        return dg.Definitions(sensors=[sensor])

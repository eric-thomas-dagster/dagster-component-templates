"""TeamsAgentRequestSensorComponent.

A free-form chat agent for Microsoft Teams, in the style of `teams_run_request_sensor` but
without phrase matching: this sensor polls a Teams channel and launches a chat-agent asset
(typically an `anthropic_agent`/`openai_agent`/`litellm_agent` asset, plus a downstream
`teams_reply` asset) for a message that @-mentions the bot, or is a reply in a thread the bot
already answered -- the agent itself decides what to do with it (answer a question, call a
read tool, call `dagster_workflow_tools`' `launch_job`, ...). Teams analog of
`slack_agent_request_sensor` -- no shared code (per this repo's convention), but the same
design.

## Why there's no owners check here, unlike teams_run_request_sensor

`teams_run_request_sensor` launches a SPECIFIC, pre-declared job/asset directly, so it has to
gate who can trigger it. This sensor only launches the AGENT -- a read-only conversation by
default. The actual safety-critical decision ("can this person launch THIS job") belongs to
whatever WRITE tool the agent calls (`dagster_workflow_tools`' `launch_job`, using the SAME
`teams/user` tag this sensor sets), not to "can this person talk to the bot at all" (that's
Teams' own channel-membership model). This sensor's only authorization-adjacent decision is
`trigger_mode` (who the bot even listens to), which is about chattiness, not security.

## Identifiers only in tags -- never the message text

Same rule as `slack_agent_request_sensor`: `teams/team_id`, `teams/channel_id`,
`teams/thread_id`, `teams/message_id`, `teams/user` are the only things this sensor puts in a
run tag. The message text itself is never tagged -- the agent reads it live via
`teams_chat_tools`' `get_thread()`, using those same tag values, right when it actually needs
it.

## No delta query for replies -- a real, different cost from Slack

Confirmed against Microsoft's own `chatmessage-list-replies` API reference: unlike Slack's
`conversations.replies(oldest=...)`, Graph's replies endpoint supports NO `$filter` on
`createdDateTime`/`lastModifiedDateTime` and no delta token -- only `$top` (hard-capped at 50)
and `@odata.nextLink` pagination. So `follow_up_threads` must re-fetch and diff ALL replies in
a tracked thread every tick (client-side, by `createdDateTime > last_seen`), not an
incremental fetch the way Slack's sensor gets for free. `known_threads_limit` and
`messages_per_poll`/`max_pages_per_poll` bound the real cost this adds -- see README.

## Mentions are structured, not text-parsed

Unlike Slack's `<@BOT_ID>` substring check, a Teams `chatMessage.mentions[]` entry carries a
`mentioned.application.id` when a bot/app is @-mentioned (confirmed against Graph's own
`chatMessageMentionedIdentitySet` schema) -- this sensor compares that id against
`bot_application_id` (defaulting to the same `teams_client_id_env_var` value already used for
OAuth, since there is no Teams equivalent of Slack's `auth.test` self-lookup under a delegated
token representing a human, not the bot identity).
"""
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from pydantic import Field

_MAX_LAUNCHED_RUN_KEYS = 1000  # bounds the persisted run_key dedup set -- see _launch's own check.


# ── Inline fs helper: local + cloud (s3://, gs://, abfs://) via fsspec. Kept inline per
# DCC's self-contained convention -- same shape as teams_run_request_sensor's/
# teams_approval_gate's own copy, not a shared import. Only used to persist a rotated OAuth
# refresh token. ──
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


class _StateFS:
    def __init__(self, root: str):
        if "://" in root:
            import fsspec
            fs, rt = fsspec.core.url_to_fs(root)
            self.fs, self.root, self.is_uri = fs, rt.rstrip("/"), True
        else:
            self.fs, self.root, self.is_uri = None, str(Path(root).expanduser().resolve()), False

    def path(self, *parts: str) -> str:
        pieces = [self.root, *[p.strip("/") for p in parts if p]]
        return "/".join(pieces) if self.is_uri else str(Path(*pieces))

    def exists(self, p: str) -> bool:
        return bool(self.fs.exists(p)) if self.is_uri else Path(p).exists()

    def read_json(self, p: str) -> Any:
        import json as _json
        if self.is_uri:
            with self.fs.open(p, "r", encoding="utf-8") as f:
                return _json.loads(f.read())
        return _json.loads(Path(p).read_text(encoding="utf-8"))

    def write_json(self, p: str, obj: Any) -> None:
        import json as _json
        body = _json.dumps(obj, indent=2, default=str)
        if self.is_uri:
            try:
                self.fs.makedirs("/".join(p.split("/")[:-1]), exist_ok=True)
            except Exception:
                pass
            with self.fs.open(p, "w", encoding="utf-8") as f:
                f.write(body)
        else:
            Path(p).parent.mkdir(parents=True, exist_ok=True)
            Path(p).write_text(body, encoding="utf-8")


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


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


def _own_account(teams: Any) -> Optional[str]:
    """The id of the account this sensor and teams_reply post with, or None when it can't be told. The token names it,
    so this only asks Microsoft when it doesn't."""
    import base64

    try:
        claims = teams.get_token().split(".")[1]
        own = json.loads(base64.urlsafe_b64decode(claims + "=" * (-len(claims) % 4))).get("oid")
        if own:
            return own
    except Exception:  # noqa: BLE001 -- not a token that can be read: ask instead
        pass
    try:
        return teams.call("get", "/me", "find its own account", params={"$select": "id"}).get("id") or None
    except Exception:  # noqa: BLE001 -- the caller says what it leaves out without it
        return None


def _is_bot_mentioned(message: Dict[str, Any], bot_application_id: Optional[str]) -> bool:
    if not bot_application_id:
        return False
    for m in message.get("mentions") or []:
        app = (m.get("mentioned") or {}).get("application") or {}
        if app.get("id") == bot_application_id:
            return True
    return False


# ── Sibling-asset discovery + selection DSL resolution -- same shape as
# teams_run_request_sensor's / slack_agent_request_sensor's own copies (inlined fresh per
# DCC's no-shared-helper convention). ──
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


class TeamsAgentRequestSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Polls a Teams channel and launches a chat-agent asset for a mention, or a reply in an
    already-answered thread. See this module's docstring for the full design rationale."""

    sensor_name: str = Field(description="Unique sensor name.")
    teams_team_id: str = Field(description="Teams team id (Teams client -> team -> ... -> Get link).")
    teams_channel_id: str = Field(description="Teams channel id inside the team (e.g. '19:xxx@thread.tacv2').")
    asset_selection: Union[str, List[str]] = Field(
        description=(
            "The agent asset (and anything downstream, e.g. a teams_reply asset) to "
            "materialize when a message matches: explicit key list, the Dagster selection "
            "DSL (tag:/group:/kind:/boolean composition), '*', or a bare fnmatch glob -- "
            "resolved against sibling assets in the same defs folder, same as "
            "teams_run_request_sensor's own asset_selection trigger."
        ),
    )
    oauth_state_dir: Optional[str] = Field(
        default=None,
        description=(
            "Local path or fsspec URI (s3://, gs://, abfs://) dedicated to this sensor's "
            "'.teams_oauth_state.json' -- holds a rotated OAuth refresh token, if Microsoft "
            "ever issues one. Not needed with teams_state_key. With neither, the variable's token runs out after 90 days."
        ),
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Teams connection with an app login in this project (a msteams_resource component). It fills in whichever of these are left empty: teams_tenant_id_env_var, teams_client_id_env_var, teams_client_secret_env_var, teams_refresh_token_env_var, teams_state_key.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    teams_tenant_id_env_var: str = Field(default="TEAMS_TENANT_ID", description="Env var holding the Azure AD tenant id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_id_env_var: str = Field(default="TEAMS_CLIENT_ID", description="Env var holding the Azure AD app registration client id. Also the default source for bot_application_id when that field is left unset.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_secret_env_var: str = Field(default="TEAMS_CLIENT_SECRET", description="Env var holding the Azure AD app registration client secret.", json_schema_extra={"ui:widget": "env_var"})
    teams_refresh_token_env_var: str = Field(
        default="TEAMS_REFRESH_TOKEN",
        description="Env var holding the INITIAL OAuth refresh token (one-time interactive consent for the dedicated bot account -- see README, 'Auth'). Only the seed; a later rotation is persisted to oauth_state_dir instead.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    teams_state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it; oauth_state_dir is then not needed.")
    bot_application_id: Optional[str] = Field(
        default=None,
        description=(
            "This bot's own Azure AD application (client) id, for mention-detection -- a "
            "message's mentions[] carries mentioned.application.id when a bot/app is "
            "@-mentioned (confirmed against Graph's own chatMessageMentionedIdentitySet "
            "schema). Defaults to reading teams_client_id_env_var's own value if unset, since "
            "there is no Teams equivalent of Slack's auth.test self-lookup under a delegated "
            "token (it represents the consenting HUMAN, not the bot identity) -- set this "
            "explicitly only if that assumption ever proves wrong for your tenant."
        ),
    )

    trigger_mode: Literal["mention", "all"] = Field(
        default="mention",
        description=(
            "'mention' (default): only a message that @-mentions the bot starts a NEW "
            "conversation (a reply in an already-tracked thread still matches regardless of "
            "mode -- see follow_up_threads). 'all' matches every new root message "
            "unconditionally -- never use this on a busy shared channel. Unlike "
            "slack_agent_request_sensor, there is no separate 'dm' mode: this sensor only "
            "polls team CHANNELS, never 1:1 personal chats, the same scope "
            "teams_run_request_sensor already has."
        ),
    )
    follow_up_threads: bool = Field(
        default=True,
        description=(
            "Also launch a run for a NEW REPLY in a thread this sensor has already launched a "
            "run for -- not gated by trigger_mode. Unlike Slack, Graph's replies endpoint has "
            "no delta/incremental query (confirmed against Microsoft's own API reference), so "
            "this re-fetches and diffs ALL replies in each tracked thread every tick -- real, "
            "higher cost than the Slack version. Set false for a channel with many concurrent "
            "long-lived threads."
        ),
    )
    follow_up_own_messages: bool = Field(
        default=False,
        description=(
            "Also launch a run for a reply under a message this sensor's own account started in the channel, such as a "
            "report teams_reply posted there, without a mention. Needs follow_up_threads. A message posted through a "
            "webhook doesn't count: it is not from that account."
        ),
    )
    own_messages_window_minutes: int = Field(
        default=1440,
        description=(
            "Only used with follow_up_own_messages: for how long after such a message a first reply is still looked for. "
            "Each one costs a call per poll until then. Once somebody has replied, the conversation is followed like any other."
        ),
    )
    known_threads_limit: int = Field(default=200, description="Most-recently-active threads to keep polling for follow-ups. Bounds both cursor size and the extra replies-list calls follow_up_threads costs per tick.")

    resolve_requester_email: bool = Field(default=True, description="Resolve the message sender's Azure AD object id to an email address (needs delegated User.Read.All) before setting the teams/user tag -- most owners: checks downstream (e.g. dagster_workflow_tools' launch_job) use emails, not Azure AD object ids. When false, teams/user carries the raw Azure AD object id instead.")

    messages_per_poll: int = Field(default=50, description="Messages/replies to request per Graph page (Graph's own hard cap is 50).")
    max_pages_per_poll: int = Field(default=3, description="Follow at most this many '@odata.nextLink' pages per poll, for both new-root-message and (per-thread) replies polling.")
    process_backlog_on_first_run: bool = Field(default=False, description="If false (default), the first-ever tick seeds the cursor to 'now' and processes nothing -- activating this sensor never answers a channel's past history.")

    post_acknowledgement: bool = Field(default=True, description="React to a matched message immediately (acknowledgement_reaction) so the sender sees it was received before the agent run even starts. Needs delegated ChannelMessage.Send (the same scope already provisioned for replies).")
    acknowledgement_reaction: str = Field(default="👀", description="Reaction for post_acknowledgement -- any Unicode emoji character, or a legacy name ('like', 'heart', 'laugh', 'surprised', 'sad', 'angry').")
    placeholder_text: Optional[str] = Field(
        default=None,
        description=(
            "If set, post this text as a new reply right after acknowledging a matched message, "
            "and tag the run teams/placeholder_id with that reply's own id. teams_reply then "
            "edits THIS reply with the final answer (PATCH .../replies/{id}, delegated "
            "ChannelMessage.ReadWrite -- a DIFFERENT scope than ChannelMessage.Send, which only "
            "covers posting) instead of posting a new one, and its failure_watcher edits it "
            "with the error. Leave unset (default) to skip this -- teams_reply just posts new "
            "replies, as before."
        ),
    )
    set_isolation_disabled_tag: bool = Field(
        default=True,
        description=(
            "Tag every RunRequest dagster/isolation: disabled, so the run starts in-process on "
            "the code location server instead of spinning up an isolated container (which can "
            "take up to 3 minutes on Dagster+ -- far too slow for chat). Needs non_isolated_runs "
            "enabled on the deployment, and a sensible max_concurrent_non_isolated_runs (default "
            "1 on Dagster+ -- a second concurrent question falls back to a slow isolated run, "
            "not a queue, if you don't raise it)."
        ),
    )
    use_in_process_executor: bool = Field(
        default=True,
        description=(
            "Tag every RunRequest with run_config={'execution': {'config': {'in_process': {}}}}, "
            "so the agent asset and its downstream teams_reply asset run as plain function "
            "calls in one step-process instead of each spawning its own multiprocess-executor "
            "subprocess. Requires the code location that owns these assets not to set a "
            "non-default executor itself -- if it does, this run_config key is rejected by "
            "that executor's own config schema and the run fails with a "
            "RunConfigValidationInvalid error. Detected at sensor-evaluation time (via "
            "context.repository_def), not just when a run starts: every tick raises a clear "
            "error naming the conflicting executor_def, instead of launching a run doomed to "
            "fail. Set false to leave execution untouched."
        ),
    )

    minimum_interval_seconds: int = Field(default=10, description="Minimum seconds between sensor evaluations. Chat latency is roughly this plus the run-queue dequeue time plus the LLM call -- keep this low.")
    default_status: str = Field(default="STOPPED", description="'RUNNING' or 'STOPPED' -- initial status of the sensor.")
    skip_in_branch_deployments: bool = Field(
        default=True,
        description=(
            "Skip every tick while running inside a Dagster+ branch deployment "
            "(DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT=1). A branch deployment runs its own copy of every sensor "
            "alongside the full deployment's -- without this, a branch deployment double-acknowledges the "
            "same message and double-launches a run for it."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Teams Agent Request Sensor", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"teams_tenant_id_env_var": "tenant_id_env_var", "teams_client_id_env_var": "client_id_env_var", "teams_client_secret_env_var": "secret_env_var", "teams_refresh_token_env_var": "refresh_token_env_var", "teams_state_key": "state_key"})
        if self.default_status.upper() not in ("RUNNING", "STOPPED"):
            raise ValueError(f"TeamsAgentRequestSensorComponent {self.sensor_name!r}: default_status must be 'RUNNING' or 'STOPPED'.")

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
                f"TeamsAgentRequestSensorComponent {self.sensor_name!r}: asset_selection "
                f"{self.asset_selection!r} matched no assets (discovered {len(discovered_keys)} "
                f"sibling asset(s))."
            )

        sensor_name = self.sensor_name
        team_id = self.teams_team_id
        channel_id = self.teams_channel_id
        tenant_env, client_env, secret_env, refresh_env = (
            self.teams_tenant_id_env_var, self.teams_client_id_env_var,
            self.teams_client_secret_env_var, self.teams_refresh_token_env_var,
        )
        oauth_state_dir, teams_state_key = self.oauth_state_dir, self.teams_state_key
        configured_bot_application_id = self.bot_application_id
        trigger_mode = self.trigger_mode
        follow_up_threads = self.follow_up_threads
        follow_up_own_messages = self.follow_up_own_messages
        own_messages_window_minutes = self.own_messages_window_minutes
        known_threads_limit = max(1, self.known_threads_limit)
        resolve_requester_email = self.resolve_requester_email
        messages_per_poll = self.messages_per_poll
        max_pages_per_poll = self.max_pages_per_poll
        process_backlog_on_first_run = self.process_backlog_on_first_run
        post_acknowledgement = self.post_acknowledgement
        acknowledgement_reaction = self.acknowledgement_reaction
        placeholder_text = self.placeholder_text
        set_isolation_disabled_tag = self.set_isolation_disabled_tag
        use_in_process_executor = self.use_in_process_executor
        skip_in_branch_deployments = self.skip_in_branch_deployments
        default_status = dg.DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else dg.DefaultSensorStatus.STOPPED
        sensor_asset_selection = [dg.AssetKey(k.split("/")) for k in sorted(set(keys))]
        epoch = "1970-01-01T00:00:00.0000000Z"

        def sensor_fn(context: dg.SensorEvaluationContext):
            if teams_state_key:
                context.instance  # opens Dagster's storage in this thread: the sign-in is kept there
            if skip_in_branch_deployments and os.environ.get("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT") == "1":
                return dg.SkipReason("branch deployment -- skipping (skip_in_branch_deployments=True)")
            if use_in_process_executor:
                repo = getattr(context, "repository_def", None)
                if repo is not None:
                    job = repo.get_implicit_job_def_for_assets(sensor_asset_selection)
                    if job is not None and job.has_specified_executor:
                        raise ValueError(
                            f"TeamsAgentRequestSensorComponent {sensor_name!r}: use_in_process_executor=true, "
                            f"but the code location pins executor_def={job.executor_def.name!r} on the job for "
                            f"this asset selection -- in_process run_config is rejected by that executor's own "
                            f"config schema, and every run this sensor launches would fail at launch with "
                            f"RunConfigValidationInvalid. Set use_in_process_executor: false, or remove the "
                            f"pinned executor so the default multi_or_in_process_executor (which accepts "
                            f"in_process config) is used instead."
                        )

            fs = _StateFS(oauth_state_dir) if oauth_state_dir else None
            try:
                teams = _teams(tenant_env, client_env, secret_env, refresh_env, fs, longest_wait=2, state_key=teams_state_key)
            except Exception as e:  # noqa: BLE001
                return dg.SkipReason(f"Teams auth failed: {e}")

            raw_cursor = context.cursor
            if not raw_cursor:
                if not process_backlog_on_first_run:
                    return dg.SensorResult(
                        cursor=json.dumps({"last_ts": _now_iso(), "threads": {}}),
                        skip_reason="First tick: seeding cursor to now (process_backlog_on_first_run=false) -- no channel history processed.",
                    )
                state = {"last_ts": epoch, "threads": {}}
            else:
                try:
                    state = json.loads(raw_cursor)
                except Exception:  # noqa: BLE001 -- a corrupt cursor restarts clean rather than crashing the sensor forever
                    state = {"last_ts": epoch, "threads": {}}
            last_ts = state.get("last_ts", epoch)
            threads: Dict[str, str] = dict(state.get("threads") or {})
            launched_run_keys: List[str] = list(state.get("launched_run_keys") or [])
            launched_set = set(launched_run_keys)

            bot_application_id = configured_bot_application_id or os.environ.get(client_env)

            try:
                messages = teams.read_channel(team_id, channel_id, messages_per_poll, max_pages_per_poll)
            except Exception as e:  # noqa: BLE001
                return dg.SkipReason(f"Teams list-messages failed: {e}")

            new_last_ts = max([m.get("createdDateTime", "") for m in messages] + [last_ts]) if messages else last_ts
            root_candidates = sorted(
                (m for m in messages if m.get("createdDateTime", "") > last_ts and (m.get("from") or {}).get("user")),
                key=lambda m: m["createdDateTime"],
            )

            reply_candidates: List[Tuple[str, Dict[str, Any]]] = []
            notes: List[str] = []
            # It posts with a person's account, so its own answers look like anybody's. Following those would answer itself forever.
            own_id = _own_account(teams) if threads or follow_up_own_messages or trigger_mode == "all" else None

            def _is_own(m: Dict[str, Any]) -> bool:
                return bool(own_id) and ((m.get("from") or {}).get("user") or {}).get("id") == own_id

            if follow_up_threads and follow_up_own_messages and own_id:
                since = (datetime.now(timezone.utc) - timedelta(minutes=own_messages_window_minutes)).strftime("%Y-%m-%dT%H:%M:%S")
                for m in messages:
                    created = m.get("createdDateTime", "")
                    if not _is_own(m):
                        continue
                    if created >= since:
                        threads.setdefault(m["id"], created)
                    elif threads.get(m["id"]) == created:
                        del threads[m["id"]]  # nobody replied in time
            if follow_up_threads and threads and not own_id:
                notes.append("could not tell which account this is, so replies are not followed: it might answer itself")
            elif follow_up_threads:
                for thread_id in sorted(threads.keys(), key=lambda t: threads[t], reverse=True)[:known_threads_limit]:
                    try:
                        replies = teams.read_replies(team_id, channel_id, thread_id, messages_per_poll, max_pages_per_poll)
                    except Exception as e:  # noqa: BLE001 -- one bad thread must never block the others
                        notes.append(f"thread {thread_id}: replies fetch failed: {e}")
                        continue
                    last_seen = threads[thread_id]
                    for r in replies:
                        if r.get("createdDateTime", "") > last_seen and (r.get("from") or {}).get("user") and not _is_own(r):
                            reply_candidates.append((thread_id, r))
                    if replies:
                        threads[thread_id] = max([r.get("createdDateTime", "") for r in replies] + [last_seen])

            run_requests: List[dg.RunRequest] = []
            email_cache: Dict[str, Optional[str]] = {}

            def _launch(m: Dict[str, Any], *, thread_id: str, parent_id_for_reaction: Optional[str]):
                run_key = f"{sensor_name}:{m['id']}"
                if run_key in launched_set:
                    # Already launched (this tick or an earlier one) -- Dagster's own
                    # run_key dedup would silently drop a second RunRequest for it anyway,
                    # but only AFTER this function's side effects (placeholder post,
                    # acknowledgement reaction) already ran. Checking here, before any of
                    # that, is what actually stops a message from being re-launched (and
                    # re-acknowledged) every tick -- same fix as slack_agent_request_sensor's
                    # own launched_run_keys, applied here as defense-in-depth even though
                    # Teams' own replies endpoint has no known equivalent to the Slack bug
                    # that motivated it (Graph's replies list never returns the thread root).
                    return
                launched_set.add(run_key)
                launched_run_keys.append(run_key)
                sender = (m.get("from") or {}).get("user") or {}
                sender_id = sender.get("id") or ""
                threads[thread_id] = max(threads.get(thread_id, m.get("createdDateTime", "")), m.get("createdDateTime", ""))
                if sender_id not in email_cache:
                    email_cache[sender_id] = teams.user_email(sender_id) if resolve_requester_email else None
                identity = email_cache[sender_id] or sender_id
                tags = {
                    "teams/team_id": team_id, "teams/channel_id": channel_id, "teams/thread_id": thread_id,
                    "teams/message_id": m["id"], "teams/user": identity,
                }
                if set_isolation_disabled_tag:
                    tags["dagster/isolation"] = "disabled"
                if placeholder_text:
                    try:
                        resp = teams.reply(team_id, channel_id, thread_id, teams.to_html(placeholder_text))
                        if resp.get("id"):
                            tags["teams/placeholder_id"] = resp["id"]
                    except Exception as e:  # noqa: BLE001 -- a failed placeholder post must never block the launch
                        notes.append(f"message {m['id']}: placeholder post failed: {e}")
                run_config = {"execution": {"config": {"in_process": {}}}} if use_in_process_executor else {}
                run_requests.append(dg.RunRequest(
                    run_key=run_key, asset_selection=sensor_asset_selection, tags=tags, run_config=run_config,
                ))
                if post_acknowledgement:
                    try:
                        teams.add_reaction(team_id, channel_id, m["id"], acknowledgement_reaction, parent_id=parent_id_for_reaction)
                    except Exception as e:  # noqa: BLE001 -- a failed courtesy reaction must never block the launch
                        notes.append(f"message {m['id']}: reaction post failed: {e}")

            for m in root_candidates:
                if (trigger_mode == "all" and not _is_own(m)) or _is_bot_mentioned(m, bot_application_id):
                    _launch(m, thread_id=m["id"], parent_id_for_reaction=None)
                # else: unmatched -- never tracked in `threads`, so it's correctly ineligible
                # for follow_up_threads later (nothing has engaged with it yet).

            for thread_id, m in reply_candidates:
                _launch(m, thread_id=thread_id, parent_id_for_reaction=thread_id)

            threads = dict(sorted(threads.items(), key=lambda kv: kv[1], reverse=True)[:known_threads_limit])
            new_cursor = json.dumps({
                "last_ts": new_last_ts, "threads": threads,
                "launched_run_keys": launched_run_keys[-_MAX_LAUNCHED_RUN_KEYS:],
            })

            for n in notes:
                context.log.info(n)

            if not run_requests:
                return dg.SensorResult(cursor=new_cursor, skip_reason="; ".join(notes) or "No matching messages this poll.")
            return dg.SensorResult(run_requests=run_requests, cursor=new_cursor)

        sensor = dg.sensor(
            name=sensor_name,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=default_status,
            asset_selection=sensor_asset_selection,
        )(sensor_fn)

        return dg.Definitions(sensors=[sensor])

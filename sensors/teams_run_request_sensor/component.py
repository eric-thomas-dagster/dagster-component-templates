"""TeamsRunRequestSensorComponent.

Replaces the person who reads a Teams channel for "can you run X" messages and manually
launches the job -- this sensor polls the channel itself and launches the matching
RunRequest, but only for a requester who is already an authorized owner of the target.

## Why authorization is load-bearing, not optional

Anyone can post to a Teams channel. Without a real check, this component would let any
channel member launch production jobs by typing a sentence. So every match is checked
against the TARGET'S OWN `owners` catalog metadata (the same `owners:` field every asset
in this repo already declares -- team names or email addresses) before a RunRequest is
ever created. A `job_name` target has no Dagster asset metadata to check, so it requires
an explicit `owners:` list on the trigger itself instead -- there is no implicit "anyone
can run this" default for either shape. See `require_owner_authorization` to understand
exactly what turning it off means before doing so.

## Command matching is deterministic, not an LLM

Each `TriggerSpec` lists plain-text `phrases` ("run the nightly etl", "kick off nightly").
A message matches a trigger when any of its phrases appears (case-insensitively by
default) anywhere in the message text. No intent-classification model is used on purpose
-- a sentence that silently launches a job either matches a configured phrase exactly or
it doesn't; an LLM "close enough" match would make the set of things a channel member can
trigger impossible to audit from the YAML alone.

## Auth -- a DELEGATED token, not app-only (same real constraint as `teams_approval_gate`)

Confirmed against Microsoft Graph's own docs: posting a channel message
(`POST /teams/{id}/channels/{id}/messages`) has no working application (app-only)
permission at all (only `Teamwork.Migrate.All`, scoped to migration tooling).
`ChannelMessage.Send` and `ChannelMessage.Read.All` as APPLICATION permissions also hit a
separate "Protected API" approval process Microsoft gates beyond normal tenant-admin
consent. The delegated versions of both need only ordinary admin consent, so -- like
`teams_approval_gate` -- this component authenticates as a dedicated "requests bot" Teams
account via a one-time interactive consent, then refreshes that token on every poll.

**One-time setup:**
1. Register an app in Entra ID (Azure AD) with **delegated** permissions `ChannelMessage.Read.All`
   (or the resource-specific `ChannelMessage.Read.Group`), `offline_access`, and -- unless
   `post_acknowledgement: false` -- `ChannelMessage.Send`. Add `User.Read.All` too unless
   `resolve_requester_email: false` (needed to turn a message sender's Azure AD object id
   into the email address your `owners:` lists actually use).
2. Create a client secret for it.
3. Run an interactive OAuth consent ONCE, signed in as the dedicated bot account (a normal
   Teams user added to the target team/channel) -- e.g. via MSAL's device-code flow -- to
   capture the first refresh token.
4. Export `TEAMS_TENANT_ID` / `TEAMS_CLIENT_ID` / `TEAMS_CLIENT_SECRET` / `TEAMS_REFRESH_TOKEN`
   (or your own configured env var names).

Azure AD can rotate the refresh token on any refresh call -- `teams_refresh_token_env_var`
is only the INITIAL seed; once Microsoft returns a different one, it's persisted to
`<oauth_state_dir>/.teams_oauth_state.json` and preferred over the env var from then on.

## What this does NOT do

- **Verify `team:`-prefixed owners.** An asset's `owners:` may list `"team:analytics"` --
  there is no way to check Teams channel membership against a Dagster team name without a
  separate Azure AD group-membership lookup this component doesn't make. Only exact email
  / Azure AD object id owner entries can ever authorize a chat-triggered run; a
  `team:`-only owners list means NO ONE can trigger that target from chat (fails closed).
- **Replay channel history.** `process_backlog_on_first_run: false` (the default) seeds the
  cursor to "now" the first time this sensor ever ticks, so activating it doesn't suddenly
  launch every job anyone has ever asked for in that channel's history.
- **Catch more than one page of genuinely new messages per poll.** Microsoft Graph's
  channel-messages endpoint has no delta/incremental query and no `$filter` on
  `createdDateTime` (confirmed against Microsoft's own API reference) -- each poll re-lists
  the `messages_per_poll` most recent messages (max 50, Graph's own hard cap) and filters
  client-side by `createdDateTime > cursor`. Keep `minimum_interval_seconds` short enough
  that a channel never accumulates more than `messages_per_poll * max_pages_per_poll` new
  messages between polls, or genuinely new requests can be missed.
"""
import os
import random
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Union

import dagster as dg
from pydantic import Field, model_validator



# ── Inline fs helper: local + cloud (s3://, gs://, abfs://) via fsspec. Kept inline per
# DCC's self-contained convention -- same shape as teams_approval_gate's own copy, not a
# shared import. Only used to persist a rotated OAuth refresh token. ──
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
        import json
        if self.is_uri:
            with self.fs.open(p, "r", encoding="utf-8") as f:
                return json.loads(f.read())
        return json.loads(Path(p).read_text(encoding="utf-8"))

    def write_json(self, p: str, obj: Any) -> None:
        import json
        body = json.dumps(obj, indent=2, default=str)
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


def _strip_html(html: str) -> str:
    return re.sub(r"<[^>]+>", " ", html or "").strip()


# ── Dagster UI link recognition -- so "can someone run this: <link>" works as well as a
# typed phrase. Extracted directly from dagster-webserver's own real route/link-building
# source (not guessed): an asset's link is `/assets/<key-path-segments, each
# encodeURIComponent'd>` (assetDetailsPathForKey.tsx, no location prefix -- the global
# asset catalog); a job's link is `/locations/<repoPath>/jobs/<jobName>` or the legacy
# `/pipelines/<jobName>` (workspacePath.ts's workspacePipelinePath). Matches anywhere in
# the message text, so it works whether the link is a bare URL or wrapped in an <a href>.
_ASSET_LINK_RE = re.compile(r"/assets/([^\s?\"'<>|)]+)")
_JOB_LINK_RE = re.compile(r"/locations/[^/\s]+/(?:jobs|pipelines)/([^/\s?\"'<>|)]+)")


def _extract_dagster_link_targets(text: str) -> List["tuple[str, str]"]:
    """Returns [(\"asset\", \"nightly/etl\"), (\"job\", \"nightly_etl_job\"), ...] for every
    Dagster UI asset/job link found in `text`, in the order they appear."""
    from urllib.parse import unquote

    out: List["tuple[str, str]"] = []
    for m in _ASSET_LINK_RE.finditer(text or ""):
        segs = [unquote(s) for s in m.group(1).split("/") if s]
        if segs:
            out.append(("asset", "/".join(segs)))
    for m in _JOB_LINK_RE.finditer(text or ""):
        out.append(("job", unquote(m.group(1))))
    return out


def _render_template(template: Union[str, List[str]], **kwargs: Any) -> str:
    """A list picks one entry at random each call, so a reply doesn't feel copy-pasted;
    a bare string renders every time, unchanged."""
    tpl = random.choice(template) if isinstance(template, list) else template
    return tpl.format(**kwargs)


# ── Sibling-asset discovery + selection DSL resolution -- same shape as
# asset_to_job_trigger_sensor's own copy (inlined fresh per DCC's no-shared-helper
# convention, not imported). ──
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
        logging.getLogger(__name__).warning(f"Could not discover sibling assets; asset_selection triggers will match nothing ({type(_exc).__name__}: {_exc})")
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
            logging.getLogger(__name__).warning(f"Could not resolve the asset selection; falling back to key matching ({type(_exc).__name__}: {_exc})")
    return [k for k in discovered_keys if fnmatch.fnmatch(k, selection)]


def _owners_by_key(sibling_defs: Optional[dg.Definitions]) -> Dict[str, List[str]]:
    """{asset key string: that asset's own `owners` catalog metadata} -- this is the live
    source of truth an asset_selection trigger is authorized against, read straight off each
    matched asset's AssetSpec, never duplicated into this component's own config."""
    owners_map: Dict[str, List[str]] = {}
    if sibling_defs is None:
        return owners_map
    try:
        for assets_def in sibling_defs.assets:
            for spec in assets_def.specs:
                owners_map[spec.key.to_user_string()] = list(spec.owners or [])
    except Exception:  # noqa: BLE001 -- a malformed sibling def just yields no owners, not a crash
        pass
    return owners_map


class TriggerSpec(dg.Model, dg.Resolvable):
    """One phrase-to-target mapping this sensor recognizes in a channel message."""

    phrases: List[str] = Field(
        description=(
            "Case-insensitive substrings (unless case_sensitive_phrases=true) that identify "
            "this trigger in a message's text, e.g. ['run the nightly etl', 'kick off nightly']. "
            "The first trigger (in list order) with a phrase appearing anywhere in the message "
            "wins -- list more specific triggers first if phrases could overlap."
        )
    )
    asset_selection: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "Materialize this asset selection when matched: explicit key list, the Dagster "
            "selection DSL (tag:/group:/kind:/boolean composition), '*', or a bare fnmatch "
            "glob -- resolved against sibling assets in the same defs folder. Owners are read "
            "LIVE from the matched assets' own `owners` catalog metadata; do not also set "
            "`owners` on this trigger."
        ),
    )
    job_name: Optional[str] = Field(
        default=None,
        description=(
            "Run this named job when matched, instead of an asset_selection -- for job-shaped "
            "targets with no asset metadata of their own (e.g. a job wrapping a bare op). "
            "Requires `owners` below: a bare job has no Dagster metadata to authorize against."
        ),
    )
    owners: Optional[List[str]] = Field(
        default=None,
        description=(
            "Email addresses (or literal Azure AD object ids) allowed to trigger `job_name` "
            "from chat. Required when job_name is set -- there is no implicit default. Ignored "
            "for asset_selection triggers, whose owners come from the matched assets' own "
            "catalog metadata instead."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_shapes(cls, data):
        if not isinstance(data, dict):
            return data
        out = dict(data)
        for k in ("phrases", "owners"):
            v = out.get(k)
            if isinstance(v, str):
                out[k] = [v]
        return out

    @model_validator(mode="after")
    def _check_shape(self):
        if bool(self.asset_selection) == bool(self.job_name):
            raise ValueError(f"TriggerSpec {self.phrases!r}: set exactly one of asset_selection or job_name.")
        if self.job_name and not self.owners:
            raise ValueError(
                f"TriggerSpec {self.phrases!r}: job_name requires a non-empty owners list "
                f"(no asset metadata exists to authorize a bare job against)."
            )
        return self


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


class TeamsRunRequestSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Polls a Teams channel for chat-requested job runs and launches them for authorized
    owners only. See this module's docstring for the full design rationale."""

    sensor_name: str = Field(description="Unique sensor name.")
    teams_team_id: str = Field(description="Teams team id (Teams client -> team -> ... -> Get link).")
    teams_channel_id: str = Field(description="Teams channel id inside the team (e.g. '19:xxx@thread.tacv2').")
    triggers: List[TriggerSpec] = Field(description="Phrase-to-target mappings this sensor recognizes. At least one required.")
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
    teams_client_id_env_var: str = Field(default="TEAMS_CLIENT_ID", description="Env var holding the Azure AD app registration client id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_secret_env_var: str = Field(default="TEAMS_CLIENT_SECRET", description="Env var holding the Azure AD app registration client secret.", json_schema_extra={"ui:widget": "env_var"})
    teams_refresh_token_env_var: str = Field(
        default="TEAMS_REFRESH_TOKEN",
        description="Env var holding the INITIAL OAuth refresh token (one-time interactive consent for the dedicated bot account -- see this file's module docstring, 'Auth'). Only the seed; a later rotation is persisted to oauth_state_dir instead.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    teams_state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it; oauth_state_dir is then not needed.")

    require_owner_authorization: bool = Field(
        default=True,
        description=(
            "Require the message sender to be a listed owner of the matched target before "
            "launching it. THIS IS THE SAFETY CHECK THIS COMPONENT EXISTS TO ENFORCE -- setting "
            "it to false means ANY channel member can launch ANY configured trigger's target. "
            "Only disable it for a channel where every member is already trusted with every "
            "configured target."
        ),
    )
    resolve_requester_email: bool = Field(
        default=True,
        description=(
            "Resolve the message sender's Azure AD object id to an email address via "
            "'GET /users/{id}' (needs delegated User.Read.All) before checking owners -- most "
            "owners: lists use emails, not Azure AD object ids. When false, only a literal "
            "Azure AD object id in an owners list can ever match."
        ),
    )
    require_all_owners: bool = Field(
        default=False,
        description=(
            "For an asset_selection trigger matching MULTIPLE assets with different owners: "
            "false (default) authorizes the requester if they own ANY matched asset; true "
            "requires them to own EVERY matched asset. Ignored for job_name triggers (one "
            "owners list, not per-asset)."
        ),
    )
    case_sensitive_phrases: bool = Field(default=False, description="Match trigger phrases case-sensitively. Default: case-insensitive.")
    match_dagster_links: bool = Field(
        default=True,
        description=(
            "Also match a message that contains a link straight to the target asset or job in "
            "the Dagster UI (e.g. pasted via 'Copy link'), not just a typed phrase -- same "
            "owners-authorization gate either way. Recognizes the real dagster-webserver URL "
            "shapes: an asset's '/assets/<key-path>' (no location prefix needed) and a job's "
            "'/locations/<repoPath>/jobs/<name>' (or legacy '/pipelines/<name>'). Matching is by "
            "URL PATH SHAPE only -- it does not verify the link points at this Dagster instance, "
            "so a same-named target on a different deployment would also match; the owners gate "
            "still applies regardless."
        ),
    )

    messages_per_poll: int = Field(default=50, description="Messages to request per Graph page (Graph's own hard cap is 50).")
    max_pages_per_poll: int = Field(default=3, description="Follow at most this many '@odata.nextLink' pages per poll -- bounds how far back a single tick can catch up after an outage.")
    process_backlog_on_first_run: bool = Field(
        default=False,
        description="If false (default), the first-ever tick seeds the cursor to 'now' and processes nothing -- activating this sensor never replays a channel's past run requests. Set true only if that replay is actually wanted.",
    )

    post_acknowledgement: bool = Field(default=True, description="Reply in-thread when a match is authorized and launched, and (per on_unauthorized) when it's rejected. Needs delegated ChannelMessage.Send.")
    on_unauthorized: Literal["skip", "reply"] = Field(default="reply", description="'reply' (default) posts unauthorized_message_template as a thread reply; 'skip' just logs it. Ignored when post_acknowledgement is false.")
    ack_message_template: Union[str, List[str]] = Field(
        default="✅ Got it — launching <b>{target}</b> for you.",
        description="HTML reply posted on an authorized match. Placeholders: {target}, {requester}, {phrase}. Give a list instead of a single string to have one chosen at random each time, so replies don't feel copy-pasted.",
    )
    unauthorized_message_template: Union[str, List[str]] = Field(
        default="⚠️ Sorry, you're not listed as an owner of <b>{target}</b>, so I can't launch it from chat. Ask an owner to run it, or ask to be added as one.",
        description="HTML reply posted on an unauthorized match (on_unauthorized: reply). Placeholders: {target}, {requester}, {phrase}. Also accepts a list for a randomly-chosen reply, same as ack_message_template.",
    )

    minimum_interval_seconds: int = Field(default=30, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="STOPPED", description="'RUNNING' or 'STOPPED' -- initial status of the sensor.")
    skip_in_branch_deployments: bool = Field(
        default=True,
        description=(
            "Skip every tick while running inside a Dagster+ branch deployment "
            "(DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT=1). A branch deployment runs its own copy of every sensor "
            "alongside the full deployment's -- without this, a branch deployment double-acknowledges the "
            "same message and double-launches the matched job/asset selection."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Teams Run Request Sensor", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"teams_tenant_id_env_var": "tenant_id_env_var", "teams_client_id_env_var": "client_id_env_var", "teams_client_secret_env_var": "secret_env_var", "teams_refresh_token_env_var": "refresh_token_env_var", "teams_state_key": "state_key"})
        if not self.triggers:
            raise ValueError(f"TeamsRunRequestSensorComponent {self.sensor_name!r}: triggers must be non-empty.")
        if self.default_status.upper() not in ("RUNNING", "STOPPED"):
            raise ValueError(f"TeamsRunRequestSensorComponent {self.sensor_name!r}: default_status must be 'RUNNING' or 'STOPPED'.")

        discovered_keys, sibling_defs = _discover_sibling_assets(context)
        owners_by_key = _owners_by_key(sibling_defs)

        resolved_triggers: List[Dict[str, Any]] = []
        all_asset_keys: List[str] = []
        for t in self.triggers:
            phrases = t.phrases if self.case_sensitive_phrases else [p.lower() for p in t.phrases]
            if t.asset_selection is not None:
                keys = _resolve_selection(t.asset_selection, discovered_keys, sibling_defs)
                if not keys:
                    raise ValueError(
                        f"TeamsRunRequestSensorComponent {self.sensor_name!r}: trigger {t.phrases!r}'s "
                        f"asset_selection {t.asset_selection!r} matched no assets (discovered "
                        f"{len(discovered_keys)} sibling asset(s))."
                    )
                all_asset_keys.extend(keys)
                resolved_triggers.append({
                    "phrases": phrases,
                    "mode": "asset",
                    "keys": keys,
                    "owner_sets": [set(owners_by_key.get(k, [])) for k in keys],
                    "label": t.asset_selection if isinstance(t.asset_selection, str) else "/".join(keys),
                })
            else:
                resolved_triggers.append({
                    "phrases": phrases,
                    "mode": "job",
                    "job_name": t.job_name,
                    "owner_sets": [set(t.owners or [])],
                    "label": t.job_name,
                })

        sensor_name = self.sensor_name
        team_id = self.teams_team_id
        channel_id = self.teams_channel_id
        tenant_env, client_env, secret_env, refresh_env = (
            self.teams_tenant_id_env_var, self.teams_client_id_env_var,
            self.teams_client_secret_env_var, self.teams_refresh_token_env_var,
        )
        oauth_state_dir, teams_state_key = self.oauth_state_dir, self.teams_state_key
        require_owner_authorization = self.require_owner_authorization
        resolve_requester_email = self.resolve_requester_email
        require_all_owners = self.require_all_owners
        case_sensitive = self.case_sensitive_phrases
        match_dagster_links = self.match_dagster_links
        messages_per_poll = self.messages_per_poll
        max_pages_per_poll = self.max_pages_per_poll
        process_backlog_on_first_run = self.process_backlog_on_first_run
        post_acknowledgement = self.post_acknowledgement
        on_unauthorized = self.on_unauthorized
        ack_template = self.ack_message_template
        unauthorized_template = self.unauthorized_message_template
        skip_in_branch_deployments = self.skip_in_branch_deployments
        default_status = dg.DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else dg.DefaultSensorStatus.STOPPED
        sensor_asset_selection = [dg.AssetKey(k.split("/")) for k in sorted(set(all_asset_keys))] or None

        def _match_trigger_or_link(text_lower: str, link_text: str) -> "tuple[Optional[Dict[str, Any]], str]":
            for tr in resolved_triggers:
                if any(p in text_lower for p in tr["phrases"]):
                    return tr, next(p for p in tr["phrases"] if p in text_lower)
            if match_dagster_links:
                targets = _extract_dagster_link_targets(link_text)
                if targets:
                    for tr in resolved_triggers:
                        for kind, ident in targets:
                            if (tr["mode"] == "asset" and kind == "asset" and ident in tr["keys"]) or (
                                tr["mode"] == "job" and kind == "job" and ident == tr["job_name"]
                            ):
                                return tr, f"(linked: {ident})"
            return None, ""

        def _is_authorized(tr: Dict[str, Any], sender_id: str, teams, email_cache: Dict[str, Optional[str]]) -> bool:
            identity = {sender_id.lower()} if sender_id else set()
            if resolve_requester_email and sender_id:
                if sender_id not in email_cache:
                    email_cache[sender_id] = teams.user_email(sender_id)
                email = email_cache[sender_id]
                if email:
                    identity.add(email.lower())
            owner_sets = tr["owner_sets"]
            checks = (identity & {o.lower() for o in s} for s in owner_sets)
            return all(checks) if require_all_owners else any(checks)

        def sensor_fn(context: dg.SensorEvaluationContext):
            if teams_state_key:
                context.instance  # opens Dagster's storage in this thread: the sign-in is kept there
            if skip_in_branch_deployments and os.environ.get("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT") == "1":
                return dg.SkipReason("branch deployment -- skipping (skip_in_branch_deployments=True)")
            fs = _StateFS(oauth_state_dir) if oauth_state_dir else None
            try:
                teams = _teams(tenant_env, client_env, secret_env, refresh_env, fs, longest_wait=2, state_key=teams_state_key)
            except Exception as e:  # noqa: BLE001 -- surfaced as a skip, not a sensor crash
                return dg.SkipReason(f"Teams auth failed: {e}")

            if not context.cursor:
                if not process_backlog_on_first_run:
                    return dg.SensorResult(cursor=_now_iso(), skip_reason="First tick: seeding cursor to now (process_backlog_on_first_run=false) -- no channel history processed.")
                last_ts = "1970-01-01T00:00:00.0000000Z"
            else:
                last_ts = context.cursor

            try:
                messages = teams.read_channel(team_id, channel_id, messages_per_poll, max_pages_per_poll)
            except Exception as e:  # noqa: BLE001
                return dg.SkipReason(f"Teams list-messages failed: {e}")

            if not messages:
                return dg.SkipReason("No channel messages returned.")

            new_cursor = max([m.get("createdDateTime", "") for m in messages] + [last_ts])
            candidates = sorted(
                (m for m in messages if m.get("createdDateTime", "") > last_ts and (m.get("from") or {}).get("user")),
                key=lambda m: m["createdDateTime"],
            )
            if not candidates:
                return dg.SensorResult(cursor=new_cursor, skip_reason="No new channel messages since last poll.")

            run_requests: List[dg.RunRequest] = []
            notes: List[str] = []
            email_cache: Dict[str, Optional[str]] = {}

            for m in candidates:
                raw_body = (m.get("body") or {}).get("content") or ""
                text = _strip_html(raw_body)
                haystack = text if case_sensitive else text.lower()
                tr, phrase = _match_trigger_or_link(haystack, raw_body)
                if tr is None:
                    continue

                sender = (m.get("from") or {}).get("user") or {}
                sender_id = sender.get("id") or ""

                if require_owner_authorization and not _is_authorized(tr, sender_id, teams, email_cache):
                    notes.append(f"message {m.get('id')}: sender {sender_id or '?'} is not an authorized owner of {tr['label']!r} -- skipped.")
                    if post_acknowledgement and on_unauthorized == "reply":
                        try:
                            teams.reply(team_id, channel_id, m["id"], _render_template(
                                unauthorized_template, target=tr["label"], requester=email_cache.get(sender_id) or sender_id, phrase=phrase,
                            ))
                        except Exception as e:  # noqa: BLE001 -- a failed courtesy reply must never block the gate
                            notes.append(f"message {m.get('id')}: unauthorized-reply post failed: {e}")
                    continue

                run_key = f"{sensor_name}:{m.get('id')}"
                if tr["mode"] == "job":
                    run_requests.append(dg.RunRequest(run_key=run_key, job_name=tr["job_name"]))
                else:
                    run_requests.append(dg.RunRequest(run_key=run_key, asset_selection=[dg.AssetKey(k.split("/")) for k in tr["keys"]]))

                if post_acknowledgement:
                    try:
                        teams.reply(team_id, channel_id, m["id"], _render_template(
                            ack_template, target=tr["label"], requester=email_cache.get(sender_id) or sender_id, phrase=phrase,
                        ))
                    except Exception as e:  # noqa: BLE001 -- a failed courtesy reply must never block the launch
                        notes.append(f"message {m.get('id')}: ack-reply post failed: {e}")

            for n in notes:
                context.log.info(n)

            if not run_requests:
                return dg.SensorResult(cursor=new_cursor, skip_reason="; ".join(notes) or "No authorized matches this poll.")
            return dg.SensorResult(run_requests=run_requests, cursor=new_cursor)

        # The sensor must declare what its RunRequests target, or Dagster refuses them at tick time
        # ("RunRequest for a sensor lacking a specified target"). Asset triggers -> asset_selection;
        # job triggers -> job_name, which Dagster allows for a single job only.
        trigger_job_names = sorted({tr["job_name"] for tr in resolved_triggers if tr["mode"] == "job"})
        sensor_target: Dict[str, Any] = {"asset_selection": sensor_asset_selection}
        if trigger_job_names and sensor_asset_selection is None and len(trigger_job_names) == 1:
            sensor_target = {"job_name": trigger_job_names[0]}
        elif trigger_job_names:
            import logging as _logging

            _logging.getLogger(__name__).warning(
                f"TeamsRunRequestSensorComponent {sensor_name!r}: job triggers {trigger_job_names} cannot be targeted by name "
                "alongside asset triggers or another job (Dagster sensors accept one job_name); those "
                "RunRequests will not launch the named job. Use one sensor per job, or asset_selection triggers."
            )

        sensor = dg.sensor(
            name=sensor_name,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=default_status,
            **sensor_target,
        )(sensor_fn)

        return dg.Definitions(sensors=[sensor])

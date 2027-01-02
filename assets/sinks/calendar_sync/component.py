"""Calendar Sync Component.

Keeps Google calendars in step: what is on one shows up on the others, so nobody books over it. By default a copy only says
"Busy". Each calendar is reached with its own sign-in, so a personal and a work account can be used together.

What it never does: change or remove an event it didn't make itself, copy a copy (so two calendars can be copied both ways),
invite or email anyone, or remove anything when a calendar couldn't be read.
"""
import hashlib
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from pydantic import Field, model_validator


# BEGIN hosted mcp oauth (inlined per component; keep copies identical — see tests/test_hosted_mcp_oauth_drift.py)
try:
    import fcntl as _hmo_fcntl  # noqa: E402,F401
except ImportError:  # Windows has no fcntl: the same blocking flock() on one byte of the lock file, through msvcrt
    import msvcrt as _hmo_msvcrt  # noqa: E402

    class _hmo_fcntl:  # noqa: N801
        LOCK_EX, LOCK_UN = 2, 8

        @staticmethod
        def flock(fd, op):
            _hmo_os.lseek(fd, 0, 0)
            if op == _hmo_fcntl.LOCK_UN:
                _hmo_msvcrt.locking(fd, _hmo_msvcrt.LK_UNLCK, 1)
                return
            while True:  # LK_LOCK gives up after about 10 s; keep waiting, as flock(LOCK_EX) does
                try:
                    _hmo_msvcrt.locking(fd, _hmo_msvcrt.LK_LOCK, 1)
                    return
                except OSError:
                    pass
import json as _hmo_json  # noqa: E402,F401
import os as _hmo_os  # noqa: E402,F401
import re as _hmo_re  # noqa: E402,F401
import threading as _hmo_threading  # noqa: E402,F401
import time as _hmo_time  # noqa: E402,F401

_HTTP_429_RE = _hmo_re.compile(r"\b429\b")
_SOFT_RATE_LIMIT_RE = _hmo_re.compile(r"rate limit|too many requests|retry.{0,15}after", _hmo_re.IGNORECASE)


class HostedMcpAuthError(Exception):
    """Sign-in is missing or the refresh token was rejected -- surfaced distinctly from a
    generic network/API error so a caller can give an actionable 'sign in again' message."""


class HostedMcpRateLimited(Exception):
    """A rate-limit signal (real HTTP 429, or a soft text match -- see _SOFT_RATE_LIMIT_RE)
    persisted past max_retries."""

    def __init__(self, detail: str):
        self.detail = detail
        super().__init__(f"MCP server rate limit exceeded max_retries ({detail})")


def _hmo_tokens_path(oauth_dir: str) -> str:
    return _hmo_os.path.join(_hmo_os.path.expanduser(oauth_dir), "tokens.json")


def _hmo_client_info_path(oauth_dir: str) -> str:
    return _hmo_os.path.join(_hmo_os.path.expanduser(oauth_dir), "client_info.json")


def _hmo_read_json(path: str):
    if not _hmo_os.path.isfile(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        return _hmo_json.load(f)


def _hmo_atomic_write(path: str, data) -> None:
    """Atomic, 0600-permissioned write. No locking here -- callers that need a read-modify-write
    critical section (see _hmo_get_access_token) take the lock themselves and call this directly,
    to avoid a self-deadlock from acquiring the same flock twice in one process."""
    _hmo_os.makedirs(_hmo_os.path.dirname(path) or ".", exist_ok=True)
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        _hmo_json.dump(data, f)
    _hmo_os.chmod(tmp_path, 0o600)
    _hmo_os.replace(tmp_path, path)


def _hmo_write_tokens(oauth_dir: str, data) -> None:
    """Locked single-shot write -- used by the sign-in CLI after the initial PKCE exchange."""
    lock_path = _hmo_tokens_path(oauth_dir) + ".lock"
    lock_fd = _hmo_os.open(lock_path, _hmo_os.O_CREAT | _hmo_os.O_RDWR, 0o600)
    try:
        _hmo_fcntl.flock(lock_fd, _hmo_fcntl.LOCK_EX)
        _hmo_atomic_write(_hmo_tokens_path(oauth_dir), data)
    finally:
        _hmo_fcntl.flock(lock_fd, _hmo_fcntl.LOCK_UN)
        _hmo_os.close(lock_fd)


def _hmo_get_access_token(oauth_dir: str, token_endpoint: str) -> str:
    """Returns a live access token, refreshing under a file lock (re-checking after acquiring
    it, in case a concurrent process already refreshed while this one waited) when the cached
    one is expired or about to expire. Persists the NEW refresh token if the server rotates it."""
    import requests

    tokens = _hmo_read_json(_hmo_tokens_path(oauth_dir))
    if not tokens:
        raise HostedMcpAuthError(
            f"No tokens found under oauth_dir={oauth_dir!r}. Sign in first: python -m "
            "dagster_community_components.resources.mcp_oauth_login --url <mcp url> --oauth-dir "
            + repr(oauth_dir)
        )
    if tokens.get("expires_at", 0) > _hmo_time.time() + 60:
        return tokens["access_token"]

    client_info = _hmo_read_json(_hmo_client_info_path(oauth_dir))
    if not client_info:
        raise HostedMcpAuthError(f"No client_info found under oauth_dir={oauth_dir!r}. Sign in again.")

    lock_path = _hmo_tokens_path(oauth_dir) + ".lock"
    lock_fd = _hmo_os.open(lock_path, _hmo_os.O_CREAT | _hmo_os.O_RDWR, 0o600)
    try:
        _hmo_fcntl.flock(lock_fd, _hmo_fcntl.LOCK_EX)
        tokens = _hmo_read_json(_hmo_tokens_path(oauth_dir)) or tokens
        if tokens.get("expires_at", 0) > _hmo_time.time() + 60:
            return tokens["access_token"]
        resp = requests.post(
            token_endpoint,
            data={
                "grant_type": "refresh_token",
                "refresh_token": tokens["refresh_token"],
                "client_id": client_info["client_id"],
                "client_secret": client_info.get("client_secret") or "",
            },
            headers={"Accept": "application/json", "Content-Type": "application/x-www-form-urlencoded"},
            timeout=30,
        )
        if resp.status_code in (400, 401):
            raise HostedMcpAuthError(
                f"Refresh token was rejected (HTTP {resp.status_code}). Sign in again: python -m "
                f"dagster_community_components.resources.mcp_oauth_login --url <mcp url> "
                f"--oauth-dir {oauth_dir!r}"
            )
        resp.raise_for_status()
        data = resp.json()
        new_tokens = {
            "access_token": data["access_token"],
            "refresh_token": data.get("refresh_token") or tokens["refresh_token"],
            "expires_at": _hmo_time.time() + data.get("expires_in", 3600),
        }
        _hmo_atomic_write(_hmo_tokens_path(oauth_dir), new_tokens)
        return new_tokens["access_token"]
    finally:
        _hmo_fcntl.flock(lock_fd, _hmo_fcntl.LOCK_UN)
        _hmo_os.close(lock_fd)


class HostedMcpRateLimiter:
    """ONE instance shared by every worker -- a per-worker sleep still exceeds a server's real
    aggregate limit when several workers each pace independently."""

    def __init__(self, max_requests_per_second: float):
        self._interval = 1.0 / max(float(max_requests_per_second), 0.01)
        self._lock = _hmo_threading.Lock()
        self._next_allowed = 0.0

    def acquire(self) -> None:
        with self._lock:
            now = _hmo_time.time()
            wait = self._next_allowed - now
            if wait > 0:
                _hmo_time.sleep(wait)
                now = _hmo_time.time()
            self._next_allowed = now + self._interval


async def _hmo_open_mcp_session(stack, mcp_url: str, access_token: str):
    """Streamable-HTTP MCP client with a bearer token. Works on mcp 1.x and 2.x -- mcp 2.x moved
    header support onto an httpx-like client object instead of a `headers=` kwarg (same shim
    this repo's mcp_server_resource/agentic_pipeline components already use for their own
    streamable-HTTP connections, duplicated here per this repo's self-contained-component
    convention rather than cross-importing)."""
    headers = {"Authorization": f"Bearer {access_token}"}
    from mcp import ClientSession
    try:
        from mcp.client.streamable_http import streamable_http_client
        from mcp.shared._httpx_utils import create_mcp_http_client
        http_client = await stack.enter_async_context(create_mcp_http_client(headers=headers))
        streams = await stack.enter_async_context(streamable_http_client(mcp_url, http_client=http_client))
    except ImportError:
        from mcp.client.streamable_http import streamablehttp_client
        streams = await stack.enter_async_context(streamablehttp_client(mcp_url, headers=headers))
    read, write = streams[0], streams[1]
    session = await stack.enter_async_context(ClientSession(read, write))
    await session.initialize()
    return session


async def _hmo_call_tool_async(mcp_url: str, oauth_dir: str, token_endpoint: str, tool_name: str, arguments: Optional[Dict[str, Any]], timeout_seconds: float = 60.0) -> str:
    import anyio
    from contextlib import AsyncExitStack

    access_token = _hmo_get_access_token(oauth_dir, token_endpoint)
    async with AsyncExitStack() as stack:
        session = await _hmo_open_mcp_session(stack, mcp_url, access_token)
        with anyio.fail_after(timeout_seconds):
            result = await session.call_tool(tool_name, arguments or {})
        parts = [getattr(item, "text", None) for item in (result.content or [])]
        return "\n".join(p for p in parts if p)


async def _hmo_list_tools_async(mcp_url: str, oauth_dir: str, token_endpoint: str, timeout_seconds: float = 60.0) -> List[str]:
    import anyio
    from contextlib import AsyncExitStack

    access_token = _hmo_get_access_token(oauth_dir, token_endpoint)
    async with AsyncExitStack() as stack:
        session = await _hmo_open_mcp_session(stack, mcp_url, access_token)
        with anyio.fail_after(timeout_seconds):
            result = await session.list_tools()
        return [t.name for t in result.tools]


def _hmo_run_coro(coro):
    """asyncio.run(coro), unless this thread already runs an event loop -- mcp 1.x's FastMCP calls a sync tool
    function on its own loop, where asyncio.run() raises -- then on a worker thread with a loop of its own."""
    import asyncio
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    import concurrent.futures
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


def _hmo_call_tool(
    mcp_url: str, oauth_dir: str, token_endpoint: str, tool_name: str, arguments: Optional[Dict[str, Any]],
    rate_limiter: "HostedMcpRateLimiter", max_retries: int = 5, on_rate_limit=None, timeout_seconds: float = 60.0,
    soft_rate_limit_pattern: Optional[str] = None,
) -> str:
    """Sync entry point used by every caller: enforces `rate_limiter`, retries on a real HTTP 429
    (surfaced by the underlying transport as an exception) or a soft text-based rate-limit signal
    (configurable via soft_rate_limit_pattern -- different servers phrase this differently;
    Notion's own hosted server is the confirmed example of text-only, never-429 signaling, see
    notion_mcp_documents), and on other transient errors, up to max_retries."""
    import asyncio

    pattern = _hmo_re.compile(soft_rate_limit_pattern, _hmo_re.IGNORECASE) if soft_rate_limit_pattern else _SOFT_RATE_LIMIT_RE
    attempt = 0
    while True:
        rate_limiter.acquire()
        try:
            text = _hmo_run_coro(_hmo_call_tool_async(mcp_url, oauth_dir, token_endpoint, tool_name, arguments, timeout_seconds))
        except HostedMcpAuthError:
            raise
        except Exception as e:
            is_rate_limit = bool(_HTTP_429_RE.search(str(e)))
            attempt += 1
            if is_rate_limit:
                if on_rate_limit:
                    on_rate_limit(str(e))
                if attempt > max_retries:
                    raise HostedMcpRateLimited(str(e))
                _hmo_time.sleep(min(2 ** attempt, 30))
                continue
            if attempt > max_retries:
                raise RuntimeError(f"MCP tool {tool_name!r} failed after {max_retries} retries: {e}") from e
            _hmo_time.sleep(min(2 ** attempt, 30))
            continue
        if pattern.search(text or ""):
            attempt += 1
            if on_rate_limit:
                on_rate_limit(text)
            if attempt > max_retries:
                raise HostedMcpRateLimited(text)
            _hmo_time.sleep(min(2 ** attempt, 30))
            continue
        return text
# END hosted mcp oauth


# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization

_API = "https://www.googleapis.com/calendar/v3/calendars/"
_TOKENS = "https://oauth2.googleapis.com/token"
_SCOPE = "https://www.googleapis.com/auth/calendar.events"
# What a copy carries, so that it is recognised as one: by this sync, and by any other.
_BY, _FROM, _AS = "calendar_sync", "calendar_sync_from", "calendar_sync_as"
_NOT_MEETINGS = {"workingLocation", "birthday"}


class CalendarError(Exception):
    pass


def _of(event: Dict[str, Any], name: str) -> Optional[str]:
    return ((event.get("extendedProperties") or {}).get("private") or {}).get(name)


def _when(event: Dict[str, Any]) -> Tuple[str, str]:
    """Start and end in one way of writing, whichever timezone a calendar gives them in."""
    def one(at: Dict[str, Any]) -> str:
        if at.get("date"):
            return at["date"]
        return datetime.fromisoformat(at["dateTime"].replace("Z", "+00:00")).astimezone(timezone.utc).isoformat()
    return one(event["start"]), one(event["end"])


def _at(at: Dict[str, Any]) -> Dict[str, Any]:
    return {k: at[k] for k in ("date", "dateTime", "timeZone") if at.get(k)}


def _copy_id(sync: str, source: str, event_id: str) -> str:
    """The same event always gets the same id, so a run that is repeated can't add it twice. Google takes 0-9 and a-v."""
    return hashlib.sha256(f"{sync}|{source}|{event_id}".encode("utf-8")).hexdigest()


def _worth_copying(event: Dict[str, Any], *, all_day: bool, free: bool) -> bool:
    if event.get("status") == "cancelled" or _of(event, _BY) or event.get("eventType") in _NOT_MEETINGS:
        return False
    if not (event.get("start") and event.get("end")) or (event["start"].get("date") and not all_day):
        return False
    if event.get("transparency") == "transparent" and not free:
        return False
    return not any(a.get("self") and a.get("responseStatus") == "declined" for a in event.get("attendees") or [])


def _copy_of(event: Dict[str, Any], *, sync: str, source: str, show: str, title: str) -> Dict[str, Any]:
    copy: Dict[str, Any] = {
        "summary": title if show == "busy" else event.get("summary") or title,
        "start": _at(event["start"]), "end": _at(event["end"]), "status": "confirmed",
        "transparency": event.get("transparency") or "opaque", "reminders": {"useDefault": False}, "visibility": "private",
    }
    if show == "details":
        copy.update({k: event[k] for k in ("description", "location") if event.get(k)})
    looks = hashlib.sha256(repr([copy.get(k) for k in ("summary", "description", "location", "transparency")] + [_when(event)]).encode("utf-8")).hexdigest()[:16]
    copy["extendedProperties"] = {"private": {_BY: sync, _FROM: source, _AS: looks}}
    return copy


def plan(events: Dict[str, List[Dict[str, Any]]], targets: List[str], *, sync: str, show: str, title: str, all_day: bool, free: bool) -> Dict[str, Dict[str, Any]]:
    """What to add, change and remove on each calendar. `events` holds what is on every calendar, copies included."""
    todo: Dict[str, Dict[str, Any]] = {}
    for target in targets:
        here = events[target]
        mine = {e["id"]: e for e in here if _of(e, _BY) == sync}
        # Someone invited on both accounts has the meeting on both already.
        invited = {(e.get("iCalUID"), _when(e)) for e in here if not _of(e, _BY) and e.get("start") and e.get("end")}
        want: Dict[str, Dict[str, Any]] = {}
        for source, theirs in events.items():
            if source == target:
                continue
            for event in theirs:
                if _worth_copying(event, all_day=all_day, free=free) and (event.get("iCalUID"), _when(event)) not in invited:
                    want[_copy_id(sync, source, event["id"])] = _copy_of(event, sync=sync, source=source, show=show, title=title)
        todo[target] = {
            "add": {i: c for i, c in want.items() if i not in mine},
            "change": {i: c for i, c in want.items() if i in mine and (_of(mine[i], _AS) != _of(c, _AS) or _when(mine[i]) != _when(c))},
            "remove": [i for i in mine if i not in want],
        }
    return todo


class _Calendar:
    def __init__(self, name: str, calendar_id: str, token):
        self.name, self.calendar_id, self._token = name, calendar_id, token

    def call(self, method: str, path: str = "", *, params: Optional[Dict[str, Any]] = None, body: Optional[Dict[str, Any]] = None, fine: Tuple[int, ...] = ()):
        import requests
        from urllib.parse import quote

        for attempt in range(6):
            answer = requests.request(method, f"{_API}{quote(self.calendar_id, safe='')}/events{path}", params=params, json=body,
                                      headers={"Authorization": f"Bearer {self._token()}"}, timeout=60)
            slow_down = answer.status_code == 429 or answer.status_code >= 500 or (answer.status_code == 403 and "ateLimitExceeded" in answer.text)
            if not slow_down or attempt == 5:
                break
            _hmo_time.sleep(2 ** attempt)
        if answer.status_code < 300 or answer.status_code in fine:
            return answer
        if answer.status_code == 401:
            raise CalendarError(f"Google no longer accepts the sign-in of {self.name}. Sign in to it again.")
        if answer.status_code == 403 and "insufficient" in answer.text.lower():
            raise CalendarError(f"The sign-in of {self.name} may only look at the calendar. Sign in to it again, and let it make changes too.")
        if answer.status_code == 403 and ("accessNotConfigured" in answer.text or "SERVICE_DISABLED" in answer.text):
            raise CalendarError(f"The Google Calendar API is off in the Google Cloud project that {self.name} signs in with. Turn it on there, then run this again.")
        if answer.status_code == 404 and method == "GET":
            raise CalendarError(f"{self.name} has no calendar {self.calendar_id!r}, or it isn't shared with that account.")
        raise CalendarError(f"Google Calendar said no for {self.name} ({answer.status_code}): {answer.text[:300]}")

    def events(self, since: datetime, until: datetime) -> List[Dict[str, Any]]:
        found: List[Dict[str, Any]] = []
        params: Dict[str, Any] = {"singleEvents": "true", "timeMin": since.isoformat(), "timeMax": until.isoformat(), "maxResults": 2500}
        while True:
            page = self.call("GET", params=params).json()
            found += page.get("items") or []
            if not page.get("nextPageToken"):
                return found
            params["pageToken"] = page["nextPageToken"]

    def write(self, copy_id: str, copy: Dict[str, Any], new: bool) -> None:
        quiet = {"sendUpdates": "none"}
        # 409: it was there before and removed. Google keeps the id, and writing to it brings it back.
        if new and self.call("POST", params=quiet, body={"id": copy_id, **copy}, fine=(409,)).status_code != 409:
            return
        self.call("PUT", f"/{copy_id}", params=quiet, body=copy)

    def remove(self, copy_id: str) -> None:
        self.call("DELETE", f"/{copy_id}", params={"sendUpdates": "none"}, fine=(404, 410))


def _token_from_connection(name: str, resource: Any):
    env = getattr(resource, "env", None) or {}
    if env.get("HOSTED_MCP_PROBLEM"):
        raise CalendarError(env["HOSTED_MCP_PROBLEM"])
    if env.get("HOSTED_MCP_ACCESS_TOKEN"):
        return lambda: env["HOSTED_MCP_ACCESS_TOKEN"]
    if env.get("HOSTED_MCP_OAUTH_DIR"):
        return lambda: _hmo_get_access_token(env["HOSTED_MCP_OAUTH_DIR"], _TOKENS)
    raise CalendarError(f"{name} isn't a Google sign-in. Use a hosted_mcp_server that is signed in to Google Calendar.")


def _token_from_key_file(path: str):
    from google.auth.transport.requests import Request
    from google.oauth2 import service_account

    key = service_account.Credentials.from_service_account_file(os.path.expanduser(path), scopes=[_SCOPE])

    def token() -> str:
        if not key.valid:
            key.refresh(Request())
        return key.token
    return token


class CalendarSyncComponent(dg.Component, dg.Model, dg.Resolvable):
    """Keep several Google calendars in step, each with its own sign-in. Copies say only "Busy" unless you choose otherwise."""

    asset_name: str = Field(description="Asset key, with / between its parts. It also marks the copies as this sync's: under another name, it leaves the copies made before.")
    connections: List[str] = Field(description="The calendars to keep in step, two or more: the names (resource_key) of this project's Google Calendar sign-ins (hosted_mcp_server), one for each account.")
    calendar_ids: Optional[Dict[str, str]] = Field(default=None, description="Which calendar of an account, as its name in connections and the calendar's ID. Empty is each account's main calendar.")
    key_files: Optional[Dict[str, str]] = Field(default=None, description="Instead of a sign-in: a name in connections, and the path of a Google service account key file. Share the calendar with that account, and give the calendar in calendar_ids.")
    copy_into: Optional[List[str]] = Field(default=None, description="Only put copies on these, by their name in connections. Empty puts them on all, so every calendar shows what is on the others.")
    show: Literal["busy", "title", "details"] = Field(default="busy", description="What a copy tells: 'busy' only that the time is taken, 'title' the event's title, 'details' also its description and place. Never who was invited.")
    busy_title: str = Field(default="Busy", description="Title of a copy when it only says that the time is taken, or when the event has no title.")
    days_ahead: int = Field(default=30, description="How many days ahead to keep in step, 1 to 365.")
    include_all_day: bool = Field(default=False, description="Copy all-day events too, such as birthdays and holidays that take a whole day.")
    include_free: bool = Field(default=False, description="Copy events that don't take up time (shown as Free) too.")
    demo_mode: bool = Field(default=False, description="Only look: work out what would be added, changed and removed, and change nothing.")
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners: team names (team:analytics) or email addresses.")
    asset_tags: Optional[Dict[str, str]] = Field(default=None, description="Key-value tags applied to the asset in the Dagster catalog.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("connections", "copy_into", "deps", "owners"), tags=("asset_tags",), strs=("calendar_ids", "key_files"))

    @model_validator(mode="after")
    def _makes_sense(self):
        if len(self.connections) < 2 or len(set(self.connections)) != len(self.connections):
            raise ValueError("connections needs two or more different calendars.")
        for field in ("calendar_ids", "key_files", "copy_into"):
            unknown = [n for n in getattr(self, field) or [] if n not in self.connections]
            if unknown:
                raise ValueError(f"{field} names {', '.join(unknown)}, which isn't in connections.")
        no_calendar = [n for n in self.key_files or {} if n not in (self.calendar_ids or {})]
        if no_calendar:
            raise ValueError(f"calendar_ids has to say which calendar {', '.join(no_calendar)} is: a key file has none of its own.")
        if not 1 <= self.days_ahead <= 365:
            raise ValueError("days_ahead has to be from 1 to 365.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Keep Calendars in Step", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        files = self.key_files or {}
        signed_in = [n for n in self.connections if n not in files]

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name), group_name=self.group_name,
            description=self.description or f"Keeps {', '.join(self.connections)} in step.",
            deps=[dg.AssetKey.from_user_string(d) for d in self.deps or []], owners=self.owners, tags=self.asset_tags,
            kinds={"google", "calendar"}, required_resource_keys=set(signed_in),
        )
        def _sync(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            calendars = {}
            for name in self.connections:
                token = _token_from_key_file(files[name]) if name in files else _token_from_connection(name, getattr(context.resources, name))
                calendars[name] = _Calendar(name, (self.calendar_ids or {}).get(name, "primary"), token)
            now = datetime.now(timezone.utc).replace(microsecond=0)
            # All of them are read before anything is written: one that can't be read must not look like an empty one.
            events = {name: c.events(now, now + timedelta(days=self.days_ahead)) for name, c in calendars.items()}
            todo = plan(events, self.copy_into or self.connections, sync=self.asset_name, show=self.show, title=self.busy_title, all_day=self.include_all_day, free=self.include_free)
            rows = []
            for name, do in todo.items():
                rows.append({"calendar": name, "events": sum(not _of(e, _BY) for e in events[name]), "added": len(do["add"]), "changed": len(do["change"]), "removed": len(do["remove"])})
                context.log.info("%s: %d to add, %d to change, %d to remove%s", name, len(do["add"]), len(do["change"]), len(do["remove"]), " (only looking)" if self.demo_mode else "")
                if self.demo_mode:
                    continue
                for copy_id, copy in do["add"].items():
                    calendars[name].write(copy_id, copy, new=True)
                for copy_id, copy in do["change"].items():
                    calendars[name].write(copy_id, copy, new=False)
                for copy_id in do["remove"]:
                    calendars[name].remove(copy_id)
            table = "\n".join(["| Calendar | Its own events | Added | Changed | Removed |", "|---|---|---|---|---|"] + [f"| {r['calendar']} | {r['events']} | {r['added']} | {r['changed']} | {r['removed']} |" for r in rows])
            return dg.MaterializeResult(metadata={
                "what_changed": dg.MetadataValue.md(table), "only_looked": self.demo_mode, "days_ahead": self.days_ahead,
                **{k: sum(r[k] for r in rows) for k in ("added", "changed", "removed")},
            })

        return dg.Definitions(assets=[_sync])

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""

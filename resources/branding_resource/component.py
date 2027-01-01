"""Branding: colors, logo, font and templates, set up once and shared by everything the project sends or shows.

With `git_url` the branding follows a repository: `dagster dev` and `dg utils refresh-defs-state` (run it when you deploy) fetch
the newest settings and files. When the repository can't be reached, the last copy that was fetched is used, and before there is
one, the settings and files in the project itself. `file_links` does the same for single files that live in Notion, in Google Drive
or on the web."""
import base64
import hashlib
import io
import ipaddress
import json
import logging
import os
import re
import shutil
import socket
import subprocess
import tempfile
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, unquote, urlencode, urljoin, urlparse

import dagster as dg
import yaml
from pydantic import Field, PrivateAttr, field_validator

try:
    from dagster.components.component.state_backed_component import StateBackedComponent
    from dagster.components.utils.defs_state import DefsStateConfig, DefsStateConfigArgs
    from dagster.components.utils.project_paths import get_local_state_dir
except ImportError:  # an older Dagster: the copy in the project is the one that counts
    StateBackedComponent, get_local_state_dir = dg.Component, None

_log = logging.getLogger(__name__)


class BrandingResource(dg.ConfigurableResource):
    """What the branding says, for your own assets too: context.resources.branding.accent_color."""

    company_name: Optional[str] = None
    accent_color: Optional[str] = None
    chart_colors: Optional[List[str]] = None
    logo_path: Optional[str] = None
    logo_url: Optional[str] = None
    font_family: Optional[str] = None
    font_files: Optional[List[str]] = None
    footer: Optional[str] = None
    pptx_template_path: Optional[str] = None
    pptx_templates: Optional[Dict[str, str]] = None
    pictures: Optional[Dict[str, str]] = None
    docx_template_path: Optional[str] = None
    docx_templates: Optional[Dict[str, str]] = None
    xlsx_templates: Optional[Dict[str, str]] = None
    letterhead_path: Optional[str] = None
    letterhead_top: Optional[float] = None
    letterhead_bottom: Optional[float] = None


_FILE, _LIST, _NAMED = "file", "list", "named"
_FILES = {"logo_path": _FILE, "pptx_template_path": _FILE, "docx_template_path": _FILE, "letterhead_path": _FILE, "font_files": _LIST,
          "pptx_templates": _NAMED, "pictures": _NAMED, "docx_templates": _NAMED, "xlsx_templates": _NAMED}


def _git(*args, token=None, timeout=120):
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    if token:  # in the environment, where a list of running programs doesn't show it
        login = base64.b64encode(f"x-access-token:{token}".encode()).decode()
        env.update(GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="http.extraHeader", GIT_CONFIG_VALUE_0=f"Authorization: Basic {login}")
    done = subprocess.run(["git", *args], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout, env=env)
    if done.returncode:
        raise ValueError(re.sub(r"//[^/@\s]+@", "//", done.stderr.strip())[-300:] or "git didn't work")
    return done.stdout.strip()


# A file behind a link: a file Notion keeps or links to, a Google file anybody with the link can open, or a file on the web.

_LARGEST = 40_000_000
_GOOGLE = {"presentation": "presentation/d/{}/export/pptx", "document": "document/d/{}/export?format=docx", "spreadsheets": "spreadsheets/d/{}/export?format=xlsx"}
_MADE = "application/vnd.openxmlformats-officedocument."
_AS = {"presentation": _MADE + "presentationml.presentation", "document": _MADE + "wordprocessingml.document", "spreadsheets": _MADE + "spreadsheetml.sheet"}
_DRIVE = "https://www.googleapis.com/drive/v3/files/"
_OFFICE = {".pptx": "ppt/", ".potx": "ppt/", ".docx": "word/", ".dotx": "word/", ".xlsx": "xl/", ".xltx": "xl/"}


def _is_notion(link):
    return bool(re.fullmatch(r"(.+\.)?notion\.(so|com|site)", urlparse(link).hostname or ""))


def _notion_place(link):
    """(the id of a block or row, its property, the name of the file there) of a Notion link, or None."""
    at = urlparse(link)
    if not _is_notion(link):
        return None
    found = re.search(r"([0-9a-f]{32})$", at.path.replace("-", "").rstrip("/").lower())
    if not found:
        raise ValueError("that Notion link names no page or block")
    asked = parse_qs(at.query)
    return found[1], asked.get("property", [""])[0], asked.get("name", [""])[0]


def _notion_file(place, token):
    """The address a file or link in Notion has right now: Notion gives its own files a new one every hour."""
    import requests

    block, prop, name = place
    for wait in (1, 3, 0):
        answer = requests.get(f"https://api.notion.com/v1/{'pages' if prop else 'blocks'}/{block}", timeout=30,
                              headers={"Authorization": f"Bearer {token}", "Notion-Version": "2025-09-03"})
        if answer.status_code != 429 or not wait:
            break
        time.sleep(wait)
    if answer.status_code >= 400:
        raise ValueError({401: "Notion turned down the key", 403: "the Notion connection can't see it", 404: "it is gone, or the Notion connection can't see it"}.get(answer.status_code, f"Notion answered {answer.status_code}"))
    what = answer.json()
    what = (what.get("properties") or {}).get(prop) or {} if prop else what
    kind = what.get("type") or ""
    value = what.get(kind)
    there = []  # (what it is called, its address)

    def add(file):
        url = (file.get(file.get("type") or "") or {}).get("url") or ""
        there.append((file.get("name") or unquote(Path(urlparse(url).path).name), url))

    if kind == "url":
        there.append(("", value))
    elif kind == "files":
        for file in value or []:
            add(file)
    elif kind in ("image", "file", "pdf"):
        add(value or {})
    elif kind in ("bookmark", "embed", "link_preview"):
        there.append(("", (value or {}).get("url")))
    else:
        cells = (value or {}).get("cells") if isinstance(value, dict) else None
        for texts in cells or [value if isinstance(value, list) else (value or {}).get("rich_text") or []]:
            there += [(t.get("plain_text") or "", t["href"]) for t in texts if t.get("href")]
    there = [(n, u) for n, u in there if u]
    same = [u for n, u in there if n == name] or ([there[0][1]] if len(there) == 1 else [])
    if not same:
        raise ValueError(f"{name or 'the file'} isn't there any more")
    return same[0]


# Notion with a sign-in instead of a key: through Notion's own MCP server, as the person who signed in.

# BEGIN notion mcp oauth (inlined per component; keep copies identical — see tests/test_notion_mcp_oauth_drift.py)
try:
    import fcntl as _nmo_fcntl  # noqa: E402,F401
except ImportError:  # Windows has no fcntl: the same blocking flock() on one byte of the lock file, through msvcrt
    import msvcrt as _nmo_msvcrt  # noqa: E402

    class _nmo_fcntl:  # noqa: N801
        LOCK_EX, LOCK_UN = 2, 8

        @staticmethod
        def flock(fd, op):
            _nmo_os.lseek(fd, 0, 0)
            if op == _nmo_fcntl.LOCK_UN:
                _nmo_msvcrt.locking(fd, _nmo_msvcrt.LK_UNLCK, 1)
                return
            while True:  # LK_LOCK gives up after about 10 s; keep waiting, as flock(LOCK_EX) does
                try:
                    _nmo_msvcrt.locking(fd, _nmo_msvcrt.LK_LOCK, 1)
                    return
                except OSError:
                    pass
import json as _nmo_json  # noqa: E402,F401
import os as _nmo_os  # noqa: E402,F401
import re as _nmo_re  # noqa: E402,F401
import threading as _nmo_threading  # noqa: E402,F401
import time as _nmo_time  # noqa: E402,F401

NOTION_MCP_URL = "https://mcp.notion.com/mcp"
NOTION_MCP_TOKEN_URL = "https://mcp.notion.com/token"
_NOTION_RATE_LIMIT_RE = _nmo_re.compile(
    r"rate limit was reached\.?\s*Wait at least (\d+(?:\.\d+)?) seconds", _nmo_re.IGNORECASE
)


class NotionMcpAuthError(Exception):
    """Sign-in is missing or the refresh token was rejected -- surfaced distinctly from a generic
    network/API error so a caller can give an actionable 'sign in again' message."""


class NotionMcpRateLimited(Exception):
    """Notion's hosted MCP rate-limit text signal (never HTTP 429) persisted past max_retries."""

    def __init__(self, wait_seconds: float):
        self.wait_seconds = wait_seconds
        super().__init__(f"Notion MCP rate limit exceeded max_retries (last asked to wait {wait_seconds}s)")


def _nmo_tokens_path(oauth_dir: str) -> str:
    return _nmo_os.path.join(_nmo_os.path.expanduser(oauth_dir), "tokens.json")


def _nmo_client_info_path(oauth_dir: str) -> str:
    return _nmo_os.path.join(_nmo_os.path.expanduser(oauth_dir), "client_info.json")


def _nmo_read_json(path: str):
    if not _nmo_os.path.isfile(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        return _nmo_json.load(f)


def _nmo_atomic_write(path: str, data) -> None:
    """Atomic, 0600-permissioned write. No locking here -- callers that need a read-modify-write
    critical section (see _nmo_get_access_token) take the lock themselves and call this directly,
    to avoid a self-deadlock from acquiring the same flock twice in one process."""
    _nmo_os.makedirs(_nmo_os.path.dirname(path) or ".", exist_ok=True)
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        _nmo_json.dump(data, f)
    _nmo_os.chmod(tmp_path, 0o600)
    _nmo_os.replace(tmp_path, path)


def _nmo_write_tokens(oauth_dir: str, data) -> None:
    """Locked single-shot write -- used by the sign-in CLI after the initial PKCE exchange."""
    lock_path = _nmo_tokens_path(oauth_dir) + ".lock"
    lock_fd = _nmo_os.open(lock_path, _nmo_os.O_CREAT | _nmo_os.O_RDWR, 0o600)
    try:
        _nmo_fcntl.flock(lock_fd, _nmo_fcntl.LOCK_EX)
        _nmo_atomic_write(_nmo_tokens_path(oauth_dir), data)
    finally:
        _nmo_fcntl.flock(lock_fd, _nmo_fcntl.LOCK_UN)
        _nmo_os.close(lock_fd)


def _nmo_get_access_token(oauth_dir: str) -> str:
    """Returns a live access token, refreshing under a file lock (re-checking after acquiring it,
    in case a concurrent process already refreshed while this one waited) when the cached one is
    expired or about to expire. Persists the NEW refresh token Notion issues on every refresh."""
    import requests

    tokens = _nmo_read_json(_nmo_tokens_path(oauth_dir))
    if not tokens:
        raise NotionMcpAuthError(
            f"No tokens found under oauth_dir={oauth_dir!r}. Sign in first: python -m "
            "dagster_community_components.resources.notion_mcp_login --oauth-dir " + repr(oauth_dir)
        )
    if tokens.get("expires_at", 0) > _nmo_time.time() + 60:
        return tokens["access_token"]

    client_info = _nmo_read_json(_nmo_client_info_path(oauth_dir))
    if not client_info:
        raise NotionMcpAuthError(f"No client_info found under oauth_dir={oauth_dir!r}. Sign in again.")

    lock_path = _nmo_tokens_path(oauth_dir) + ".lock"
    lock_fd = _nmo_os.open(lock_path, _nmo_os.O_CREAT | _nmo_os.O_RDWR, 0o600)
    try:
        _nmo_fcntl.flock(lock_fd, _nmo_fcntl.LOCK_EX)
        tokens = _nmo_read_json(_nmo_tokens_path(oauth_dir)) or tokens
        if tokens.get("expires_at", 0) > _nmo_time.time() + 60:
            return tokens["access_token"]
        resp = requests.post(
            NOTION_MCP_TOKEN_URL,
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
            raise NotionMcpAuthError(
                f"Notion MCP refresh token was rejected (HTTP {resp.status_code}). Sign in again: "
                f"python -m dagster_community_components.resources.notion_mcp_login --oauth-dir {oauth_dir!r}"
            )
        resp.raise_for_status()
        data = resp.json()
        new_tokens = {
            "access_token": data["access_token"],
            "refresh_token": data.get("refresh_token") or tokens["refresh_token"],
            "expires_at": _nmo_time.time() + data.get("expires_in", 8 * 3600),
        }
        _nmo_atomic_write(_nmo_tokens_path(oauth_dir), new_tokens)
        return new_tokens["access_token"]
    finally:
        _nmo_fcntl.flock(lock_fd, _nmo_fcntl.LOCK_UN)
        _nmo_os.close(lock_fd)


class NotionMcpRateLimiter:
    """ONE instance shared by every worker -- a per-worker sleep still exceeds Notion's real
    aggregate limit when several workers each pace independently (a real, previously-hit problem);
    only a single shared gate enforces the combined rate across all of them."""

    def __init__(self, max_requests_per_second: float):
        self._interval = 1.0 / max(float(max_requests_per_second), 0.01)
        self._lock = _nmo_threading.Lock()
        self._next_allowed = 0.0

    def acquire(self) -> None:
        with self._lock:
            now = _nmo_time.time()
            wait = self._next_allowed - now
            if wait > 0:
                _nmo_time.sleep(wait)
                now = _nmo_time.time()
            self._next_allowed = now + self._interval


async def _nmo_open_mcp_session(stack, access_token: str):
    """Streamable-HTTP MCP client against NOTION_MCP_URL with a bearer token. Works on mcp 1.x and
    2.x -- mcp 2.x moved header support onto an httpx-like client object instead of a `headers=`
    kwarg (same shim this repo's mcp_server_resource/agentic_pipeline components already use for
    their own streamable-HTTP connections, duplicated here per this repo's self-contained-component
    convention rather than cross-importing).

    `max_sse_event_size=None` disables the mcp SDK's own default 1 MiB-per-SSE-event cap
    (confirmed: `mcp.client.streamable_http.DEFAULT_MAX_SSE_EVENT_SIZE`), which otherwise raises
    an SSEError -- surfacing as a silently-dropped page, not a visible error -- the moment a
    single notion-fetch result (a large page's JSON envelope) exceeds it. Wrapped in try/except
    TypeError since an older mcp minor version may not accept the kwarg yet, in which case the
    SDK's own default cap still applies (better than crashing)."""
    headers = {"Authorization": f"Bearer {access_token}"}
    from mcp import ClientSession
    try:
        from mcp.client.streamable_http import streamable_http_client
        from mcp.shared._httpx_utils import create_mcp_http_client
        http_client = await stack.enter_async_context(create_mcp_http_client(headers=headers))
        try:
            streams = await stack.enter_async_context(
                streamable_http_client(NOTION_MCP_URL, http_client=http_client, max_sse_event_size=None)
            )
        except TypeError:
            streams = await stack.enter_async_context(streamable_http_client(NOTION_MCP_URL, http_client=http_client))
    except ImportError:
        from mcp.client.streamable_http import streamablehttp_client
        try:
            streams = await stack.enter_async_context(
                streamablehttp_client(NOTION_MCP_URL, headers=headers, max_sse_event_size=None)
            )
        except TypeError:
            streams = await stack.enter_async_context(streamablehttp_client(NOTION_MCP_URL, headers=headers))
    read, write = streams[0], streams[1]
    session = await stack.enter_async_context(ClientSession(read, write))
    await session.initialize()
    return session


async def _nmo_call_tool_async(oauth_dir: str, tool_name: str, arguments: Optional[Dict[str, Any]], timeout_seconds: float = 60.0) -> str:
    import anyio
    from contextlib import AsyncExitStack

    access_token = _nmo_get_access_token(oauth_dir)
    async with AsyncExitStack() as stack:
        session = await _nmo_open_mcp_session(stack, access_token)
        with anyio.fail_after(timeout_seconds):
            result = await session.call_tool(tool_name, arguments or {})
        parts = [getattr(item, "text", None) for item in (result.content or [])]
        return "\n".join(p for p in parts if p)


def _nmo_run_coro(coro):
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


def _nmo_call_tool(
    oauth_dir: str, tool_name: str, arguments: Optional[Dict[str, Any]], rate_limiter: "NotionMcpRateLimiter",
    max_retries: int = 5, on_rate_limit=None, timeout_seconds: float = 60.0,
) -> str:
    """Sync entry point used by every caller: enforces `rate_limiter`, retries on Notion's own
    text-based rate-limit signal (never HTTP 429 -- see module docstring) and on transient
    errors (connection resets, 5xx), and NEVER returns the rate-limit text as if it were real
    content. `on_rate_limit(wait_seconds)`, if given, is invoked once per hit (hit-count/
    total-wait-time bookkeeping)."""
    import asyncio

    attempt = 0
    while True:
        rate_limiter.acquire()
        try:
            text = _nmo_run_coro(_nmo_call_tool_async(oauth_dir, tool_name, arguments, timeout_seconds))
        except NotionMcpAuthError:
            raise
        except Exception as e:
            attempt += 1
            if attempt > max_retries:
                raise RuntimeError(f"Notion MCP tool {tool_name!r} failed after {max_retries} retries: {e}") from e
            _nmo_time.sleep(min(2 ** attempt, 30))
            continue
        match = _NOTION_RATE_LIMIT_RE.search(text or "")
        if not match:
            return text
        wait_seconds = float(match.group(1))
        if on_rate_limit:
            on_rate_limit(wait_seconds)
        attempt += 1
        if attempt > max_retries:
            raise NotionMcpRateLimited(wait_seconds)
        _nmo_time.sleep(wait_seconds)
# END notion mcp oauth


# BEGIN mcp state token store (inlined per component; keep copies identical — see tests/test_mcp_state_token_store_drift.py)
def _read_mcp_state_token_blob(state_key: str) -> Dict[str, Any]:
    """Reads the current {access_token, expires_at, refresh_token, client_id, client_secret,
    token_endpoint} blob for state_key from the Dagster instance's configured
    defs_state_storage. Only ever called from build_defs (component load time) or a refresher's
    own run body -- never from the stdio subprocess itself, which gets a resolved access token
    baked into its env instead (see token_store='state' in the module docstring)."""
    from dagster._core.storage.defs_state.base import DefsStateStorage

    storage = DefsStateStorage.get()
    if storage is None:
        raise RuntimeError(
            "token_store='state' requires a defs_state_storage configured on this Dagster "
            "instance (dagster.yaml's defs_state_storage: section) -- none is configured here."
        )
    version = storage.get_latest_version(state_key)
    if version is None:
        raise RuntimeError(
            f"No token found in defs_state_storage for state_key={state_key!r}. Sign in first: "
            f"python -m dagster_community_components.resources.mcp_oauth_login --url <mcp url> "
            f"--state-key {state_key!r}"
        )
    import json as _json
    import tempfile as _tempfile
    from pathlib import Path as _Path

    with _tempfile.TemporaryDirectory() as tmp_dir:
        path = _Path(tmp_dir) / "blob.json"
        storage.download_state_to_path(state_key, version, path)
        return _json.loads(path.read_text(encoding="utf-8"))


def _write_mcp_state_token_blob(state_key: str, blob: Dict[str, Any]) -> None:
    """The ONE place this should ever be called from -- a scheduled refresher
    (McpTokenRefresherComponent), per this component family's 'one writer' contract (everything
    else only reads the latest version). upload_state_from_path also sets the latest-version
    pointer (confirmed against Dagster's own UPathDefsStateStorage implementation -- it calls
    set_latest_version itself after writing the blob)."""
    from dagster._core.storage.defs_state.base import DefsStateStorage

    storage = DefsStateStorage.get()
    if storage is None:
        raise RuntimeError(
            "token_store='state' requires a defs_state_storage configured on this Dagster "
            "instance (dagster.yaml's defs_state_storage: section) -- none is configured here."
        )
    import json as _json
    import tempfile as _tempfile
    import uuid as _uuid
    from pathlib import Path as _Path

    with _tempfile.TemporaryDirectory() as tmp_dir:
        path = _Path(tmp_dir) / "blob.json"
        path.write_text(_json.dumps(blob), encoding="utf-8")
        storage.upload_state_from_path(state_key, version=str(_uuid.uuid4()), path=path)
# END mcp state token store


def _notion_tool(folder, tool, asked):
    """What one of Notion's tools answers: text, or the bytes of a file."""
    import anyio

    async def call():
        from contextlib import AsyncExitStack

        async with AsyncExitStack() as stack:
            session = await _nmo_open_mcp_session(stack, _nmo_get_access_token(folder))
            with anyio.fail_after(120):
                return await session.call_tool(tool, asked)

    for wait in (2, 10, 0):
        try:
            answer = _nmo_run_coro(call())
        except ImportError:
            raise ValueError("reading Notion with a sign-in needs the package mcp") from None
        except NotionMcpAuthError:
            raise ValueError("the Notion sign-in ran out; sign in again") from None
        except Exception as e:  # noqa: BLE001 - it comes in a group of them
            while getattr(e, "exceptions", None):
                e = e.exceptions[0]
            raise ValueError("the Notion sign-in ran out; sign in again" if isinstance(e, NotionMcpAuthError) else f"Notion didn't answer: {e}") from None
        parts = answer.content or []
        text = "\n".join(t for p in parts if (t := getattr(p, "text", None)))
        if not (getattr(answer, "isError", None) or getattr(answer, "is_error", None)):
            kept = next((d for p in parts if (d := getattr(p, "data", None) or getattr(getattr(p, "resource", None), "blob", None))), None)
            return base64.b64decode(kept) if kept else text
        if "rate_limit" not in text and "rate limit" not in text or not wait:
            break
        time.sleep(wait)
    if "file_too_large" in text:
        raise ValueError("it is larger than 5 MB, the most Notion hands out to a sign-in")
    raise ValueError("it is gone from Notion, or the person who signed in can't see it" if "not_found" in text or "not find" in text else f"Notion answered {text[:150]}")


_NOTION_KEPT = "notion-file-block://"


def _notion_signed_in_file(place, folder):
    """Like _notion_file, for a sign-in. A file Notion keeps itself has an address that only its own tools understand."""
    page, prop, name = place
    text = json.loads(_notion_tool(folder, "notion-fetch", {"id": page}))["text"]
    plain = lambda said: re.sub(r"\\(.)", r"\1", said).strip()  # noqa: E731
    if prop:
        found = re.search(r"<properties>\s*(\{.*?\})\s*</properties>", text, re.S)
        said = json.loads(found[1]) if found else {}
        value = said.get(prop, said.get(f"userDefined:{prop}"))
    else:
        value = text[text.find("<content>"):]
    if isinstance(value, list):
        there = [(parse_qs(urlparse(v).query).get("name", [""])[0], v) for v in value if isinstance(v, str)]
    elif prop and str(value or "").startswith("https://"):
        there = [("", value)]
    else:
        value = str(value or "")
        there = [(parse_qs(urlparse(u).query).get("name", [""])[0] if u.startswith(_NOTION_KEPT) else plain(n), u) for n, u in
                 re.findall(r"\[((?:\\.|[^\]\\])*)\]\(([^)\s]+)\)", value) + [(n, u) for u, n in re.findall(r'<\w+ [^>]*?src="([^"]+)"[^>]*>([^<]*)', value)]]
    same = [u for n, u in there if n == name] or ([there[0][1]] if len(there) == 1 else [])
    if not same:
        raise ValueError(f"{name or 'the file'} isn't there any more")
    return same[0]


def _google_id(link):
    """(presentation, document, spreadsheets or file, its id) of a Google link, or None."""
    at = urlparse(link)
    if at.hostname not in ("docs.google.com", "drive.google.com"):
        return None
    found = re.search(r"/(presentation|document|spreadsheets)/(?:u/\d+/)?d/([\w-]{15,})", at.path)
    if found:
        return found[1], found[2]
    found = re.search(r"/file/(?:u/\d+/)?d/([\w-]{15,})", at.path) or re.search(r"(?:^|&)id=([\w-]{15,})", at.query)
    if not found or "/folders/" in at.path:
        raise ValueError("that Google link isn't one file")
    return "file", found[1]


def _google_token(folder):
    """A key for the files of whoever signed in to Google Drive. Google's renewal key stays the same, so nothing has to be written."""
    import requests

    kept = _nmo_read_json(_nmo_tokens_path(folder)) or {}
    if kept.get("expires_at", 0) > time.time() + 60:
        return kept["access_token"]
    app = _nmo_read_json(_nmo_client_info_path(folder)) or {}
    answer = requests.post("https://oauth2.googleapis.com/token", timeout=30, data={
        "grant_type": "refresh_token", "refresh_token": kept.get("refresh_token"), "client_id": app.get("client_id"), "client_secret": app.get("client_secret") or ""})
    if answer.status_code != 200:
        raise ValueError("the Google sign-in ran out; sign in again")
    return answer.json()["access_token"]


def _from_drive(what, file, token, mark):
    """Like _download, for a file that the person who signed in to Google can open."""
    import requests

    mine = {"Authorization": f"Bearer {token}"}
    about = requests.get(f"{_DRIVE}{file}", headers=mine, params={"fields": "modifiedTime,mimeType,exportLinks", "supportsAllDrives": "true"}, timeout=30)
    if about.status_code >= 400:
        raise ValueError("the person who signed in to Google can't open it" if about.status_code in (403, 404) else f"Google answered {about.status_code}")
    about = about.json()
    what = next((k for k in _AS if about.get("mimeType", "").endswith("." + k.rstrip("s"))), what)
    now = f"drive {file} {about.get('modifiedTime')}"
    if now == mark:
        return None, mark
    url = f"{_DRIVE}{file}/export?" + urlencode({"mimeType": _AS[what]}) if what in _AS else f"{_DRIVE}{file}?alt=media&supportsAllDrives=true"
    try:
        return _download(url, headers=mine)[0], now
    except ValueError:
        more = (about.get("exportLinks") or {}).get(_AS.get(what))  # for what is larger than the 10 MB that the first way allows
        if not more or urlparse(more).hostname != "docs.google.com":
            raise
        return _download(more, headers=mine)[0], now


def _newest(link, token, folder, mark=None, google=None):
    """(what is in the file a link stands for, how this version is marked), or (None, mark) when it is still the version with that mark."""
    place = _notion_place(link)
    if place and folder and (not token or parse_qs(urlparse(link).query).get("within")):
        link = _notion_signed_in_file(place, folder)
        if link.startswith(_NOTION_KEPT):
            if link == mark:  # another file in its place gets another address
                return None, mark
            data = _notion_tool(folder, "notion-get-file-content", {"file": link})
            return data if isinstance(data, bytes) else data.encode(), link
        if _notion_place(link):
            raise ValueError("it links to another Notion page, not to a file")
    elif place:
        if not token:
            raise ValueError("reading Notion needs a key or a sign-in")
        link = _notion_file(place, token)
        if _notion_place(link):
            raise ValueError("it links to another Notion page, not to a file")
    at = _google_id(link)
    if at and google:
        return _from_drive(*at, google, mark)
    if at:
        link = "https://docs.google.com/" + _GOOGLE[at[0]].format(at[1]) if at[0] in _GOOGLE else f"https://drive.usercontent.google.com/download?id={at[1]}&export=download&confirm=t"
    return _download(link, None if str(mark or "").startswith((_NOTION_KEPT, "drive ")) else mark)


def _public(url):
    at = urlparse(url)
    if at.scheme != "https" or not at.hostname:
        raise ValueError("only https links can be used")
    if any(not ipaddress.ip_address(f[4][0].split("%")[0]).is_global for f in socket.getaddrinfo(at.hostname, at.port or 443, type=socket.SOCK_STREAM)):
        raise ValueError("that address is on a private network")


def _download(url, mark=None, headers=None):
    """(what is in it, how this version is marked), or (None, mark) when it is still the version with that mark."""
    import requests

    for _hop in range(6):
        _public(url)
        with requests.get(url, headers={"User-Agent": "dagster", **({"If-None-Match": mark} if mark else {}), **(headers or {})}, stream=True, allow_redirects=False, timeout=60) as answer:
            if answer.is_redirect:
                url, headers = urljoin(url, answer.headers["location"]), None  # a key only goes to the first address
                if urlparse(url).hostname == "accounts.google.com":
                    raise ValueError("only people who are signed in to Google can open it")
                continue
            if answer.status_code == 304 and mark:
                return None, mark
            if answer.status_code >= 400:
                raise ValueError(f"it answered {answer.status_code}")
            data = b""
            for part in answer.iter_content(1 << 16):
                data += part
                if len(data) > _LARGEST:
                    raise ValueError("it is larger than 40 MB")
            return data, answer.headers.get("etag")
    raise ValueError("the link goes round in circles")


def _ending(data, now, letterhead=False):
    """The ending for what was fetched, when it can take the place of a file that ends in `now`."""
    is_now = next((end for start, end in ((b"\x89PNG", ".png"), (b"\xff\xd8\xff", ".jpg"), (b"%PDF", ".pdf"), (b"\x00\x01\x00\x00", ".ttf"), (b"true", ".ttf")) if data.startswith(start)), None)
    now = now.lower()
    if now in _OFFICE and data.startswith(b"PK"):
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as inside:
                if any(n.startswith(_OFFICE[now]) for n in inside.namelist()):
                    return now
        except zipfile.BadZipFile:
            pass
    elif is_now == now or (is_now in (".png", ".jpg") and (now in (".png", ".jpg", ".jpeg") or letterhead)) or (is_now == ".pdf" and letterhead):
        return is_now
    raise ValueError(f"what is there now isn't a {now} file")


def _plain(path, root):
    """An ordinary file inside `root`, not a link to somewhere else."""
    return path.is_file() and not path.is_symlink() and path.resolve().is_relative_to(root.resolve())


class BrandingResourceComponent(StateBackedComponent, dg.Model, dg.Resolvable):
    """Your colors, logo, font and templates, set once and shared by every email, page, report, chart and slide deck in the project.
    A step uses it through branding_key, and its own settings go first."""

    resource_key: str = Field(default="branding", description="Name other steps use for this branding.")
    company_name: Optional[str] = Field(default=None, description="Your company's name.")
    accent_color: Optional[str] = Field(default=None, description="Your main color, such as #4136d1: links and lines in emails and pages, the first color in charts, title slides.")
    chart_colors: Optional[List[str]] = Field(default=None, description="More colors for charts, in order, such as ['#4136d1', '#f2a600']. Left empty, they are picked to go with the main color.")
    logo_path: Optional[str] = Field(default=None, description="Your logo as a PNG or JPG file, such as branding/logo.png in the project's defs folder. Files, pages and emails carry it with them.")
    logo_url: Optional[str] = Field(default=None, description="Web address of the logo, for pages and emails that should load it from there instead.")
    font_family: Optional[str] = Field(default=None, description="Font for pages and files, such as 'Georgia, serif'. Use one your readers have.")
    font_files: Optional[List[str]] = Field(default=None, description="The font's own files (.ttf), such as [branding/Archivo-Regular.ttf, branding/Archivo-Bold.ttf], so charts and PDF files look right wherever the project runs. Word, Excel and PowerPoint only name the font.")
    footer: Optional[str] = Field(default=None, description="Small line at the bottom of emails, pages and reports.")
    pptx_template_path: Optional[str] = Field(default=None, description="Your PowerPoint template (.pptx or .potx). Its own slides can be picked and filled in.")
    pptx_templates: Optional[Dict[str, str]] = Field(default=None, description="More PowerPoint templates by name, {name: path}.")
    pictures: Optional[Dict[str, str]] = Field(default=None, description="Pictures for slides by name, {name: path}, such as {workshop: branding/workshop.jpg}.")
    docx_template_path: Optional[str] = Field(default=None, description="Your Word template (.docx or .dotx). Write {{title}}, {{content}} or your own {{names}} in it to say where things go.")
    docx_templates: Optional[Dict[str, str]] = Field(default=None, description="More Word templates by name, {name: path}.")
    xlsx_templates: Optional[Dict[str, str]] = Field(default=None, description="Excel workbooks to fill in, by name, {name: path}.")
    letterhead_path: Optional[str] = Field(default=None, description="Your letterhead for PDF reports: a PNG, a JPG or a PDF.")
    letterhead_top: Optional[float] = Field(default=None, description="Inches kept free at the top of the letterhead (1.6 when empty).")
    letterhead_bottom: Optional[float] = Field(default=None, description="Inches kept free at the bottom of the letterhead (1.0 when empty).")
    git_url: Optional[str] = Field(default=None, description="A Git repository this branding follows, such as https://github.com/acme/brand.git. Its newest settings and files are fetched when the project loads on your computer and when it is deployed. If it can't be reached, the last copy is used.")
    git_branch: Optional[str] = Field(default=None, description="The repository's branch. Its main one when empty.")
    git_folder: Optional[str] = Field(default=None, description="The folder in the repository that has the branding. Found by itself when empty.")
    git_token_env_var: Optional[str] = Field(default=None, description="Environment variable with a token that may read the repository, for a private one. Your computer's own Git sign-in is used when empty.")

    file_links: Optional[Dict[str, str]] = Field(default=None, description="Where the newest version of a file is, {file: link}, such as {branding/logo.png: 'https://www.notion.so/…'}: a file in Notion, a Google file anybody with the link can open, or a file on the web. They are fetched when the project loads on your computer and when it is deployed. What can't be fetched stays as it was. Not used together with git_url.")
    notion_token_env_var: Optional[str] = Field(default=None, description="Environment variable with the key of your Notion connection, for links to Notion. NOTION_TOKEN when empty.")
    notion_oauth_dir: Optional[str] = Field(default=None, description="Folder with a Notion sign-in, for links to Notion without a key: the one that python -m dagster_community_components.resources.notion_mcp_login writes, or the oauth_dir of your notion_mcp_server. Needs the package mcp.")
    notion_state_key: Optional[str] = Field(default=None, description="Where notion_oauth_dir holds no sign-in, such as on Dagster+: the name it is stored under in Dagster's own storage. The state_key of your notion_mcp_server and of the mcp_token_refresher that renews it.")
    google_oauth_dir: Optional[str] = Field(default=None, description="Folder with a Google Drive sign-in, for Google files that not everybody can open: the oauth_dir of your hosted_mcp_server for Google Drive.")
    google_state_key: Optional[str] = Field(default=None, description="Where google_oauth_dir holds no sign-in, such as on Dagster+: the name it is stored under in Dagster's own storage.")

    _here: Optional[Path] = PrivateAttr(default=None)

    @field_validator("accent_color", "chart_colors")
    @classmethod
    def _colors(cls, value):
        for color in [value] if isinstance(value, str) else value or []:
            if not re.fullmatch(r"#[0-9a-fA-F]{6}", color):  # a typo shows when the project loads, not in an email
                raise ValueError(f"{color!r} isn't a color; write it as # and six digits, such as #4136d1")
        return value

    @field_validator("file_links")
    @classmethod
    def _links(cls, value):
        for link in (value or {}).values():
            if not link.startswith("https://"):
                raise ValueError(f"{link!r} isn't a link that starts with https://")
        return value

    @classmethod
    def get_description(cls) -> str:
        return cls.__doc__ or ""

    @classmethod
    def load(cls, attributes, context):
        follows = attributes is not None and (getattr(attributes, "git_url", None) or getattr(attributes, "file_links", None))
        component = (super() if follows else super(StateBackedComponent, cls)).load(attributes, context)  # others have nothing to fetch
        component._here = Path(context.path)
        return component

    @property
    def defs_state_config(self):
        # The steps that use this branding look for its newest copy under this name.
        return DefsStateConfig.from_args(DefsStateConfigArgs.local_filesystem(), default_key=f"Branding_{self.resource_key}")

    def _own(self):
        return {k: v for k in BrandingResource.model_fields if (v := getattr(self, k, None)) is not None}

    def _own_file(self, path):
        full = Path(os.path.expanduser(path))
        if full.is_absolute() or not self._here:
            return full if full.is_file() else None
        return next((p / full for p in (self._here, *self._here.parents) if (p / full).is_file()), None)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self._here = Path(context.path)
        if (self.git_url or self.file_links) and get_local_state_dir:
            return super().build_defs(context)
        return dg.Definitions(resources={self.resource_key: BrandingResource(**self._own())})

    def build_defs_from_state(self, context, state_path):
        values = self._own()
        if state_path is not None:
            at = Path(state_path).parent / "copies" / Path(state_path).read_text(encoding="utf-8").strip() / "defs" / "branding"
            if (at / "defs.yaml").is_file():
                values = {k: v for k, v in yaml.safe_load((at / "defs.yaml").read_text(encoding="utf-8"))["attributes"].items() if k in BrandingResource.model_fields}
        return dg.Definitions(resources={self.resource_key: BrandingResource(**values)})

    def write_state_to_path(self, state_path: Path) -> None:
        """Writes the name of the copy to use. Copies stay next to it, so a repository that is away costs nobody their logo."""
        state_path = Path(state_path)
        if not self.git_url and not self.file_links:
            state_path.write_text("", encoding="utf-8")
            return
        copies = state_path.parent / "copies"
        try:
            name = self._fetch(copies) if self.git_url else self._fetch_files(copies)
        except Exception as e:  # noqa: BLE001 - whatever went wrong, the last copy is as good as it was
            made = sorted((p for p in copies.glob("*") if (p / "defs" / "branding" / "defs.yaml").is_file()), key=lambda p: p.stat().st_mtime)
            _log.warning("The branding in %s can't be fetched (%s). Using %s.", self.git_url or "its links", e, "the last copy" if made else "the one in this project")
            name = made[-1].name if made else ""
        state_path.write_text(name, encoding="utf-8")

    def _fetch(self, copies):
        url = (self.git_url or "").strip()
        token = os.environ.get(self.git_token_env_var) if self.git_token_env_var else None
        if self.git_token_env_var and not token:
            raise ValueError(f"{self.git_token_env_var} isn't set")
        at = _git("ls-remote", "--", url, f"refs/heads/{self.git_branch}" if self.git_branch else "HEAD", token=token, timeout=20).split()
        if not at:
            raise ValueError("the repository has nothing in it, or the branch is gone")
        own = self._own()

        def write(into):
            with tempfile.TemporaryDirectory() as tmp:
                repo = Path(tmp) / "repo"
                _git("clone", "-q", "--depth", "1", *(["-b", self.git_branch] if self.git_branch else []), "--", url, str(repo), token=token)
                self._write_copy(into, *self._branding_in(repo))

        return self._copy(copies, [at[0], url, self.git_folder, own], write)

    def _copy(self, copies, seen, write):
        """The name of the copy made from what was `seen`. `write` makes it when there is none yet."""
        files = [f for k in _FILES for p in self._paths(self._own().get(k)) if (f := self._own_file(p))]
        seen = json.dumps([*seen, [[str(f), f.stat().st_size, f.stat().st_mtime_ns] for f in files]], sort_keys=True)
        name = hashlib.sha256(seen.encode()).hexdigest()[:16]
        if (copies / name / "defs" / "branding" / "defs.yaml").is_file():
            os.utime(copies / name)
            return name
        copies.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=copies.parent, prefix=".new-") as made:
            new = Path(made) / "copy"
            write(new / "defs" / "branding")
            shutil.rmtree(copies / name, ignore_errors=True)
            new.rename(copies / name)
        for old in sorted(copies.glob("*"), key=lambda p: p.stat().st_mtime)[:-3]:
            shutil.rmtree(old, ignore_errors=True)  # a run that is still going may use the one before this
        return name

    def _fetch_files(self, copies):
        """Each file by itself: one that can't be fetched stays as it was last time, or as it is in the project."""
        kept = copies.parent / "files"
        kept.mkdir(parents=True, exist_ok=True)
        try:
            known = json.loads((kept / "index.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            known = {}
        token = os.environ.get(self.notion_token_env_var or "NOTION_TOKEN")
        links = (self.file_links or {}).values()
        notion = any(_is_notion(link) for link in links)
        with tempfile.TemporaryDirectory() as tmp:
            folder = self._sign_in("Notion", self.notion_oauth_dir, self.notion_state_key, Path(tmp) / "notion") if notion else None
            google = self._sign_in("Google", self.google_oauth_dir, self.google_state_key, Path(tmp) / "google") if notion or any("google.com/" in link for link in links) else None
            try:
                google = google and _google_token(google)
            except Exception as e:  # noqa: BLE001 - files that anybody can open still come
                _log.warning("The Google sign-in can't be used: %s", e)
                google = None
            return self._fetch_each(copies, kept, known, token, folder, google)

    @staticmethod
    def _sign_in(service, folder, key, tmp):
        """The folder with the sign-in to use. One from Dagster's storage is put in `tmp`: another job renews it there."""
        if folder and os.path.isfile(_nmo_tokens_path(folder)):
            return folder
        if not key:
            return None
        try:
            blob = _read_mcp_state_token_blob(key)
            if not blob.get("access_token") or blob.get("expires_at", 0) <= time.time():
                raise ValueError("it ran out, and the job that renews it hasn't run")
        except Exception as e:  # noqa: BLE001 - the other files still come
            _log.warning("The %s sign-in stored under %s can't be used: %s", service, key, e)
            return None
        _nmo_atomic_write(_nmo_tokens_path(str(tmp)), {"access_token": blob["access_token"], "refresh_token": None, "expires_at": time.time() + 10**9})
        return str(tmp)

    def _fetch_each(self, copies, kept, known, token, folder, google):
        def newest(path, link):
            last = known.get(link) or {}
            had = kept / last["file"] if last.get("file") and (kept / last["file"]).is_file() else None
            try:
                data, mark = _newest(link, token, folder, last.get("mark") if had else None, google)
                if data is not None:
                    name = hashlib.sha256(data).hexdigest()[:20] + _ending(data, Path(path).suffix, path == self.letterhead_path)
                    (kept / f"{name}.new").write_bytes(data)
                    (kept / f"{name}.new").replace(kept / name)
                    last, had = {"file": name, "mark": mark}, kept / name
            except Exception as e:  # noqa: BLE001 - the others go on
                said = re.sub(r"(https?|notion-file-block)://\S+", "its address", str(e))  # Notion's own addresses open the file for anybody
                _log.warning("The newest %s can't be fetched (%s). Using %s.", Path(path).name, said, "the last one" if had else "the one in this project")
            return path, link, last if had else None, had

        with ThreadPoolExecutor(4) as pool:
            got = list(pool.map(lambda item: newest(*item), (self.file_links or {}).items()))
        (kept / "index.json").write_text(json.dumps({link: last for _path, link, last, _had in got if last}), encoding="utf-8")
        new = {path: had for path, _link, _last, had in got if had}
        name = self._copy(copies, [self._own(), {p: f.name for p, f in new.items()}], lambda into: self._write_copy(into, None, None, new))
        for old in kept.iterdir():
            if old.name != "index.json" and old not in new.values():
                old.unlink()
        return name

    def _branding_in(self, repo):
        """The repository's folder with the branding, and the settings written there, if any."""
        folder = repo / (self.git_folder or "").strip("/")
        if not folder.is_dir() or not folder.resolve().is_relative_to(repo.resolve()):
            raise ValueError(f"there is no folder {self.git_folder!r} in it")
        for f in sorted(folder.rglob("*.yaml"), key=lambda p: (len(p.parts), str(p))):
            if f.name in ("defs.yaml", "component.yaml") and _plain(f, repo):
                for doc in yaml.safe_load_all(f.read_text(encoding="utf-8")):
                    if isinstance(doc, dict) and str(doc.get("type", "")).endswith("BrandingResourceComponent"):
                        # {{ }} is for this project's own secrets, which a file from elsewhere has no business reading.
                        said = {k: v for k, v in (doc.get("attributes") or {}).items() if k in BrandingResource.model_fields and v is not None and "{{" not in json.dumps(v)}
                        type(self)(**said)  # a setting that isn't right is refused here, and the last copy stays
                        return f.parent, said
        return folder, None

    @staticmethod
    def _paths(value):
        return [str(v) for v in (value.values() if isinstance(value, dict) else value if isinstance(value, list) else [value] if value else [])]

    def _write_copy(self, into, folder, said, new=None):
        """The settings and files to use: the repository's, or with only files there, this project's settings and the files it has under the same names.
        `new` has files that take the place of this project's, by their path here."""
        into.mkdir(parents=True)
        values = dict(said if said is not None else self._own())
        names = {}

        def take(path):
            name = Path(str(path).replace("\\", "/")).name
            there = [] if folder is None else [folder / name] + sorted(folder.rglob(name), key=lambda p: (len(p.parts), str(p))) if said is None else [folder / name]
            source = (new or {}).get(str(path)) or next((f for f in there if _plain(f, folder)), None) or (self._own_file(str(path)) if said is None else None)
            if not source:
                return None
            if new and str(path) in new:
                name = Path(name).with_suffix(source.suffix).name  # a PNG can become a JPG
            while names.get(name, source) != source:
                name = f"_{name}"
            names[name] = source
            shutil.copyfile(source, into / name)
            return f"branding/{name}"

        for key, kind in _FILES.items():
            value = values.pop(key, None)
            if kind == _NAMED and isinstance(value, dict):
                value = {n: f for n, p in value.items() if (f := take(p))}
            elif kind == _LIST and isinstance(value, list):
                value = [f for p in value if (f := take(p))]
            else:
                value = take(value) if value else None
            if value:
                values[key] = value
        said_type = "dagster_community_components.BrandingResourceComponent"
        (into / "defs.yaml").write_text(yaml.safe_dump({"type": said_type, "attributes": {**values, "resource_key": self.resource_key}}, sort_keys=False, allow_unicode=True), encoding="utf-8")

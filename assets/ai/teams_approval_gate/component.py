"""TeamsApprovalGateComponent — Microsoft Teams HITL approval gate.

Slack analog for MS Teams. Three modes, picked with `target:` (mirroring `slack_approval_gate` exactly):

- `target: human_approval_gate` (default): composes with `HumanApprovalGateComponent` via the shared
  `approval_dir` — Teams side handles posting + polling + quorum; the existing gate consumes the resulting token
  unchanged. Emits `{asset_name}_posted` + `{asset_name}_watcher`.
- `target: agentic_pipeline`: watches agentic_pipeline's own `approve`/`mode: park` review queue
  (`<approval_dir>/pending/*.json`) directly — no separate `HumanApprovalGateComponent` needed. Emits only
  `{asset_name}_pending_watcher` (no asset).
- `target: run_request`: same posting behavior as human_approval_gate, but on quorum the watcher fires a
  `RunRequest` directly — no token file, no approval_dir, no separate gate component at all.

Every partition/pending record that hasn't been tokened yet is polled every `poll_interval_seconds`.

## `correlation_mode`: no sidecar file by default

`correlation_mode='message_metadata'` (the new default) tracks a pending approval's own config
(required approvers, allowlist, timeout, ...) with no `<approval_dir>/<safe_key>.teams_state.json`
sidecar at all. A plain Teams chatMessage has no hidden-metadata field the way Slack does, so the
config instead rides inside an Adaptive Card attachment's `content` -- a custom `_dagster_metadata`
key alongside the card's own fields. Confirmed against Graph's own docs (not guessed): attachment
`content` is stored and echoed back as an opaque string (a Loop-component attachment uses the exact
same field for a completely different schema in Graph's own example), so nothing is rendered to
the human, and the LIST channel-messages endpoint returns `attachments` inline by default (no
per-message fetch, no extra Graph scope). The watcher discovers pending approvals by scanning the
channel (bounded by `history_lookback_hours`) instead of globbing a directory, and keeps
escalation-already-sent / already-resolved bookkeeping in Dagster's own native sensor cursor, not a
file. Set `correlation_mode: sidecar_file` to restore the original behavior (not available for
`target: run_request`, which writes no decision file at all).

## Auth -- a DELEGATED token, not app-only (corrected; see below)

Confirmed directly against Microsoft Graph's own docs: sending a channel message
(`POST /teams/{id}/channels/{id}/messages`) has **no working application (app-only) permission** -- only
`Teamwork.Migrate.All` is listed for app-only, and that is explicitly scoped to migration/import tooling, not live
sending (Microsoft's own Q&A confirms app-only send attempts fail with "not supported in application-only
context"). `ChannelMessage.Send` is a **delegated** permission only. So, unlike an app-only client-credentials
flow, posting requires a real user ("the approval bot") to consent once, interactively, to capture an OAuth
refresh token -- after that one-time step, everything is pure outbound HTTPS (no public inbound webhook/bot
endpoint, the same Dagster+ Serverless constraint this component's reactions/replies-polling design already
respects elsewhere).

**One-time setup:**
1. Register an app in Azure AD (Entra ID) with **delegated** permissions `ChannelMessage.Send` and
   `ChannelMessage.Read.All` (or the resource-specific `ChannelMessage.Read.Group`), plus `offline_access`.
2. Create a client secret for it.
3. Run an interactive OAuth consent ONCE, signed in as the dedicated "approval bot" account (a normal Teams user
   added to the target team/channel) -- e.g. via MSAL's device-code flow -- to capture the first refresh token.
4. Export `TEAMS_TENANT_ID` / `TEAMS_CLIENT_ID` / `TEAMS_CLIENT_SECRET` / `TEAMS_REFRESH_TOKEN` (or your own
   configured env var names).

**Azure AD can rotate the refresh token on any refresh call.** `teams_refresh_token_env_var` is only the INITIAL
seed; once Microsoft returns a different refresh token, it is persisted to `<approval_dir>/.teams_oauth_state.json`
and preferred over the env var on every later call -- a real, deliberate difference from how some other
OAuth-refresh-token components in this repo work (e.g. `xero_ingestion`, confirmed to treat their configured
refresh token as permanently static), which is fine for providers that don't rotate but would silently break this
component's whole approval loop otherwise.

## Approval mode: reactions vs replies

Teams reactions are limited to 6 built-in emoji (like / heart / laugh /
surprised / sad / angry) — no custom emoji, unlike Slack. This
component supports both:

- **`mode: reactions`** (default) — approvers react with the configured
  emoji (default: `like` = approve, `angry` = reject). Fast, no typing.
- **`mode: reply`** — approvers post a thread reply containing the
  configured keyword (`APPROVE` / `REJECT`). More flexible (approver
  can add context in the same message) but requires typing.

Both modes read votes via MS Graph API and write the standard JSON
token when quorum is reached.
"""
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional

import dagster as dg


# BEGIN bucket login (inlined per component; keep copies identical, see tests/test_bucket_connections.py)
import contextvars  # noqa: E402

_BUCKET_LOGIN = contextvars.ContextVar("bucket_login", default=None)


def _bucket_login(connection) -> dict:
    """How to open the buckets of a connection: {"protocols": the URLs it is for, "options": what fsspec's driver takes}."""
    import json
    import os

    def get(name):
        """A setting of the connection, or the variable its `<name>_env_var` names."""
        value = getattr(connection, name, None)
        variable = None if value else getattr(connection, f"{name}_env_var", None)
        if variable:
            value = os.environ.get(variable)
            if not value:
                raise ValueError(f"The bucket connection reads {name} from {variable!r}, which is not set.")
        return value or None

    def filled(**options):
        return {k: v for k, v in options.items() if v not in (None, "", {})}

    has = lambda *names: any(hasattr(connection, n) for n in names)  # noqa: E731
    if has("storage_options"):  # a connection of one's own
        own = connection.storage_options
        return {"protocols": None, "options": dict((own() if callable(own) else own) or {})}
    # The address of a store goes into client_kwargs: s3fs before 2023.9 takes it nowhere else.
    if has("access_key") and has("endpoint"):  # MinIO
        address = connection.endpoint if "://" in connection.endpoint else f"{'https' if connection.secure else 'http'}://{connection.endpoint}"
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("access_key"), secret=get("secret_key"), client_kwargs={"endpoint_url": address}, config_kwargs={"s3": {"addressing_style": "path"}})}
    if has("aws_access_key_id", "aws_access_key_id_env_var"):
        style = getattr(connection, "addressing_style", None)
        client = filled(endpoint_url=get("endpoint_url"), region_name=get("region_name"), verify=getattr(connection, "verify", None))
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("aws_access_key_id"), secret=get("aws_secret_access_key"), token=get("aws_session_token"), profile=get("profile_name"),
            client_kwargs=client, anon=getattr(connection, "use_unsigned_session", None) or None,
            use_ssl=False if getattr(connection, "use_ssl", True) is False else None,
            config_kwargs={"s3": {"addressing_style": style}} if style and style != "auto" else None)}
    if has("storage_account_name", "storage_account"):  # Azure: the first way that is filled in, as the connection itself does
        account = get("storage_account_name") or getattr(connection, "storage_account", None)
        if get("connection_string"):
            options = {"connection_string": get("connection_string")}
        elif get("account_key"):
            options = {"account_name": account, "account_key": get("account_key")}
        elif get("sas_token"):
            options = {"account_name": account, "sas_token": get("sas_token")}
        elif get("tenant_id") and get("client_id") and get("client_secret"):
            options = {"account_name": account, "tenant_id": get("tenant_id"), "client_id": get("client_id"), "client_secret": get("client_secret")}
        else:
            options = {"account_name": account, "anon": False}  # this machine's own sign-in
        return {"protocols": ("abfs", "abfss", "az", "adl"), "options": options}
    if has("gcp_credentials", "credentials_env_var", "project"):  # a key's JSON, or the path of its file
        key = getattr(connection, "gcp_credentials", None) or get("credentials")
        return {"protocols": ("gs", "gcs"), "options": filled(
            project=get("project"), token=json.loads(key) if key and key.lstrip().startswith("{") else key)}
    raise TypeError(f"bucket_resource_key: {type(connection).__name__} is not a connection to a bucket. Choose one for S3, MinIO, Google Cloud "
                    "Storage or Azure, or give yours a storage_options() that returns what fsspec's driver takes.")


def _sign_in_to_buckets(context, resource_key) -> None:
    """Whatever opens a bucket starts with this, so it never keeps the sign-in of another component."""
    login = None
    if resource_key:
        # An op gets the client of some connections (dagster-aws, dagster-gcp) in their place: the connection itself is kept beside it.
        kept = getattr(context.resources, "original_resource_dict", None) or {}
        login = _bucket_login(kept.get(resource_key) or getattr(context.resources, resource_key))
    _BUCKET_LOGIN.set(login)


def _bucket_options(url: str) -> dict:
    login = _BUCKET_LOGIN.get()
    return login["options"] if login and (login["protocols"] is None or url.split("://", 1)[0] in login["protocols"]) else {}


def _open_bucket(url: str):
    """fsspec's (filesystem, path) of a bucket URL. Drivers remember listings, and other machines write here too."""
    import fsspec

    fs, path = fsspec.core.url_to_fs(url, **_bucket_options(url))
    fs.invalidate_cache()
    return fs, path
# END bucket login


# ── Inline fs helper: local + cloud (s3://, gs://, abfs://) via fsspec ──
# Kept inline per DCC's self-contained convention.
class _ApprovalFS:
    """Uniform read/write over `approval_dir`. Plain paths use pathlib
    (no fsspec dep); URIs (`s3://`, `gs://`, `abfs://`) route through
    fsspec + the appropriate driver."""
    def __init__(self, root: str):
        if "://" in root:
            fs, rt = _open_bucket(root)
            self.fs, self.root, self.is_uri = fs, rt.rstrip("/"), True
        else:
            self.fs, self.root, self.is_uri = None, str(Path(root).expanduser().resolve()), False
    def path(self, *parts: str) -> str:
        pieces = [self.root, *[p.strip("/") for p in parts if p]]
        return "/".join(pieces) if self.is_uri else str(Path(*pieces))
    def exists(self, p: str) -> bool:
        if self.is_uri:
            self.fs.invalidate_cache()
        return bool(self.fs.exists(p)) if self.is_uri else Path(p).exists()
    def mkdir(self, subdir: str = "") -> None:
        target = self.path(subdir) if subdir else self.root
        if self.is_uri:
            try: self.fs.makedirs(target, exist_ok=True)
            except Exception: pass
        else:
            Path(target).mkdir(parents=True, exist_ok=True)
    def read_json(self, p: str) -> Any:
        if self.is_uri:
            with self.fs.open(p, "r", encoding="utf-8") as f: return json.loads(f.read())
        return json.loads(Path(p).read_text(encoding="utf-8"))
    def write_json(self, p: str, obj: Any) -> None:
        body = json.dumps(obj, indent=2, default=str)
        if self.is_uri:
            try: self.fs.makedirs("/".join(p.split("/")[:-1]), exist_ok=True)
            except Exception: pass
            with self.fs.open(p, "w", encoding="utf-8") as f: f.write(body)
        else:
            Path(p).parent.mkdir(parents=True, exist_ok=True)
            Path(p).write_text(body, encoding="utf-8")
    def glob(self, pattern: str) -> List[str]:
        if self.is_uri:
            proto = self.fs.protocol if isinstance(self.fs.protocol, str) else self.fs.protocol[0]
            return [f"{proto}://{m}" for m in self.fs.glob(self.path(pattern))]
        return [str(p) for p in Path(self.root).glob(pattern)]
from dagster import (
    DailyPartitionsDefinition,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)
from pydantic import Field


# ── Shared helpers (mirror of SlackApprovalGate's helpers) ────────────


def _build_partitions_def(
    partition_type, partition_start, partition_values,
    dynamic_partition_name, partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    if partition_dimensions and partition_type:
        raise ValueError("Set either partition_type or partition_dimensions, not both.")

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily": return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly": return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly": return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly": return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("static partition requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("dynamic partition requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        return MultiPartitionsDefinition({d["name"]: _build_axis(d) for d in partition_dimensions})

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start.")
    if partition_type == "daily": return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly": return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly": return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values: raise ValueError("static requires values")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("dynamic requires dynamic_partition_name")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _safe_partition_key(raw: str) -> str:
    return raw.replace("/", "_").replace("\\", "_")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# BEGIN whose answer (inlined per component; keep copies identical — see tests/test_whose_answer.py)
def _text_of_this_run(context, upstream: str, loaded: str) -> str:
    """The text of `upstream` that belongs to this run. An asset holds one value: when two people ask at the same moment, the second
    answer can be there before the first is read. What a run made is also in its own record, so that decides."""
    try:
        for event in context.instance.all_logs(context.run_id, of_type=dg.DagsterEventType.ASSET_MATERIALIZATION):
            made = event.asset_materialization
            if made is None or made.asset_key.to_user_string() != upstream:
                continue
            kept = [v for k, v in (made.metadata or {}).items()
                    if k == "final_answer" or (k.endswith("__text") and upstream.split("/")[-1].endswith(k[: -len("__text")]))]
            own = str(getattr(kept[0], "md_str", None) or getattr(kept[0], "text", None) or "") if kept else ""
            if own and own != "_(empty)_" and not loaded.strip().startswith(own.strip()):
                context.log.warning(f"{upstream} was made again by another run meanwhile: using this run's own text")
                return own if len(own) < 2000 else own + "…"
            return loaded
    except Exception as e:  # noqa: BLE001 -- without the record there is only the asset
        context.log.warning(f"could not look up which run made {upstream}: {e}")
    return loaded


def _approved_text(context, upstream: str) -> Optional[str]:
    """In a run that a yes in Slack or Teams started: the text that person saw, whatever the asset holds by now."""
    asked_in = next((v for k, v in (context.run.tags or {}).items() if k.endswith("/asked_in_run") and v), None)
    if not asked_in:
        return None
    try:
        for event in context.instance.all_logs(asked_in, of_type=dg.DagsterEventType.ASSET_MATERIALIZATION):
            md = event.asset_materialization.metadata if event.asset_materialization else {}
            if getattr(md.get("asked_about"), "text", None) == upstream and "approval_text" in md:
                return md["approval_text"].text
    except Exception as e:  # noqa: BLE001 -- e.g. the run was deleted
        context.log.warning(f"could not look up the approved text: {e}")
    return None
# END whose answer


def _extract_upstream_text(upstream: Any) -> str:
    if isinstance(upstream, dict):
        for k in ("text", "content", "value", "final_answer", "answer"):
            v = upstream.get(k)
            if isinstance(v, str):
                return v
        return json.dumps(upstream, default=str)[:4000]
    if isinstance(upstream, str):
        return upstream
    return str(upstream)


# ── MS Graph helpers ──────────────────────────────────────────────────

_TEAMS_STATE_SUFFIX = ".teams_state.json"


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


def _asked_in_threads(instance, posted_key: dg.AssetKey, lookback_hours: float, skip_ids: set) -> List[Dict[str, Any]]:
    """This gate's still-open requests inside threads. A channel's list of messages leaves replies out, so they come from what Dagster
    kept of the step that asked."""
    import time as _time

    records = instance.fetch_materializations(
        dg.AssetRecordsFilter(asset_key=posted_key, after_timestamp=_time.time() - lookback_hours * 3600), limit=200).records
    out: Dict[str, Dict[str, Any]] = {}
    for r in records:
        md = (r.asset_materialization.metadata or {}) if r.asset_materialization else {}
        asked = getattr(md.get("asked_in_thread"), "data", None)
        if isinstance(asked, dict) and asked.get("message_id") and asked["message_id"] not in skip_ids:
            out.setdefault(asked["message_id"], asked)
    return list(out.values())


def _thread_of(tags: Dict[str, str], team_id: str, channel_id: str) -> Optional[str]:
    """The conversation a run answers, when it is in the channel this gate asks in: that is where the request belongs."""
    here = tags.get("teams/team_id") == team_id and tags.get("teams/channel_id") == channel_id
    return tags.get("teams/thread_id") if here else None


def _post_teams_message(teams, team_id: str, channel_id: str, html_body: str, event_payload: Optional[Dict[str, Any]] = None,
                        thread_id: Optional[str] = None) -> Dict[str, Any]:
    """Post the request, under `thread_id` when it belongs to a conversation. `event_payload` rides along unseen in a card, see
    _build_metadata_card."""
    attachments = event_payload and [{
        "id": "1", "contentType": "application/vnd.microsoft.card.adaptive", "content": json.dumps(_build_metadata_card(event_payload)),
    }]
    if thread_id:
        posted = teams.reply(team_id, channel_id, thread_id, html_body, attachments)
    else:
        posted = teams.post_to_channel(team_id, channel_id, html_body, attachments)
    return {"message_id": posted["id"], "web_url": posted.get("webUrl") or ""}


def _classify_reaction_votes(
    message: Dict[str, Any],
    approve_reaction: str,
    reject_reaction: str,
    allowlist: List[str],
) -> Dict[str, List[str]]:
    """Reactions live in message['reactions']: [{reactionType, user: {user: {id}}}]."""
    allowset = set(allowlist)
    approvers: List[str] = []
    rejecters: List[str] = []
    for r in message.get("reactions") or []:
        rtype = r.get("reactionType") or ""
        user = ((r.get("user") or {}).get("user") or {}).get("id") or ""
        if not user or user not in allowset:
            continue
        if rtype == approve_reaction:
            approvers.append(user)
        elif rtype == reject_reaction:
            rejecters.append(user)
    return {"approve": sorted(set(approvers)), "reject": sorted(set(rejecters))}


def _classify_reply_votes(
    replies: List[Dict[str, Any]],
    approve_keyword: str,
    reject_keyword: str,
    allowlist: List[str],
) -> Dict[str, List[str]]:
    """Reply text lookup. `body.content` is HTML — strip tags naively for
    keyword match. First keyword wins per user (approve beats reject if
    both appear in the same reply — unlikely but explicit)."""
    import re as _re
    allowset = set(allowlist)
    approvers: List[str] = []
    rejecters: List[str] = []
    ap = approve_keyword.upper()
    rj = reject_keyword.upper()
    for r in replies:
        from_ = ((r.get("from") or {}).get("user") or {}).get("id") or ""
        if not from_ or from_ not in allowset:
            continue
        html = ((r.get("body") or {}).get("content") or "")
        text = _re.sub(r"<[^>]+>", " ", html).upper()
        if ap in text and rj in text:
            # Ambiguous — approve wins by convention. Log via caller if needed.
            approvers.append(from_)
        elif ap in text:
            approvers.append(from_)
        elif rj in text:
            rejecters.append(from_)
    return {"approve": sorted(set(approvers)), "reject": sorted(set(rejecters))}


def _fetch_votes(teams, team_id: str, channel_id: str, message_id: str, mode: str,
                  approve_label: str, reject_label: str, allowlist: List[str], thread_id: Optional[str] = None) -> Dict[str, List[str]]:
    """Shared by both watcher sensors (target: human_approval_gate's `_watcher` and target: agentic_pipeline's
    `_pending_watcher`) -- same reactions-vs-reply dispatch either way. A request inside a thread is a reply itself. What people type
    there counts for the request it was typed under: from that one up to the next."""
    if thread_id:
        replies = sorted(teams.read_replies(team_id, channel_id, thread_id), key=lambda r: str(r.get("createdDateTime") or ""))
        at = next((i for i, r in enumerate(replies) if r.get("id") == message_id), None)
        if at is None:
            raise LookupError("the request is not in its thread any more")
        if mode == "reactions":
            return _classify_reaction_votes(replies[at], approve_label, reject_label, allowlist)
        after = replies[at + 1:]
        until = next((i for i, r in enumerate(after) if _extract_approval_metadata(r) is not None), len(after))
        return _classify_reply_votes(after[:until], approve_label, reject_label, allowlist)
    if mode == "reactions":
        message = teams.read_message(team_id, channel_id, message_id)
        return _classify_reaction_votes(message, approve_label, reject_label, allowlist)
    replies = teams.read_replies(team_id, channel_id, message_id)
    return _classify_reply_votes(replies, approve_label, reject_label, allowlist)


# ── correlation_mode='message_metadata': no sidecar file at all ───────
# Unlike Slack, a plain chatMessage has no hidden-metadata field (confirmed against Graph's own
# chatMessage resource reference -- its property list is closed, no generic metadata dict). What
# DOES work, confirmed against Graph's own chatmessage-post docs: an Adaptive Card attachment's
# `content` is stored and echoed back verbatim as an opaque string (the same field also carries a
# completely different schema for a Loop-component attachment in Graph's own docs, which is direct
# evidence Graph doesn't parse/validate it against the Adaptive Card schema) -- so a custom
# `_dagster_metadata` key alongside the card's own fields survives round-trip with nothing
# rendered to the human (Adaptive Card renderers ignore unrecognized top-level keys), using only
# the `ChannelMessage.Send`/`ChannelMessage.Read.All` scopes already required. The LIST channel
# messages endpoint returns `attachments` inline on every message by default (confirmed against
# Graph's own list-channel-messages reference examples), so the watcher can scan without a
# per-message fetch.
_ADAPTIVE_CARD_METADATA_KEY = "_dagster_metadata"


def _build_metadata_card(event_payload: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "type": "AdaptiveCard",
        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
        "version": "1.4",
        "body": [{"type": "TextBlock", "text": "Dagster approval metadata", "isVisible": False}],
        _ADAPTIVE_CARD_METADATA_KEY: event_payload,
    }


def _extract_approval_metadata(message: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    for att in message.get("attachments") or []:
        if att.get("contentType") != "application/vnd.microsoft.card.adaptive":
            continue
        try:
            card = json.loads(att.get("content") or "{}")
        except Exception:  # noqa: BLE001
            continue
        if _ADAPTIVE_CARD_METADATA_KEY in card:
            return card[_ADAPTIVE_CARD_METADATA_KEY]
    return None


_TEAMS_RUN_TAGS = ("teams/team_id", "teams/channel_id", "teams/thread_id", "teams/message_id", "teams/user", "teams/placeholder_id")


def _iter_teams_approval_messages(teams, team_id: str, channel_id: str, lookback_hours: float):
    """Yields {message_id, payload} for every message of the last `lookback_hours` that carries one, newest first."""
    for message in teams.iter_channel(team_id, channel_id, hours=lookback_hours):
        payload = _extract_approval_metadata(message)
        if payload is not None:
            yield {"message_id": message["id"], "payload": payload}


def _find_existing_teams_approval_message(teams, team_id: str, channel_id: str, safe_key: str, lookback_hours: float, gate: str,
                                          thread_id: Optional[str] = None) -> Optional[Dict[str, Any]]:
    if thread_id:  # a channel's list of messages leaves out what is inside its threads
        found = ({"message_id": r["id"], "payload": _extract_approval_metadata(r) or {}, "thread_id": thread_id}
                 for r in teams.read_replies(team_id, channel_id, thread_id))
    else:
        found = _iter_teams_approval_messages(teams, team_id, channel_id, lookback_hours)
    for item in found:
        if item["payload"].get("safe_key") == safe_key and item["payload"].get("gate") == gate:
            return item
    return None


def _scan_pending_teams_approval_messages(teams, team_id: str, channel_id: str, lookback_hours: float, skip_ids: set, gate: str) -> List[Dict[str, Any]]:
    """This gate's own open requests. Other gates can ask in the same channel: a yes to theirs must not start what this one starts."""
    return [
        item for item in _iter_teams_approval_messages(teams, team_id, channel_id, lookback_hours)
        if item["message_id"] not in skip_ids and item["payload"].get("gate") == gate
    ]


# BEGIN agentic-pipeline approval contract (inlined per this repo's self-contained-component convention rather
# than importing agentic_pipeline's component.py -- that file is not on the import path outside a built/installed
# wheel; see slack_approval_gate's own identical copy. Mirrors agentic_pipeline's own `approve_pending()`
# byte-for-byte -- same pending-record read + token-write shape.)
def _approve_pending_record(approval_dir: str, key: str, *, approved: bool, approver: str, reason: str) -> Dict[str, Any]:
    """Approve (or reject) the pending record AS WRITTEN by agentic_pipeline's `approve` op (mode: park): copies its
    `fingerprint` into the token, so the decision is bound to exactly what the reviewer was shown. Raises
    FileNotFoundError when nothing is pending for the key (e.g. it was already resolved by something else)."""
    fs = _ApprovalFS(approval_dir)
    pending_path = fs.path("pending", f"{key}.json")
    if not fs.exists(pending_path):
        raise FileNotFoundError(f"no pending approval for key {key!r} at {pending_path}")
    pend = fs.read_json(pending_path)
    tok = {
        **(pend.get("approve_by_writing") or {}).get("json", {}),
        "approved": bool(approved), "approver": approver, "reason": reason,
        "fingerprint": pend["fingerprint"], "approved_at": _now_iso(),
    }
    fs.write_json(fs.path(f"{key}.json"), tok)
    return tok


def _read_or_none(fs, path: str) -> Optional[Dict[str, Any]]:
    try:
        found = fs.read_json(path) if fs.exists(path) else None
    except Exception:  # noqa: BLE001 -- half-written
        return None
    return found if isinstance(found, dict) else None


def _is_decided(pend: Dict[str, Any], tok: Optional[Dict[str, Any]]) -> bool:
    """Does this answer belong to this request? An answer stays where it is as a record, so the next request finds the one before it."""
    if not tok or tok.get("consumed_at"):
        return False
    if pend.get("fingerprint") and tok.get("fingerprint") != pend["fingerprint"]:
        return False
    asked, answered = pend.get("requested_at"), tok.get("approved_at")
    try:
        return not (asked and answered) or datetime.fromisoformat(str(answered).replace("Z", "+00:00")) >= datetime.fromisoformat(str(asked).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return True


def _still_asks(state: Dict[str, Any], pend: Dict[str, Any], tok: Optional[Dict[str, Any]]) -> bool:
    """Is the message that was posted the one for this request? A vote counts only for the text it was given under."""
    if state.get("fingerprint") != pend.get("fingerprint"):
        return False
    return not (tok and str(tok.get("approved_at") or "") >= str(state.get("posted_at") or ""))
# END agentic-pipeline approval contract


# ── Component ─────────────────────────────────────────────────────────



# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization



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


class TeamsApprovalGateComponent(dg.Component, dg.Model, dg.Resolvable):
    """Microsoft Teams HITL approval gate. Slack analog — same asset +
    sensor shape, same token format, composes via shared approval_dir
    with HumanApprovalGateComponent.
    """

    asset_name: str = Field(
        description="Base name. Emits `{asset_name}_posted` asset + `{asset_name}_watcher` sensor (target: human_approval_gate / run_request), or `{asset_name}_pending_watcher` sensor only (target: agentic_pipeline).",
    )
    target: Literal["human_approval_gate", "agentic_pipeline", "run_request"] = Field(
        default="human_approval_gate",
        description=(
            "'human_approval_gate' (default): post `upstream_asset_key`'s text, write a bare decision token for a "
            "separately-configured `HumanApprovalGateComponent` to consume -- unchanged from this component's "
            "original behavior. "
            "'agentic_pipeline': instead of posting an upstream asset, watch `<approval_dir>/pending/*.json` "
            "records -- the review queue agentic_pipeline's own `approve` op writes when it has `mode: park` -- "
            "post each pending record's `summary`, and on quorum write the decision the same way agentic_pipeline's "
            "own `approve_pending()` reviewer-tooling helper does (copies the pending record's fingerprint into "
            "the token). `upstream_asset_key` is ignored in this mode; no asset is emitted, only the watcher sensor. "
            "'run_request': same posting behavior as human_approval_gate, but on quorum the watcher directly fires "
            "a `RunRequest` (run_request_mode / run_request_job_name / run_request_asset_selection) with the "
            "decision on its tags -- no token file, no approval_dir, no separate HumanApprovalGateComponent at "
            "all. Requires correlation_mode='message_metadata' (the default)."
        ),
    )
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="target: human_approval_gate / run_request only (required there, ignored for target: agentic_pipeline). Upstream asset whose text is posted to Teams for approval.",
    )
    approval_dir: Optional[str] = Field(
        default=None,
        description=(
            "Required for target: human_approval_gate / agentic_pipeline; unused (and may be left unset) for "
            "target: run_request, which writes no file at all. Matches HumanApprovalGateComponent's "
            "`approval_dir` so the existing downstream gate + sensor pipeline just works. Also holds "
            "`.teams_oauth_state.json` (a rotated refresh token, if Microsoft ever issues one) -- written "
            "regardless of target/correlation_mode, so set approval_dir even for target: run_request if your "
            "Azure AD app is expected to rotate refresh tokens."
        ),
    )
    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. Used when approval_dir is a bucket of that kind. Default: the machine's own sign-in.")

    # Teams / MS Graph config
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Teams connection with an app login in this project (a msteams_resource component). It fills in whichever of these are left empty: teams_tenant_id_env_var, teams_client_id_env_var, teams_client_secret_env_var, teams_refresh_token_env_var, teams_state_key.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    teams_tenant_id_env_var: str = Field(
        default="TEAMS_TENANT_ID",
        description="Env var holding the Azure AD tenant id.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    teams_client_id_env_var: str = Field(
        default="TEAMS_CLIENT_ID",
        description="Env var holding the Azure AD app registration client id.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    teams_client_secret_env_var: str = Field(
        default="TEAMS_CLIENT_SECRET",
        description="Env var holding the Azure AD app registration client secret.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    teams_refresh_token_env_var: str = Field(
        default="TEAMS_REFRESH_TOKEN",
        description=(
            "Env var holding the INITIAL OAuth refresh token (from the one-time interactive consent for the "
            "dedicated approval-bot account -- see this file's module docstring, 'Auth'). Only the seed -- if "
            "Microsoft ever rotates it, the rotated token is persisted to `<approval_dir>/.teams_oauth_state.json` "
            "and preferred over this env var from then on."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    teams_state_key: Optional[str] = Field(default=None, description="Optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    teams_team_id: str = Field(
        description="Teams team id (from Teams client → team → three-dot menu → Get link).",
    )
    teams_channel_id: str = Field(
        description="Teams channel id inside the team (e.g. `19:xxx@thread.tacv2`).",
    )

    # Approval mode
    mode: str = Field(
        default="reactions",
        description=(
            "'reactions' (default; approvers react with the configured emoji — "
            "Teams limits to 6 built-ins: like, heart, laugh, surprised, sad, "
            "angry) OR 'reply' (approvers post a thread reply containing the "
            "configured keyword — more flexible, allows context)."
        ),
    )
    approve_reaction: str = Field(
        default="like",
        description="Reaction type for approval. One of: like, heart, laugh, surprised, sad, angry.",
    )
    reject_reaction: str = Field(
        default="angry",
        description="Reaction type for rejection.",
    )
    approve_reply_keyword: str = Field(
        default="APPROVE",
        description="Keyword (case-insensitive) that marks a reply as an approval vote (mode='reply').",
    )
    reject_reply_keyword: str = Field(
        default="REJECT",
        description="Keyword (case-insensitive) that marks a reply as a rejection vote.",
    )
    message_template: Optional[str] = Field(
        default=None,
        description=(
            "Optional custom message template (HTML). Placeholders: "
            "`{upstream_text}`, `{approve}` (reaction name or keyword), "
            "`{reject}`, `{required_approvers}`, `{n_allowlisted}`, "
            "`{partition_key}`, `{mode}`."
        ),
    )

    # Quorum + timeout
    required_approvers: int = Field(
        default=1,
        description="How many allowlisted approvers must vote-approve before the token is written.",
    )
    approver_allowlist: List[str] = Field(
        description=(
            "Azure AD object IDs (GUIDs) of users allowed to vote. Reactions/"
            "replies from anyone else are ignored. Find via Azure Portal → "
            "Azure AD → Users → {user} → Object ID."
        ),
    )
    timeout_hours: Optional[float] = Field(
        default=None,
        description="Optional. If quorum isn't reached within this many hours, applies `on_timeout` policy.",
    )
    on_timeout: str = Field(
        default="escalate",
        description="`escalate` (default) | `reject` | `approve`",
    )
    escalate_teams_user: Optional[str] = Field(
        default=None,
        description="Azure AD object ID pinged when timeout escalates. Only used when `on_timeout: escalate`.",
    )

    poll_interval_seconds: int = Field(
        default=60,
        description=(
            "Sensor cadence — how often to poll Teams for new votes. Default "
            "60s (Teams API is rate-limited; 30s is fine for a handful of "
            "partitions but pump higher at scale)."
        ),
    )

    correlation_mode: Literal["message_metadata", "sidecar_file"] = Field(
        default="message_metadata",
        description=(
            "'message_metadata' (default): no per-pending-approval file at all. A plain Teams chatMessage has no "
            "hidden-metadata field the way Slack does, so the approval's own config (required_approvers, "
            "approver_allowlist, timeout_hours, ...) instead rides inside an Adaptive Card attachment's `content` "
            "-- a custom `_dagster_metadata` key alongside the card's own fields, invisible in the Teams UI (not "
            "rendered; confirmed Graph stores attachment content as an opaque string, not parsed against the "
            "card schema) and read back via the same list-channel-messages call the watcher already needs "
            "(`attachments` comes back inline by default, no extra Graph scope). The watcher discovers pending "
            "approvals by scanning the channel (bounded by history_lookback_hours) instead of globbing a "
            "directory, and keeps its escalation-already-sent / already-resolved bookkeeping in Dagster's native "
            "sensor cursor -- no approval_dir file for any of this (target: human_approval_gate still writes the "
            "one decision-token file that component reads; target: run_request writes no file at all, aside from "
            "the OAuth rotation state file if approval_dir is set). 'sidecar_file': this component's original "
            "behavior -- writes `<approval_dir>/<safe_key>.teams_state.json` at post time and globs it every "
            "tick. Not available for target: run_request."
        ),
    )
    history_lookback_hours: float = Field(
        default=168.0,
        description=(
            "correlation_mode='message_metadata' only: how far back (hours) the watcher scans channel messages "
            "for still-open approval cards, bounding how many pages of the list-channel-messages call it walks "
            "each tick (there's no confirmed server-side date filter for this endpoint, so the bound is applied "
            "client-side against each message's createdDateTime). Should be >= timeout_hours (when set)."
        ),
    )

    run_request_mode: Literal["job", "asset_selection"] = Field(
        default="asset_selection",
        description="target: run_request only. 'job': launch run_request_job_name. 'asset_selection': materialize run_request_asset_selection.",
    )
    run_request_job_name: Optional[str] = Field(
        default=None,
        description="target: run_request + run_request_mode='job' (required then). Job name to launch on quorum.",
    )
    run_request_asset_selection: Optional[List[str]] = Field(
        default=None,
        description="target: run_request + run_request_mode='asset_selection' (required then). Asset keys to materialize on quorum.",
    )
    run_request_on_reject: bool = Field(
        default=True,
        description=(
            "target: run_request only. True (default): a rejection (reject quorum, or a timeout with "
            "on_timeout: reject) also launches the run, tagged '{prefix}/approved: false', so the launched "
            "step must check that tag. False: only an approval launches a run; a rejection is resolved "
            "and logged on the sensor tick without launching anything."
        ),
    )
    run_request_run_config: Optional[Dict[str, Any]] = Field(
        default=None,
        description="target: run_request only. Optional run config passed through to the launched RunRequest.",
    )
    run_request_tag_prefix: str = Field(
        default="approval",
        description=(
            "target: run_request only. Tag namespace on the launched run: '{prefix}/approved' ('true'/'false'), "
            "'{prefix}/approver', '{prefix}/reason', '{prefix}/partition_key'."
        ),
    )

    # Catalog / governance
    group_name: Optional[str] = Field(default=None)
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds. Default: ['human', 'approval', 'teams'].",
    )
    owners: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    description: Optional[str] = Field(default=None)

    # Partitioning
    partition_type: Optional[str] = Field(default=None)

    partition_cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_type='cron'. A cron expression restricting the date axis to a "
            "custom cadence, e.g. '0 0 * * 1-5' for weekdays only (business-day cadence). Built on "
            "Dagster's TimeWindowPartitionsDefinition(cron_schedule=...)."
        ),
    )
    partition_cron_fmt: Optional[str] = Field(
        default="%Y-%m-%d",
        description="strftime format for partition keys produced by partition_type='cron'. Only change this for a sub-daily cron_schedule.",
    )
    partition_end_offset: int = Field(
        default=0,
        description=(
            "Passed through to the underlying Daily/Weekly/Monthly/Hourly/cron "
            "partitions definition. 0 (the Dagster default) means a time-based "
            "partition set only ever holds COMPLETED windows -- e.g. a daily set "
            "never includes today until tomorrow. Set to 1 to include the "
            "current, still-in-progress window."
        ),
    )
    partition_timezone: Optional[str] = Field(
        default=None,
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition (defaults to UTC when unset, matching Dagster's own default).",
    )
    partition_start: Optional[str] = Field(default=None)
    partition_values: Optional[Any] = Field(default=None)
    dynamic_partition_name: Optional[str] = Field(default=None)
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None)
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "sends ONE approval request covering the whole backfill range "
            "(the range's partition keys are joined into a single request/"
            "sidecar-state key, so one approve/reject decision applies to the "
            "entire range as a unit) rather than one request per partition. "
            "'multi_run' launches one run -- and one separate approval request "
            "-- per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when "
            "partition_type is not set."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('kinds', 'owners'), csv=(), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        optional = isinstance(data, dict) and data.get("target") == "agentic_pipeline"
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=optional)

    @model_validator(mode="after")
    def _validate_target_requirements(self):
        if self.target in ("human_approval_gate", "agentic_pipeline") and not self.approval_dir:
            raise ValueError(f"TeamsApprovalGateComponent: target={self.target!r} requires approval_dir.")
        if self.target == "run_request":
            if self.correlation_mode != "message_metadata":
                raise ValueError(
                    "TeamsApprovalGateComponent: target='run_request' requires correlation_mode='message_metadata' "
                    "(there is no sidecar-file form of run_request -- it writes no decision file at all)."
                )
            if self.run_request_mode == "job" and not self.run_request_job_name:
                raise ValueError("TeamsApprovalGateComponent: target='run_request' with run_request_mode='job' requires run_request_job_name.")
            if self.run_request_mode == "asset_selection" and not self.run_request_asset_selection:
                raise ValueError("TeamsApprovalGateComponent: target='run_request' with run_request_mode='asset_selection' requires run_request_asset_selection.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Teams Approval Gate", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"teams_tenant_id_env_var": "tenant_id_env_var", "teams_client_id_env_var": "client_id_env_var", "teams_client_secret_env_var": "secret_env_var", "teams_refresh_token_env_var": "refresh_token_env_var", "teams_state_key": "state_key"})
        asset_name = self.asset_name
        target = self.target
        posted_asset_name = f"{asset_name}_posted"
        posted_key = dg.AssetKey.from_user_string(posted_asset_name)
        run_request_on_reject = self.run_request_on_reject
        upstream_asset_key = self.upstream_asset_key
        if target in ("human_approval_gate", "run_request") and not upstream_asset_key:
            raise ValueError(f"target: {target} requires upstream_asset_key (the asset whose text is posted for approval)")
        approval_dir = self.approval_dir
        correlation_mode = self.correlation_mode
        history_lookback_hours = self.history_lookback_hours
        run_request_mode = self.run_request_mode
        run_request_job_name = self.run_request_job_name
        run_request_asset_selection = self.run_request_asset_selection
        run_request_run_config = self.run_request_run_config
        run_request_tag_prefix = self.run_request_tag_prefix

        tenant_env = self.teams_tenant_id_env_var
        client_id_env = self.teams_client_id_env_var
        client_secret_env = self.teams_client_secret_env_var
        refresh_token_env = self.teams_refresh_token_env_var
        teams_state_key = self.teams_state_key
        team_id = self.teams_team_id
        channel_id = self.teams_channel_id

        mode = self.mode
        if mode not in ("reactions", "reply"):
            raise ValueError(f"mode must be 'reactions' or 'reply'; got {mode!r}")
        approve_reaction = self.approve_reaction
        reject_reaction = self.reject_reaction
        approve_keyword = self.approve_reply_keyword
        reject_keyword = self.reject_reply_keyword
        approve_label = approve_reaction if mode == "reactions" else approve_keyword
        reject_label = reject_reaction if mode == "reactions" else reject_keyword

        message_template = self.message_template or (
            "<b>Approval needed:</b><br/>"
            "<pre>{upstream_text}</pre>"
            "<br/>Answer by {vote_hint}."
            + (" {required_approvers} of {n_allowlisted} people have to agree." if self.required_approvers > 1 else "")
        )
        vote_hint = (
            f"reacting with {approve_label} for yes or {reject_label} for no"
            if mode == "reactions"
            else f"replying {approve_label} for yes or {reject_label} for no"
        )

        required_approvers = self.required_approvers
        approver_allowlist = list(self.approver_allowlist)
        if required_approvers > len(approver_allowlist):
            raise ValueError(
                f"required_approvers={required_approvers} > "
                f"len(approver_allowlist)={len(approver_allowlist)}. Impossible quorum."
            )
        timeout_hours = self.timeout_hours
        on_timeout = self.on_timeout
        if on_timeout not in ("escalate", "reject", "approve"):
            raise ValueError(f"on_timeout must be escalate|reject|approve; got {on_timeout!r}")
        escalate_teams_user = self.escalate_teams_user
        poll_interval_seconds = self.poll_interval_seconds

        if target == "agentic_pipeline":
            return self._build_agentic_pipeline_watcher_defs(
                asset_name=asset_name, approval_dir=approval_dir, tenant_env=tenant_env,
                client_id_env=client_id_env, client_secret_env=client_secret_env, refresh_token_env=refresh_token_env,
                teams_state_key=teams_state_key,
                team_id=team_id, channel_id=channel_id, mode=mode, approve_label=approve_label, reject_label=reject_label,
                message_template=message_template, vote_hint=vote_hint, required_approvers=required_approvers,
                approver_allowlist=approver_allowlist, timeout_hours=timeout_hours, on_timeout=on_timeout,
                escalate_teams_user=escalate_teams_user, poll_interval_seconds=poll_interval_seconds,
            )

        kinds = self.kinds or ["human", "approval", "teams"]
        tag_map = dict(self.tags or {})
        for k in kinds:
            tag_map[f"dagster/kind/{k}"] = ""

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        # ── Asset: post to Teams + record state in a sidecar file ──────
        # Sidecar (per-partition) file: `<approval_dir>/<safe_key>.teams_state.json`

        @dg.asset(
            required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
            key=dg.AssetKey.from_user_string(posted_asset_name),
            description=self.description or f"Teams post seeking approval for {upstream_asset_key}",
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tag_map,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            ins={"upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(upstream_asset_key))},
        )
        def _posted_asset(context: dg.AssetExecutionContext, upstream):
            _sign_in_to_buckets(context, self.bucket_resource_key)
            if context.has_partition_key:
                raw_key = context.partition_key
            elif context.has_partition_key_range:
                raw_key = ",".join(str(k) for k in context.partition_keys)
            elif target == "run_request":  # each question, and each run, is its own request: a new report isn't approved under the old one
                raw_key = str(context.run.tags.get("teams/message_id") or context.run_id)
            else:
                raw_key = "default"
            safe_key = _safe_partition_key(raw_key)

            whole_text = _text_of_this_run(context, upstream_asset_key, _extract_upstream_text(upstream))
            if target == "run_request" and whole_text.strip() in ("", "_(empty)_"):
                context.log.info(f"{upstream_asset_key} is empty this time: nothing to approve, so nobody is asked")
                return {"nothing_to_approve": True}
            upstream_text = whole_text if len(whole_text) <= 2000 else whole_text[:2000] + "… (shortened here)"
            html = message_template.format(
                upstream_text=upstream_text.replace("<", "&lt;").replace(">", "&gt;"),
                approve=approve_label,
                reject=reject_label,
                required_approvers=required_approvers,
                n_allowlisted=len(approver_allowlist),
                partition_key=raw_key,
                mode=mode,
                vote_hint=vote_hint,
            )

            if correlation_mode == "sidecar_file":
                fs = _ApprovalFS(approval_dir)
                fs.mkdir()
                sidecar_path = fs.path(f"{safe_key}{_TEAMS_STATE_SUFFIX}")

                if fs.exists(sidecar_path):
                    state = fs.read_json(sidecar_path)
                    context.log.info(
                        f"[teams_approval] partition {raw_key!r} already posted "
                        f"(id={state.get('message_id')}); reusing existing message."
                    )
                    return state

                teams = _teams(tenant_env, client_id_env, client_secret_env, refresh_token_env, fs, state_key=teams_state_key)
                posted = _post_teams_message(teams, team_id, channel_id, html)
                state = {
                    "message_id": posted["message_id"],
                    "web_url": posted.get("web_url", ""),
                    "team_id": team_id,
                    "channel_id": channel_id,
                    "partition_key": raw_key,
                    "safe_partition_key": safe_key,
                    "posted_at": _now_iso(),
                    "required_approvers": required_approvers,
                    "approver_allowlist": approver_allowlist,
                    "mode": mode,
                    "approve_label": approve_label,
                    "reject_label": reject_label,
                    "timeout_hours": timeout_hours,
                    "on_timeout": on_timeout,
                    "escalate_teams_user": escalate_teams_user,
                    "tenant_env": tenant_env,
                    "client_id_env": client_id_env,
                    "client_secret_env": client_secret_env,
                    "refresh_token_env": refresh_token_env,
                    "approval_dir": fs.root,
                    "escalated_at": None,
                }
                fs.write_json(sidecar_path, state)
                context.log.info(
                    f"[teams_approval] posted to team={team_id} channel={channel_id} for "
                    f"partition {raw_key!r} (id={posted['message_id']})"
                )
                context.add_output_metadata({
                    "teams_team_id": team_id,
                    "teams_channel_id": channel_id,
                    "teams_message_id": posted["message_id"],
                    "teams_web_url": posted.get("web_url", ""),
                    "sidecar_path": sidecar_path,
                    "partition_key": raw_key,
                    "required_approvers": required_approvers,
                    "mode": mode,
                    "allowlisted": ",".join(approver_allowlist),
                })
                return state

            # correlation_mode == "message_metadata": no decision-state file. The approval's config
            # rides inside an Adaptive Card attachment on the Teams message itself; Teams (the
            # channel's own message list) is the source of truth for "have I already posted this".
            fs = _ApprovalFS(approval_dir) if approval_dir else None
            teams = _teams(tenant_env, client_id_env, client_secret_env, refresh_token_env, fs, state_key=teams_state_key)
            thread_id = _thread_of(context.run.tags or {}, team_id, channel_id)

            def in_thread(asked: Dict[str, Any]) -> Dict[str, Any]:
                return {"asked_in_thread": dg.MetadataValue.json({**asked, "thread_id": thread_id})} if thread_id else {}

            existing = _find_existing_teams_approval_message(teams, team_id, channel_id, safe_key, history_lookback_hours, asset_name, thread_id)
            if existing:
                context.log.info(
                    f"[teams_approval] partition {raw_key!r} already posted "
                    f"(id={existing['message_id']}); reusing existing message (discovered via "
                    f"an Adaptive Card attachment, no local file)."
                )
                context.add_output_metadata({
                    "teams_team_id": team_id, "teams_channel_id": channel_id,
                    "teams_message_id": existing["message_id"], "partition_key": raw_key,
                    "correlation_mode": "message_metadata",
                    **in_thread(existing),
                })
                return existing

            event_payload = {
                "gate": asset_name,
                "run_id": context.run_id,
                "safe_key": safe_key,
                "partition_key": raw_key,
                "required_approvers": required_approvers,
                "approver_allowlist": approver_allowlist,
                "mode": mode,
                "approve_label": approve_label,
                "reject_label": reject_label,
                "timeout_hours": timeout_hours,
                "on_timeout": on_timeout,
                "escalate_teams_user": escalate_teams_user,
                "posted_at": _now_iso(),
            }
            asked = {k: v for k, v in (context.run.tags or {}).items() if k in _TEAMS_RUN_TAGS}
            if asked:  # the answer belongs in the conversation it came from
                event_payload["forward_tags"] = asked
            posted = _post_teams_message(teams, team_id, channel_id, html, event_payload, thread_id)
            context.log.info(
                f"[teams_approval] posted to team={team_id} channel={channel_id} for partition "
                f"{raw_key!r} (id={posted['message_id']}) -- correlation via an Adaptive Card "
                f"attachment, no local file."
            )
            context.add_output_metadata({
                "teams_team_id": team_id,
                "teams_channel_id": channel_id,
                "teams_message_id": posted["message_id"],
                "teams_web_url": posted.get("web_url", ""),
                "partition_key": raw_key,
                "required_approvers": required_approvers,
                "mode": mode,
                "allowlisted": ",".join(approver_allowlist),
                "correlation_mode": "message_metadata",
                # What was shown is what gets sent: by the time somebody says yes, the asset may hold the answer to another question.
                "asked_about": upstream_asset_key, "approval_text": dg.MetadataValue.text(whole_text),
                **in_thread({"message_id": posted["message_id"], "payload": event_payload}),
            })
            return {"message_id": posted["message_id"], "web_url": posted.get("web_url", ""), "payload": event_payload}

        # ── Sensor: poll reactions/replies + write token on quorum ─────

        sensor_name = f"{asset_name}_watcher"

        def _watch_sidecar_file(context: dg.SensorEvaluationContext):
            fs = _ApprovalFS(approval_dir)
            if not fs.is_uri and not Path(fs.root).exists():
                return dg.SensorResult(skip_reason=f"approval_dir does not exist yet: {fs.root}")

            sidecars = fs.glob(f"*{_TEAMS_STATE_SUFFIX}")
            if not sidecars:
                return dg.SensorResult(skip_reason="no partitions posted yet")

            actions: List[str] = []
            for sidecar in sidecars:
                try:
                    state = fs.read_json(sidecar)
                except Exception as e:  # noqa: BLE001
                    context.log.warning(f"skipping malformed sidecar {sidecar}: {e}")
                    continue

                safe_key = state["safe_partition_key"]
                token_path = fs.path(f"{safe_key}.json")
                if fs.exists(token_path):
                    continue  # already resolved

                try:
                    teams = _teams(
                        state["tenant_env"], state["client_id_env"], state["client_secret_env"], state["refresh_token_env"], fs, longest_wait=2,
                        state_key=teams_state_key,
                    )
                    votes = _fetch_votes(
                        teams, state["team_id"], state["channel_id"], state["message_id"], state["mode"],
                        state["approve_label"], state["reject_label"], state["approver_allowlist"],
                    )
                except Exception as e:  # noqa: BLE001
                    context.log.error(
                        f"Teams fetch failed for {safe_key}: {e}. Skipping this tick."
                    )
                    continue

                required = state["required_approvers"]
                token_body: Optional[Dict[str, Any]] = None

                if len(votes["approve"]) >= required:
                    token_body = {
                        "approved": True,
                        "approver": ",".join(votes["approve"]),
                        "reason": f"Teams quorum reached: {len(votes['approve'])}/{required} approved",
                        "timestamp": _now_iso(),
                        "source": "teams_approval_gate",
                        "teams_message_id": state["message_id"],
                        "via": "graph.microsoft.com",
                    }
                elif len(votes["reject"]) >= required:
                    token_body = {
                        "approved": False,
                        "approver": ",".join(votes["reject"]),
                        "reason": f"Teams rejection quorum reached: {len(votes['reject'])}/{required} rejected",
                        "timestamp": _now_iso(),
                        "source": "teams_approval_gate",
                        "teams_message_id": state["message_id"],
                        "via": "graph.microsoft.com",
                    }
                else:
                    timeout = state.get("timeout_hours")
                    if timeout is not None:
                        posted = datetime.fromisoformat(state["posted_at"])
                        if datetime.now(timezone.utc) - posted > timedelta(hours=timeout):
                            on_to = state["on_timeout"]
                            if on_to == "reject":
                                token_body = {
                                    "approved": False,
                                    "approver": "timeout",
                                    "reason": f"Timed out after {timeout}h with no quorum; auto-rejected.",
                                    "timestamp": _now_iso(),
                                    "source": "teams_approval_gate",
                                }
                            elif on_to == "approve":
                                token_body = {
                                    "approved": True,
                                    "approver": "timeout",
                                    "reason": f"Timed out after {timeout}h with no quorum; auto-approved (per policy).",
                                    "timestamp": _now_iso(),
                                    "source": "teams_approval_gate",
                                }
                            elif (on_to == "escalate"
                                  and state.get("escalate_teams_user")
                                  and not state.get("escalated_at")):
                                # Post an escalation reply ONCE, keep waiting.
                                try:
                                    mention_html = (
                                        f"<at id=\"0\">{state['escalate_teams_user']}</at>"
                                    )
                                    escalation_body = (
                                        f"{mention_html} — approval on this partition "
                                        f"(<code>{state['partition_key']}</code>) has been "
                                        f"pending for {timeout}h. Please review."
                                    )
                                    teams.reply(
                                        state["team_id"], state["channel_id"],
                                        state["message_id"], escalation_body,
                                    )
                                    state["escalated_at"] = _now_iso()
                                    fs.write_json(sidecar, state)
                                    actions.append(f"{safe_key}: escalated")
                                except Exception as e:  # noqa: BLE001
                                    context.log.warning(f"escalation post failed for {safe_key}: {e}")

                if token_body is not None:
                    fs.write_json(token_path, token_body)
                    actions.append(
                        f"{safe_key}: wrote token ({'approved' if token_body['approved'] else 'rejected'})"
                    )

            if not actions:
                return dg.SensorResult(skip_reason=f"polled {len(sidecars)} partition(s); no quorum changes")
            return dg.SensorResult(skip_reason="; ".join(actions))

        def _watch_message_metadata(context: dg.SensorEvaluationContext):
            try:
                cur = json.loads(context.cursor) if context.cursor else {}
            except Exception:  # noqa: BLE001
                cur = {}
            resolved_ids = set(cur.get("resolved_ids") or [])
            escalated_ids = set(cur.get("escalated_ids") or [])

            fs = _ApprovalFS(approval_dir) if approval_dir else None
            try:
                teams = _teams(tenant_env, client_id_env, client_secret_env, refresh_token_env, fs, longest_wait=2, state_key=teams_state_key)
                pending = _scan_pending_teams_approval_messages(teams, team_id, channel_id, history_lookback_hours, resolved_ids, asset_name)
            except Exception as e:  # noqa: BLE001
                context.log.error(f"Teams channel scan failed: {e}. Skipping this tick.")
                return dg.SensorResult(skip_reason=f"Teams channel scan failed: {e}", cursor=context.cursor)
            try:
                pending += _asked_in_threads(context.instance, posted_key, history_lookback_hours, resolved_ids)
            except Exception as e:  # noqa: BLE001 -- what was asked in the channel itself still counts
                context.log.warning(f"could not look up what was asked in threads: {e}")

            if not pending:
                return dg.SensorResult(skip_reason="no open approval messages in the scanned window", cursor=context.cursor)

            actions: List[str] = []
            run_requests: List[dg.RunRequest] = []
            newly_resolved: List[str] = []
            newly_escalated: List[str] = []

            for item in pending:
                message_id, payload = item["message_id"], item["payload"]
                safe_key = payload.get("safe_key", "default")

                if target == "human_approval_gate":
                    token_fs = _ApprovalFS(approval_dir)
                    if token_fs.exists(token_fs.path(f"{safe_key}.json")):
                        newly_resolved.append(message_id)
                        continue

                try:
                    teams = _teams(tenant_env, client_id_env, client_secret_env, refresh_token_env, fs, longest_wait=2, state_key=teams_state_key)
                    votes = _fetch_votes(
                        teams, team_id, channel_id, message_id, payload["mode"],
                        payload["approve_label"], payload["reject_label"], payload["approver_allowlist"], item.get("thread_id"),
                    )
                except Exception as e:  # noqa: BLE001
                    context.log.error(f"Teams fetch failed for id={message_id}: {e}. Skipping this tick.")
                    continue

                required = payload["required_approvers"]
                decision: Optional[tuple] = None  # (approved, approver, reason)
                if len(votes["approve"]) >= required:
                    decision = (True, ",".join(votes["approve"]), f"Teams quorum reached: {len(votes['approve'])}/{required} approved")
                elif len(votes["reject"]) >= required:
                    decision = (False, ",".join(votes["reject"]), f"Teams rejection quorum reached: {len(votes['reject'])}/{required} rejected")
                else:
                    timeout = payload.get("timeout_hours")
                    if timeout is not None:
                        posted_at = datetime.fromisoformat(payload["posted_at"])
                        if datetime.now(timezone.utc) - posted_at > timedelta(hours=timeout):
                            on_to = payload["on_timeout"]
                            if on_to == "reject":
                                decision = (False, "timeout", f"Timed out after {timeout}h with no quorum; auto-rejected.")
                            elif on_to == "approve":
                                decision = (True, "timeout", f"Timed out after {timeout}h with no quorum; auto-approved (per policy).")
                            elif on_to == "escalate" and payload.get("escalate_teams_user") and message_id not in escalated_ids:
                                try:
                                    mention_html = f"<at id=\"0\">{payload['escalate_teams_user']}</at>"
                                    escalation_body = (
                                        f"{mention_html} — approval on this partition "
                                        f"(<code>{payload.get('partition_key', safe_key)}</code>) has been "
                                        f"pending for {timeout}h. Please review."
                                    )
                                    teams.reply(team_id, channel_id, item.get("thread_id") or message_id, escalation_body)
                                    newly_escalated.append(message_id)
                                    actions.append(f"{safe_key}: escalated")
                                except Exception as e:  # noqa: BLE001
                                    context.log.warning(f"escalation post failed for {safe_key}: {e}")

                if decision is not None:
                    approved, approver, reason = decision
                    if item.get("thread_id") and not approved:
                        try:
                            teams.reply(team_id, channel_id, item["thread_id"], "Nobody approved this in time, so I stopped here."
                                        if approver == "timeout" else "That was not approved, so I stopped here.")
                        except Exception as e:  # noqa: BLE001 -- the decision itself still counts
                            context.log.warning(f"could not say in the thread that {safe_key} was not approved: {e}")
                    if target == "human_approval_gate":
                        token_body = {
                            "approved": approved, "approver": approver, "reason": reason,
                            "timestamp": _now_iso(), "source": "teams_approval_gate",
                            "teams_message_id": message_id, "via": "graph.microsoft.com",
                        }
                        token_fs = _ApprovalFS(approval_dir)
                        token_fs.mkdir()
                        token_fs.write_json(token_fs.path(f"{safe_key}.json"), token_body)
                        actions.append(f"{safe_key}: wrote token ({'approved' if approved else 'rejected'})")
                    elif not approved and not run_request_on_reject:
                        actions.append(f"{safe_key}: rejected ({reason}); run_request_on_reject is false, so no run was launched")
                    else:  # target == "run_request"
                        run_key = f"{sensor_name}:{team_id}:{channel_id}:{message_id}"
                        tags = {
                            f"{run_request_tag_prefix}/approved": str(approved).lower(),
                            f"{run_request_tag_prefix}/approver": approver,
                            f"{run_request_tag_prefix}/reason": reason,
                            f"{run_request_tag_prefix}/partition_key": payload.get("partition_key", safe_key),
                            f"{run_request_tag_prefix}/asked_in_run": str(payload.get("run_id") or ""),
                        }
                        for k, v in (payload.get("forward_tags") or {}).items():
                            tags.setdefault(str(k), str(v))
                        if run_request_mode == "job":
                            run_requests.append(dg.RunRequest(
                                run_key=run_key, job_name=run_request_job_name,
                                tags=tags, run_config=run_request_run_config,
                            ))
                        else:
                            run_requests.append(dg.RunRequest(
                                run_key=run_key,
                                asset_selection=[dg.AssetKey.from_user_string(k) for k in (run_request_asset_selection or [])],
                                tags=tags, run_config=run_request_run_config,
                            ))
                        actions.append(f"{safe_key}: fired run_request ({'approved' if approved else 'rejected'})")
                    newly_resolved.append(message_id)

            new_cursor = json.dumps({
                "resolved_ids": sorted(resolved_ids | set(newly_resolved))[-500:],
                "escalated_ids": sorted(escalated_ids | set(newly_escalated))[-500:],
            })

            if run_requests:
                return dg.SensorResult(run_requests=run_requests, cursor=new_cursor)
            if not actions:
                return dg.SensorResult(skip_reason=f"scanned {len(pending)} open approval message(s); no quorum changes", cursor=new_cursor)
            return dg.SensorResult(skip_reason="; ".join(actions), cursor=new_cursor)

        # target: run_request -- the sensor must declare what its RunRequests target, or Dagster
        # refuses them at tick time ("RunRequest for a sensor lacking a specified target").
        watcher_target: Dict[str, Any] = {}
        if target == "run_request":
            if run_request_mode == "job":
                watcher_target["job_name"] = run_request_job_name
            else:
                watcher_target["asset_selection"] = [dg.AssetKey.from_user_string(k) for k in (run_request_asset_selection or [])]

        @dg.sensor(
            required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
            name=sensor_name,
            minimum_interval_seconds=poll_interval_seconds,
            default_status=dg.DefaultSensorStatus.RUNNING,
            **watcher_target,
        )
        def _watcher(context: dg.SensorEvaluationContext):
            _sign_in_to_buckets(context, self.bucket_resource_key)
            if teams_state_key:
                context.instance  # opens Dagster's storage in this thread: the sign-in is kept there
            if correlation_mode == "sidecar_file":
                return _watch_sidecar_file(context)
            return _watch_message_metadata(context)

        return dg.Definitions(assets=[_posted_asset], sensors=[_watcher])

    def _build_agentic_pipeline_watcher_defs(
        self, *, asset_name, approval_dir, tenant_env, client_id_env, client_secret_env, refresh_token_env,
        teams_state_key, team_id, channel_id, mode, approve_label, reject_label, message_template, vote_hint, required_approvers,
        approver_allowlist, timeout_hours, on_timeout, escalate_teams_user, poll_interval_seconds,
    ) -> dg.Definitions:
        """target: agentic_pipeline. No asset -- there is no single upstream asset to post; the pipeline's own
        `approve` step (mode: park) is the source. Watches `<approval_dir>/pending/*.json` (the review queue
        agentic_pipeline itself writes) instead of an upstream asset's materialization, and on quorum writes the
        decision through `_approve_pending_record()` so the fingerprint is copied in correctly and the pipeline's
        own resume sensor honours it."""
        sensor_name = f"{asset_name}_pending_watcher"

        @dg.sensor(required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
                   name=sensor_name, minimum_interval_seconds=poll_interval_seconds, default_status=dg.DefaultSensorStatus.RUNNING)
        def _pending_watcher(context: dg.SensorEvaluationContext):
            _sign_in_to_buckets(context, self.bucket_resource_key)
            if teams_state_key:
                context.instance  # opens Dagster's storage in this thread: the sign-in is kept there
            fs = _ApprovalFS(approval_dir)
            if not fs.is_uri and not Path(fs.root).exists():
                return dg.SensorResult(skip_reason=f"approval_dir does not exist yet: {fs.root}")

            pending_paths = fs.glob("pending/*.json")
            if not pending_paths:
                return dg.SensorResult(skip_reason="no pending approvals")

            actions: List[str] = []
            for pending_path in pending_paths:
                try:
                    pend = fs.read_json(pending_path)
                except Exception as e:  # noqa: BLE001
                    context.log.warning(f"skipping malformed pending record {pending_path}: {e}")
                    continue

                key = pend.get("key")
                if not key:
                    continue
                tok = _read_or_none(fs, fs.path(f"{key}.json"))
                if _is_decided(pend, tok):
                    continue  # agentic_pipeline's own resume sensor picks this up

                sidecar_path = fs.path(f"{key}{_TEAMS_STATE_SUFFIX}")
                before = _read_or_none(fs, sidecar_path)
                if before is None or not _still_asks(before, pend, tok):
                    html = message_template.format(
                        upstream_text=(pend.get("summary") or pend.get("preview") or "(no summary provided)").replace("<", "&lt;").replace(">", "&gt;"),
                        approve=approve_label, reject=reject_label, required_approvers=required_approvers,
                        n_allowlisted=len(approver_allowlist), partition_key=key, mode=mode, vote_hint=vote_hint,
                    )
                    teams = _teams(tenant_env, client_id_env, client_secret_env, refresh_token_env, fs, longest_wait=2, state_key=teams_state_key)
                    thread_id = _thread_of(pend.get("asked_in") or {}, team_id, channel_id)
                    card = {"gate": asset_name, "safe_key": key} if thread_id else None  # tells typed answers to it from those to the next
                    posted = _post_teams_message(teams, team_id, channel_id, html, card, thread_id)
                    if before and not (tok and str(tok.get("approved_at") or "") >= str(before.get("posted_at") or "")):
                        try:
                            teams.reply(before["team_id"], before["channel_id"], before.get("thread_id") or before["message_id"], "This has changed since. Please answer the new request instead.")
                        except Exception as e:  # noqa: BLE001 -- a courtesy
                            context.log.warning(f"could not say that the earlier request for {key} is replaced: {e}")
                    state = {
                        "fingerprint": pend.get("fingerprint"), "thread_id": thread_id,
                        "message_id": posted["message_id"], "web_url": posted.get("web_url", ""),
                        "team_id": team_id, "channel_id": channel_id, "partition_key": key,
                        "safe_partition_key": key, "posted_at": _now_iso(), "required_approvers": required_approvers,
                        "approver_allowlist": approver_allowlist, "mode": mode, "approve_label": approve_label,
                        "reject_label": reject_label, "timeout_hours": timeout_hours, "on_timeout": on_timeout,
                        "escalate_teams_user": escalate_teams_user, "tenant_env": tenant_env,
                        "client_id_env": client_id_env, "client_secret_env": client_secret_env,
                        "refresh_token_env": refresh_token_env, "approval_dir": fs.root, "escalated_at": None,
                    }
                    fs.write_json(sidecar_path, state)
                    actions.append(f"{key}: posted")
                    continue

                state = fs.read_json(sidecar_path)
                try:
                    teams = _teams(state["tenant_env"], state["client_id_env"], state["client_secret_env"], state["refresh_token_env"], fs, longest_wait=2, state_key=teams_state_key)
                    votes = _fetch_votes(teams, state["team_id"], state["channel_id"], state["message_id"], state["mode"],
                                         state["approve_label"], state["reject_label"], state["approver_allowlist"], state.get("thread_id"))
                except Exception as e:  # noqa: BLE001
                    context.log.error(f"Teams fetch failed for {key}: {e}. Skipping this tick.")
                    continue

                required = state["required_approvers"]
                decision = None  # (approved, approver, reason)
                if len(votes["approve"]) >= required:
                    decision = (True, ",".join(votes["approve"]), f"Teams quorum reached: {len(votes['approve'])}/{required} approved")
                elif len(votes["reject"]) >= required:
                    decision = (False, ",".join(votes["reject"]), f"Teams rejection quorum reached: {len(votes['reject'])}/{required} rejected")
                else:
                    timeout = state.get("timeout_hours")
                    if timeout is not None:
                        posted_at = datetime.fromisoformat(state["posted_at"])
                        if datetime.now(timezone.utc) - posted_at > timedelta(hours=timeout):
                            on_to = state["on_timeout"]
                            if on_to == "reject":
                                decision = (False, "timeout", f"Timed out after {timeout}h with no quorum; auto-rejected.")
                            elif on_to == "approve":
                                decision = (True, "timeout", f"Timed out after {timeout}h with no quorum; auto-approved (per policy).")
                            elif on_to == "escalate" and state.get("escalate_teams_user") and not state.get("escalated_at"):
                                try:
                                    mention_html = f"<at id=\"0\">{state['escalate_teams_user']}</at>"
                                    escalation_body = f"{mention_html} — approval pending `{key}` has been waiting {timeout}h. Please review."
                                    teams.reply(state["team_id"], state["channel_id"], state.get("thread_id") or state["message_id"], escalation_body)
                                    state["escalated_at"] = _now_iso()
                                    fs.write_json(sidecar_path, state)
                                    actions.append(f"{key}: escalated")
                                except Exception as e:  # noqa: BLE001
                                    context.log.warning(f"escalation post failed for {key}: {e}")

                if decision is not None:
                    approved, approver, reason = decision
                    try:
                        _approve_pending_record(approval_dir, key, approved=approved, approver=approver, reason=reason)
                        actions.append(f"{key}: wrote decision ({'approved' if approved else 'rejected'})")
                    except FileNotFoundError:
                        context.log.warning(f"pending record for {key!r} disappeared before a decision could be written (already resolved?)")

            if not actions:
                return dg.SensorResult(skip_reason=f"polled {len(pending_paths)} pending approval(s); no quorum changes")
            return dg.SensorResult(skip_reason="; ".join(actions))

        return dg.Definitions(sensors=[_pending_watcher])

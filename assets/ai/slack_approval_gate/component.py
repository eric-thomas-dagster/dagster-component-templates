"""SlackApprovalGateComponent.

Human-in-the-loop approval via Slack reactions. Three `target` modes:

- `human_approval_gate` (default): composes with the existing
  `HumanApprovalGateComponent` — Slack side handles posting + reaction
  polling + quorum accounting; when quorum is reached, this component
  writes the same JSON token file that gate already reads.
- `agentic_pipeline`: watches agentic_pipeline's own pending-approval
  queue directly (see `target` field docs).
- `run_request`: no token file at all — on quorum, the watcher fires a
  `RunRequest` directly (a job launch or an asset materialization),
  with the decision on its tags. Use this when there's no separate gate
  component to hand a token to and you just want "Slack reaction ->
  Dagster run."

## Why reactions polling (not interactive buttons)

Interactive buttons + slash commands require a public webhook Slack can
POST to. That doesn't work in Dagster+ Serverless (containers are
short-lived, no fixed URL). Reactions polling is pure outbound HTTPS to
Slack's API — works everywhere Dagster runs. Trade-off: 30-60s
approval-detection latency instead of instant. Fine for humans.

## `correlation_mode`: no sidecar file by default

The original version of this component tracked each pending approval's
own config (required approvers, allowlist, timeout, ...) in a sidecar
file (`<approval_dir>/<safe_key>.slack_state.json`) written at post time
and globbed on every sensor tick. `correlation_mode='message_metadata'`
(the new default) instead embeds that same config as hidden metadata on
the Slack message itself (`chat.postMessage`'s own `metadata` param --
invisible in the UI, read back via
`conversations.history(include_all_metadata=true)` under the same scope
already needed to read channel history, no extra Slack app scope). The
watcher discovers pending approvals by scanning the channel instead of
globbing a directory, and keeps escalation-already-sent /
already-resolved bookkeeping in Dagster's own native sensor cursor --
not a file. The posting asset is idempotent the same way: it searches
recent channel history for an already-posted message before posting a
new one, using Slack itself (not a local file) as the source of truth.
Set `correlation_mode='sidecar_file'` to restore the original behavior.

## Emits (per YAML instance)

1. **`{asset_name}_posted` asset** (partitioned, target:
   human_approval_gate / run_request only). Materialization posts the
   report to Slack and seeds it with approve/reject emoji reactions (so
   voters see the buttons).
2. **`{asset_name}_watcher` sensor** (default_status: RUNNING). Polls
   Slack every `poll_interval_seconds` for each still-open approval.
   Counts allowlisted reactions; on quorum, writes the token
   `HumanApprovalGateComponent` reads (target: human_approval_gate) or
   fires a `RunRequest` directly (target: run_request).

For target: human_approval_gate, pair with a `HumanApprovalGateComponent`
(`upstream_asset_key: {same_report_asset_key}` + `approval_dir:
{same_dir}`) to complete the gate — Slack handles the human side, the
existing gate handles the downstream asset-check + blocking.
"""

import json
import os
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field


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
# Kept inline per DCC's self-contained convention. Backward-compat:
# plain paths (e.g. `/tmp/approvals`) use pathlib directly; only URIs
# require fsspec + the appropriate driver.
class _ApprovalFS:
    """Uniform read/write over `approval_dir`. Plain paths use pathlib
    (no fsspec dep); URIs (`s3://`, `gs://`, `abfs://`) route through
    fsspec + the appropriate driver (`s3fs` / `gcsfs` / `adlfs` —
    install what you need)."""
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


# ── Partition helper (matches HumanApprovalGateComponent shape) ───────

def _build_partitions_def(
    partition_type, partition_start, partition_values,
    dynamic_partition_name, partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )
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
    """Same sanitization as HumanApprovalGateComponent — composite keys
    like `dagster-io/dagster#30000` land as single-segment filenames."""
    return raw.replace("/", "_").replace("\\", "_")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


# BEGIN agentic-pipeline approval contract (inlined per this repo's self-contained-component convention rather than
# importing agentic_pipeline's component.py -- that file is not on the import path outside a built/installed wheel
# (`assets/` is nested under `dagster_community_components/` only by hatchling's force-include at build time, so
# `from dagster_community_components.assets...` fails against this repo's own source checkout, which is exactly how
# this repo's own tests run), and it would also pull agentic_pipeline's heavy deps (litellm, sqlalchemy, jsonschema)
# into a component that doesn't need them. Mirrors agentic_pipeline's own `approve_pending()` byte-for-byte -- same
# pending-record read + token-write shape -- checked against the real source in tests/test_drift.py.)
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
    """Prefer `text` / `content` / an agent's `final_answer` / str-coerce."""
    if isinstance(upstream, dict):
        for k in ("text", "content", "value", "final_answer", "answer"):
            v = upstream.get(k)
            if isinstance(v, str):
                return v
        return json.dumps(upstream, default=str)[:4000]
    if isinstance(upstream, str):
        return upstream
    return str(upstream)


# ── Slack helpers ─────────────────────────────────────────────────────

_SLACK_STATE_SUFFIX = ".slack_state.json"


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


def _post_slack_message(
    slack, channel: str, text: str, approve_emoji: str, reject_emoji: str, ping_users: List[str],
    event_payload: Optional[Dict[str, Any]] = None, thread_ts: Optional[str] = None,
) -> Dict[str, Any]:
    """Post, with approve/reject reactions so voters see the buttons. `event_payload` rides along unseen, see below."""
    pings = " ".join(f"<@{u}>" for u in ping_users) + " " if ping_users else ""
    metadata = {"event_type": _APPROVAL_EVENT_TYPE, "event_payload": event_payload} if event_payload is not None else None
    more = {"thread_ts": thread_ts} if thread_ts else {}
    posted = slack.post_message(channel, f"{pings}{text}", metadata=metadata, **more)
    message_ts, channel_id = posted["ts"], posted["channel"]
    for emoji in (approve_emoji, reject_emoji):
        try:
            slack.add_reaction(channel_id, message_ts, emoji)
        except Exception:  # noqa: BLE001 -- the emoji may not exist in the workspace; people can still add it themselves
            pass
    return {"message_ts": message_ts, "channel_id": channel_id}


def _classify_votes(
    reactions: Dict[str, List[str]],
    approve_emoji: str,
    reject_emoji: str,
    allowlist: List[str],
    bot_user_id: Optional[str],
) -> Dict[str, List[str]]:
    """Filter reactions to allowlisted users. Bot's own seed reactions
    don't count as votes."""
    allowset = set(allowlist)
    exclude = {bot_user_id} if bot_user_id else set()
    approvers = [u for u in reactions.get(approve_emoji, []) if u in allowset and u not in exclude]
    rejecters = [u for u in reactions.get(reject_emoji, []) if u in allowset and u not in exclude]
    return {"approve": approvers, "reject": rejecters}


# ── correlation_mode='message_metadata': no sidecar file at all ───────
# `chat.postMessage`'s own `metadata` parameter (`{event_type, event_payload}`) is invisible in
# the Slack UI but round-trips through `conversations.history(include_all_metadata=true)` under
# the SAME scope already needed to read channel history -- no extra Slack app scope. This lets a
# pending approval's own config (required_approvers, allowlist, timeout, ...) ride inside the
# Slack message itself, so the watcher discovers "what's pending" by scanning the channel instead
# of globbing a directory, and the posting asset discovers "have I already posted this" the same
# way -- Slack is the source of truth, not a local file.
_APPROVAL_EVENT_TYPE = "dagster_approval_v1"


def _iter_approval_metadata_messages(slack, channel: str, lookback_hours: float):
    """Yields {message_ts, payload} for every dagster_approval_v1-tagged message in `channel`
    within the last `lookback_hours`."""
    import time as _time

    for m in slack.iter_channel(channel, oldest=str(_time.time() - lookback_hours * 3600), include_all_metadata=True):
        meta = m.get("metadata") or {}
        if meta.get("event_type") == _APPROVAL_EVENT_TYPE:
            yield {"message_ts": m["ts"], "payload": meta.get("event_payload") or {}}


def _find_existing_approval_message(slack, channel: str, safe_key: str, lookback_hours: float, gate: str, thread_ts: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Search recent channel history for a still-open approval message already posted for
    `safe_key` -- makes (re-)materializing the posting asset idempotent with no local file,
    using Slack itself as the source of truth for "have I already posted this"."""
    if thread_ts:  # a channel's history leaves out what is inside its threads
        found = ({"message_ts": m["ts"], "payload": (m.get("metadata") or {}).get("event_payload") or {}, "thread_ts": thread_ts}
                 for m in slack.read_thread(channel, thread_ts, include_all_metadata=True)
                 if (m.get("metadata") or {}).get("event_type") == _APPROVAL_EVENT_TYPE)
    else:
        found = _iter_approval_metadata_messages(slack, channel, lookback_hours)
    for item in found:
        if item["payload"].get("safe_key") == safe_key and item["payload"].get("gate") == gate:
            return item
    return None


def _scan_pending_approval_messages(slack, channel: str, lookback_hours: float, skip_ts: set, gate: str) -> List[Dict[str, Any]]:
    """This gate's still-open approval messages in the channel (within the lookback window), excluding
    any `message_ts` already known-resolved per the sensor's own cursor. Other gates can ask in the same channel:
    a yes to theirs must not start what this one starts."""
    return [
        item for item in _iter_approval_metadata_messages(slack, channel, lookback_hours)
        if item["message_ts"] not in skip_ts and item["payload"].get("gate") == gate
    ]


def _asked_in_threads(instance, posted_key: dg.AssetKey, lookback_hours: float, skip_ts: set) -> List[Dict[str, Any]]:
    """This gate's still-open requests inside threads. A channel's history doesn't list those, so they come from what Dagster kept
    of the step that asked."""
    import time as _time

    records = instance.fetch_materializations(
        dg.AssetRecordsFilter(asset_key=posted_key, after_timestamp=_time.time() - lookback_hours * 3600), limit=200).records
    out: Dict[str, Dict[str, Any]] = {}
    for r in records:
        md = (r.asset_materialization.metadata or {}) if r.asset_materialization else {}
        asked = getattr(md.get("asked_in_thread"), "data", None)
        if isinstance(asked, dict) and asked.get("message_ts") and asked["message_ts"] not in skip_ts:
            out.setdefault(asked["message_ts"], asked)
    return list(out.values())


_SLACK_RUN_TAGS = ("slack/channel", "slack/thread_ts", "slack/message_ts", "slack/user", "slack/placeholder_ts")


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


class SlackApprovalGateComponent(dg.Component, dg.Model, dg.Resolvable):
    """Slack-native HITL approval gate. Composes with
    `HumanApprovalGateComponent` — Slack side handles posting + reaction
    polling + quorum; the existing gate consumes the resulting token
    unchanged.

    Emits one asset (`{asset_name}_posted`) + one sensor
    (`{asset_name}_watcher`). Every partition that hasn't been tokened
    yet is polled every `poll_interval_seconds`.
    """

    asset_name: str = Field(
        description="Base name. Emits `{asset_name}_posted` asset + `{asset_name}_watcher` sensor (target: human_approval_gate / run_request), or `{asset_name}_pending_watcher` sensor only (target: agentic_pipeline)."
    )
    target: Literal["human_approval_gate", "agentic_pipeline", "run_request"] = Field(
        default="human_approval_gate",
        description=(
            "'human_approval_gate' (default): post `upstream_asset_key`'s text, write a bare decision token for a "
            "separately-configured `HumanApprovalGateComponent` to consume -- unchanged from this component's "
            "original behavior. "
            "'agentic_pipeline': instead of posting an upstream asset, watch `<approval_dir>/pending/*.json` "
            "records -- the review queue agentic_pipeline's own `approve` op writes when it has `mode: park` -- "
            "post each pending record's `summary` to Slack, and on quorum write the decision the same way "
            "agentic_pipeline's own `approve_pending()` reviewer-tooling helper does (copies the pending record's "
            "fingerprint into the token), so the pipeline's own `<asset>_approval_resume_sensor` honours it. "
            "`upstream_asset_key` is ignored in this mode (there is no single upstream asset -- the pipeline's own "
            "`approve` step is the source of what gets posted); no asset is emitted, only the watcher sensor. "
            "'run_request': same posting behavior as human_approval_gate, but on quorum the watcher directly fires "
            "a `RunRequest` (run_request_mode / run_request_job_name / run_request_asset_selection) with the "
            "decision on its tags -- no token file, no approval_dir, no separate HumanApprovalGateComponent at all. "
            "Requires correlation_mode='message_metadata' (the default)."
        ),
    )
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description=(
            "target: human_approval_gate / run_request only (required there, ignored for target: agentic_pipeline). "
            "Upstream asset whose text is posted to Slack for approval. "
            "String (not AssetKey object); multi-part keys use slash notation."
        )
    )
    approval_dir: Optional[str] = Field(
        default=None,
        description=(
            "Required for target: human_approval_gate / agentic_pipeline; unused (and may be left unset) for "
            "target: run_request, which writes no file at all. target: human_approval_gate -- when quorum is "
            "reached, writes `<safe_partition_key>.json` here, matching `HumanApprovalGateComponent`'s own "
            "`approval_dir` so the existing gate + sensor pipeline just works. target: agentic_pipeline -- the SAME "
            "`approval_dir` your pipeline's `approve` step uses; this component reads `<approval_dir>/pending/*.json` "
            "from it and writes `<approval_dir>/<key>.json` decisions back into it."
        )
    )
    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. Used when approval_dir is a bucket of that kind. Default: the machine's own sign-in.")

    # Slack config
    slack_channel: str = Field(
        description="Channel to post to (either `C123ABC456` id or `#channel-name`)."
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Slack connection in this project (a slack_resource component). It fills in whichever of these are left empty: slack_bot_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    slack_bot_token_env_var: str = Field(
        default="SLACK_BOT_TOKEN",
        description=(
            "Env var holding the bot's `xoxb-...` token. Bot needs the "
            "`chat:write` + `reactions:read` + `reactions:write` scopes."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    approve_emoji: str = Field(
        default="white_check_mark",
        description="Emoji name (no colons) approvers react with. Default `white_check_mark` (✅)."
    )
    reject_emoji: str = Field(
        default="x",
        description="Emoji name (no colons) for explicit rejection. Default `x` (❌)."
    )
    ping_users_on_post: Optional[List[str]] = Field(
        default=None,
        description="Optional Slack user IDs (`U123...`) to @-mention in the initial post so they get a notification."
    )
    message_template: Optional[str] = Field(
        default=None,
        description=(
            "Optional custom message template. Placeholders: "
            "`{upstream_text}` (full upstream text, truncated to 2000 chars), "
            "`{approve_emoji}`, `{reject_emoji}`, `{required_approvers}`, "
            "`{n_allowlisted}`, `{partition_key}`. Default: "
            "`*Approval needed:* {upstream_text} — react :{approve_emoji}: to approve, :{reject_emoji}: to reject. Requires {required_approvers} of {n_allowlisted} allowlisted approvers.`"
        )
    )

    # Quorum + timeout
    required_approvers: int = Field(
        default=1,
        description="How many allowlisted approvers must react with `approve_emoji` before the token is written."
    )
    approver_allowlist: List[str] = Field(
        description="Slack user IDs (`U123...`) allowed to vote. Reactions from anyone else are ignored."
    )
    timeout_hours: Optional[float] = Field(
        default=None,
        description="Optional. If quorum isn't reached within this many hours, applies `on_timeout` policy."
    )
    on_timeout: str = Field(
        default="escalate",
        description="`escalate` (default — ping escalate_slack_user, keep waiting) | `reject` (write approved=false token) | `approve` (write approved=true — use with caution)."
    )
    escalate_slack_user: Optional[str] = Field(
        default=None,
        description="Slack user ID pinged when timeout escalates. Only used when `on_timeout: escalate`."
    )

    poll_interval_seconds: int = Field(
        default=30,
        description="Sensor cadence — how often to poll Slack for new reactions. 30s default; lower for demos, higher (60-120s) at scale to stay under Slack rate limits."
    )

    correlation_mode: Literal["message_metadata", "sidecar_file"] = Field(
        default="message_metadata",
        description=(
            "'message_metadata' (default): no per-pending-approval file at all. The approval's own config "
            "(required_approvers, approver_allowlist, timeout_hours, ...) rides inside the Slack message itself as "
            "hidden metadata (chat.postMessage's own `metadata` parameter -- invisible in the Slack UI, read back "
            "via conversations.history(include_all_metadata=true) under the same scope already needed to read "
            "channel history). The watcher discovers pending approvals by scanning the channel (bounded by "
            "history_lookback_hours) instead of globbing a directory, and keeps its own escalation-already-sent / "
            "already-resolved bookkeeping in Dagster's native sensor cursor -- no approval_dir file for any of "
            "this (target: human_approval_gate still writes the one decision-token file that component reads; "
            "target: run_request writes no file at all). 'sidecar_file': this component's original behavior -- "
            "writes `<approval_dir>/<safe_key>.slack_state.json` at post time and globs it every tick. Kept for "
            "exact backward compatibility, or for a Slack app that can't be granted channel-history read on this "
            "channel. Not available for target: run_request."
        ),
    )
    history_lookback_hours: float = Field(
        default=168.0,
        description=(
            "correlation_mode='message_metadata' only: how far back (hours) the watcher scans channel history for "
            "still-open approval messages, bounding the conversations.history call so a busy channel doesn't force "
            "a full-history scan every tick. Should be >= timeout_hours (when set); a message older than this that "
            "never resolved stops being found by the watcher."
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
    run_request_on_reject: bool = Field(
        default=True,
        description=(
            "target: run_request only. True (default): a rejection (reject quorum, or a timeout with "
            "on_timeout: reject) also launches the run, tagged '{prefix}/approved: false', so the launched "
            "step must check that tag. False: only an approval launches a run; a rejection is resolved "
            "and logged on the sensor tick without launching anything."
        ),
    )
    run_request_forward_tags: Optional[List[str]] = Field(
        default=None,
        description=(
            "target: run_request only. Run tags copied from the run that posted the approval onto the run the "
            "decision launches, e.g. ['jira/issue_key', 'jira/url'] so the step that acts knows which ticket was "
            "approved ({tag.jira/issue_key} in an agent prompt). A tag the posting run doesn't have is skipped."
        ),
    )
    approval_key_tag: Optional[str] = Field(
        default=None,
        description=(
            "Unpartitioned gates only. A run tag whose value keys the approval (one Slack message per value) "
            "instead of the partition key, e.g. 'jira/issue_key' when each run handles one ticket. Without it "
            "an unpartitioned gate keys every approval 'default', and a re-materialization within "
            "history_lookback_hours reuses the earlier message instead of posting. A run without the tag is "
            "keyed by its run id."
        ),
    )

    # Catalog / governance
    group_name: Optional[str] = Field(default=None, description="Asset group.")
    kinds: Optional[List[str]] = Field(
        default=None, description="Asset kinds. Default: ['human', 'approval', 'slack']."
    )
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra tags.")
    description: Optional[str] = Field(default=None, description="Asset description.")

    # Partitioning — must match upstream asset's partitions_def.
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
            raise ValueError(f"SlackApprovalGateComponent: target={self.target!r} requires approval_dir.")
        if self.target == "run_request":
            if self.correlation_mode != "message_metadata":
                raise ValueError(
                    "SlackApprovalGateComponent: target='run_request' requires correlation_mode='message_metadata' "
                    "(there is no sidecar-file form of run_request -- it writes no file at all)."
                )
            if self.run_request_mode == "job" and not self.run_request_job_name:
                raise ValueError("SlackApprovalGateComponent: target='run_request' with run_request_mode='job' requires run_request_job_name.")
            if self.run_request_mode == "asset_selection" and not self.run_request_asset_selection:
                raise ValueError("SlackApprovalGateComponent: target='run_request' with run_request_mode='asset_selection' requires run_request_asset_selection.")
        return self

    @classmethod
    def get_form_config(cls):
        """UI-editable via the Dagster / Dagster+ Components tab."""
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Slack Approval Gate", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"slack_bot_token_env_var": "token_env_var"})
        asset_name = self.asset_name
        target = self.target
        posted_asset_name = f"{asset_name}_posted"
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
        run_request_on_reject = self.run_request_on_reject
        run_request_forward_tags = list(self.run_request_forward_tags or [])
        approval_key_tag = self.approval_key_tag
        slack_channel = self.slack_channel
        bot_token_env_var = self.slack_bot_token_env_var
        approve_emoji = self.approve_emoji
        reject_emoji = self.reject_emoji
        ping_users = list(self.ping_users_on_post or [])
        message_template = self.message_template or (
            "*Approval needed:* {upstream_text}\n\n"
            "React with :{approve_emoji}: for yes or :{reject_emoji}: for no."
            + (" {required_approvers} of {n_allowlisted} people have to agree." if self.required_approvers > 1 else "")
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
        escalate_slack_user = self.escalate_slack_user
        poll_interval_seconds = self.poll_interval_seconds

        if target == "agentic_pipeline":
            return self._build_agentic_pipeline_watcher_defs(
                asset_name=asset_name, approval_dir=approval_dir, slack_channel=slack_channel,
                bot_token_env_var=bot_token_env_var, approve_emoji=approve_emoji, reject_emoji=reject_emoji,
                ping_users=ping_users, message_template=message_template, required_approvers=required_approvers,
                approver_allowlist=approver_allowlist, timeout_hours=timeout_hours, on_timeout=on_timeout,
                escalate_slack_user=escalate_slack_user, poll_interval_seconds=poll_interval_seconds,
            )

        kinds = self.kinds or ["human", "approval", "slack"]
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

        # ── Asset: post to Slack + record state in a sidecar file ──────
        # Sidecar (per-partition) file: `<approval_dir>/<safe_key><suffix>` —
        # holds message_ts, channel_id, posted_at, escalated_at. Existing
        # gate's downstream sensor picks up the actual token file
        # `<approval_dir>/<safe_key>.json` written by our watcher sensor.

        @dg.asset(
            required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
            key=dg.AssetKey.from_user_string(posted_asset_name),
            description=self.description or f"Slack post seeking approval for {upstream_asset_key}",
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
            elif approval_key_tag:
                raw_key = str(context.run.tags.get(approval_key_tag) or context.run_id)
            elif target == "run_request" and context.run.tags.get("slack/message_ts"):
                raw_key = str(context.run.tags["slack/message_ts"])  # each question asked in Slack is its own request
            else:
                raw_key = "default"
            safe_key = _safe_partition_key(raw_key)

            whole_text = _text_of_this_run(context, upstream_asset_key, _extract_upstream_text(upstream))
            if target == "run_request" and whole_text.strip() in ("", "_(empty)_"):
                context.log.info(f"{upstream_asset_key} is empty this time: nothing to approve, so nobody is asked")
                return {"nothing_to_approve": True}
            upstream_text = whole_text if len(whole_text) <= 2000 else whole_text[:2000] + "… (shortened here)"
            body = message_template.format(
                upstream_text=upstream_text,
                approve_emoji=approve_emoji,
                reject_emoji=reject_emoji,
                required_approvers=required_approvers,
                n_allowlisted=len(approver_allowlist),
                partition_key=raw_key,
            )

            if correlation_mode == "sidecar_file":
                fs = _ApprovalFS(approval_dir)
                fs.mkdir()
                sidecar_path = fs.path(f"{safe_key}{_SLACK_STATE_SUFFIX}")

                if fs.exists(sidecar_path):
                    # Already posted for this partition — re-materializing is a no-op
                    # (safe idempotent re-run; existing message stays valid).
                    state = fs.read_json(sidecar_path)
                    context.log.info(
                        f"[slack_approval] partition {raw_key!r} already posted "
                        f"(ts={state.get('message_ts')}); reusing existing message."
                    )
                    return state

                slack = _slack(bot_token_env_var)
                bot_user_id = slack.bot_user_id()
                posted = _post_slack_message(
                    slack, slack_channel, body, approve_emoji, reject_emoji, ping_users,
                )
                state = {
                    "message_ts": posted["message_ts"],
                    "channel_id": posted["channel_id"],
                    "partition_key": raw_key,
                    "safe_partition_key": safe_key,
                    "bot_user_id": bot_user_id,
                    "posted_at": _now_iso(),
                    "required_approvers": required_approvers,
                    "approver_allowlist": approver_allowlist,
                    "approve_emoji": approve_emoji,
                    "reject_emoji": reject_emoji,
                    "timeout_hours": timeout_hours,
                    "on_timeout": on_timeout,
                    "escalate_slack_user": escalate_slack_user,
                    "bot_token_env_var": bot_token_env_var,
                    "approval_dir": fs.root,
                    "escalated_at": None,
                }
                fs.write_json(sidecar_path, state)
                context.log.info(
                    f"[slack_approval] posted to {slack_channel} for partition "
                    f"{raw_key!r} (ts={posted['message_ts']})"
                )
                context.add_output_metadata({
                    "slack_channel": slack_channel,
                    "slack_message_ts": posted["message_ts"],
                    "sidecar_path": sidecar_path,
                    "partition_key": raw_key,
                    "required_approvers": required_approvers,
                    "allowlisted": ",".join(approver_allowlist),
                })
                return state

            # correlation_mode == "message_metadata": no sidecar file. Slack itself is the
            # source of truth for "have I already posted this" -- search recent history for a
            # still-open approval message for this safe_key before posting a new one.
            slack = _slack(bot_token_env_var)
            run_tags = context.run.tags or {}
            # The run answers a message in this very channel: ask under that message, where the conversation is.
            thread_ts = run_tags.get("slack/thread_ts") if slack.same_channel(run_tags.get("slack/channel"), slack_channel) else None
            # What was shown is what gets sent: by the time somebody says yes, the asset may hold the answer to another question.
            shown = {"asked_about": upstream_asset_key, "approval_text": dg.MetadataValue.text(whole_text)}

            def in_thread(asked: Dict[str, Any]) -> Dict[str, Any]:
                return {"asked_in_thread": dg.MetadataValue.json({**asked, "thread_ts": thread_ts})} if thread_ts else {}

            existing = _find_existing_approval_message(slack, slack_channel, safe_key, history_lookback_hours, asset_name, thread_ts)
            if existing:
                context.log.info(
                    f"[slack_approval] partition {raw_key!r} already posted "
                    f"(ts={existing['message_ts']}); reusing existing message (discovered via "
                    f"Slack message metadata, no local file)."
                )
                context.add_output_metadata({
                    "slack_channel": slack_channel,
                    "slack_message_ts": existing["message_ts"],
                    "partition_key": raw_key,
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
                "approve_emoji": approve_emoji,
                "reject_emoji": reject_emoji,
                "timeout_hours": timeout_hours,
                "on_timeout": on_timeout,
                "escalate_slack_user": escalate_slack_user,
                "posted_at": _now_iso(),
            }
            forward = [*run_request_forward_tags, *(t for t in _SLACK_RUN_TAGS if t not in run_request_forward_tags)]
            forwarded = {k: str(run_tags[k]) for k in forward if k in run_tags}
            if forwarded:
                event_payload["forward_tags"] = forwarded
            posted = _post_slack_message(
                slack, slack_channel, body, approve_emoji, reject_emoji, ping_users, event_payload, thread_ts=thread_ts,
            )
            asked = {"message_ts": posted["message_ts"], "payload": event_payload}
            context.log.info(
                f"[slack_approval] posted to {slack_channel} for partition {raw_key!r} "
                f"(ts={posted['message_ts']}) -- correlation via Slack message metadata, no local file."
            )
            context.add_output_metadata({
                "slack_channel": slack_channel,
                "slack_message_ts": posted["message_ts"],
                "partition_key": raw_key,
                "required_approvers": required_approvers,
                "allowlisted": ",".join(approver_allowlist),
                "correlation_mode": "message_metadata",
                **shown, **in_thread(asked),
            })
            return {"message_ts": posted["message_ts"], "channel_id": posted["channel_id"], "payload": event_payload}

        # ── Sensor: poll reactions + write token on quorum ─────────────

        sensor_name = f"{asset_name}_watcher"
        posted_key = dg.AssetKey.from_user_string(posted_asset_name)

        def _watch_sidecar_file(context: dg.SensorEvaluationContext):
            fs = _ApprovalFS(approval_dir)
            if not fs.is_uri and not Path(fs.root).exists():
                return dg.SensorResult(skip_reason=f"approval_dir does not exist yet: {fs.root}")

            # For each sidecar (per partition), check if token exists.
            # If not, poll Slack + evaluate quorum.
            sidecars = fs.glob(f"*{_SLACK_STATE_SUFFIX}")
            if not sidecars:
                return dg.SensorResult(skip_reason="no partitions posted yet")

            actions: List[str] = []  # log summary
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
                    slack = _slack(state["bot_token_env_var"], longest_wait=2)
                    reactions = slack.reactions(state["channel_id"], state["message_ts"])
                except Exception as e:  # noqa: BLE001
                    context.log.error(
                        f"Slack fetch failed for {safe_key}: {e}. Skipping this tick."
                    )
                    continue

                votes = _classify_votes(
                    reactions,
                    state["approve_emoji"],
                    state["reject_emoji"],
                    state["approver_allowlist"],
                    state.get("bot_user_id"),
                )
                required = state["required_approvers"]

                token_body: Optional[Dict[str, Any]] = None
                if len(votes["approve"]) >= required:
                    token_body = {
                        "approved": True,
                        "approver": ",".join(votes["approve"]),
                        "reason": f"Slack quorum reached: {len(votes['approve'])}/{required} approved",
                        "timestamp": _now_iso(),
                        "source": "slack_approval_gate",
                        "slack_message_ts": state["message_ts"],
                    }
                elif len(votes["reject"]) >= required:
                    token_body = {
                        "approved": False,
                        "approver": ",".join(votes["reject"]),
                        "reason": f"Slack rejection quorum reached: {len(votes['reject'])}/{required} rejected",
                        "timestamp": _now_iso(),
                        "source": "slack_approval_gate",
                        "slack_message_ts": state["message_ts"],
                    }
                else:
                    # Check timeout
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
                                    "source": "slack_approval_gate",
                                }
                            elif on_to == "approve":
                                token_body = {
                                    "approved": True,
                                    "approver": "timeout",
                                    "reason": f"Timed out after {timeout}h with no quorum; auto-approved (per policy).",
                                    "timestamp": _now_iso(),
                                    "source": "slack_approval_gate",
                                }
                            elif on_to == "escalate" and state.get("escalate_slack_user") and not state.get("escalated_at"):
                                # Send an escalation ping ONCE, keep waiting.
                                try:
                                    slack.post_message(
                                        channel=state["channel_id"],
                                        thread_ts=state["message_ts"],
                                        text=(
                                            f"<@{state['escalate_slack_user']}> — approval on this "
                                            f"partition (`{state['partition_key']}`) has been "
                                            f"pending for {timeout}h. Please review."
                                        ),
                                    )
                                    state["escalated_at"] = _now_iso()
                                    fs.write_json(sidecar, state)
                                    actions.append(f"{safe_key}: escalated")
                                except Exception as e:  # noqa: BLE001
                                    context.log.warning(f"escalation post failed for {safe_key}: {e}")

                if token_body is not None:
                    fs.write_json(token_path, token_body)
                    actions.append(f"{safe_key}: wrote token ({'approved' if token_body['approved'] else 'rejected'})")

            if not actions:
                return dg.SensorResult(skip_reason=f"polled {len(sidecars)} partition(s); no quorum changes")
            return dg.SensorResult(skip_reason="; ".join(actions))

        def _watch_message_metadata(context: dg.SensorEvaluationContext):
            try:
                cur = json.loads(context.cursor) if context.cursor else {}
            except Exception:  # noqa: BLE001
                cur = {}
            resolved_ts = set(cur.get("resolved_ts") or [])
            escalated_ts = set(cur.get("escalated_ts") or [])

            slack = _slack(bot_token_env_var, longest_wait=2)
            try:
                pending = _scan_pending_approval_messages(slack, slack_channel, history_lookback_hours, resolved_ts, asset_name)
            except Exception as e:  # noqa: BLE001
                context.log.error(f"Slack channel scan failed: {e}. Skipping this tick.")
                return dg.SensorResult(skip_reason=f"Slack channel scan failed: {e}", cursor=context.cursor)
            try:
                pending += _asked_in_threads(context.instance, posted_key, history_lookback_hours, resolved_ts)
            except Exception as e:  # noqa: BLE001 -- what was asked in the channel itself still counts
                context.log.warning(f"could not look up what was asked in threads: {e}")

            if not pending:
                return dg.SensorResult(skip_reason="no open approval messages in the scanned window", cursor=context.cursor)

            bot_user_id = slack.bot_user_id()
            actions: List[str] = []
            run_requests: List[dg.RunRequest] = []
            newly_resolved: List[str] = []
            newly_escalated: List[str] = []

            for item in pending:
                message_ts, payload = item["message_ts"], item["payload"]
                safe_key = payload.get("safe_key", "default")

                if target == "human_approval_gate":
                    fs = _ApprovalFS(approval_dir)
                    if fs.exists(fs.path(f"{safe_key}.json")):
                        newly_resolved.append(message_ts)
                        continue

                try:
                    reactions = slack.reactions(slack_channel, message_ts)
                except Exception as e:  # noqa: BLE001
                    context.log.error(f"Slack fetch failed for ts={message_ts}: {e}. Skipping this tick.")
                    continue

                votes = _classify_votes(
                    reactions, payload["approve_emoji"], payload["reject_emoji"],
                    payload["approver_allowlist"], bot_user_id,
                )
                required = payload["required_approvers"]

                decision: Optional[tuple] = None  # (approved, approver, reason)
                if len(votes["approve"]) >= required:
                    decision = (True, ",".join(votes["approve"]), f"Slack quorum reached: {len(votes['approve'])}/{required} approved")
                elif len(votes["reject"]) >= required:
                    decision = (False, ",".join(votes["reject"]), f"Slack rejection quorum reached: {len(votes['reject'])}/{required} rejected")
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
                            elif on_to == "escalate" and payload.get("escalate_slack_user") and message_ts not in escalated_ts:
                                try:
                                    slack.post_message(
                                        channel=slack_channel,
                                        thread_ts=item.get("thread_ts") or message_ts,
                                        text=(
                                            f"<@{payload['escalate_slack_user']}> — approval on this "
                                            f"partition (`{payload.get('partition_key', safe_key)}`) has been "
                                            f"pending for {timeout}h. Please review."
                                        ),
                                    )
                                    newly_escalated.append(message_ts)
                                    actions.append(f"{safe_key}: escalated")
                                except Exception as e:  # noqa: BLE001
                                    context.log.warning(f"escalation post failed for {safe_key}: {e}")

                if decision is not None:
                    approved, approver, reason = decision
                    if item.get("thread_ts") and not approved:
                        said = "Nobody approved this in time, so I stopped here." if approver == "timeout" else (
                            f"{', '.join(f'<@{u}>' for u in approver.split(','))} said no, so I stopped here.")
                        try:
                            slack.reply(slack_channel, item["thread_ts"], said)
                        except Exception as e:  # noqa: BLE001 -- the decision itself still counts
                            context.log.warning(f"could not say in the thread that {safe_key} was not approved: {e}")
                    if target == "human_approval_gate":
                        token_body = {
                            "approved": approved, "approver": approver, "reason": reason,
                            "timestamp": _now_iso(), "source": "slack_approval_gate",
                            "slack_message_ts": message_ts,
                        }
                        fs = _ApprovalFS(approval_dir)
                        fs.mkdir()
                        fs.write_json(fs.path(f"{safe_key}.json"), token_body)
                        actions.append(f"{safe_key}: wrote token ({'approved' if approved else 'rejected'})")
                    elif not approved and not run_request_on_reject:
                        actions.append(f"{safe_key}: rejected ({reason}); run_request_on_reject is false, so no run was launched")
                    else:  # target == "run_request"
                        run_key = f"{sensor_name}:{slack_channel}:{message_ts}"
                        tags = {
                            f"{run_request_tag_prefix}/approved": str(approved).lower(),
                            f"{run_request_tag_prefix}/approver": approver,
                            f"{run_request_tag_prefix}/reason": reason,
                            f"{run_request_tag_prefix}/partition_key": payload.get("partition_key", safe_key),
                            f"{run_request_tag_prefix}/asked_in_run": str(payload.get("run_id") or ""),
                        }
                        # Forwarded tags (e.g. jira/issue_key) never overwrite the decision tags.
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
                    newly_resolved.append(message_ts)

            new_cursor = json.dumps({
                "resolved_ts": sorted(resolved_ts | set(newly_resolved))[-500:],
                "escalated_ts": sorted(escalated_ts | set(newly_escalated))[-500:],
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
            if correlation_mode == "sidecar_file":
                return _watch_sidecar_file(context)
            return _watch_message_metadata(context)

        return dg.Definitions(assets=[_posted_asset], sensors=[_watcher])

    def _build_agentic_pipeline_watcher_defs(
        self, *, asset_name, approval_dir, slack_channel, bot_token_env_var, approve_emoji, reject_emoji,
        ping_users, message_template, required_approvers, approver_allowlist, timeout_hours, on_timeout,
        escalate_slack_user, poll_interval_seconds,
    ) -> dg.Definitions:
        """target: agentic_pipeline. No asset -- there is no single upstream asset to post; the pipeline's own
        `approve` step (mode: park) is the source. Watches `<approval_dir>/pending/*.json` (the review queue
        agentic_pipeline itself writes) instead of an upstream asset's materialization, and on quorum writes the
        decision through `_approve_pending_record()` (this file's own copy of agentic_pipeline's `approve_pending()`
        contract) so the fingerprint is copied in correctly and the pipeline's own resume sensor honours it."""
        sensor_name = f"{asset_name}_pending_watcher"

        @dg.sensor(
            required_resource_keys={self.bucket_resource_key} if self.bucket_resource_key else None,
            name=sensor_name,
            minimum_interval_seconds=poll_interval_seconds,
            default_status=dg.DefaultSensorStatus.RUNNING,
        )
        def _pending_watcher(context: dg.SensorEvaluationContext):
            _sign_in_to_buckets(context, self.bucket_resource_key)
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

                sidecar_path = fs.path(f"{key}{_SLACK_STATE_SUFFIX}")
                before = _read_or_none(fs, sidecar_path)
                if before is None or not _still_asks(before, pend, tok):
                    # Not posted yet: post the pipeline's own summary (what the reviewer was actually shown) and
                    # come back next tick to start counting votes -- gives reactions a moment to land first.
                    slack = _slack(bot_token_env_var, longest_wait=2)
                    bot_user_id = slack.bot_user_id()
                    body = message_template.format(
                        upstream_text=pend.get("summary") or pend.get("preview") or "(no summary provided)",
                        approve_emoji=approve_emoji,
                        reject_emoji=reject_emoji,
                        required_approvers=required_approvers,
                        n_allowlisted=len(approver_allowlist),
                        partition_key=key,
                    )
                    # Asked in this very channel: the question belongs under the message it is about.
                    asked_in = pend.get("asked_in") or {}
                    thread_ts = asked_in.get("slack/thread_ts") if slack.same_channel(asked_in.get("slack/channel"), slack_channel) else None
                    posted = _post_slack_message(slack, slack_channel, body, approve_emoji, reject_emoji, ping_users, thread_ts=thread_ts)
                    if before and not (tok and str(tok.get("approved_at") or "") >= str(before.get("posted_at") or "")):
                        try:
                            slack.reply(before["channel_id"], before.get("thread_ts") or before["message_ts"], "This has changed since. Please answer the new request instead.")
                        except Exception as e:  # noqa: BLE001 -- a courtesy
                            context.log.warning(f"could not say that the earlier request for {key} is replaced: {e}")
                    state = {
                        "fingerprint": pend.get("fingerprint"), "thread_ts": thread_ts,
                        "message_ts": posted["message_ts"], "channel_id": posted["channel_id"],
                        "partition_key": key, "safe_partition_key": key, "bot_user_id": bot_user_id,
                        "posted_at": _now_iso(), "required_approvers": required_approvers,
                        "approver_allowlist": approver_allowlist, "approve_emoji": approve_emoji,
                        "reject_emoji": reject_emoji, "timeout_hours": timeout_hours, "on_timeout": on_timeout,
                        "escalate_slack_user": escalate_slack_user, "bot_token_env_var": bot_token_env_var,
                        "approval_dir": fs.root, "escalated_at": None,
                    }
                    fs.write_json(sidecar_path, state)
                    actions.append(f"{key}: posted")
                    continue

                state = fs.read_json(sidecar_path)
                try:
                    slack = _slack(state["bot_token_env_var"], longest_wait=2)
                    reactions = slack.reactions(state["channel_id"], state["message_ts"])
                except Exception as e:  # noqa: BLE001
                    context.log.error(f"Slack fetch failed for {key}: {e}. Skipping this tick.")
                    continue

                votes = _classify_votes(
                    reactions, state["approve_emoji"], state["reject_emoji"], state["approver_allowlist"], state.get("bot_user_id"),
                )
                required = state["required_approvers"]

                decision = None  # (approved, approver, reason)
                if len(votes["approve"]) >= required:
                    decision = (True, ",".join(votes["approve"]), f"Slack quorum reached: {len(votes['approve'])}/{required} approved")
                elif len(votes["reject"]) >= required:
                    decision = (False, ",".join(votes["reject"]), f"Slack rejection quorum reached: {len(votes['reject'])}/{required} rejected")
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
                            elif on_to == "escalate" and state.get("escalate_slack_user") and not state.get("escalated_at"):
                                try:
                                    slack.post_message(
                                        channel=state["channel_id"], thread_ts=state.get("thread_ts") or state["message_ts"],
                                        text=(f"<@{state['escalate_slack_user']}> — approval pending `{key}` has been "
                                              f"waiting {timeout}h. Please review."),
                                    )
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

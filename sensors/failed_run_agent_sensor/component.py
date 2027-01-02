"""FailedRunAgentSensorComponent.

On a failed run (optionally filtered by code location, job name or run tags), launches an agent asset selection
with the failed run id on the run's tags, posts an announcement to Slack (when a channel is set), and puts the run's Slack thread on the
launched run's tags so `slack_reply` answers in it. The `agentic/input` tag describes the failure in words, which
agentic_pipeline reads as `{input}`. Failures of the agent itself never start it again.

Cooldown per (job, error signature), same file-claim rate-limiter design `RunFailureRemediationComponent` already
uses (append-only, one small file per event, under `<evidence_dir>/_state/ratelimit/`) -- this is the one place in
this engineering-agents component family that genuinely needs a file: it bounds a RATE across many distinct,
never-repeating run ids, which Dagster's own `RunRequest(run_key=...)` dedup (one run per distinct key) can't
express on its own.
"""
import hashlib
import json
import os
import re
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from pydantic import Field, model_validator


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


# Same append-only-one-file-per-event design as RunFailureRemediationComponent's own _RateLimiter -- see
# assets/ai/run_failure_remediation/component.py -- ported onto a plain local-path file store here instead of that
# component's own cloud-capable `_Store` abstraction, since rate-limit state is small and local/NFS-shared disk is
# the common case for this use. Not byte-identical to that file (different store abstraction), so not drift-tested
# against it; this is the only component in this repo using this exact plain-local-path version.
_RL_DIR = ("_state", "ratelimit")
_RL_LOCKS: Dict[str, threading.Lock] = {}
_RL_LOCKS_GUARD = threading.Lock()


def _approval_key(s: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "_", s)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def _parse_ts(s: Optional[str]) -> Optional[datetime]:
    if not s:
        return None
    try:
        return datetime.fromisoformat(s)
    except Exception:  # noqa: BLE001
        return None


class _RateLimiterFS:
    """Plain local-path file store: exclusive-create (os.O_CREAT|O_EXCL), list, read, remove. Not cloud-URI
    capable (unlike this repo's _ApprovalFS) -- exclusive-create needs a real filesystem's atomicity guarantee."""

    def __init__(self, root: str):
        self.root = str(Path(root).expanduser().resolve())

    def _p(self, *parts: str) -> Path:
        return Path(self.root, *parts)

    def mkdir(self) -> None:
        self._p(*_RL_DIR).mkdir(parents=True, exist_ok=True)

    def create_exclusive(self, parts, body: str) -> bool:
        p = self._p(*parts)
        p.parent.mkdir(parents=True, exist_ok=True)
        try:
            fd = os.open(str(p), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            return False
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(body)
        return True

    def list_names(self, *parts: str) -> List[str]:
        d = self._p(*parts)
        if not d.exists():
            return []
        return [p.name for p in d.iterdir() if p.is_file()]

    def read_json(self, *parts: str) -> Any:
        return json.loads(self._p(*parts).read_text(encoding="utf-8"))

    def remove(self, *parts: str) -> None:
        try:
            self._p(*parts).unlink()
        except FileNotFoundError:
            pass


class _RateLimiter:
    def __init__(self, fs: _RateLimiterFS):
        self.fs = fs
        with _RL_LOCKS_GUARD:
            self._lock = _RL_LOCKS.setdefault(fs.root, threading.Lock())

    @staticmethod
    def _ms(t: datetime) -> int:
        return int(t.timestamp() * 1000)

    def _append(self, kind: str, run_id: str, now: datetime, payload: Dict[str, Any]) -> str:
        ms = self._ms(now)
        while True:  # same ms + same run + same kind is only ever a retry of ourselves: bump the ms, never overwrite
            name = f"{ms:013d}-{_approval_key(run_id)}-{kind}.json"
            if self.fs.create_exclusive(_RL_DIR + (name,), json.dumps({"run_id": run_id, "kind": kind, **payload}, default=str)):
                return name
            ms += 1

    def _withdraw(self, *names: Optional[str]) -> None:
        for n in names:
            if n:
                self.fs.remove(*_RL_DIR, n)

    def _events(self) -> List["tuple[int, str, str]"]:
        out = []
        for n in self.fs.list_names(*_RL_DIR):
            m = re.match(r"^(\d{13})-.+-(triage|cooldown|suppressed)\.json$", n)
            if m:
                out.append((int(m.group(1)), m.group(2), n))
        return sorted(out, key=lambda e: e[2])

    def _cooldown(self, name: str) -> Optional[Dict[str, Any]]:
        d = self.fs.read_json(*_RL_DIR, name)
        return d if isinstance(d, dict) else None

    def _compact(self, evs, now: datetime, cooldown_minutes: float) -> None:
        now_ms = self._ms(now)
        for ms, kind, n in evs:
            # Kept for 24h (not just the 1h max_per_hour needs) so max_per_day's rolling-24h
            # count has history to look back over too -- a strict superset of what max_per_hour
            # alone would need, at the cost of a few extra small JSON files for a day.
            if kind == "triage" and ms <= now_ms - 86_400_000:
                self._withdraw(n)
            elif kind == "suppressed" and ms <= now_ms - int(max(cooldown_minutes, 60.0) * 60_000):
                self._withdraw(n)
            elif kind == "cooldown":
                d = self._cooldown(n)
                until = _parse_ts((d or {}).get("until"))
                if d is not None and (until is None or until <= now):
                    self._withdraw(n)

    def _active_cooldowns(self, evs, key: str, now: datetime):
        out = []
        for _, kind, n in evs:
            if kind != "cooldown":
                continue
            d = self._cooldown(n)
            until = _parse_ts((d or {}).get("until"))
            if d and d.get("key") == key and until and until > now:
                out.append((n, d))
        return out

    def admit(
        self, key: str, run_id: str, now: datetime, max_per_hour: int, cooldown_minutes: float,
        max_per_day: Optional[int] = None,
    ) -> "tuple[str, Optional[str]]":
        """Claim one triage slot for `run_id`. Returns ("ok", None) | ("cooldown", until_iso) | ("rate_limited", None).

        `max_per_hour`/`max_per_day` are both GLOBAL counts across every key (every signature),
        not per-key -- two independent rolling-window ceilings on top of the per-key cooldown."""
        with self._lock:
            evs = self._events()
            self._compact(evs, now, cooldown_minutes)
            evs = self._events()
            live = self._active_cooldowns(evs, key, now)
            if live:
                self._append("suppressed", run_id, now, {"key": key})
                return "cooldown", str(live[0][1].get("until"))
            lo_hour = self._ms(now) - 3_600_000
            lo_day = self._ms(now) - 86_400_000
            if sum(1 for ms, kind, _ in evs if kind == "triage" and ms > lo_hour) >= int(max_per_hour):
                return "rate_limited", None
            if max_per_day and sum(1 for ms, kind, _ in evs if kind == "triage" and ms > lo_day) >= int(max_per_day):
                return "rate_limited", None
            t = self._append("triage", run_id, now, {"key": key})
            c = None
            if cooldown_minutes > 0:
                c = self._append("cooldown", run_id, now, {"key": key, "until": _iso(now + timedelta(minutes=float(cooldown_minutes)))})
            evs = self._events()
            earlier = [(n, d) for n, d in self._active_cooldowns(evs, key, now) if c and n < c]
            if earlier:
                self._withdraw(t, c)
                self._append("suppressed", run_id, now, {"key": key})
                return "cooldown", str(earlier[0][1].get("until"))
            window = [n for ms, kind, n in evs if kind == "triage" and ms > lo_hour]
            if window.index(t) >= int(max_per_hour):
                self._withdraw(t, c)
                return "rate_limited", None
            day_window = [n for ms, kind, n in evs if kind == "triage" and ms > lo_day]
            if max_per_day and day_window.index(t) >= int(max_per_day):
                self._withdraw(t, c)
                return "rate_limited", None
            return "ok", None


def _strip_dynamic_suffix(step_key: str) -> str:
    """`process_chunk[4]` and `process_chunk[9]` are the same mapped step failing on different
    dynamic-output indices -- strip the trailing bracketed index before hashing into the
    signature, so N parallel failures of the same underlying step collapse to one signature
    instead of N distinct ones that each look brand-new to the cooldown."""
    return re.sub(r"\[[^\]]*\]$", "", step_key)


def error_signature(location: str, job_name: str, error_class: str, message: str, step_keys: List[str]) -> str:
    """Stable id for 'the same failure': location + job + root error class + the message with
    ids/numbers normalized + failed steps (dynamic-mapping suffixes stripped -- see
    _strip_dynamic_suffix)."""
    first = (message or "").strip().splitlines()[0] if (message or "").strip() else ""
    norm = re.sub(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", "<uuid>", first)
    # Collapse directory text (random temp dirs, per-run work dirs) but keep the file name, so the
    # same error under /tmp/tmpab12cd/ and /tmp/tmpzz99yy/ is one signature and a different file is not.
    norm = re.sub(r"(?:[A-Za-z]:[\\/]|/)(?:[^\s'\"/\\:]+[\\/])+(?=[^\s'\"/\\:]+)", "<path>/", norm)
    norm = re.sub(r"0x[0-9a-fA-F]+", "<hex>", norm)
    norm = re.sub(r"\d+", "<n>", norm)[:200]
    normalized_steps = sorted({_strip_dynamic_suffix(k) for k in step_keys})
    blob = json.dumps([location or "", job_name, error_class, norm, normalized_steps], ensure_ascii=False)
    return hashlib.sha1(blob.encode("utf-8")).hexdigest()[:12]
# END failure-cooldown rate limiter


def _extract_failure_signature(context, location: Optional[str], job_name: str) -> "tuple[str, List[str]]":
    """The failed step keys + a stable error signature, from the run's own STEP_FAILURE events (falling back to
    the generic failure_event when there are none -- e.g. a run-level failure with no step ever starting)."""
    events = context.get_step_failure_events()
    step_keys = [e.step_key for e in events if getattr(e, "step_key", None)]
    error_class, message = "", ""
    if events:
        err = getattr(events[0].event_specific_data, "error", None)
        root = err
        while root is not None and getattr(root, "cause", None) is not None:
            root = root.cause
        if root is not None:
            error_class = getattr(root, "cls_name", "") or ""
            message = getattr(root, "message", "") or ""
    else:
        fe = getattr(context, "failure_event", None)
        message = (getattr(fe, "message", None) or "") if fe is not None else ""
    return error_signature(location or "", job_name, error_class, message, step_keys), step_keys


def _run_history_admit(
    instance, sensor_name: str, sig: str, now: datetime, max_per_hour: Optional[int],
    max_per_day: Optional[int], cooldown_minutes: float,
) -> "tuple[str, Optional[str]]":
    """Same verdict shape as _RateLimiter.admit, but reads and writes no files at all: cooldown and
    rate-limit state are both derived purely from runs this sensor itself already launched, found by
    querying past RunRequest tags (eng/error_signature for cooldown, eng/sensor_name for the two
    GLOBAL rate ceilings -- mirroring _RateLimiter.admit's own global-not-per-key counting). Used
    when evidence_dir is unset: no state directory, no shared disk requirement, survives a restart
    for free since it's just a query against Dagster's own run storage."""
    import dagster as dg

    if cooldown_minutes > 0:
        same_sig = instance.get_run_records(
            filters=dg.RunsFilter(tags={"eng/error_signature": sig}, created_after=now - timedelta(minutes=cooldown_minutes)),
        )
        if same_sig:
            newest = max(r.create_timestamp for r in same_sig)
            return "cooldown", _iso(newest + timedelta(minutes=cooldown_minutes))
    if max_per_hour:
        cnt = len(instance.get_run_records(
            filters=dg.RunsFilter(tags={"eng/sensor_name": sensor_name}, created_after=now - timedelta(hours=1)),
        ))
        if cnt >= int(max_per_hour):
            return "rate_limited", None
    if max_per_day:
        cnt = len(instance.get_run_records(
            filters=dg.RunsFilter(tags={"eng/sensor_name": sensor_name}, created_after=now - timedelta(hours=24)),
        ))
        if cnt >= int(max_per_day):
            return "rate_limited", None
    return "ok", None


def _already_triaged_retry_chain_root(instance, root_run_id: str) -> bool:
    """True when some earlier run in this retry chain was already triaged (tagged
    eng/retry_chain_root=root_run_id on the launched RunRequest) -- a direct lineage check via
    Dagster's own dagster/root_run_id tag, independent of signature matching entirely, so it still
    works even if cooldown_minutes/cooldown_hours is 0 or the retry's error message happens to differ
    slightly from the original's."""
    import dagster as dg

    return bool(instance.get_run_records(filters=dg.RunsFilter(tags={"eng/retry_chain_root": root_run_id}), limit=1))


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


def _failure_text(context, run, location: Optional[str], step_keys: List[str], run_url: Optional[str]) -> str:
    """The failed run in words, for the agent: what failed, where, and the root error."""
    events = context.get_step_failure_events()
    error = getattr(events[0].event_specific_data, "error", None) if events else None
    while error is not None and getattr(error, "cause", None) is not None:
        error = error.cause
    if error is not None:
        message = (getattr(error, "message", "") or getattr(error, "cls_name", "") or "").strip()
    else:
        message = (getattr(getattr(context, "failure_event", None), "message", None) or "").strip()
    lines = [f"Failed run: {run.run_id}", f"Job: {run.job_name}"]
    if location:
        lines.append(f"Code location: {location}")
    if step_keys:
        lines.append(f"Failed steps: {', '.join(step_keys)}")
    if run_url:
        lines.append(f"Link: {run_url}")
    return "\n".join(lines) + f"\n\nError:\n{message or 'no error message was recorded'}"


def _own_failure(context, run, own_job: str, targets) -> Optional[str]:
    """Why this failure is the agent's own, or None. Starting the agent on it could go round forever."""
    if "eng/failed_run_id" in (run.tags or {}):
        return "it was started for another failed run"
    if run.job_name == own_job:
        return "it is this sensor's own job"
    targets = set(targets)
    if run.asset_selection and set(run.asset_selection) <= targets:
        return "it ran only the agent's assets"

    def node(step_key):  # a graph's steps are "graph.op", a mapped step's "op[key]"
        return (step_key or "").split(".")[0].split("[")[0]

    failed = {node(e.step_key) for e in context.get_step_failure_events()}
    for entry in context.instance.all_logs(run.run_id, of_type=dg.DagsterEventType.ASSET_MATERIALIZATION_PLANNED):
        event = entry.dagster_event
        if event and event.asset_key in targets and node(event.step_key) in failed:
            return f"the agent's asset {event.asset_key.to_user_string()} failed in it"
    return None


# BEGIN run tag text (inlined per component; keep copies identical, see tests/test_message_triggers.py)
def _tag_text(text, max_chars):
    """Text for a run tag: cut to `max_chars`, with a note saying so."""
    text = text.replace("\x00", "")  # Postgres can't store it
    if len(text) <= max_chars:
        return text
    note = f"\n[cut: {len(text)} characters in all]"
    return text[: max_chars - len(note)] + note
# END run tag text


class FailedRunAgentSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """On a failed run, launches `asset_keys` with the failed run id on the launched run's tags, and announces it
    in Slack -- the thread stays open for `slack_reply` to answer in. Rate-limited per (job, error signature)."""

    sensor_name: str = Field(default="failed_run_agent_sensor", description="Unique sensor name.")
    asset_keys: List[str] = Field(description="Agent asset(s) to launch on a failure (e.g. a bug-fixer asset + its Slack-reply asset).")

    code_location_names: Optional[List[str]] = Field(default=None, description="Only trigger for runs from one of these code locations. Leave unset to monitor every code location. Mutually exclusive in effect with exclude_code_location_names -- set one or the other, not both.")
    exclude_code_location_names: Optional[List[str]] = Field(
        default=None,
        description=(
            "Trigger for every code location EXCEPT these -- same naming convention as "
            "dagster_discovery_tools' own exclude_locations. The usual case is excluding the "
            "agents' own code location, so a fixer run's own failures don't trigger more fixer "
            "runs. Checked independently of code_location_names (an allow-list); set whichever "
            "shape fits -- an 'allow only these' list, or a 'watch everything except these' one."
        ),
    )
    job_names: Optional[List[str]] = Field(default=None, description="Only trigger for these job names. Leave unset to monitor every job.")
    required_tags: Optional[Dict[str, Any]] = Field(default=None, description="Only trigger when the failed run carries ALL of these tags (key=value).")

    event_payload_tag: str = Field(
        default="agentic/input",
        description="Run tag that holds the failed run (id, job, code location, failed steps, error, link) as text. The default is the one agentic_pipeline reads as {input}.",
    )
    max_payload_tag_chars: int = Field(
        default=4000,
        description="Longest event_payload_tag value. Longer text is cut, with a note saying so. Minimum 256.",
        ge=256,
    )

    platform: Literal["slack", "teams"] = Field(
        default="slack",
        description=(
            "Chat platform to announce a failed run in. 'teams' posts via Microsoft Graph instead "
            "of Slack and sets teams/team_id + teams/channel_id + teams/thread_id run tags instead "
            "of slack/channel + slack/thread_ts (so teams_reply answers in it instead of slack_reply)."
        ),
    )
    slack_channel: Optional[str] = Field(default=None, description="platform='slack'. Channel to announce a failed run in (either `C123ABC456` id or `#channel-name`). Leave unset to start the run without announcing it (no Slack token needed).")
    slack_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Slack connection in this project (a slack_resource component). It fills in whichever of these are left empty: slack_bot_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    slack_bot_token_env_var: str = Field(default="SLACK_BOT_TOKEN", description="platform='slack'. Env var holding the bot's `xoxb-...` token. Needs `chat:write`.", json_schema_extra={"ui:widget": "env_var"})
    teams_team_id: Optional[str] = Field(default=None, description="platform='teams'. Teams team id (Teams client -> team -> ... -> Get link). Leave both Teams ids unset to start the run without announcing it.")
    teams_channel_id: Optional[str] = Field(default=None, description="platform='teams'. Teams channel id inside the team (e.g. '19:xxx@thread.tacv2').")
    teams_resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Teams connection with an app login in this project (a msteams_resource component). It fills in whichever of these are left empty: teams_tenant_id_env_var, teams_client_id_env_var, teams_client_secret_env_var, teams_refresh_token_env_var, teams_state_key.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    teams_tenant_id_env_var: str = Field(default="TEAMS_TENANT_ID", description="platform='teams'. Env var holding the Azure AD tenant id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_id_env_var: str = Field(default="TEAMS_CLIENT_ID", description="platform='teams'. Env var holding the Azure AD app registration client id.", json_schema_extra={"ui:widget": "env_var"})
    teams_client_secret_env_var: str = Field(default="TEAMS_CLIENT_SECRET", description="platform='teams'. Env var holding the Azure AD app registration client secret.", json_schema_extra={"ui:widget": "env_var"})
    teams_refresh_token_env_var: str = Field(default="TEAMS_REFRESH_TOKEN", description="platform='teams'. Env var holding the OAuth refresh token (see teams_agent_request_sensor's README, 'Auth').", json_schema_extra={"ui:widget": "env_var"})
    teams_state_key: Optional[str] = Field(default=None, description="platform='teams': optional name to keep the newest refresh token under, in Dagster's own storage, so it lasts from run to run, locally and on Dagster+. A Microsoft refresh token lasts 90 days and comes with a new one at every renewal. The environment variable is then only the starting point. Use one name per sign-in, the same in every step that shares it.")
    message_template: Optional[str] = Field(
        default=None,
        description="Optional custom message template. Placeholders: {run_id} (short, 8 chars), {job_name}, {url}. Default: ':beetle: Run <{url}|{run_id}> of `{job_name}` failed. Looking into the cause.'",
    )
    dagster_url: Optional[str] = Field(default=None, description="Base Dagster(+) URL (e.g. 'https://org.dagster.cloud/prod') used to build the run link in the Slack message. Leave unset to link just the run id with no URL.")

    evidence_dir: Optional[str] = Field(
        default=None,
        description=(
            "Directory the cooldown rate-limiter's small per-event files live under (local or "
            "NFS-shared path -- not a cloud URI; exclusive-create needs a real filesystem). Leave "
            "unset to track cooldown/rate-limit state purely from past run history instead -- "
            "queried by the eng/error_signature and eng/sensor_name tags this sensor puts on every "
            "run it launches -- with no state file at all, no shared-disk requirement, and nothing "
            "lost on a restart. Set this only for the more precise sliding-window counting the "
            "file-based limiter gives (it has a finer-grained global rate ceiling than the "
            "once-per-tick run-history query does)."
        ),
    )
    max_triage_per_hour: int = Field(default=10, description="Max failures triaged (Slack post + run launch) GLOBALLY (across every signature) per rolling hour.")
    max_runs_per_day: Optional[int] = Field(
        default=None,
        description=(
            "Max failures triaged GLOBALLY (across every signature) per rolling 24 hours -- an "
            "independent ceiling on top of max_triage_per_hour, for a deployment where many distinct "
            "failure signatures could each individually stay under the hourly cap but still add up to "
            "an unreasonable number of agent runs over a day. Leave unset for no daily cap."
        ),
    )
    cooldown_minutes: float = Field(default=60.0, description="After triaging one occurrence of a (job, error signature), suppress further triage of the SAME signature for this many minutes. Ignored when cooldown_hours is set.")
    cooldown_hours: Optional[float] = Field(
        default=None,
        description="Same as cooldown_minutes, expressed in hours -- set this instead when the natural unit is days (e.g. 168 for a week of flapping). Takes precedence over cooldown_minutes when set.",
    )
    use_retry_rule: bool = Field(
        default=True,
        description=(
            "A failed run that is itself a retry of an earlier run (carries Dagster's own "
            "dagster/root_run_id tag) is skipped if that retry chain's root was already triaged; an "
            "untriaged retry becomes the triage point for its whole chain instead, so later retries of "
            "the same underlying failure are suppressed too. This is a direct lineage check (not "
            "signature matching), so it still works even with cooldown set to 0."
        ),
    )

    minimum_interval_seconds: int = Field(default=30, description="Minimum seconds between sensor evaluations.")
    default_status: str = Field(default="RUNNING", description="'RUNNING' or 'STOPPED'.")
    skip_in_branch_deployments: bool = Field(
        default=True,
        description=(
            "Skip every tick while running inside a Dagster+ branch deployment "
            "(DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT=1). A branch deployment runs its own copy of every sensor "
            "alongside the full deployment's -- without this, a branch deployment double-announces the same "
            "failed run in Slack and double-launches a fixer run."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("asset_keys", "code_location_names", "exclude_code_location_names", "job_names"), csv=(), tags=("required_tags",))

    @model_validator(mode="after")
    def _validate_platform_fields(self):
        if self.platform == "teams":
            if bool(self.teams_team_id) != bool(self.teams_channel_id):
                raise ValueError("FailedRunAgentSensorComponent: platform='teams' needs both teams_team_id and teams_channel_id, or neither (no announcement).")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Failed Run Agent Sensor", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"slack_bot_token_env_var": "token_env_var"}, key="slack_resource_key")
        self = _use_connection(self, context, {"teams_tenant_id_env_var": "tenant_id_env_var", "teams_client_id_env_var": "client_id_env_var", "teams_client_secret_env_var": "secret_env_var", "teams_refresh_token_env_var": "refresh_token_env_var", "teams_state_key": "state_key"}, key="teams_resource_key")
        targets = [dg.AssetKey.from_user_string(k) for k in self.asset_keys]
        job = dg.define_asset_job(f"{self.sensor_name}_job", selection=targets)

        code_location_names = set(self.code_location_names) if self.code_location_names else None
        exclude_code_location_names = set(self.exclude_code_location_names) if self.exclude_code_location_names else None
        job_names = set(self.job_names) if self.job_names else None
        required_tags = dict(self.required_tags or {})
        platform = self.platform
        slack_channel = self.slack_channel
        slack_bot_token_env_var = self.slack_bot_token_env_var
        teams_team_id = self.teams_team_id
        teams_channel_id = self.teams_channel_id
        teams_tenant_id_env_var = self.teams_tenant_id_env_var
        teams_client_id_env_var = self.teams_client_id_env_var
        teams_client_secret_env_var = self.teams_client_secret_env_var
        teams_refresh_token_env_var = self.teams_refresh_token_env_var
        teams_state_key = self.teams_state_key
        event_payload_tag = self.event_payload_tag
        max_payload_tag_chars = self.max_payload_tag_chars
        announce = bool(teams_channel_id if platform == "teams" else slack_channel)
        message_template = self.message_template or ":beetle: Run <{url}|{run_id}> of `{job_name}` failed. Looking into the cause."
        dagster_url = (self.dagster_url or "").rstrip("/")
        evidence_dir = self.evidence_dir
        max_triage_per_hour = self.max_triage_per_hour
        max_runs_per_day = self.max_runs_per_day
        cooldown_minutes = self.cooldown_hours * 60.0 if self.cooldown_hours is not None else self.cooldown_minutes
        use_retry_rule = self.use_retry_rule
        sensor_name = self.sensor_name
        own_job = f"{sensor_name}_job"
        skip_in_branch_deployments = self.skip_in_branch_deployments

        def failure_fn(context: dg.RunFailureSensorContext):
            if teams_state_key:
                context.instance  # opens Dagster's storage in this thread: the sign-in is kept there
            if skip_in_branch_deployments and os.environ.get("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT") == "1":
                return dg.SkipReason("branch deployment -- skipping (skip_in_branch_deployments=True)")
            run = context.dagster_run
            origin = run.remote_job_origin
            location = origin.location_name if origin else None
            if code_location_names and location not in code_location_names:
                return dg.SkipReason(f"run {run.run_id[:8]} is not in a monitored code location ({location!r}).")
            if exclude_code_location_names and location in exclude_code_location_names:
                return dg.SkipReason(f"run {run.run_id[:8]}'s code location ({location!r}) is excluded (exclude_code_location_names).")
            if job_names and run.job_name not in job_names:
                return dg.SkipReason(f"run {run.run_id[:8]}'s job {run.job_name!r} is not monitored.")
            if required_tags and not all((run.tags or {}).get(k) == v for k, v in required_tags.items()):
                return dg.SkipReason(f"run {run.run_id[:8]} does not carry all required_tags.")

            own = _own_failure(context, run, own_job, targets)
            if own:
                return dg.SkipReason(f"run {run.run_id[:8]} is the agent's own: {own}. The agent doesn't start on its own failures.")

            # run.root_run_id is a namedtuple field set only via Dagster's own re-execution
            # creation path (instance.create_reexecuted_run), not derived from tags at access
            # time -- reading the dagster/root_run_id TAG instead is confirmed to mirror the
            # same value on every real re-executed run, and is what this sensor's own tests
            # (and any run tagged by hand, e.g. a manual re-run with tags copied over) can
            # actually exercise.
            root_run_id = (run.tags or {}).get("dagster/root_run_id")
            chain_root = root_run_id or run.run_id
            if use_retry_rule and root_run_id and _already_triaged_retry_chain_root(context.instance, chain_root):
                return dg.SkipReason(
                    f"retry: run {run.run_id[:8]} is a retry (dagster/root_run_id={chain_root[:8]}) "
                    "of a run already triaged."
                )

            sig, step_keys = _extract_failure_signature(context, location, run.job_name)
            now = datetime.now(timezone.utc)
            if evidence_dir:
                ckey = f"{run.job_name}|{sig}"
                fs = _RateLimiterFS(evidence_dir)
                fs.mkdir()
                limiter = _RateLimiter(fs)
                verdict, until = limiter.admit(ckey, run.run_id, now, max_triage_per_hour, cooldown_minutes, max_per_day=max_runs_per_day)
            else:
                verdict, until = _run_history_admit(context.instance, sensor_name, sig, now, max_triage_per_hour, max_runs_per_day, cooldown_minutes)
            if verdict == "cooldown":
                cooldown_h = cooldown_minutes / 60.0
                return dg.SkipReason(f"Same failure analyzed in the last {cooldown_h:g}h ({sig}) -- job {run.job_name!r}, suppressed until {until}.")
            if verdict == "rate_limited":
                cap_desc = f"max_triage_per_hour={max_triage_per_hour}" + (f", max_runs_per_day={max_runs_per_day}" if max_runs_per_day else "")
                return dg.SkipReason(f"rate limit reached ({cap_desc}) for job {run.job_name!r} / signature {sig}.")

            run_url = f"{dagster_url}/runs/{run.run_id}" if dagster_url else run.run_id
            text = message_template.format(run_id=run.run_id[:8], job_name=run.job_name, url=run_url)
            thread_tags: Dict[str, str] = {}
            if announce:
                try:
                    thread_tags = post_announcement(
                        platform, text,
                        slack_channel=slack_channel, slack_bot_token_env_var=slack_bot_token_env_var,
                        teams_team_id=teams_team_id, teams_channel_id=teams_channel_id,
                        teams_tenant_id_env_var=teams_tenant_id_env_var, teams_client_id_env_var=teams_client_id_env_var,
                        teams_client_secret_env_var=teams_client_secret_env_var, teams_refresh_token_env_var=teams_refresh_token_env_var,
                        teams_state_key=teams_state_key,
                    )
                except AnnouncementPostError as e:
                    return dg.SkipReason(str(e))

            tags = {
                "eng/failed_run_id": run.run_id, "eng/error_signature": sig, "eng/sensor_name": sensor_name,
                **thread_tags,
            }
            if event_payload_tag:
                tags[event_payload_tag] = _tag_text(
                    _failure_text(context, run, location, step_keys, run_url if dagster_url else None), max_payload_tag_chars)
            if use_retry_rule:
                tags["eng/retry_chain_root"] = chain_root
            return dg.RunRequest(run_key=run.run_id, tags=tags)

        sensor_def = dg.run_failure_sensor(
            name=self.sensor_name,
            monitor_all_code_locations=True,
            request_job=job,
            minimum_interval_seconds=self.minimum_interval_seconds,
            default_status=dg.DefaultSensorStatus.RUNNING if self.default_status.upper() == "RUNNING" else dg.DefaultSensorStatus.STOPPED,
        )(failure_fn)

        return dg.Definitions(sensors=[sensor_def])

"""EmailInboxSensorComponent — poll an IMAP mailbox and trigger a run when a new message arrives.

Works with any IMAP-compliant mailbox: Gmail (app password), Outlook/O365,
Yahoo Mail, FastMail, self-hosted Dovecot/Cyrus, etc. Unlike
`imap_inbox_source` (an asset that materializes a row per message on every
run), this is a SENSOR: it ticks on its own schedule, remembers which
messages it has already seen, and fires a `RunRequest` only for messages it
hasn't fired on before.

Cursor: IMAP message *sequence numbers* are not stable (they renumber
whenever older messages are expunged), so the cursor tracks the mailbox's
UID instead -- the one identifier IMAP guarantees is stable for the life of
the mailbox (RFC 3501 section 2.3.1.1: UIDs are assigned in strictly
ascending order and never reused, as long as UIDVALIDITY hasn't changed).
Real `imaplib` UID calls were confirmed live against a throwaway IMAP4
server before writing this:

  conn.uid("search", None, "<criteria>")   -> (typ, [b"101 102 103"])
  conn.uid("fetch", uid, "(BODY.PEEK[HEADER])") -> (typ, [(b"1 (UID 101 BODY[HEADER] {n}", b"<raw header bytes>"), b")"])
  conn.uid("store", uid, "+FLAGS", "\\Seen") -> (typ, [b"1 (UID 101 FLAGS (\\Seen))"])

Only headers are read, unless the message goes on the run (event_payload_tag): then the whole mail is,
with BODY.PEEK[]. PEEK, because a plain fetch would mark the mail as read.

UIDVALIDITY itself can change (mailbox deleted/recreated with the same
name) -- when it does, every previously-remembered UID is meaningless, so
the cursor also stores UIDVALIDITY and resets last_uid to 0 the first tick
it sees a different value, rather than silently misinterpreting old UIDs
against a new numbering.

subject_pattern / from_pattern are regexes (re.search against the decoded
header), matching this repo's established `file_pattern` / `key_pattern`
convention on FilesystemMonitorSensorComponent / S3MonitorSensorComponent
-- not shell globs.

mark_as_read only touches messages that actually fired a RunRequest (i.e.
matched subject_pattern/from_pattern, when set): a message this sensor
filtered OUT is left exactly as the mailbox had it, so another consumer
with different criteria can still see it as unread. Default False, since
flipping \\Seen is a side effect on a real mailbox a human or another tool
may also be reading -- opt in once the pipeline is confirmed wired up
correctly, the same reasoning `imap_inbox_source` documents for its own
`mark_read` default.
"""
import email
import imaplib
import json
import re
from email.header import decode_header
from typing import Any, Dict, List, Optional

from dagster import (
    AssetKey,
    AssetSelection,
    Component,
    ComponentLoadContext,
    Definitions,
    EnvVar,
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    sensor,
    Resolvable,
    Model,
)
from dagster._core.definitions.sensor_definition import DefaultSensorStatus
from pydantic import Field


# BEGIN run settings helper (inlined per sensor; keep copies identical, see tests/test_sensor_starts_any_job.py)
def _for_any_job(request):
    """The run request, with settings any job can take.

    Without an op_name, what happened was put on an op called "config". Dagster allows no op of that name, so every such
    run failed before it started. The run gets the same values as JSON in its tag "sensor/event" instead. A tag has to be
    short, so past 4,000 characters the longest values are left out and named in "left_out"."""
    import json

    settings = dict(request.run_config or {})
    ops = dict(settings.get("ops") or {})
    if "config" not in ops:
        return request
    event = ops.pop("config")
    event = event.get("config", event) if isinstance(event, dict) else event
    settings = {**settings, "ops": ops} if ops else {k: v for k, v in settings.items() if k != "ops"}
    text, left_out = json.dumps(event, default=str), []
    while len(text) > 4000 and isinstance(event, dict) and event:
        longest = max(event, key=lambda name: len(json.dumps(event[name], default=str)))
        event = {name: value for name, value in event.items() if name != longest}
        left_out.append(longest)
        text = json.dumps({**event, "left_out": left_out}, default=str)
    return type(request)(
        run_key=request.run_key,
        run_config=settings,
        tags={**request.tags, "sensor/event": text[:4000]},
        job_name=request.job_name,
        partition_key=request.partition_key,
    )
# END run settings helper


def _decode_header_value(raw: Optional[str]) -> str:
    """Decode RFC-2047 encoded headers (=?utf-8?B?...?=) into plain text."""
    if not raw:
        return ""
    parts = decode_header(raw)
    out = []
    for text, charset in parts:
        if isinstance(text, bytes):
            try:
                out.append(text.decode(charset or "utf-8", errors="replace"))
            except (LookupError, AttributeError):
                out.append(text.decode("utf-8", errors="replace"))
        else:
            out.append(text)
    return "".join(out)


# BEGIN cursor helpers (inlined per component; keep copies identical, see tests/test_uidvalidity_reset.py)
def _parse_cursor(cursor_raw):
    """Parse the sensor cursor into (uidvalidity: Optional[str], last_uid: int).

    Shape: {"uidvalidity": "<str>", "last_uid": <int>}. A missing/unparsable
    cursor is treated as a fresh start (uidvalidity=None, last_uid=0) rather
    than erroring, so a first tick or a corrupted stored cursor degrades to
    "re-evaluate everything matching search_criteria" instead of crashing
    the sensor daemon.
    """
    if not cursor_raw:
        return None, 0
    try:
        obj = json.loads(cursor_raw)
        if isinstance(obj, dict):
            return obj.get("uidvalidity"), int(obj.get("last_uid") or 0)
    except (json.JSONDecodeError, TypeError, ValueError):
        pass
    return None, 0


def _serialize_cursor(uidvalidity, last_uid):
    return json.dumps({"uidvalidity": uidvalidity, "last_uid": last_uid})
# END cursor helpers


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


def _html_to_text(html):
    """The readable text of an HTML mail: no tags, styles or scripts."""
    from html.parser import HTMLParser

    class _Text(HTMLParser):
        def __init__(self):
            super().__init__(convert_charrefs=True)
            self.out, self.hidden = [], 0

        def handle_starttag(self, tag, attrs):
            if tag in ("script", "style", "title"):
                self.hidden += 1
            elif tag in ("br", "p", "div", "tr", "li", "h1", "h2", "h3", "h4", "h5", "h6", "table"):
                self.out.append("\n")
            elif tag in ("td", "th"):
                self.out.append(" ")

        def handle_endtag(self, tag):
            if tag in ("script", "style", "title"):
                self.hidden = max(self.hidden - 1, 0)

        def handle_data(self, data):
            if not self.hidden:
                self.out.append(re.sub(r"\s+", " ", data))

    parser = _Text()
    parser.feed(html)
    parser.close()
    lines = [re.sub(r"[ \t\xa0]+", " ", line).strip() for line in "".join(parser.out).split("\n")]
    return re.sub(r"\n{3,}", "\n\n", "\n".join(lines)).strip()


def _email_text(msg, subject, from_addr):
    """The mail as text: From, Subject, then its plain text part (or its HTML part without the tags). No attachments."""
    found = {"text/plain": [], "text/html": []}
    for part in msg.walk():
        kind = part.get_content_type()
        if kind not in found or part.is_multipart() or part.get_content_disposition() == "attachment" or part.get_filename():
            continue
        raw = part.get_payload(decode=True) or b""
        try:
            found[kind].append(raw.decode(part.get_content_charset() or "utf-8", errors="replace"))
        except LookupError:  # a charset Python doesn't know
            found[kind].append(raw.decode("utf-8", errors="replace"))
    body = "\n".join(found["text/plain"]).strip() or _html_to_text("\n".join(found["text/html"]))
    return f"From: {from_addr}\nSubject: {subject}\n\n{body}".replace("\r\n", "\n")


def _fetched_bytes(typ, data):
    """The message bytes in an IMAP FETCH answer, or None when it has none."""
    if typ != "OK":
        return None
    return next((item[1] for item in data or [] if isinstance(item, tuple)), None)


# BEGIN run tag text (inlined per component; keep copies identical, see tests/test_message_triggers.py)
def _tag_text(text, max_chars):
    """Text for a run tag: cut to `max_chars`, with a note saying so."""
    text = text.replace("\x00", "")  # Postgres can't store it
    if len(text) <= max_chars:
        return text
    note = f"\n[cut: {len(text)} characters in all]"
    return text[: max_chars - len(note)] + note
# END run tag text


# BEGIN message trigger helpers (inlined per component; keep copies identical, see tests/test_message_triggers.py)
def _message_target(component):
    """What each message starts: (the sensor's own target, the assets to run or None, the run tag for the message or None)."""
    name = f"{type(component).__name__} {component.sensor_name!r}"
    if bool(component.job_name) == bool(component.asset_keys):
        raise ValueError(f"{name}: set {'only one of' if component.job_name else 'either'} job_name or asset_keys.")
    if component.job_name:
        return {"job_name": component.job_name}, None, component.event_payload_tag or None
    keys = [AssetKey.from_user_string(k) for k in component.asset_keys]
    return {"asset_selection": AssetSelection.assets(*keys)}, keys, component.event_payload_tag or "agentic/input"


def _message_run(run_key, text, run_config, assets, tag, max_chars, tags=None):
    """The run one message starts. With `assets` there is no job op to configure, so only the tag carries the message."""
    tags = dict(tags or {})
    if tag:
        tags[tag] = _tag_text(text, max_chars)
    if assets:
        return RunRequest(run_key=run_key, asset_selection=assets, tags=tags)
    return RunRequest(run_key=run_key, run_config=run_config, tags=tags)
# END message trigger helpers


class EmailInboxSensorComponent(Component, Model, Resolvable):
    """Poll an IMAP mailbox and trigger a run when a new message matches."""

    sensor_name: str = Field(description="Unique name for this sensor.")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an Email inbox (IMAP) login in this project (a service_login_resource component). It fills in whichever of these are left empty: host, username_env_var, password_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    host: Optional[str] = Field(default=None, 
        description="IMAP server hostname (imap.gmail.com / outlook.office365.com / etc.)."
    )
    port: int = Field(default=993, description="IMAP port (default 993, the IMAPS port).")
    use_ssl: bool = Field(default=True, description="Use IMAPS (TLS). False for plaintext IMAP4 on a trusted network.")

    username_env_var: Optional[str] = Field(default=None, 
        description="Env var containing the mailbox username (typically the email address).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    password_env_var: Optional[str] = Field(default=None, 
        description="Env var containing the password (for Gmail use an app password). Never a literal password field.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    mailbox: str = Field(
        default="INBOX",
        description="IMAP folder to monitor. Common: INBOX, '[Gmail]/All Mail', Archive.",
    )
    search_criteria: str = Field(
        default="UNSEEN",
        description=(
            "IMAP search expression evaluated every tick, e.g. 'UNSEEN', 'ALL', "
            "'(FROM \"alerts@\")', 'SINCE 01-Jan-2025'. Combined with the UID cursor "
            "client-side (only UIDs greater than the last-seen UID are ever considered), "
            "so this does not need to -- and should not -- express the incremental window itself."
        ),
    )

    subject_pattern: Optional[str] = Field(
        default=None,
        description="Regex (re.search) against the decoded Subject header. Unset: no subject filter.",
    )
    from_pattern: Optional[str] = Field(
        default=None,
        description="Regex (re.search) against the decoded From header. Unset: no from filter.",
    )

    mark_as_read: bool = Field(
        default=False,
        description=(
            "After a message fires a RunRequest, set the \\Seen flag on it. Only applied to "
            "messages that matched subject_pattern/from_pattern (when set) -- a message this "
            "sensor filtered out is left untouched. Default False: flipping \\Seen is a side "
            "effect on a real mailbox a human or another tool may also be reading."
        ),
    )

    max_messages_per_tick: int = Field(
        default=20,
        description="Cap on how many new messages to fetch and evaluate in a single tick.",
    )

    minimum_interval_seconds: int = Field(
        default=60,
        description="Minimum time (in seconds) between sensor evaluations.",
    )
    default_status: str = Field(
        default="stopped",
        description=(
            "Default status of the sensor ('running' or 'stopped'). Defaults to 'stopped' -- "
            "unlike a local directory or an S3 bucket this component owns, an IMAP mailbox is a "
            "real, possibly shared, credentialed account; start it deliberately once host/mailbox/"
            "patterns are confirmed correct."
        ),
    )

    job_name: Optional[str] = Field(
        default=None,
        description="Name of the job to run for each message. Set this or asset_keys.",
    )

    asset_keys: Optional[List[str]] = Field(
        default=None,
        description="Slash-separated asset keys to run for each message, such as an agent's. Set this or job_name.",
    )

    event_payload_tag: Optional[str] = Field(
        default=None,
        description="Run tag that holds the message as text. With asset_keys it is 'agentic/input' unless set, which "
                    "agentic_pipeline reads as {input}. With job_name no tag is added unless set.",
    )

    max_payload_tag_chars: int = Field(
        default=4000,
        description="Longest event_payload_tag value. A longer message is cut, with a note saying so. Minimum 256.",
        ge=256,
    )

    op_name: str = Field(
        default="config",
        description="Name of the op to give what happened to, as `{'ops': {op_name: {'config': {...}}}}`. Leave it as 'config' and the run gets it as JSON in its tag sensor/event instead, which works for any job.",
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Email Inbox Sensor", editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"host": "base_url", "username_env_var": "username_env_var", "password_env_var": "password_env_var"}, required=["host", "username_env_var", "password_env_var"], service="Email inbox (IMAP)")
        sensor_name = self.sensor_name
        host = self.host
        port = self.port
        use_ssl = self.use_ssl
        user_env = self.username_env_var
        pass_env = self.password_env_var
        mailbox = self.mailbox
        search_criteria = self.search_criteria
        subject_re = re.compile(self.subject_pattern) if self.subject_pattern else None
        from_re = re.compile(self.from_pattern) if self.from_pattern else None
        mark_as_read = self.mark_as_read
        max_messages_per_tick = self.max_messages_per_tick
        minimum_interval_seconds = self.minimum_interval_seconds
        sensor_target, run_assets, message_tag = _message_target(self)
        max_payload_tag_chars = self.max_payload_tag_chars
        op_name = self.op_name or "config"

        default_status = (
            DefaultSensorStatus.RUNNING
            if (self.default_status or "stopped").lower() == "running"
            else DefaultSensorStatus.STOPPED
        )

        @sensor(
            name=sensor_name,
            minimum_interval_seconds=minimum_interval_seconds,
            default_status=default_status,
            **sensor_target,
        )
        def email_sensor(context: SensorEvaluationContext, **_resources):
            username = EnvVar(user_env).get_value()
            password = EnvVar(pass_env).get_value()
            if not username or not password:
                return SensorResult(
                    skip_reason=f"IMAP credentials missing -- set {user_env!r} and {pass_env!r}."
                )

            stored_uidvalidity, last_uid = _parse_cursor(context.cursor)

            conn_cls = imaplib.IMAP4_SSL if use_ssl else imaplib.IMAP4
            try:
                conn = conn_cls(host, port)
            except Exception as e:
                return SensorResult(skip_reason=f"Failed to connect to {host}:{port}: {e}")

            try:
                try:
                    conn.login(username, password)
                    conn.select(mailbox)
                except Exception as e:
                    return SensorResult(skip_reason=f"IMAP login/select failed for {mailbox}: {e}")

                uidvalidity_raw = conn.untagged_responses.get("UIDVALIDITY")
                current_uidvalidity = uidvalidity_raw[0].decode() if uidvalidity_raw else None

                if stored_uidvalidity is not None and current_uidvalidity is not None and stored_uidvalidity != current_uidvalidity:
                    context.log.warning(
                        f"UIDVALIDITY changed for {mailbox} ({stored_uidvalidity} -> {current_uidvalidity}); "
                        "the mailbox was recreated or its UID numbering was reset -- re-evaluating from scratch."
                    )
                    last_uid = 0

                try:
                    typ, data = conn.uid("search", None, search_criteria)
                except Exception as e:
                    return SensorResult(skip_reason=f"IMAP UID SEARCH failed: {e}")
                if typ != "OK":
                    return SensorResult(skip_reason=f"IMAP UID SEARCH returned {typ}")

                all_uids = [int(u) for u in (data[0].split() if data and data[0] else [])]
                new_uids = sorted(u for u in all_uids if u > last_uid)[:max_messages_per_tick]

                if not new_uids:
                    return SensorResult(skip_reason="No new messages found")

                run_requests: List[RunRequest] = []
                to_mark_read: List[int] = []
                max_uid_seen = last_uid
                unread_reason = None

                for uid in new_uids:
                    before, max_uid_seen = max_uid_seen, max(max_uid_seen, uid)
                    try:
                        # PEEK: a plain fetch would mark the mail as read
                        raw_bytes = _fetched_bytes(*conn.uid("fetch", str(uid), "(BODY.PEEK[HEADER])"))
                    except Exception as e:
                        context.log.error(f"IMAP UID FETCH failed for uid={uid}: {e}")
                        continue
                    if raw_bytes is None:
                        continue

                    msg = email.message_from_bytes(raw_bytes)
                    subject = _decode_header_value(msg.get("Subject"))
                    from_addr = _decode_header_value(msg.get("From"))

                    if subject_re is not None and not subject_re.search(subject):
                        continue
                    if from_re is not None and not from_re.search(from_addr):
                        continue

                    text = ""
                    if message_tag:
                        try:
                            whole = _fetched_bytes(*conn.uid("fetch", str(uid), "(BODY.PEEK[])"))
                        except Exception as e:
                            unread_reason = f"Could not read the mail uid={uid}: {e}. It is tried again on the next tick."
                            context.log.error(unread_reason)
                            max_uid_seen = before
                            break
                        if whole is None:
                            context.log.warning(f"The server gave no text for the mail uid={uid}: only its headers are passed on.")
                        text = _email_text(email.message_from_bytes(whole) if whole else msg, subject, from_addr)

                    config_block: Dict[str, Any] = {
                        "uid": uid,
                        "mailbox": mailbox,
                        "subject": subject,
                        "from": from_addr,
                        "to": _decode_header_value(msg.get("To")),
                        "date": msg.get("Date") or "",
                        "message_id": (msg.get("Message-ID") or "").strip("<>"),
                    }
                    run_requests.append(
                        _for_any_job(_message_run(
                            run_key=f"{mailbox}:{current_uidvalidity}:{uid}",
                            text=text,
                            run_config={"ops": {op_name: {"config": config_block}}},
                            tags={"email_subject": subject[:80]},
                            assets=run_assets, tag=message_tag, max_chars=max_payload_tag_chars,
                        ))
                    )
                    to_mark_read.append(uid)

                if mark_as_read:
                    for uid in to_mark_read:
                        try:
                            conn.uid("store", str(uid), "+FLAGS", "\\Seen")
                        except Exception as e:
                            context.log.error(f"IMAP UID STORE (+FLAGS \\Seen) failed for uid={uid}: {e}")
            finally:
                try:
                    conn.close()
                except Exception:
                    pass
                try:
                    conn.logout()
                except Exception:
                    pass

            new_cursor = _serialize_cursor(current_uidvalidity, max_uid_seen)

            if not run_requests:
                return SensorResult(cursor=new_cursor, skip_reason=unread_reason or "No messages matched subject_pattern/from_pattern")

            context.log.info(f"Found {len(run_requests)} new matching message(s) in {host}/{mailbox}")
            return SensorResult(run_requests=run_requests, cursor=new_cursor)

        return Definitions(sensors=[email_sensor])

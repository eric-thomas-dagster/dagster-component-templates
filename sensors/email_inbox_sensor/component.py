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
  conn.uid("fetch", uid, "(RFC822)")       -> (typ, [(b"1 (UID 101 RFC822 {n}", b"<raw message bytes>"), b")"])
  conn.uid("store", uid, "+FLAGS", "\\Seen") -> (typ, [b"1 (UID 101 FLAGS (\\Seen))"])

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
        found, others = None, []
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
                others.append(str(name))
                if name == chosen:
                    found = attributes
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

    job_name: str = Field(description="Name of the job to trigger when a matching message is detected.")
    op_name: str = Field(
        default="config",
        description=(
            "Op name to key the run_config under. Emitted as "
            "`{'ops': {op_name: {'config': {...}}}}`. Defaults to 'config' for "
            "backward-compat parity with S3MonitorSensorComponent -- set this to the "
            "target job's actual op name if it isn't 'config'."
        ),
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
        job_name = self.job_name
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
            job_name=job_name,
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

                for uid in new_uids:
                    max_uid_seen = max(max_uid_seen, uid)
                    try:
                        typ, fdata = conn.uid("fetch", str(uid), "(RFC822)")
                    except Exception as e:
                        context.log.error(f"IMAP UID FETCH failed for uid={uid}: {e}")
                        continue
                    if typ != "OK" or not fdata or not fdata[0]:
                        continue

                    raw_bytes = fdata[0][1]
                    msg = email.message_from_bytes(raw_bytes)
                    subject = _decode_header_value(msg.get("Subject"))
                    from_addr = _decode_header_value(msg.get("From"))

                    if subject_re is not None and not subject_re.search(subject):
                        continue
                    if from_re is not None and not from_re.search(from_addr):
                        continue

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
                        RunRequest(
                            run_key=f"{mailbox}:{current_uidvalidity}:{uid}",
                            run_config={"ops": {op_name: {"config": config_block}}},
                            tags={"email_subject": subject[:80]},
                        )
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
                return SensorResult(cursor=new_cursor, skip_reason="No messages matched subject_pattern/from_pattern")

            context.log.info(f"Found {len(run_requests)} new matching message(s) in {host}/{mailbox}")
            return SensorResult(run_requests=run_requests, cursor=new_cursor)

        return Definitions(sensors=[email_sensor])

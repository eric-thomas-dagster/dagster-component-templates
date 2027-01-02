"""ImapInboxSourceComponent — fetch emails from an IMAP server.

Works with any IMAP-compliant mailbox: Gmail (app password), Outlook/O365,
Yahoo Mail, FastMail, self-hosted Dovecot/Cyrus, etc. Emits one row per
message with subject/from/to/date/body/attachments_count and the raw
RFC-822 source for downstream processing.

Common use:
  - Inbound automation: process forwarded reports, ticketing, contract
    intake — read messages from a shared mailbox, mark them read, write
    to a database / warehouse / vector store.
  - Email-to-data ingestion: customer feedback, vendor invoices,
    monitoring alerts that land in a mailbox.

Auth: server-specific. Gmail requires an app password (or OAuth — for
OAuth, prefer `gmail_inbox_source`). Outlook/O365 supports basic auth
for IMAP only with admin opt-in; otherwise use Microsoft Graph.

Body decoding handles multipart/alternative (prefers text/plain over
text/html), 7-bit, quoted-printable, base64. Falls back to raw bytes
when decoding fails.
"""

from dagster import AssetKey  # auto-added for hierarchical keys
import email
import imaplib
import re
from datetime import datetime, timezone
from email.header import decode_header
from email.utils import parsedate_to_datetime
from typing import Any, Dict, List, Optional

import pandas as pd

from dagster import (
    AssetExecutionContext,
    Component,
    ComponentLoadContext,
    Definitions,
    EnvVar,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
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


def _extract_body(msg: email.message.Message) -> Dict[str, Any]:
    """Pull plain-text body, html body, and attachment count from a message."""
    plain, html, attachments = None, None, 0
    if msg.is_multipart():
        for part in msg.walk():
            ctype = part.get_content_type()
            disp = (part.get("Content-Disposition") or "").lower()
            if "attachment" in disp or part.get_filename():
                attachments += 1
                continue
            if ctype == "text/plain" and plain is None:
                try:
                    plain = part.get_payload(decode=True).decode(
                        part.get_content_charset() or "utf-8", errors="replace"
                    )
                except Exception:
                    plain = None
            elif ctype == "text/html" and html is None:
                try:
                    html = part.get_payload(decode=True).decode(
                        part.get_content_charset() or "utf-8", errors="replace"
                    )
                except Exception:
                    html = None
    else:
        ctype = msg.get_content_type()
        try:
            payload = msg.get_payload(decode=True).decode(
                msg.get_content_charset() or "utf-8", errors="replace"
            )
        except Exception:
            payload = None
        if ctype == "text/plain":
            plain = payload
        elif ctype == "text/html":
            html = payload
    return {"body_text": plain, "body_html": html, "attachments_count": attachments}


def _strip_html(html: Optional[str]) -> Optional[str]:
    """Cheap HTML stripper for when only HTML is present and a plain body
    is wanted as fallback. Not a full HTML renderer — just tag/entity strip."""
    if not html:
        return None
    text = re.sub(r"<\s*br\s*/?>", "\n", html, flags=re.IGNORECASE)
    text = re.sub(r"</\s*p\s*>", "\n", text, flags=re.IGNORECASE)
    text = re.sub(r"<[^>]+>", "", text)
    text = (
        text.replace("&nbsp;", " ")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", '"')
        .replace("&#39;", "'")
    )
    return re.sub(r"\n{3,}", "\n\n", text).strip()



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


class ImapInboxSourceComponent(Component, Model, Resolvable):
    """Fetch messages from an IMAP mailbox and emit one row per message."""

    asset_name: str = Field(description="Output asset name.")

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an Email inbox (IMAP) login in this project (a service_login_resource component). It fills in whichever of these are left empty: host, username_env_var, password_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    host: Optional[str] = Field(
        default=None,
        description="IMAP server hostname (imap.gmail.com / outlook.office365.com / etc.)."
    )
    port: int = Field(default=993, description="IMAP SSL port (default 993).")
    use_ssl: bool = Field(default=True, description="Use IMAPS (TLS).")

    username_env_var: Optional[str] = Field(
        default=None,
        description="Env var containing the mailbox username (typically the email address).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    password_env_var: Optional[str] = Field(
        default=None,
        description="Env var containing the password (for Gmail use an app password).",
        json_schema_extra={"ui:widget": "env_var"},
    )

    mailbox: str = Field(
        default="INBOX",
        description="IMAP folder to read from. Common: INBOX, '[Gmail]/All Mail', Archive.",
    )
    search_criteria: str = Field(
        default="UNSEEN",
        description=(
            "IMAP search expression. Examples: 'UNSEEN', 'ALL', '(FROM \"alerts@\")', 'SINCE 01-Jan-2025', 'SUBJECT \"invoice\"'. IMAP dates are dd-Mon-yyyy, so a partitioned run also fills {partition_imap_since} (the window's first day) and {partition_imap_before} (the first day after it), e.g. 'SINCE {partition_imap_since} BEFORE {partition_imap_before}'."
        ),
    )

    max_messages: int = Field(
        default=100,
        description="Cap on how many messages to fetch in a single run.",
    )

    mark_read: bool = Field(
        default=False,
        description=(
            "After fetching, set the \\Seen flag on each message so the next "
            "UNSEEN run skips them. Set False to leave unread (useful for testing)."
        ),
    )

    include_body_html: bool = Field(
        default=False,
        description="Emit the raw HTML body too (in addition to text). Off by default — adds bulk.",
    )
    fallback_html_to_text: bool = Field(
        default=True,
        description="If a message has only HTML body, derive a text body by stripping tags.",
    )

    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Useful for transient errors like network glitches or rate limits.",
    )
    retry_policy_delay_seconds: Optional[int] = Field(
        default=None,
        description="Seconds between retries (default 1).",
    )
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'static' / 'dynamic' / None for unpartitioned.",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static partitioning, e.g. 'us,eu,asia'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )

    include_preview_metadata: bool = Field(
        default=True,
        description="Include a markdown preview of the fetched messages in the materialization metadata.",
    )
    preview_rows: int = Field(
        default=5,
        description="Max rows to include in the preview when include_preview_metadata is True.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners',), csv=('partition_values',), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Imap Inbox Source', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"host": "base_url", "username_env_var": "username_env_var", "password_env_var": "password_env_var"}, required=["host", "username_env_var", "password_env_var"], service="Email inbox (IMAP)")
        partitions_def = None
        if self.partition_type:
            from dagster import (
                DailyPartitionsDefinition, WeeklyPartitionsDefinition,
                MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
                StaticPartitionsDefinition, DynamicPartitionsDefinition,
            )
            _pt = self.partition_type
            _values = [v.strip() for v in (self.partition_values or "").split(",") if v.strip()]
            if _pt in ("daily", "weekly", "monthly", "hourly") and not self.partition_start:
                raise ValueError(f"partition_type={_pt!r} requires partition_start (ISO date).")
            if _pt == "daily":
                partitions_def = DailyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "weekly":
                partitions_def = WeeklyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "monthly":
                partitions_def = MonthlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "hourly":
                partitions_def = HourlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "static":
                if not _values:
                    raise ValueError("partition_type='static' requires partition_values.")
                partitions_def = StaticPartitionsDefinition(_values)
            elif _pt == "dynamic":
                if not self.dynamic_partition_name:
                    raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
                partitions_def = DynamicPartitionsDefinition(name=self.dynamic_partition_name)

        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
                # calculate_delay(): backoff=None returns the constant base_delay on every
                # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
                # Backoff[...] raised a real KeyError before this fix).
                backoff=(None if (self.retry_policy_backoff or "fixed").lower() == "fixed" else Backoff[(self.retry_policy_backoff or "fixed").upper()]),
            )

        asset_name = self.asset_name
        host = self.host
        port = self.port
        use_ssl = self.use_ssl
        user_env = self.username_env_var
        pass_env = self.password_env_var
        mailbox = self.mailbox
        criteria = self.search_criteria
        cap = self.max_messages
        mark_read = self.mark_read
        emit_html = self.include_body_html
        fallback = self.fallback_html_to_text
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"IMAP inbox source: {host}/{mailbox} ({criteria}).",
            group_name=self.group_name,
            kinds={"imap", "email", "pandas"},
            tags=self.tags or None,
            owners=self.owners or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: AssetExecutionContext):
            username = EnvVar(user_env).get_value()
            password = EnvVar(pass_env).get_value()
            if not username or not password:
                raise ValueError(
                    f"IMAP credentials missing — set {user_env!r} and {pass_env!r}."
                )

            conn_cls = imaplib.IMAP4_SSL if use_ssl else imaplib.IMAP4
            conn = conn_cls(host, port)
            try:
                conn.login(username, password)
                conn.select(mailbox)
                typ, msgnums = conn.search(None, _imap_partition_dates(_substitute_partition(criteria, _partition_vars(context)), context))
                if typ != "OK":
                    raise RuntimeError(f"IMAP search failed: {typ}")
                ids = msgnums[0].split() if msgnums and msgnums[0] else []
                # Newest first — IMAP returns oldest first
                ids = list(reversed(ids))[:cap]
                context.log.info(
                    f"Found {len(ids)} matching messages in {host}/{mailbox} "
                    f"(criteria={_imap_partition_dates(_substitute_partition(criteria, _partition_vars(context)), context)!r}, cap={cap})"
                )

                rows: List[Dict[str, Any]] = []
                for msg_id in ids:
                    typ, data = conn.fetch(msg_id, "(RFC822)")
                    if typ != "OK" or not data or not data[0]:
                        continue
                    raw_bytes = data[0][1]
                    msg = email.message_from_bytes(raw_bytes)

                    subj = _decode_header_value(msg.get("Subject"))
                    from_addr = _decode_header_value(msg.get("From"))
                    to_addr = _decode_header_value(msg.get("To"))
                    cc_addr = _decode_header_value(msg.get("Cc"))
                    reply_to = _decode_header_value(msg.get("Reply-To"))
                    message_id = (msg.get("Message-ID") or "").strip("<>")
                    in_reply_to = (msg.get("In-Reply-To") or "").strip("<>")

                    date_str = msg.get("Date")
                    try:
                        sent_at = parsedate_to_datetime(date_str) if date_str else None
                        if sent_at and sent_at.tzinfo is None:
                            sent_at = sent_at.replace(tzinfo=timezone.utc)
                    except Exception:
                        sent_at = None

                    body = _extract_body(msg)
                    text = body["body_text"]
                    if not text and fallback:
                        text = _strip_html(body["body_html"])

                    row = {
                        "uid": int(msg_id),
                        "message_id": message_id or None,
                        "in_reply_to": in_reply_to or None,
                        "subject": subj,
                        "from": from_addr,
                        "to": to_addr,
                        "cc": cc_addr or None,
                        "reply_to": reply_to or None,
                        "sent_at": sent_at,
                        "fetched_at": datetime.now(timezone.utc),
                        "body_text": text,
                        "attachments_count": body["attachments_count"],
                    }
                    if emit_html:
                        row["body_html"] = body["body_html"]
                    rows.append(row)

                    if mark_read:
                        conn.store(msg_id, "+FLAGS", "\\Seen")
            finally:
                try:
                    conn.close()
                except Exception:
                    pass
                conn.logout()

            df = pd.DataFrame(rows)
            if not include_preview:
                preview = "(preview disabled)"
            elif df.empty:
                preview = "(no rows)"
            else:
                preview = df.head(preview_rows)[
                    [c for c in ("subject", "from", "sent_at", "attachments_count") if c in df.columns]
                ].to_markdown(index=False)
            return Output(
                value=df,
                metadata={
                    "message_count": MetadataValue.int(len(df)),
                    "mailbox":       MetadataValue.text(mailbox),
                    "search":        MetadataValue.text(_imap_partition_dates(_substitute_partition(criteria, _partition_vars(context)), context)),
                    "marked_read":   MetadataValue.bool(mark_read),
                    "preview":       MetadataValue.md(preview),
                },
            )

        return Definitions(assets=[_asset])


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat

# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper


def _imap_partition_dates(criteria, context):
    """IMAP searches take dates as dd-Mon-yyyy: {partition_imap_since} is the window's first day and {partition_imap_before} the
    first day after it (IMAP BEFORE is exclusive), e.g. 'SINCE {partition_imap_since} BEFORE {partition_imap_before}'."""
    if not isinstance(criteria, str) or not (context.has_partition_key or context.has_partition_key_range):
        return criteria
    try:
        window = context.partition_time_window
    except Exception:
        return criteria
    months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
    fmt = lambda t: f"{t.day:02d}-{months[t.month - 1]}-{t.year}"
    return criteria.replace("{partition_imap_since}", fmt(window.start)).replace("{partition_imap_before}", fmt(window.end))

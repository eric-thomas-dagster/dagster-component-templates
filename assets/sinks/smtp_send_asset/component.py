"""SmtpSendAssetComponent — send emails via SMTP.

Renders a templated subject/body using upstream-row fields, sends one email
per row (or one summary email per run). Supports plain-text + HTML bodies,
attachments referenced by file path, CC/BCC, and STARTTLS / SSL transports.

Common use:
  - Notifications from a pipeline: failed rows → on-call alert email
  - Outbound automation: invoice rendering → mail to customers
  - Daily digest: aggregated report → distribution list

Auth: SMTP server-specific. Gmail SMTP requires an app password
(smtp.gmail.com:587 with STARTTLS). Outlook/O365 SMTP requires
admin opt-in for basic auth. Self-hosted Postfix usually just works.

Not a replacement for Dagster+ notifications — for run-level alerts use
Dagster+'s built-in alerting. This is for data-row-driven outbound mail.
"""
import re
import smtplib
import ssl
from email.message import EmailMessage
from email.utils import formataddr
from pathlib import Path
from typing import Any, Dict, List, Optional, Literal

import pandas as pd

from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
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


def _render(template: str, row: Dict[str, Any]) -> str:
    """Render `{column}` placeholders against a dict. Missing keys yield empty string."""
    def sub(m):
        key = m.group(1)
        v = row.get(key)
        return "" if v is None else str(v)
    return re.sub(r"\{(\w+)\}", sub, template)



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


class SmtpSendAssetComponent(Component, Model, Resolvable):
    """Send emails via SMTP, one per upstream DataFrame row (or one summary)."""

    asset_name: str = Field(description="Output asset name (summary row).")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset key.")

    host: str = Field(default="", description="SMTP server hostname. Set this or host_env_var.")
    host_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the SMTP hostname, used when host is empty.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    port: int = Field(default=587, description="SMTP port (587 STARTTLS, 465 SSL, 25 plain).")
    use_ssl: bool = Field(
        default=False,
        description="True for implicit SSL (port 465). For STARTTLS (587), leave False.",
    )
    use_starttls: bool = Field(
        default=True,
        description="Issue STARTTLS upgrade on a plain connection (port 587).",
    )

    username: Optional[str] = Field(
        default=None,
        description="SMTP username itself, where it isn't in an environment variable. With resource_key, the connection's is used. username_env_var goes first.",
    )
    username_env_var: Optional[str] = Field(
        default=None,
        description="Env var with SMTP username. Leave both env vars unset for a relay without authentication (no login).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a SMTP connection in this project (a smtp_resource component). It fills in whichever of these are left empty: host, port, username, password_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    password_env_var: Optional[str] = Field(
        default=None,
        description="Env var with SMTP password (Gmail: app password). Unset with username_env_var: no login.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    sender: str = Field(
        default="",
        description=(
            "From address. Either bare 'alerts@me.com' or display form "
            "'Pipeline Bot <alerts@me.com>'. Many providers reject mismatch with the auth user. "
            "Set this or sender_env_var."
        )
    )
    sender_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the From address, used when sender is empty.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    mode: str = Field(
        default="per_row",
        description=(
            "'per_row': one email per upstream row, using row fields in templates. "
            "'summary': one email per run, with all rows rendered in the body via summary_template."
        ),
    )

    to_template: str = Field(
        description=(
            "Recipient template — `{column}` placeholders against upstream row. "
            "Example: '{user_email}' or 'alerts@me.com,team@me.com' (literal list)."
        ),
    )
    cc_template: Optional[str] = Field(default=None, description="CC template (optional).")
    bcc_template: Optional[str] = Field(default=None, description="BCC template (optional).")

    subject_template: str = Field(
        default="Pipeline alert",
        description="Subject line, with `{column}` placeholders.",
    )
    body_template: str = Field(
        default="",
        description="Plain-text body, with `{column}` placeholders.",
    )
    html_body_template: Optional[str] = Field(
        default=None,
        description="Optional HTML body. If both are set, recipient sees text/html alternative.",
    )

    summary_template: Optional[str] = Field(
        default=None,
        description="For mode='summary', a template rendered against the whole DataFrame's row "
                    "summary (use Markdown — gets rendered into the body as text).",
    )

    attachment_path_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Columns whose values are local file paths to attach. Per row in per_row mode; "
            "in summary mode, deduplicated across all rows."
        ),
    )

    dry_run: bool = Field(
        default=False,
        description="If True, render and log every message but don't SMTP-send. Use for staging.",
    )

    max_send: Optional[int] = Field(
        default=None,
        description="Hard cap on emails sent per run. None = no limit.",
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
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "fires one write covering the whole backfill range (the partition "
            "tokens reflect the full range, comma-joined for partition_key) "
            "rather than one write per partition. 'multi_run' launches one run "
            "per partition (optionally capped via backfill_policy_max_partitions_per_run). "
            "Leave unset for Dagster's default (one run per partition, uncapped). "
            "Ignored when partition_type is not set. 'single_run' requires a "
            "partition-range-aware IO manager (e.g. a DB-table IO manager with "
            "partition_expr set) -- a generic filesystem/default IO manager cannot "
            "persist a single_run output spanning multiple partitions and will "
            "raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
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

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current static/dynamic partition key (e.g. 'customer_id').",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners',), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @model_validator(mode="after")
    def _check_host_and_sender(self):
        if not (self.host or self.host_env_var or self.resource_key):
            raise ValueError("smtp_send_asset: set host or host_env_var.")
        if not (self.sender or self.sender_env_var):
            raise ValueError("smtp_send_asset: set sender or sender_env_var.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Smtp Send Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"host": "host", "port": "port", "username": "username", "password_env_var": "password_env_var"})
        partitions_def = None
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim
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

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        asset_name = self.asset_name
        upstream_key = AssetKey.from_user_string(self.upstream_asset_key)
        host = self.host or (f"${{{self.host_env_var}}}" if self.host_env_var else "")
        host_env = self.host_env_var
        sender_env = self.sender_env_var
        port = self.port
        use_ssl = self.use_ssl
        use_starttls = self.use_starttls
        user_env = self.username_env_var
        plain_username = self.username
        pass_env = self.password_env_var
        sender = self.sender
        mode = self.mode
        to_t = self.to_template
        cc_t = self.cc_template
        bcc_t = self.bcc_template
        subj_t = self.subject_template
        body_t = self.body_template
        html_t = self.html_body_template
        summ_t = self.summary_template
        att_cols = self.attachment_path_columns or []
        dry = self.dry_run
        cap = self.max_send

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"SMTP send via {host}:{port} (mode={mode}).",
            group_name=self.group_name,
            kinds={"smtp", "email"},
            tags=self.tags or None,
            owners=self.owners or None,
            ins={"upstream": AssetIn(key=upstream_key)},
            retry_policy=retry_policy,
            backfill_policy=backfill_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: AssetExecutionContext, upstream: Any):
            # Defensive Output/MaterializeResult unwrap — see summarize for the rationale.
            # Tolerates upstream authors who annotate `-> Output` or
            # return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            # Filter to current partition if partitioned
            if context.has_partition_key or context.has_partition_key_range:
                # One filter pass per partition key: a normal tick gives exactly one,
                # a single_run backfill gives the whole range. Rows are selected by
                # position so keys that match overlapping rows never duplicate them.
                _pk_base = upstream
                _pk_pos = _pk_base.reset_index(drop=True) if hasattr(_pk_base, 'reset_index') else _pk_base
                _pk_keep = set()
                _pk_filtered = False
                for _pk_iter in context.partition_keys:
                    upstream = _pk_pos
                    _pk = _pk_iter
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _col_dates = pd.to_datetime(upstream[partition_date_column], errors="coerce").dt.strftime("%Y-%m-%d")
                        upstream = upstream[_col_dates == _date_key]
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        upstream = upstream[upstream[partition_static_column].astype(str) == _static_key]
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        upstream = upstream[upstream[partition_static_column].astype(str) == str(_pk)]
                    if upstream is not _pk_pos:
                        _pk_filtered = True
                        _pk_keep.update(upstream.index)
                upstream = _pk_base.iloc[sorted(_pk_keep)] if _pk_filtered else _pk_base
            # host / sender: the literal, else the named env var (resolved at run time).
            smtp_host = self.host or (EnvVar(host_env).get_value() if host_env else None)
            from_addr = self.sender or (EnvVar(sender_env).get_value() if sender_env else None)
            if not smtp_host and not dry:
                raise ValueError(f"SMTP host missing — set host, or the env var {host_env!r}.")
            if not from_addr:
                raise ValueError(f"SMTP sender missing — set sender, or the env var {sender_env!r}.")
            # Authentication is optional: with neither env var named, no login is attempted.
            use_auth = bool(user_env or plain_username or pass_env)
            username = EnvVar(user_env).get_value() if user_env else plain_username
            password = EnvVar(pass_env).get_value() if pass_env else None
            if use_auth and not (username and password):
                missing = [what for what, value in (
                    (f"the env var {user_env!r}" if user_env else "username or username_env_var", username),
                    (f"the env var {pass_env!r}" if pass_env else "password_env_var", password)) if not value]
                raise ValueError(f"SMTP creds missing — set {' and '.join(missing)}.")

            def build_message(row: Dict[str, Any], body_text: str, body_html: Optional[str],
                              extra_attachments: List[str]) -> EmailMessage:
                m = EmailMessage()
                m["From"] = from_addr
                m["To"] = _render(to_t, row)
                if cc_t:
                    cc = _render(cc_t, row)
                    if cc:
                        m["Cc"] = cc
                if bcc_t:
                    bcc = _render(bcc_t, row)
                    if bcc:
                        m["Bcc"] = bcc
                m["Subject"] = _render(subj_t, row)
                m.set_content(body_text or "")
                if body_html:
                    m.add_alternative(body_html, subtype="html")
                for path in extra_attachments:
                    if not path:
                        continue
                    p = Path(path)
                    if not p.exists():
                        context.log.warning(f"attachment not found: {p} — skipping")
                        continue
                    data = p.read_bytes()
                    # crude MIME inference
                    ext = p.suffix.lower().lstrip(".")
                    maintype, subtype = (
                        ("image", ext) if ext in ("png", "jpg", "jpeg", "gif") else
                        ("application", "pdf") if ext == "pdf" else
                        ("application", "octet-stream")
                    )
                    m.add_attachment(data, maintype=maintype, subtype=subtype, filename=p.name)
                return m

            messages: List[EmailMessage] = []
            if mode == "per_row":
                for _, src in upstream.iterrows():
                    row = src.to_dict()
                    text = _render(body_t, row) if body_t else ""
                    html = _render(html_t, row) if html_t else None
                    extras = [str(row.get(c) or "") for c in att_cols]
                    messages.append(build_message(row, text, html, extras))
                    if cap is not None and len(messages) >= cap:
                        break
            elif mode == "summary":
                row = {"row_count": len(upstream)}
                # Render summary_template against the entire DataFrame as markdown
                if summ_t:
                    # Provide table_md slot
                    table_md = upstream.head(50).to_markdown(index=False) if not upstream.empty else "(empty)"
                    row["table_md"] = table_md
                text = _render(body_t, row) if body_t else (summ_t or "")
                text = _render(text, row)
                html = _render(html_t, row) if html_t else None
                # Deduplicated attachments across all rows
                extras = []
                seen = set()
                for c in att_cols:
                    for v in upstream[c].dropna().tolist() if c in upstream.columns else []:
                        if v and v not in seen:
                            extras.append(str(v))
                            seen.add(v)
                messages.append(build_message(row, text, html, extras))
            else:
                raise ValueError(f"unknown mode={mode!r} (must be 'per_row' or 'summary')")

            sent, failed, why = 0, 0, None
            errors: List[str] = []
            if dry:
                for m in messages:
                    context.log.info(
                        f"[DRY-RUN] To={m['To']} Subj={m['Subject']!r} bytes={len(bytes(m))}"
                    )
                sent = len(messages)
            else:
                ctx = ssl.create_default_context()
                conn_cls = smtplib.SMTP_SSL if use_ssl else smtplib.SMTP
                with conn_cls(smtp_host, port) as server:
                    if not use_ssl and use_starttls:
                        server.starttls(context=ctx)
                    # Skip LOGIN if the server doesn't advertise AUTH —
                    # supports auth-less local/dev relays (aiosmtpd, mailpit, etc.)
                    server.ehlo_or_helo_if_needed()
                    if not use_auth:
                        context.log.info("No SMTP credentials configured — sending without login.")
                    elif "auth" in server.esmtp_features:
                        server.login(username, password)
                    else:
                        context.log.info(
                            f"SMTP server at {host}:{port} did not advertise AUTH — skipping login."
                        )
                    for m in messages:
                        try:
                            server.send_message(m)
                            sent += 1
                        except Exception as e:
                            failed, why = failed + 1, why or e
                            errors.append(f"to={m['To']}: {e}")
                            context.log.warning(
                                f"send failed To={m['To']} Subj={m['Subject']!r}: {e}"
                            )

            if failed and not sent:
                raise RuntimeError(f"None of the {failed} email(s) could be sent. {why}")

            # Emit a one-row summary
            summary = pd.DataFrame([{
                "host": smtp_host or host,
                "port": port,
                "mode": mode,
                "messages_sent": sent,
                "messages_failed": failed,
                "dry_run": dry,
            }])
            return Output(
                value=summary,
                metadata={
                    "messages_sent": MetadataValue.int(sent),
                    "messages_failed": MetadataValue.int(failed),
                    "dry_run": MetadataValue.bool(dry),
                    "host": MetadataValue.text(f"{smtp_host or host}:{port}"),
                    **({"first_errors": MetadataValue.json(errors[:5])} if errors else {}),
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

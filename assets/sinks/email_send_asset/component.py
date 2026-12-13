"""Email Send Asset Component.

Send one email as a Dagster asset materialization -- a mid-chain notification
step (e.g. RunMyJobs' `System_Mail_Send`: To, Subject, Text, JobFile), not a
bulk per-row campaign tool (that's `smtp_send_asset`'s job). Goes through an
already-registered `smtp_resource` or `sendgrid_resource` -- this is the first
real consumer of either resource's registered key in this repo (both
`smtp_send_asset` and `email_approval_gate` reimplement SMTP sending from
scratch instead of referencing a shared resource).

Self-contained: nothing is inlined here beyond the standard shared boilerplate
blocks -- `resource.send_email(...)` is called through `context.resources`,
never by importing `SMTPResource`/`SendGridResource` directly (a component.py
must not import another component).
"""
import mimetypes
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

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


# BEGIN run_window (inlined per component; keep copies identical — ported verbatim from
# sensors/event_automation's own business_hours_only parser/checker, same format and same
# fail-open-on-malformed-input behavior, just renamed for this field's own name; extended with
# calendar rules: run_window_only_on, holiday-aware business days, day_of_month:N, weekday names)
_WEEKDAY_MAP = {"mon": 0, "tue": 1, "wed": 2, "thu": 3, "fri": 4, "sat": 5, "sun": 6}
_WEEKDAY_FULL_NAMES = {
    "monday": "mon", "tuesday": "tue", "wednesday": "wed", "thursday": "thu",
    "friday": "fri", "saturday": "sat", "sunday": "sun",
}
_NAMED_EXCLUDE_RULES = frozenset(
    {"last_business_day", "first_business_day", "month_end", "month_start", "weekend"}
)
# Full calendar-rule vocabulary accepted by both run_window_only_on and run_window_exclude_dates
# (plus 'day_of_month:N' and literal ISO 'YYYY-MM-DD' dates).
_RUN_WINDOW_NAMED_RULES = frozenset(
    _NAMED_EXCLUDE_RULES | {"business_day", "holiday"} | set(_WEEKDAY_MAP)
)
_RUN_WINDOW_VOCABULARY = (
    "month_start, month_end, first_business_day, last_business_day, business_day, weekend, "
    "holiday, mon..sun (or monday..sunday), day_of_month:N (1..31, or -1..-31 counted from the "
    "month end: -1 = last day), or a literal ISO 'YYYY-MM-DD' date"
)
# run_window_only_on with no run_window: the whole day, every day, in UTC (only the date rules apply).
_RUN_WINDOW_IMPLIED_SPEC = "00:00-24:00 UTC"


def _parse_run_window(spec: str) -> Tuple[int, int, str, Optional[List[int]]]:
    """Parse 'HH:MM-HH:MM tz [day,day,...]' into (start_min, end_min, tz, weekdays). Raises
    ValueError on malformed input."""
    parts = spec.strip().split()
    if len(parts) < 2:
        raise ValueError(f"run_window needs 'HH:MM-HH:MM tz [days]', got '{spec}'")
    window, tz_name = parts[0], parts[1]
    start_str, _, end_str = window.partition("-")
    sh, _, sm = start_str.partition(":")
    eh, _, em = end_str.partition(":")
    start_min = int(sh) * 60 + int(sm or 0)
    end_min = int(eh) * 60 + int(em or 0)
    weekdays: Optional[List[int]] = None
    if len(parts) >= 3:
        weekdays = []
        for day in parts[2].split(","):
            key = day.strip().lower()[:3]
            if key in _WEEKDAY_MAP:
                weekdays.append(_WEEKDAY_MAP[key])
    return start_min, end_min, tz_name, weekdays


def _normalize_run_window_rule(entry: str) -> str:
    """Lower-case a named rule (and map monday..sunday to mon..sun); ISO dates pass through."""
    key = entry.strip().lower()
    key = _WEEKDAY_FULL_NAMES.get(key, key)
    if key.startswith("day_of_month:"):
        key = "day_of_month:" + key.split(":", 1)[1].strip()
    return key


def _load_run_window_holiday_calendar(name: str, years):
    """Build the holiday calendar named by run_window_holiday_calendar via the optional
    `holidays` package (imported lazily): an ISO country code with an optional subdivision
    ('US', 'DE-BY', 'GB-ENG'; subdivision matched case-insensitively) or a financial market
    ('NYSE'). Raises ImportError if the package is missing, ValueError for an unknown code."""
    import holidays as _holidays_pkg

    code, _, subdiv = name.strip().partition("-")
    code, subdiv = code.strip().upper(), (subdiv.strip() or None)
    if code in _holidays_pkg.list_supported_financial():
        if subdiv:
            raise ValueError(
                f"run_window_holiday_calendar={name!r}: financial market calendars take no subdivision."
            )
        return _holidays_pkg.financial_holidays(code, years=years)
    countries = _holidays_pkg.list_supported_countries()
    if code not in countries:
        raise ValueError(
            f"run_window_holiday_calendar={name!r}: unknown country/market code {code!r} -- use "
            f"an ISO country code with an optional subdivision (e.g. 'US', 'DE-BY', 'GB-ENG') "
            f"or a financial market (e.g. 'NYSE')."
        )
    if subdiv:
        by_upper = {s.upper(): s for s in countries[code]}
        if subdiv.upper() not in by_upper:
            raise ValueError(
                f"run_window_holiday_calendar={name!r}: unknown subdivision {subdiv!r} for "
                f"{code}; known: {', '.join(countries[code])}."
            )
        subdiv = by_upper[subdiv.upper()]
    return _holidays_pkg.country_holidays(code, subdiv=subdiv, years=years)


def _run_window_holiday_set(local_date, holidays=None, holiday_calendar=None) -> set:
    """ISO date strings that count as holidays for local_date's year: run_window_holidays plus
    the named holiday calendar (via the optional `holidays` package, imported lazily). A
    calendar that fails at run time (package missing, unknown code) is skipped -- fail open --
    and only the explicit dates are used."""
    result = set(holidays or [])
    if holiday_calendar:
        try:
            cal = _load_run_window_holiday_calendar(holiday_calendar, [local_date.year])
            result.update(d.isoformat() for d in cal.keys())
        except Exception:
            pass
    return result


def _run_window_is_business_day(d, holiday_set) -> bool:
    return d.weekday() < 5 and d.isoformat() not in holiday_set


def _date_matches_named_exclude_rule(local: datetime, rule: str, holiday_set=None) -> bool:
    """True if local's resolved-tz calendar date matches a recurring named rule (evaluated fresh
    every call against local's own year/month -- never a one-off date). With a non-empty
    holiday_set, business_day / first_business_day / last_business_day skip those holidays."""
    import calendar

    holiday_set = holiday_set or set()
    d = local.date() if isinstance(local, datetime) else local
    rule = _normalize_run_window_rule(rule)
    if rule == "weekend":
        return d.weekday() >= 5  # Sat=5, Sun=6
    if rule in _WEEKDAY_MAP:
        return d.weekday() == _WEEKDAY_MAP[rule]
    if rule == "holiday":
        return d.isoformat() in holiday_set
    if rule == "business_day":
        return _run_window_is_business_day(d, holiday_set)
    last_day = calendar.monthrange(d.year, d.month)[1]
    if rule == "month_start":
        return d.day == 1
    if rule == "month_end":
        return d.day == last_day
    if rule.startswith("day_of_month:"):
        n = int(rule.split(":", 1)[1])
        target = n if n > 0 else last_day + 1 + n
        return d.day == target
    if rule == "first_business_day":
        for day in range(1, last_day + 1):
            if _run_window_is_business_day(d.replace(day=day), holiday_set):
                return d.day == day
        return False
    if rule == "last_business_day":
        for day in range(last_day, 0, -1):
            if _run_window_is_business_day(d.replace(day=day), holiday_set):
                return d.day == day
        return False
    return False


def _run_window_rule_matches(local: datetime, entry: str, holiday_set) -> bool:
    """One run_window_only_on / run_window_exclude_dates entry against local's date."""
    key = _normalize_run_window_rule(entry)
    if key in _RUN_WINDOW_NAMED_RULES or key.startswith("day_of_month:"):
        return _date_matches_named_exclude_rule(local, key, holiday_set)
    return entry.strip() == local.strftime("%Y-%m-%d")


def _is_in_run_window(
    now_ts: float,
    spec: str,
    exclude_dates: Optional[List[str]] = None,
    only_on: Optional[List[str]] = None,
    holidays: Optional[List[str]] = None,
    holiday_calendar: Optional[str] = None,
) -> bool:
    """True if now_ts falls in the daily window (and optional day-of-week list), and its
    resolved-tz calendar date passes the calendar rules. Order, all on the date in run_window's
    own timezone: (1) only_on set -> the date must match at least one entry; (2) the date must
    not match any exclude_dates entry (exclude wins over only_on); (3) the existing day-of-week
    and HH:MM window. Each rule entry is a literal ISO 'YYYY-MM-DD' date or a named recurring
    rule (_RUN_WINDOW_VOCABULARY), re-evaluated against the current month/week. The holiday set
    is holidays plus holiday_calendar's dates; when it's empty everything behaves exactly as
    before (business day = Mon-Fri). Fails open (returns True -- never blocks) on a malformed
    spec or any unexpected error."""
    try:
        start_min, end_min, tz_name, weekdays = _parse_run_window(spec)
    except Exception:
        return True
    try:
        try:
            from zoneinfo import ZoneInfo
            tz = ZoneInfo(tz_name) if tz_name.upper() != "UTC" else timezone.utc
        except Exception:
            tz = timezone.utc
        local = datetime.fromtimestamp(now_ts, tz=tz)
        if only_on or exclude_dates:
            holiday_set = (
                _run_window_holiday_set(local.date(), holidays, holiday_calendar)
                if (holidays or holiday_calendar) else set()
            )
            if only_on and not any(_run_window_rule_matches(local, e, holiday_set) for e in only_on):
                return False
            for entry in exclude_dates or []:
                if _run_window_rule_matches(local, entry, holiday_set):
                    return False
        cur_min = local.hour * 60 + local.minute
        if weekdays is not None and local.weekday() not in weekdays:
            return False
        if start_min <= end_min:
            return start_min <= cur_min < end_min
        return cur_min >= start_min or cur_min < end_min  # overnight window, e.g. 22:00-06:00
    except Exception:
        return True


def _run_window_closed(
    now_ts: float,
    spec: Optional[str],
    exclude_dates: Optional[List[str]] = None,
    only_on: Optional[List[str]] = None,
    holidays: Optional[List[str]] = None,
    holiday_calendar: Optional[str] = None,
) -> bool:
    """True when the asset should skip (not fail) right now. run_window unset and only_on unset
    -> never closed (the other calendar fields are ignored, as before). run_window unset but
    only_on set -> run_window is implied as '00:00-24:00 UTC' (whole day; set run_window
    explicitly, e.g. '00:00-24:00 Europe/Berlin', to judge dates in another timezone)."""
    if not spec:
        if not only_on:
            return False
        spec = _RUN_WINDOW_IMPLIED_SPEC
    return not _is_in_run_window(
        now_ts, spec, exclude_dates=exclude_dates, only_on=only_on,
        holidays=holidays, holiday_calendar=holiday_calendar,
    )


def _assert_valid_run_window_rules(entries, field_name: str):
    for d in entries or []:
        if not isinstance(d, str):
            raise ValueError(
                f"{field_name} entries must be strings: one of {_RUN_WINDOW_VOCABULARY}; got {d!r}"
            )
        key = _normalize_run_window_rule(d)
        if key in _RUN_WINDOW_NAMED_RULES:
            continue
        if key.startswith("day_of_month:"):
            raw = key.split(":", 1)[1]
            try:
                n = int(raw)
            except ValueError:
                n = 0
            if n == 0 or not -31 <= n <= 31:
                raise ValueError(
                    f"{field_name}: {d!r} -- day_of_month:N needs N in 1..31 or -1..-31 "
                    f"(-1 = last day of the month)."
                )
            continue
        try:
            datetime.strptime(d.strip(), "%Y-%m-%d")
        except ValueError:
            raise ValueError(
                f"{field_name}: {d!r} is not a supported rule. Use one of: {_RUN_WINDOW_VOCABULARY}."
            )


def _assert_valid_run_window_exclude_dates(exclude_dates):
    """Rejects a run_window_exclude_dates entry that isn't a real, parseable 'YYYY-MM-DD'
    date or one of the supported named recurring rules (e.g. a typo'd rule name) -- confirmed
    real-world gap: an unrecognized value was silently ACCEPTED at config time and then
    matched nothing in _is_in_run_window's checks, so it silently excluded nothing at runtime
    -- no error, no warning. Named/relative calendar rules (see _RUN_WINDOW_VOCABULARY) ARE
    supported -- each is resolved fresh every run against the asset's current month/week,
    recurring, not a one-off date."""
    _assert_valid_run_window_rules(exclude_dates, "run_window_exclude_dates")


def _assert_valid_run_window_calendar(exclude_dates, only_on=None, holidays=None, holiday_calendar=None):
    """Model-validation check for all the run_window calendar fields: rule names, holiday ISO
    dates, and the holiday calendar code (which needs the optional `holidays` package)."""
    _assert_valid_run_window_exclude_dates(exclude_dates)
    _assert_valid_run_window_rules(only_on, "run_window_only_on")
    for h in holidays or []:
        try:
            datetime.strptime(str(h).strip(), "%Y-%m-%d")
        except ValueError:
            raise ValueError(f"run_window_holidays: {h!r} is not an ISO 'YYYY-MM-DD' date.")
    if holiday_calendar:
        try:
            _load_run_window_holiday_calendar(holiday_calendar, [datetime.now().year])
        except ImportError:
            raise ValueError(
                f"run_window_holiday_calendar={holiday_calendar!r} needs the optional `holidays` "
                f"package: pip install holidays (or list the dates in run_window_holidays instead)."
            )
    uses_holiday = any(
        isinstance(e, str) and _normalize_run_window_rule(e) == "holiday"
        for e in list(only_on or []) + list(exclude_dates or [])
    )
    if uses_holiday and not (holidays or holiday_calendar):
        raise ValueError(
            "the 'holiday' rule needs run_window_holidays and/or run_window_holiday_calendar -- "
            "with neither set it would match no date."
        )
# END run_window


# BEGIN run-template vars (inlined per component; keep copies identical, see tests/test_run_template_vars.py)
def _run_template_vars(context):
    """Run-time values a `template_vars: true` component substitutes into its text as `{name}`.

    Written as single-brace `{name}` because Dagster renders every component string through Jinja
    when the YAML loads: Airflow's `{{ ds }}` would be rendered (to an empty string) at LOAD time,
    while `{ds}` survives to run time. Names (Airflow equivalent in brackets):
      partition_key            the run's partition key (comma-joined for a key range) [-]
      partition_date           YYYY-MM-DD start of the partition's time window
      partition_start/_end     ISO datetimes of the partition's time window
      partition_<dimension>    each dimension's key of a multi-partition
      ds / ds_nodash           YYYY-MM-DD / YYYYMMDD of the logical date [{{ ds }} / {{ ds_nodash }}]
      ts / ts_nodash           ISO logical datetime / YYYYMMDDTHHMMSS [{{ ts }} / {{ ts_nodash }}]
      data_interval_start/_end ISO datetimes [{{ data_interval_start }} / {{ data_interval_end }}]
      prev_ds / next_ds (+ _nodash)  the calendar day before / after ds [{{ prev_ds }} / {{ next_ds }}]
      run_id                   the Dagster run id [{{ run_id }}]
    Logical date: the start of the partition's time window. A partition key that isn't time-based
    but reads as a date ('2026-01-03', '20260103', '2026-01-03-05:00') is used as one. An
    unpartitioned run uses its schedule tick (the dagster/scheduled_execution_time tag), else the
    current UTC time, with data_interval_start == data_interval_end; it has no partition_* names."""
    import re as _re
    from datetime import datetime as _dt, timedelta as _td, timezone as _tz

    try:
        run_id = context.run.run_id
    except Exception:
        run_id = getattr(context, "run_id", "")
    tokens = {"run_id": str(run_id or "")}
    keys = []
    try:
        partitioned = bool(context.has_partition_key or context.has_partition_key_range)
    except Exception:
        partitioned = False
    if partitioned:  # also true for an unpartitioned asset inside a partitioned run
        for read in (lambda: list(context.partition_keys), lambda: [context.partition_key],
                     lambda: [context.run.tags["dagster/partition"]]):
            try:
                keys = [k for k in read() if k is not None]
            except Exception:
                continue
            if keys:
                break
    start = end = None
    if keys:
        tokens["partition_key"] = ",".join(str(k) for k in keys)
        try:
            window = context.partition_time_window
            start, end = window.start, window.end
        except Exception:
            first = str(keys[0])
            for fmt, step in (("%Y-%m-%d-%H:%M", _td(hours=1)), ("%Y-%m-%d", _td(days=1)), ("%Y%m%d", _td(days=1))):
                try:
                    start = _dt.strptime(first, fmt).replace(tzinfo=_tz.utc)
                except ValueError:
                    continue
                end = start + step
                break
        if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
            for dimension, value in keys[0].keys_by_dimension.items():
                tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
        if start is not None:
            tokens["partition_start"] = start.strftime("%Y-%m-%dT%H:%M:%S")
            tokens["partition_end"] = end.strftime("%Y-%m-%dT%H:%M:%S")
            tokens["partition_date"] = start.strftime("%Y-%m-%d")
    if start is None:
        tags = {}
        try:
            tags = dict(context.run.tags or {})
        except Exception:
            pass
        raw =tags.get("dagster/scheduled_execution_time")
        if raw:
            try:
                start = _dt.fromisoformat(str(raw).replace("Z", "+00:00"))
                if start.tzinfo is None:
                    start = start.replace(tzinfo=_tz.utc)
            except ValueError:
                start = None
        if start is None:
            start = _dt.now(_tz.utc).replace(microsecond=0)
        end = start
    tokens.update({
        "ds": start.strftime("%Y-%m-%d"),
        "ds_nodash": start.strftime("%Y%m%d"),
        "ts": start.isoformat(),
        "ts_nodash": start.strftime("%Y%m%dT%H%M%S"),
        "data_interval_start": start.isoformat(),
        "data_interval_end": end.isoformat(),
        "prev_ds": (start - _td(days=1)).strftime("%Y-%m-%d"),
        "prev_ds_nodash": (start - _td(days=1)).strftime("%Y%m%d"),
        "next_ds": (start + _td(days=1)).strftime("%Y-%m-%d"),
        "next_ds_nodash": (start + _td(days=1)).strftime("%Y%m%d"),
    })
    return tokens


def _render_run_template(value, tokens):
    """Replace known `{name}` tokens in strings, recursively through dicts and lists. Only names in
    `tokens` are replaced, so other braces (JSON, awk '{print $1}', shell `${var}`) are left alone;
    `${name}` is never touched. A `{partition_...}` name the run doesn't have (an unpartitioned run,
    or a dimension the partition doesn't have) raises instead of silently running with it."""
    import re as _re

    if isinstance(value, str):
        def _one(match):
            name = match.group(1)
            if name in tokens:
                return tokens[name]
            if name.startswith("partition_"):
                raise ValueError(
                    f"template_vars: {{{name}}} has no value in this run ("
                    + ("unpartitioned run" if "partition_key" not in tokens else "available: " + ", ".join(sorted(t for t in tokens if t.startswith("partition_"))))
                    + ")."
                )
            return match.group(0)

        return _re.sub(r"(?<!\$)\{([A-Za-z_][A-Za-z0-9_]*)\}", _one, value)
    if isinstance(value, dict):
        return {k: _render_run_template(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_render_run_template(v, tokens) for v in value)
    return value
# END run-template vars


def _resolve_email_fields(context: dg.AssetExecutionContext, component: "EmailSendAssetComponent") -> Tuple[List[str], Optional[List[str]], Optional[List[str]], str, str, Optional[str]]:
    """Resolve to/cc/bcc/subject/body/html_body at materialization time. Precedence (highest
    first): a run config override (`ops.<asset_name>.config.{to,cc,bcc,subject,body,html_body}`,
    read via the same `op_execution_context.op_config` ad-hoc dict access this repo's own
    `runtime_partition_asset` already uses -- confirmed live: Dagster accepts an arbitrary
    run-config dict for an op/asset with no declared config_schema) > the static field on the
    component (`body`/`html_body` have no `*_env_var` counterpart -- an email body isn't the
    kind of value people stash in an env var the way a recipient/subject might be). This lets a
    RunMyJobs-style job that only knows its real recipient/subject/body at trigger time (e.g. a
    `System_Mail_Send` call whose caller supplies them) use this component instead of falling
    back to generated Python."""
    op_config = context.op_execution_context.op_config or {}

    def _list_field(config_key: str, static_value: Optional[List[str]], env_var: Optional[str]) -> Optional[List[str]]:
        if config_key in op_config:
            v = op_config[config_key]
            return [v] if isinstance(v, str) else list(v)
        if static_value:
            return static_value
        if env_var:
            raw = os.environ.get(env_var)
            if raw:
                return [a.strip() for a in raw.split(",") if a.strip()]
        return None

    to = _list_field("to", component.to, component.to_env_var)
    cc = _list_field("cc", component.cc, component.cc_env_var)
    bcc = _list_field("bcc", component.bcc, component.bcc_env_var)

    subject = op_config.get("subject") or component.subject or (
        os.environ.get(component.subject_env_var) if component.subject_env_var else None
    )
    body = op_config.get("body") or component.body
    html_body = op_config.get("html_body") or component.html_body

    if not to:
        raise dg.Failure(
            description=(
                "EmailSendAssetComponent: no recipients resolved. Set `to`, `to_env_var`, "
                "or pass `ops.<asset_name>.config.to` in run config."
            ),
        )
    if not subject:
        raise dg.Failure(
            description=(
                "EmailSendAssetComponent: no subject resolved. Set `subject`, "
                "`subject_env_var`, or pass `ops.<asset_name>.config.subject` in run config."
            ),
        )
    if not body:
        raise dg.Failure(
            description=(
                "EmailSendAssetComponent: no body resolved. Set `body`, or pass "
                "`ops.<asset_name>.config.body` in run config."
            ),
        )
    return to, cc, bcc, subject, body, html_body


class EmailSendAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Send one email through a registered `smtp_resource` or `sendgrid_resource`.

    ```yaml
    type: dagster_community_components.EmailSendAssetComponent
    attributes:
      asset_key: notifications/nightly_close_complete
      provider: smtp
      resource_key: smtp_resource
      to: [ops-team@example.com]
      subject: "Nightly close complete"
      body: "The nightly close chain finished successfully."
      deps: [sap/nightly_close]
    ```

    With attachments (the RunMyJobs `System_Mail_Send` shape: To, Subject, Text, JobFile):

    ```yaml
    type: dagster_community_components.EmailSendAssetComponent
    attributes:
      asset_key: notifications/report_ready
      provider: sendgrid
      resource_key: sendgrid
      from_addr: reports@example.com
      to: [finance@example.com]
      cc: [controller@example.com]
      subject: "Monthly report"
      body: "See attached."
      attachment_paths: ["/data/out/monthly_report.csv"]
    ```
    """

    asset_key: str = Field(description="Dagster asset key (e.g. 'notifications/nightly_close_complete').")
    provider: Literal["smtp", "sendgrid"] = Field(
        default="smtp",
        description="Which registered resource's send_email(...) to call -- an SMTPResourceComponent's or a SendGridResourceComponent's resource_key.",
    )
    resource_key: str = Field(description="Key of the registered smtp_resource / sendgrid_resource (matching `provider`).")

    to: Optional[List[str]] = Field(
        default=None,
        description=(
            "Recipient email addresses. Optional when run config or `to_env_var` supplies "
            "them instead -- see those fields. Resolution precedence at materialization time: "
            "run config (`ops.<asset>.config.to`) > this field > `to_env_var`. At least one "
            "must resolve to a non-empty value, or the asset fails clearly at run time."
        ),
    )
    cc: Optional[List[str]] = Field(default=None, description="Cc recipient email addresses. Same run-config/env-var precedence as `to`, via `cc_env_var`.")
    bcc: Optional[List[str]] = Field(default=None, description="Bcc recipient email addresses -- receive the message, never added as a header. Same run-config/env-var precedence as `to`, via `bcc_env_var`.")
    subject: Optional[str] = Field(
        default=None,
        description=(
            "Email subject. Optional when run config or `subject_env_var` supplies it instead "
            "-- same resolution precedence as `to`. At least one must resolve, or the asset "
            "fails clearly at run time."
        ),
    )
    to_env_var: Optional[str] = Field(default=None, description="Env var holding a comma-separated recipient list -- used when `to` is unset and no run-config override is given.", json_schema_extra={"ui:widget": "env_var"})
    cc_env_var: Optional[str] = Field(default=None, description="Env var holding a comma-separated Cc list -- used when `cc` is unset and no run-config override is given.", json_schema_extra={"ui:widget": "env_var"})
    bcc_env_var: Optional[str] = Field(default=None, description="Env var holding a comma-separated Bcc list -- used when `bcc` is unset and no run-config override is given.", json_schema_extra={"ui:widget": "env_var"})
    subject_env_var: Optional[str] = Field(default=None, description="Env var holding the subject -- used when `subject` is unset and no run-config override is given.", json_schema_extra={"ui:widget": "env_var"})
    body: Optional[str] = Field(
        default=None,
        description=(
            "Plain-text email body. Optional when run config supplies it instead -- same "
            "run-config/static-field resolution precedence as `to`/`subject`, via "
            "`ops.<asset_name>.config.body`. Must resolve to a non-empty value, or the asset "
            "fails clearly at run time."
        ),
    )
    html_body: Optional[str] = Field(
        default=None,
        description=(
            "Optional HTML alternative body (multipart/alternative alongside `body`). Same "
            "run-config override as `body`, via `ops.<asset_name>.config.html_body`."
        ),
    )
    reply_to: Optional[str] = Field(default=None, description="Reply-To address.")
    from_addr: Optional[str] = Field(
        default=None,
        description="Sender address. For provider='smtp', defaults to the resource's own configured username when unset. For provider='sendgrid', required (SendGrid has no notion of a default sender tied to API-key auth).",
    )
    attachment_paths: Optional[List[str]] = Field(
        default=None,
        description="Local file paths to attach, read and attached at materialization time. MIME type is guessed from the file extension.",
    )
    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: substitute run-time values written as `{name}` into subject, body, "
            "html_body and attachment_paths when the email is sent (after run-config / env-var "
            "resolution): {partition_key}, {partition_date}, {partition_start}, {partition_end}, "
            "{partition_<dimension>}, {ds}, {ds_nodash}, {ts}, {ts_nodash}, "
            "{data_interval_start}, {data_interval_end}, {prev_ds}, {next_ds}, "
            "{prev_ds_nodash}, {next_ds_nodash}, {run_id} -- Airflow's `{{ ds }}` is written "
            "`{ds}` (double braces are rendered by Dagster when the YAML loads, not at run "
            "time). This asset is unpartitioned, so the values come from the run: inside a "
            "partitioned run (e.g. a daily job downstream of daily assets) they are that run's "
            "partition; otherwise ds is the schedule tick (else now, UTC) and {partition_*} "
            "fails the run. Only these names are replaced; other braces are left alone. "
            "Default False: sent exactly as written."
        ),
    )

    dry_run: bool = Field(
        default=False,
        description=(
            "Log what would be sent (recipients, subject, attachment paths) and skip the actual "
            "send -- no resource is looked up, nothing goes over the network. Output metadata "
            "always includes dry_run so a materialization history shows which runs were real."
        ),
    )
    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York "
            "mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of "
            "sending or failing -- no email goes out. Checked once per materialization, before "
            "any send. A malformed spec fails open (never blocks). Unset (default): always runs."
        ),
    )
    run_window_exclude_dates: Optional[List[str]] = Field(
        default=None,
        description=(
            "Dates excluded from run_window even if the time-of-day/day-of-week otherwise "
            "matches: either a literal ISO date ('YYYY-MM-DD', e.g. a one-off holiday) or a "
            "named recurring rule -- 'last_business_day', 'first_business_day', 'month_end', "
            "'month_start', 'weekend', 'business_day', 'holiday', a weekday 'mon'..'sun', or "
            "'day_of_month:N' (1..31, or -1..-31 from the month end; -1 = last day) -- "
            "re-evaluated every run against the current month/week. Matched against "
            "run_window's own timezone; wins over run_window_only_on. Ignored if run_window and "
            "run_window_only_on are both unset."
        ),
    )
    run_window_only_on: Optional[List[str]] = Field(
        default=None,
        description=(
            "Calendar days the asset may run on at all: the date (in run_window's timezone) "
            "must match at least one entry, else the run skips (not fails). Same vocabulary as "
            "run_window_exclude_dates: 'month_start', 'month_end', 'first_business_day', "
            "'last_business_day', 'business_day', 'weekend', 'holiday', 'mon'..'sun', "
            "'day_of_month:N', or a literal ISO date (only that date). Checked first, then "
            "run_window_exclude_dates (exclude wins), then run_window's days/hours. With "
            "run_window unset, this alone implies run_window '00:00-24:00 UTC' (the whole day, "
            "dates judged in UTC) -- set run_window (e.g. '00:00-24:00 Europe/Berlin') to judge "
            "dates in another timezone. E.g. ['last_business_day'] for a month-end close job."
        ),
    )
    run_window_holidays: Optional[List[str]] = Field(
        default=None,
        description=(
            "Holiday dates (ISO 'YYYY-MM-DD', e.g. company shutdown days). Together with "
            "run_window_holiday_calendar's dates they make 'business_day', "
            "'first_business_day' and 'last_business_day' skip holidays, and are what the "
            "'holiday' rule matches. Unset (and no calendar) -> business day = Mon-Fri, as "
            "before. Ignored if run_window and run_window_only_on are both unset."
        ),
    )
    run_window_holiday_calendar: Optional[str] = Field(
        default=None,
        description=(
            "Public-holiday calendar by name, from the optional `holidays` package (pip install "
            "holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', "
            "'GB-ENG') or a financial market ('NYSE'). Its dates are added to "
            "run_window_holidays. Checked when the component loads (clear error if the package "
            "is missing or the code is unknown); if it fails at run time, only "
            "run_window_holidays is used."
        ),
    )
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool (e.g. Airflow's `pool` -- a fixed number "
            "of slots shared across every asset/op using the same pool name, e.g. an SMTP-server "
            "connection-rate cap). The pool's own slot count is configured at the deployment "
            "level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here."
        ),
    )

    group_name: Optional[str] = Field(default="notifications", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage (e.g. the chain step(s) this notification follows).")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Auto-includes 'email' if empty.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own "
            "BashOperator default), 'linear', or 'exponential'. null/None is treated the same "
            "as 'fixed'."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(
            data, lists=("to", "cc", "bcc", "deps", "owners", "kinds", "attachment_paths"), tags=("asset_tags",),
        )

    @model_validator(mode="after")
    def _validate_run_window_exclude_dates(self):
        _assert_valid_run_window_calendar(
            self.run_window_exclude_dates, self.run_window_only_on,
            self.run_window_holidays, self.run_window_holiday_calendar,
        )
        return self

    @model_validator(mode="after")
    def _validate_sender(self):
        if self.provider == "sendgrid" and not self.from_addr and not self.dry_run:
            raise ValueError(
                "EmailSendAssetComponent: provider='sendgrid' requires from_addr (SendGrid has no default sender)."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Email Send Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        kinds = set(component.kinds) if component.kinds else {"email"}
        dry_run = component.dry_run
        run_window = component.run_window
        rk = component.resource_key
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        outs = {
            "result": dg.AssetOut(
                key=dg.AssetKey(component.asset_key.split("/")),
                description=component.description or (
                    f"Send an email ({component.subject!r}) via {component.provider}" if component.subject
                    else f"Send an email (subject resolved at run time) via {component.provider}"
                ),
                is_required=False,
                kinds=kinds,
                owners=component.owners or None,
                tags=component.asset_tags or None,
            ),
        }

        @dg.multi_asset(
            name=dg.AssetKey(component.asset_key.split("/")).to_python_identifier(),
            outs=outs,
            group_name=component.group_name,
            deps=deps_keys,
            required_resource_keys={rk} if not dry_run else None,
            retry_policy=_retry_policy,
            pool=component.pool,
            # Explicit (not Permissive -- a multi_asset's config_schema only accepts a dict of
            # Field specs, confirmed live) run-config override surface for to/cc/bcc/subject --
            # a multi_asset with no config_schema at all infers a STRICT EMPTY schema (confirmed
            # live: an ad-hoc run_config key is rejected with "Expected: {}"), unlike a plain
            # @asset, which doesn't. This is what lets a RunMyJobs-style job (e.g.
            # System_Mail_Send) supply the real recipient/subject at trigger time instead of
            # only at component-config time.
            config_schema={
                "to": dg.Field(dg.Array(str), is_required=False),
                "cc": dg.Field(dg.Array(str), is_required=False),
                "bcc": dg.Field(dg.Array(str), is_required=False),
                "subject": dg.Field(str, is_required=False),
                "body": dg.Field(str, is_required=False),
                "html_body": dg.Field(str, is_required=False),
            },
        )
        def _email_send_asset(context: dg.AssetExecutionContext):
            if _run_window_closed(
                time.time(), run_window, exclude_dates=self.run_window_exclude_dates,
                only_on=self.run_window_only_on, holidays=self.run_window_holidays,
                holiday_calendar=self.run_window_holiday_calendar,
            ):
                context.log.info(
                    f"run_window={run_window!r} run_window_only_on={self.run_window_only_on!r}: outside the "
                    f"configured window -- skipping (not failing)."
                )
                return
            yield _execute(context)

        def _read_attachments(paths: List[str]) -> List[Tuple[str, bytes, str]]:
            attachments = []
            for path in paths:
                with open(path, "rb") as f:
                    content = f.read()
                filename = os.path.basename(path)
                mime_type = mimetypes.guess_type(path)[0] or "application/octet-stream"
                attachments.append((filename, content, mime_type))
            return attachments

        def _execute(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            to, cc, bcc, subject, body, html_body = _resolve_email_fields(context, component)
            attachment_paths = list(component.attachment_paths or [])
            if component.template_vars:
                tokens = _run_template_vars(context)
                subject, body, html_body, attachment_paths = _render_run_template(
                    [subject, body, html_body, attachment_paths], tokens,
                )

            if dry_run:
                context.log.info(
                    f"[dry_run] would send via {component.provider}: to={to} "
                    f"cc={cc or []} bcc={bcc or []} subject={subject!r} "
                    f"attachments={attachment_paths}"
                )
                return dg.MaterializeResult(metadata={
                    "dry_run": dg.MetadataValue.bool(True),
                    "provider": dg.MetadataValue.text(component.provider),
                    "to": dg.MetadataValue.json(to),
                    "subject": dg.MetadataValue.text(subject),
                })

            resource = getattr(context.resources, rk)
            attachments = _read_attachments(attachment_paths)
            resource.send_email(
                to=", ".join(to),
                subject=subject,
                body=body,
                from_addr=component.from_addr or "",
                cc=cc or None,
                bcc=bcc or None,
                html_body=html_body,
                reply_to=component.reply_to,
                attachments=attachments or None,
            )
            context.log.info(f"Email sent via {component.provider}: to={to} subject={subject!r}")
            return dg.MaterializeResult(metadata={
                "dry_run": dg.MetadataValue.bool(False),
                "provider": dg.MetadataValue.text(component.provider),
                "to": dg.MetadataValue.json(to),
                "cc": dg.MetadataValue.json(cc or []),
                "bcc_count": dg.MetadataValue.int(len(bcc or [])),
                "subject": dg.MetadataValue.text(subject),
                "attachment_count": dg.MetadataValue.int(len(attachments)),
            })

        return dg.Definitions(assets=[_email_send_asset])

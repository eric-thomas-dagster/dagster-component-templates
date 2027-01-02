"""WaitUntilAssetComponent.

Hold a single Dagster step open until a condition becomes true -- Airflow's sensor-mode
operators (`PythonSensor`, `BashSensor`, `FileSensor`, `TimeSensor`, `TimeDeltaSensor`), which
poll INSIDE one task rather than starting a separate run. Different shape from this package's
own `python_sensor`/`*_monitor`/`event_automation` components, which react from outside a run
and start a NEW one -- this component is the step itself, blocking the run it's already part of.
"""
import time
from datetime import datetime, timedelta, timezone, timezone as _dt_timezone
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


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


def _resolve_callable(callable_path: str):
    import importlib
    if ":" not in callable_path:
        raise ValueError(f"callable_path must be 'module.path:function_name', got {callable_path!r}")
    mod_path, fn_name = callable_path.split(":", 1)
    mod = importlib.import_module(mod_path)
    return getattr(mod, fn_name)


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
def _run_template_vars(context, partition_key=None):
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
      logical_date             ISO logical datetime, same as ts [{{ logical_date }}]
      data_interval_start/_end ISO datetimes [{{ data_interval_start }} / {{ data_interval_end }}]
      prev_ds / next_ds (+ _nodash)  the calendar day before / after ds [{{ prev_ds }} / {{ next_ds }}]
      run_id                   the Dagster run id [{{ run_id }}]
      retry_number / try_number  0-based retry of this step / 1-based attempt [{{ ti.try_number }}]
    Any date/time name also takes a strftime format after a colon: `{ts:%H}`, `{logical_date:%Y/%m/%d}`,
    `{data_interval_end:%Y%m%d%H}` (Airflow's `{{ logical_date.strftime("%H") }}`), and/or an offset
    of days, hours or weeks: `{ds:-3d}`, `{ds_nodash:+1w}`, `{ts:-2h:%H}` (Airflow's `macros.ds_add`).
    `{ts@America/New_York:%Y-%m-%d}` reads the moment in that time zone first (daylight saving included).
    Logical date: the start of the partition's time window. A partition key that isn't time-based
    but reads as a date ('2026-01-03', '20260103', '2026-01-03-05:00') is used as one. An
    unpartitioned run uses, in order: the `template_vars/logical_date` run tag (ISO date or datetime,
    to pin the business date of a manual rerun), its schedule tick (the dagster/scheduled_execution_time
    tag), else the current UTC time, with data_interval_start == data_interval_end; it has no
    partition_* names. With the run tag `template_vars/interval_cron` (and optionally
    `template_vars/interval_timezone`, default UTC) an unpartitioned run reproduces Airflow 2's data
    interval: data_interval_end = that time, data_interval_start = the cron's previous tick, and
    ds / ts / logical_date = data_interval_start. Set it with cron_schedule's `tags`.

    `partition_key` renders the values of ONE key of a backfill range (backfill_policy single_run)."""
    import re as _re
    from datetime import datetime as _dt, timedelta as _td, timezone as _tz

    try:
        run_id = context.run.run_id
    except Exception:
        run_id = getattr(context, "run_id", "")
    tokens = {"run_id": str(run_id or "")}
    try:
        retry = int(getattr(context, "retry_number", 0) or 0)
    except Exception:
        retry = 0
    tokens["retry_number"] = str(retry)
    tokens["try_number"] = str(retry + 1)
    keys = []
    try:
        partitioned = bool(context.has_partition_key or context.has_partition_key_range)
    except Exception:
        partitioned = False
    if partition_key is not None:
        keys = [partition_key]
    elif partitioned:  # also true for an unpartitioned asset inside a partitioned run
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
            if partition_key is not None:
                window = context.assets_def.partitions_def.time_window_for_partition_key(partition_key)
            else:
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
        for tag in ("template_vars/logical_date", "dagster/scheduled_execution_time"):
            raw = tags.get(tag)
            if not raw:
                continue
            try:
                start = _dt.fromisoformat(str(raw).strip().replace("Z", "+00:00"))
            except ValueError:
                if tag == "template_vars/logical_date":
                    raise ValueError(f"template_vars: run tag {tag}={raw!r} is not an ISO date or datetime.") from None
                start = None
                continue
            if start.tzinfo is None:
                start = start.replace(tzinfo=_tz.utc)
            break
        if start is None:
            start = _dt.now(_tz.utc).replace(microsecond=0)
        end = start
        cron = tags.get("template_vars/interval_cron")
        if cron:
            zone = tags.get("template_vars/interval_timezone") or "UTC"
            try:
                from dagster._utils.schedules import reverse_cron_string_iterator as _rev
            except ImportError as exc:  # pragma: no cover - older/newer Dagster without the helper
                raise ValueError("template_vars/interval_cron needs dagster._utils.schedules.reverse_cron_string_iterator") from exc
            previous = next(_rev(end.timestamp() - 1, str(cron), str(zone)))
            start = previous.astimezone(end.tzinfo) if end.tzinfo else previous
    tokens.update({
        "ds": start.strftime("%Y-%m-%d"),
        "ds_nodash": start.strftime("%Y%m%d"),
        "ts": start.isoformat(),
        "ts_nodash": start.strftime("%Y%m%dT%H%M%S"),
        "logical_date": start.isoformat(),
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
    or a dimension the partition doesn't have) raises instead of silently running with it.
    `{name:FORMAT}` formats a date/time name with strftime, e.g. `{ts:%H}` or `{ds:%Y/%m/%d}`;
    `{name:+Nd}` / `{name:-Nh}` / `{name:+Nw}` shifts it by days, hours or weeks first, keeping the
    name's own layout (`{ds_nodash:-3d}` is YYYYMMDD) unless a format follows: `{ds:-3d:%Y%m%d}`.
    Using either on a name whose value isn't a date/time (run_id, a non-date partition key) raises.
    `{name@Area/City}` converts the moment to that time zone before the offset and format:
    `{ts@America/New_York:-1d:%Y%m%d}`. It needs a name with a time and a zone (ts, logical_date,
    data_interval_start/_end); on others, and for an unknown zone, it raises."""
    import re as _re
    from datetime import datetime as _dt, timedelta as _td

    def _parse(name, raw):
        text = str(raw).replace("Z", "+00:00")
        for layout in ("%Y%m%dT%H%M%S", "%Y%m%d"):
            try:
                return _dt.strptime(text, layout)
            except ValueError:
                pass
        try:
            return _dt.fromisoformat(text)
        except ValueError:
            return None

    def _layout(name, raw):
        text = str(raw)
        if _re.fullmatch(r"\d{8}T\d{6}", text):
            return "%Y%m%dT%H%M%S"
        if _re.fullmatch(r"\d{8}", text):
            return "%Y%m%d"
        if _re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
            return "%Y-%m-%d"
        if _re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}", text):
            return "%Y-%m-%dT%H:%M:%S"
        return None

    if isinstance(value, str):
        def _one(match):
            name, zone, fmt = match.group(1), match.group(2), match.group(3)
            if name in tokens:
                if zone is not None:
                    from zoneinfo import ZoneInfo as _Zone
                    when = _parse(name, tokens[name])
                    if when is None or when.tzinfo is None:
                        raise ValueError(
                            f"template_vars: {{{name}@{zone}}} -- {name} ({tokens[name]!r}) has no time zone to convert "
                            "from; use ts, logical_date, data_interval_start or data_interval_end."
                        )
                    try:
                        moved = when.astimezone(_Zone(zone)).isoformat()
                    except Exception as exc:
                        raise ValueError(f"template_vars: {{{name}@{zone}}} -- unknown time zone {zone!r}.") from exc
                    if fmt is None:
                        return moved
                    return _render_run_template("{" + name + ":" + fmt + "}", {**tokens, name: moved})
                if fmt is None:
                    return tokens[name]
                offset = _re.fullmatch(r"([+-]\d+)([dhw])(?::(.+))?", fmt)
                when = _parse(name, tokens[name])
                if when is None:
                    raise ValueError(
                        f"template_vars: {{{name}:{fmt}}} -- {name} is not a date/time in this run "
                        f"({tokens[name]!r}); a :format or :offset applies to ds, ts, logical_date, "
                        "data_interval_start/_end, prev_ds/next_ds (+ _nodash) and a time-based partition's "
                        "partition_date/_start/_end."
                    )
                if offset is None:
                    return when.strftime(fmt)
                amount, unit, out = int(offset.group(1)), offset.group(2), offset.group(3)
                when = when + {"d": _td(days=amount), "h": _td(hours=amount), "w": _td(weeks=amount)}[unit]
                if out:
                    return when.strftime(out)
                layout = _layout(name, tokens[name])
                return when.strftime(layout) if layout else when.isoformat()
            if name.startswith("partition_"):
                raise ValueError(
                    f"template_vars: {{{name}}} has no value in this run ("
                    + ("unpartitioned run" if "partition_key" not in tokens else "available: " + ", ".join(sorted(t for t in tokens if t.startswith("partition_"))))
                    + ")."
                )
            return match.group(0)

        return _re.sub(r"(?<!\$)\{([A-Za-z_][A-Za-z0-9_]*)(?:@([A-Za-z][A-Za-z0-9_+/-]*))?(?::([^{}\n]+))?\}", _one, value)
    if isinstance(value, dict):
        return {k: _render_run_template(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_render_run_template(v, tokens) for v in value)
    return value
# END run-template vars


# BEGIN on_window_closed (inlined per component; keep copies identical, see tests/test_on_window_closed_drift.py)
def _window_closed_metadata(run_window, only_on=None) -> dict:
    """Metadata of a materialization recorded with on_window_closed='continue' (no work done)."""
    import dagster as _dg

    metadata = {
        "skipped": _dg.MetadataValue.bool(True),
        "skip_reason": _dg.MetadataValue.text("window_closed"),
        "run_window": _dg.MetadataValue.text(run_window) if run_window else _dg.MetadataValue.null(),
        "dry_run": _dg.MetadataValue.bool(False),
    }
    if only_on:
        metadata["run_window_only_on"] = _dg.MetadataValue.json(list(only_on))
    return metadata
# END on_window_closed


# BEGIN resource_gate step hold (inlined per component; keep copies identical)
import time as _gate_time  # noqa: E402

_RESOURCE_GATE_KEYS = {"resource_key", "counters", "locks", "timeout_seconds"}


def _validate_resource_gate(spec, owner):
    """The `resource_gate` field's shape: {resource_key?, counters?: {name: units >= 1},
    locks?: {name: shared|exclusive}, timeout_seconds?}, with at least one counter or lock."""
    if spec is None:
        return
    if not isinstance(spec, dict):
        raise ValueError(f"{owner}: resource_gate must be a mapping, got {type(spec).__name__}")
    unknown = set(spec) - _RESOURCE_GATE_KEYS
    if unknown:
        raise ValueError(f"{owner}: resource_gate has unknown key(s) {sorted(unknown)} (allowed: {sorted(_RESOURCE_GATE_KEYS)})")
    counters = spec.get("counters") or {}
    locks = spec.get("locks") or {}
    if not counters and not locks:
        raise ValueError(f"{owner}: resource_gate needs counters and/or locks")
    for name, units in counters.items():
        if isinstance(units, bool) or not isinstance(units, int) or units < 1:
            raise ValueError(f"{owner}: resource_gate.counters.{name} must be an integer >= 1, got {units!r}")
    for name, mode in locks.items():
        if mode not in ("shared", "exclusive"):
            raise ValueError(f"{owner}: resource_gate.locks.{name} must be 'shared' or 'exclusive', got {mode!r}")
    timeout = spec.get("timeout_seconds")
    if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout < 0):
        raise ValueError(f"{owner}: resource_gate.timeout_seconds must be a number >= 0, got {timeout!r}")


def _resource_gate_key(spec):
    return (spec or {}).get("resource_key") or "resource_gate"


def _resource_gate_hold(context, spec):
    """Context manager holding the step's counters / locks on the resource_gate_resource named
    by spec.resource_key for as long as the step runs."""
    gate = getattr(context.resources, _resource_gate_key(spec))
    run = getattr(context, "run", None)
    run_id = getattr(run, "run_id", None) or context.run_id
    step = "step"
    for read in (
        lambda: context.get_step_execution_context().step.key,
        lambda: context.op_execution_context.get_step_execution_context().step.key,
        lambda: context.op_execution_context.op.name,
    ):
        try:
            step = read()
            break
        except Exception:
            continue
    return gate.acquire(
        f"{run_id}:{step}",
        counters=spec.get("counters") or None,
        locks=spec.get("locks") or None,
        timeout_seconds=spec.get("timeout_seconds"),
        log=context.log,
    )
# END resource_gate step hold


# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    # Both shapes set: ambiguous. Pick one.
    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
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
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")
# END partitions-def builder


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


class WaitUntilAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Hold this step open, polling a condition every `poll_seconds`, until it's true or
    `timeout_seconds` elapses (then `on_timeout` fails or skips). Airflow sensor-mode
    equivalent -- polls INSIDE the run, not from outside it."""

    asset_name: str = Field(description="Dagster asset name.")
    condition: Literal[
        "callable", "shell_exit_zero", "file_exists", "time_of_day", "delay",
        "sftp_file_exists", "s3_key_exists", "gcs_object_exists", "http_ok", "adls_path_exists",
        "asset_updated", "job_succeeded",
    ] = Field(
        description=(
            "'callable': callable_path() returns truthy. 'shell_exit_zero': command exits 0. "
            "'file_exists': a path matching file_pattern exists. 'time_of_day': now (in "
            "timezone) has passed time_of_day. 'delay': delay_seconds have passed since the "
            "run's reference time (logical_date run tag if set, else this step's own start). "
            "'asset_updated': wait_for_asset was made, for wait_partition and / or since wait_since; also an asset of another code "
            "location or one reported from outside. 'job_succeeded': the same for a successful run of wait_for_job (together: Airflow's "
            "ExternalTaskSensor). "
            "'sftp_file_exists': sftp_path exists on the SFTP server. 's3_key_exists': "
            "s3_key exists in s3_bucket. 'gcs_object_exists': gcs_blob_name exists in "
            "gcs_bucket. 'http_ok': a GET to http_url returns a 2xx status. 'adls_path_exists': "
            "azure_path exists in azure_container (Azure Blob Storage or ADLS Gen2 -- ADF's "
            "Validation activity), optionally with minimum_size / child_items."
        ),
    )
    callable_path: Optional[str] = Field(default=None, description="condition='callable' only (required then): 'module.path:function_name', called with no arguments each poll, returning truthy/falsy. An object with an `is_done` attribute is judged by `is_done`.")
    return_check_value: bool = Field(
        default=False,
        description=(
            "condition='callable' only: when the condition is met, the callable's value becomes this "
            "asset's value, instead of None. The callable may return an object with `is_done` + "
            "`xcom_value` attributes, a dict {'is_done': ..., 'xcom_value': ...}, a 2-tuple (is_done, "
            "value), or any other value (truthy = done, and that value is the asset value). Default "
            "false: the asset value is None, as before."
        ),
    )
    command: Optional[str] = Field(default=None, description="condition='shell_exit_zero' only (required then): shell command run via bash -c each poll.")
    retry_exit_code: Optional[int] = Field(
        default=None,
        description="condition='shell_exit_zero' only: this exit code means 'not ready yet, keep polling'. Any OTHER non-zero exit code fails immediately instead of polling further. Unset: any non-zero exit code fails immediately.",
    )
    file_pattern: Optional[str] = Field(default=None, description="condition='file_exists' only (required then): a glob pattern (e.g. '/data/inbox/*.csv') checked each poll.")
    time_of_day: Optional[str] = Field(default=None, description="condition='time_of_day' only (required then): 'HH:MM' (24h) in `timezone`. Met once today's wall-clock time has passed it.")
    delay_seconds: Optional[float] = Field(default=None, description="condition='delay' only (required then): seconds after the run's reference time that must have passed.")
    timezone: Optional[str] = Field(default=None, description="IANA timezone for condition='time_of_day' (default UTC).")

    wait_for_asset: Optional[str] = Field(default=None, description="condition='asset_updated' only (required then): the asset's key, e.g. finance/orders.")
    wait_for_job: Optional[str] = Field(default=None, description="condition='job_succeeded' only (required then): the job's name. Any code location of this Dagster deployment.")
    wait_partition: Optional[str] = Field(default=None, description="condition='asset_updated' / 'job_succeeded': the partition that has to be there, e.g. '{partition_key}' with template_vars on. Set this, wait_since or both.")
    wait_since: Optional[str] = Field(default=None, description="condition='asset_updated' / 'job_succeeded': only what was made at or after this date or time counts (ISO format, UTC unless it says otherwise), e.g. '{data_interval_end}' with template_vars on. Older results don't.")
    wait_since_offset_seconds: float = Field(default=0, description="Added to wait_since: -3600 is an hour earlier (Airflow's execution_delta).")
    wait_fail_if_failed: bool = Field(default=False, description="condition='job_succeeded': fail at once when the newest matching run failed or was canceled (Airflow's failed_states), instead of waiting for another.")
    sftp_resource_key: Optional[str] = Field(default=None, description="condition='sftp_file_exists' only: name (resource_key) of an SFTP connection in this project (an sftp_resource component). Set this OR the host, username and password settings.")
    sftp_host_env_var: Optional[str] = Field(default=None, description="condition='sftp_file_exists' only (required then, without sftp_resource_key): env var with the SFTP host. Same convention as sftp_to_database_asset's host_env_var.", json_schema_extra={"ui:widget": "env_var"})
    sftp_username_env_var: Optional[str] = Field(default=None, description="condition='sftp_file_exists' only (required then, without sftp_resource_key): env var with the SFTP username.", json_schema_extra={"ui:widget": "env_var"})
    sftp_password_env_var: Optional[str] = Field(default=None, description="condition='sftp_file_exists': env var with the SFTP password. Set this OR sftp_private_key_env_var.", json_schema_extra={"ui:widget": "env_var"})
    sftp_private_key_env_var: Optional[str] = Field(default=None, description="condition='sftp_file_exists': env var with a path to an SSH private key file. Set this OR sftp_password_env_var.", json_schema_extra={"ui:widget": "env_var"})
    sftp_port: int = Field(default=22, description="condition='sftp_file_exists': SFTP port.")
    sftp_path: Optional[str] = Field(default=None, description="condition='sftp_file_exists' only (required then): remote file path checked via SFTP each poll. Exact path for match_mode='exact'; for 'prefix'/'wildcard' this is the pattern matched against a directory listing (see sftp_match_mode).")
    sftp_match_mode: Literal["exact", "prefix", "wildcard"] = Field(default="exact", description="condition='sftp_file_exists': 'exact' stats sftp_path directly. 'prefix' lists sftp_path's directory and succeeds if any entry's name starts with sftp_path's basename. 'wildcard' lists the same directory and succeeds if any entry matches sftp_path's basename as an fnmatch glob (e.g. '*.csv').")

    s3_bucket: Optional[str] = Field(default=None, description="condition='s3_key_exists' only (required then): S3 bucket name.")
    s3_key: Optional[str] = Field(default=None, description="condition='s3_key_exists' only (required then): checked each poll. Exact object key for match_mode='exact'; for 'prefix'/'wildcard' this is the pattern matched via list_objects_v2.")
    s3_match_mode: Literal["exact", "prefix", "wildcard"] = Field(default="exact", description="condition='s3_key_exists': 'exact' calls head_object on s3_key directly. 'prefix' lists objects under s3_key as a prefix and succeeds if at least one exists. 'wildcard' lists objects under the portion of s3_key before its first '*'/'?' and succeeds if any listed key matches the full s3_key pattern via fnmatch.")
    aws_region: Optional[str] = Field(default=None, description="condition='s3_key_exists': AWS region. Unset uses boto3's default credential/region chain.")

    gcs_bucket: Optional[str] = Field(default=None, description="condition='gcs_object_exists' only (required then): GCS bucket name.")
    gcs_blob_name: Optional[str] = Field(default=None, description="condition='gcs_object_exists' only (required then): checked each poll. Exact object name for match_mode='exact'; for 'prefix'/'wildcard' this is the pattern matched via list_blobs.")
    gcs_match_mode: Literal["exact", "prefix", "wildcard"] = Field(default="exact", description="condition='gcs_object_exists': 'exact' checks gcs_blob_name directly via blob.exists(). 'prefix' lists blobs under gcs_blob_name as a prefix and succeeds if at least one exists. 'wildcard' lists blobs under the portion of gcs_blob_name before its first '*'/'?' and succeeds if any listed name matches the full gcs_blob_name pattern via fnmatch.")
    gcs_credentials_env_var: Optional[str] = Field(default=None, description="condition='gcs_object_exists': env var with a path to a GCP service account JSON key file. Unset uses application-default credentials. Same convention as gcs_to_database_asset's credentials_env_var.", json_schema_extra={"ui:widget": "env_var"})

    http_url: Optional[str] = Field(default=None, description="condition='http_ok' only (required then): URL checked each poll. A response whose status is in http_success_status_codes (default 2xx) means met; anything else (including a connection error) means not yet met.")
    http_method: str = Field(default="GET", description="condition='http_ok': HTTP method used for each poll (GET, POST, HEAD, ...).")
    http_headers: Optional[Dict[str, str]] = Field(default=None, description="condition='http_ok': extra headers sent with each poll request, on top of any auth header from http_auth_type.")
    http_success_status_codes: Optional[List[int]] = Field(default=None, description="condition='http_ok': explicit list of status codes that count as met (e.g. [200] if 202/404 should mean 'not yet' rather than success). Unset defaults to any 2xx status, matching prior behavior.")
    http_auth_type: Literal["none", "basic", "bearer"] = Field(default="none", description="condition='http_ok': auth to attach to the request. Same convention as per_row_http_fetcher's auth_type (oauth2 not offered here -- a poll check has no use for a short-lived token refresh loop).")
    http_auth_username_env_var: Optional[str] = Field(default=None, description="condition='http_ok', http_auth_type='basic' only (required then): env var with the basic-auth username.", json_schema_extra={"ui:widget": "env_var"})
    http_auth_password_env_var: Optional[str] = Field(default=None, description="condition='http_ok', http_auth_type='basic' only (required then): env var with the basic-auth password.", json_schema_extra={"ui:widget": "env_var"})
    http_auth_token_env_var: Optional[str] = Field(default=None, description="condition='http_ok', http_auth_type='bearer' only (required then): env var with the bearer token.", json_schema_extra={"ui:widget": "env_var"})
    http_timeout_seconds: float = Field(default=10, description="condition='http_ok': request timeout in seconds for each poll.")
    azure_account_name: Optional[str] = Field(default=None, description="condition='adls_path_exists': storage account name (the blob endpoint https://<name>.blob.core.windows.net is used; works for ADLS Gen2 accounts too). Required unless azure_connection_string_env_var is set.")
    azure_container: Optional[str] = Field(default=None, description="condition='adls_path_exists' only (required then): container (ADLS Gen2: file system) name.")
    azure_path: Optional[str] = Field(default=None, description="condition='adls_path_exists' only (required then): path inside the container -- a file or a folder for azure_match_mode='exact'; a prefix or fnmatch glob (e.g. 'landing/2026/*.csv') for 'prefix'/'wildcard'.")
    azure_match_mode: Literal["exact", "prefix", "wildcard"] = Field(default="exact", description="condition='adls_path_exists': 'exact' checks azure_path as a file, else as a folder (a directory blob or any blob under 'azure_path/'). 'prefix' succeeds if any file's name starts with azure_path. 'wildcard' lists under the part of azure_path before its first '*'/'?' and succeeds if any file matches azure_path via fnmatch.")
    azure_account_key_env_var: Optional[str] = Field(default=None, description="condition='adls_path_exists': env var holding the storage account key.", json_schema_extra={"ui:widget": "env_var"})
    azure_connection_string_env_var: Optional[str] = Field(default=None, description="condition='adls_path_exists': env var holding a storage connection string (takes precedence over every other credential field).", json_schema_extra={"ui:widget": "env_var"})
    azure_sas_token_env_var: Optional[str] = Field(default=None, description="condition='adls_path_exists': env var holding a SAS token (with or without the leading '?').", json_schema_extra={"ui:widget": "env_var"})
    azure_tenant_id_env_var: Optional[str] = Field(default=None, description="condition='adls_path_exists': service principal -- env var with the Entra tenant id (set all three of tenant/client id/client secret). With no key, SAS, connection string or service principal, DefaultAzureCredential is used (managed identity, az login, AZURE_* env vars).", json_schema_extra={"ui:widget": "env_var"})
    azure_client_id_env_var: Optional[str] = Field(default=None, description="condition='adls_path_exists': service principal -- env var with the application (client) id.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_secret_env_var: Optional[str] = Field(default=None, description="condition='adls_path_exists': service principal -- env var with the client secret.", json_schema_extra={"ui:widget": "env_var"})
    minimum_size: Optional[int] = Field(default=None, description="condition='adls_path_exists' or 'file_exists': a matching FILE only counts once it is at least this many bytes (ADF Validation activity's minimumSize) -- e.g. wait until a file being uploaded is non-empty. Ignored for folders. Unset: any size, including 0.")
    child_items: Optional[bool] = Field(default=None, description="condition='adls_path_exists' with azure_match_mode='exact', when azure_path is a folder (ADF Validation activity's childItems): true -- the folder must exist AND contain at least one item; false -- the folder must exist and be EMPTY. Unset: the folder just has to exist. Ignored when azure_path is a file.")
    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: substitute run-time values written as `{name}` (the same names as "
            "shell_command_asset's template_vars: {ds}, {ds_nodash}, {ts}, {ts_nodash}, "
            "{logical_date}, {data_interval_start}, {data_interval_end}, {prev_ds}, {next_ds}, "
            "{prev_ds_nodash}, {next_ds_nodash}, {partition_key}, {partition_date}, "
            "{partition_start}, {partition_end}, {partition_<dimension>}, {run_id}; a date/time "
            "name also takes a strftime format, e.g. {ds:%Y/%m/%d}) into file_pattern, command, "
            "sftp_path, s3_key, gcs_blob_name, http_url, http_headers values and azure_path, once "
            "at the start of the step -- e.g. file_pattern: '/data/in/file_{ds_nodash}.csv'. Only "
            "these names are replaced (other braces and `${var}` are left alone). Default False: "
            "the strings are used exactly as written."
        ),
    )
    min_age_seconds: Optional[float] = Field(
        default=None,
        description=(
            "condition='file_exists' only: a matching file only counts once its last modification "
            "is at least this many seconds ago (Control-M's MinimalAge) -- e.g. wait until a file "
            "being written has stopped changing. Unset: any age."
        ),
    )
    max_age_seconds: Optional[float] = Field(
        default=None,
        description=(
            "condition='file_exists' only: a matching file only counts if its last modification is "
            "at most this many seconds ago (Control-M's MaximalAge) -- an old file left over from "
            "a previous cycle is ignored. Unset: any age."
        ),
    )
    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York "
            "mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of "
            "waiting or failing -- the condition is never checked, and real downstream dependents "
            "skip too (not fail; see on_window_closed). Checked once per materialization, at the "
            "start of the step, before dry_run or the first poll (the wait itself is not cut short "
            "when the window closes mid-wait -- timeout_seconds bounds that). A malformed spec "
            "fails open (never blocks). Unset (default): always runs."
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
    on_window_closed: Literal["skip_downstream", "continue"] = Field(
        default="skip_downstream",
        description=(
            "What a closed run window (run_window / run_window_only_on / exclude dates / holidays) does "
            "to the assets after this one. 'skip_downstream' (default): the "
            "asset is not materialized, so Dagster skips every asset that depends on it in the same "
            "run. 'continue': no work is done, but the asset still materializes (an empty result, metadata "
            "`skipped: true`, `skip_reason: window_closed`), so the assets after it run -- RunMyJobs "
            "semantics, where a step whose window is closed is passed over and the chain goes on."
        ),
    )
    dry_run: bool = Field(default=False, description="If True, log the condition that would be checked and return immediately as met -- no check is run, no client or connection is built, nothing is waited on. Output metadata always includes dry_run.")
    resource_gate: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Hold units of named counters and shared/exclusive locks of a resource_gate_resource while this "
            "step runs (several units, several resources, shared vs exclusive -- what `pool` can't express). "
            "{resource_key: resource_gate (default), counters: {db_connections: 3}, locks: {gl_ledger: "
            "exclusive | shared}, timeout_seconds: 3600 (unset waits forever)}. The step waits until everything "
            "is free, then holds it all; a dry run or a closed run window takes nothing. Default: none."
        ),
    )

    @model_validator(mode="after")
    def _validate_resource_gate_field(self):
        _validate_resource_gate(self.resource_gate, type(self).__name__)
        return self

    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name), e.g. to cap how many waits hold a run worker at once. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.")
    poll_seconds: float = Field(default=30, description="Seconds between condition checks.")
    timeout_seconds: float = Field(default=3600, description="Give up after this many seconds total.")
    on_timeout: Literal["fail", "skip"] = Field(
        default="fail",
        description="'fail' (default): raise and fail the run. 'skip': a real Dagster structural skip (AssetOut(is_required=False), the output is never yielded) -- this asset and every downstream asset depending on it are marked skipped, not materialized. Same mechanism conditional_asset uses for its gate/branch outputs.",
    )

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in what it waits for (with template_vars: true).",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_condition_fields(self):
        required = {
            "callable": ("callable_path",), "shell_exit_zero": ("command",),
            "file_exists": ("file_pattern",), "time_of_day": ("time_of_day",),
            "delay": ("delay_seconds",),
            "asset_updated": ("wait_for_asset",), "job_succeeded": ("wait_for_job",),
            "sftp_file_exists": ("sftp_path",) if self.sftp_resource_key else ("sftp_host_env_var", "sftp_username_env_var", "sftp_path"),
            "s3_key_exists": ("s3_bucket", "s3_key"),
            "gcs_object_exists": ("gcs_bucket", "gcs_blob_name"),
            "http_ok": ("http_url",),
            "adls_path_exists": ("azure_container", "azure_path"),
        }[self.condition]
        for field_name in required:
            if not getattr(self, field_name):
                raise ValueError(f"WaitUntilAssetComponent: condition={self.condition!r} requires `{field_name}`.")
        if self.condition in ("asset_updated", "job_succeeded") and not (self.wait_partition or self.wait_since):
            raise ValueError(f"WaitUntilAssetComponent: condition={self.condition!r} requires `wait_partition` or `wait_since`: without one, last year's result would do.")
        if self.condition == "sftp_file_exists" and not (self.sftp_resource_key or self.sftp_password_env_var or self.sftp_private_key_env_var):
            raise ValueError("WaitUntilAssetComponent: condition='sftp_file_exists' requires `sftp_password_env_var` or `sftp_private_key_env_var`.")
        if self.condition == "adls_path_exists" and not (self.azure_account_name or self.azure_connection_string_env_var):
            raise ValueError("WaitUntilAssetComponent: condition='adls_path_exists' requires `azure_account_name` (or `azure_connection_string_env_var`).")
        sp = [self.azure_tenant_id_env_var, self.azure_client_id_env_var, self.azure_client_secret_env_var]
        if any(sp) and not all(sp):
            raise ValueError("WaitUntilAssetComponent: set all three of azure_tenant_id_env_var, azure_client_id_env_var, azure_client_secret_env_var (or none).")
        for _age_field in ("min_age_seconds", "max_age_seconds"):
            if getattr(self, _age_field) is not None and getattr(self, _age_field) < 0:
                raise ValueError(f"WaitUntilAssetComponent: {_age_field} must be >= 0.")
        if self.min_age_seconds is not None and self.max_age_seconds is not None and self.min_age_seconds > self.max_age_seconds:
            raise ValueError("WaitUntilAssetComponent: min_age_seconds must be <= max_age_seconds.")
        _assert_valid_run_window_calendar(
            self.run_window_exclude_dates, self.run_window_only_on,
            self.run_window_holidays, self.run_window_holiday_calendar,
        )
        if self.minimum_size is not None and self.minimum_size < 0:
            raise ValueError("WaitUntilAssetComponent: minimum_size must be >= 0.")
        if self.condition == "http_ok" and self.http_auth_type == "basic" and not (self.http_auth_username_env_var and self.http_auth_password_env_var):
            raise ValueError("WaitUntilAssetComponent: condition='http_ok' with http_auth_type='basic' requires `http_auth_username_env_var` and `http_auth_password_env_var`.")
        if self.condition == "http_ok" and self.http_auth_type == "bearer" and not self.http_auth_token_env_var:
            raise ValueError("WaitUntilAssetComponent: condition='http_ok' with http_auth_type='bearer' requires `http_auth_token_env_var`.")
        if self.return_check_value and self.condition != "callable":
            raise ValueError("WaitUntilAssetComponent: return_check_value=true needs condition='callable' (only a callable returns a value).")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Wait Until Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]
        asset_key = dg.AssetKey.from_user_string(component.asset_name)

        # `on_timeout='skip'` needs a REAL Dagster structural skip -- AssetOut(is_required=False)
        # plus not yielding an Output on timeout -- so this and every downstream asset are marked
        # skipped (not materialized), matching Airflow's soft_fail. Same mechanism
        # conditional_asset uses for its gate/branch outputs. 'fail' mode always yields or raises,
        # so is_required=True there behaves identically to the previous plain @dg.asset.
        # A configured run window can skip (on_window_closed='skip_downstream'), which also needs
        # an optional output. With neither, the output stays required, as before.
        _has_run_window = bool(component.run_window or component.run_window_only_on)
        out = dg.AssetOut(
            key=asset_key,
            description=component.description or f"Wait until condition={component.condition!r} is met.",
            is_required=(component.on_timeout != "skip" and not _has_run_window),
            owners=component.owners or None,
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else None,
            freshness_policy=_freshness_policy_compat(component.freshness_max_lag_minutes, component.freshness_cron) if component.freshness_max_lag_minutes is not None else None,
        )

        _retry_policy = None
        if component.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (component.retry_policy_backoff or "fixed").lower()
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=component.retry_policy_max_retries,
                delay=component.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        # The op (step) is named after the asset key, like every other component's, so
        # event_automation's step_error patterns and run logs see the asset's own name.
        op_name = asset_key.to_python_identifier()

        @dg.multi_asset(
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            name=op_name,
            outs={"result": out},
            group_name=component.group_name,
            deps=deps_keys,
            pool=component.pool,
            required_resource_keys=({
                *([_resource_gate_key(component.resource_gate)] if component.resource_gate else []),
                *([component.sftp_resource_key] if component.sftp_resource_key else []),
            } if not component.dry_run else None) or None,
            retry_policy=_retry_policy,
        )
        def _wait_until(context: dg.AssetExecutionContext):
            gate_spec = component.resource_gate
            if not gate_spec or component.dry_run or _run_window_closed(
                _gate_time.time(), component.run_window, exclude_dates=component.run_window_exclude_dates,
                only_on=component.run_window_only_on, holidays=component.run_window_holidays,
                holiday_calendar=component.run_window_holiday_calendar,
            ):
                yield from _wait_until_body(context)
                return
            with _resource_gate_hold(context, gate_spec):
                yield from _wait_until_body(context)

        def _wait_until_body(context: dg.AssetExecutionContext):
            if _run_window_closed(
                time.time(), component.run_window, exclude_dates=component.run_window_exclude_dates,
                only_on=component.run_window_only_on, holidays=component.run_window_holidays,
                holiday_calendar=component.run_window_holiday_calendar,
            ):
                context.log.info(
                    f"run_window={component.run_window!r} run_window_only_on={component.run_window_only_on!r}: outside the "
                    f"configured window -- skipping (not failing), the condition is not checked."
                )
                if component.on_window_closed == "continue":
                    context.log.info("on_window_closed='continue': materializing with no wait, so downstream assets run.")
                    yield dg.Output(None, output_name="result", metadata=_window_closed_metadata(component.run_window, component.run_window_only_on))
                return  # skip_downstream: no output -> not materialized, downstream skips
            check = _render_condition(component, context) if component.template_vars else component
            if component.dry_run:
                context.log.info(f"[dry_run] wait_until: would poll condition={component.condition!r}{_describe_target(check)} every {component.poll_seconds}s for up to {component.timeout_seconds}s -- not checking.")
                yield dg.Output(
                    None, output_name="result",
                    metadata={"dry_run": dg.MetadataValue.bool(True), "met": dg.MetadataValue.bool(False), "attempts": dg.MetadataValue.int(0)},
                )
                return
            deadline = time.monotonic() + component.timeout_seconds
            started_at = time.monotonic()
            reference_time = _resolve_reference_time(context)
            attempts = 0
            while True:
                attempts += 1
                if check.condition == "callable":
                    met, hard_fail, check_value = _poke_callable(check)
                else:
                    connection = getattr(context.resources, check.sftp_resource_key) if check.sftp_resource_key else None
                    met, hard_fail = _check_condition(check, reference_time, connection, context.instance)
                    check_value = None
                if hard_fail:
                    raise dg.Failure(description=f"wait_until: condition check failed: {hard_fail}")
                if met:
                    yield dg.Output(
                        check_value if component.return_check_value else None, output_name="result",
                        metadata={
                            "met": dg.MetadataValue.bool(True),
                            "attempts": dg.MetadataValue.int(attempts),
                            "waited_seconds": dg.MetadataValue.float(time.monotonic() - started_at),
                            "dry_run": dg.MetadataValue.bool(False),
                        },
                    )
                    return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    if component.on_timeout == "fail":
                        raise dg.Failure(
                            description=f"wait_until: condition={component.condition!r} not met after {component.timeout_seconds}s ({attempts} attempt(s))."
                        )
                    context.log.info(
                        f"wait_until: condition={component.condition!r} not met after {component.timeout_seconds}s "
                        f"({attempts} attempt(s)) -- on_timeout='skip', this asset and its downstream will be skipped."
                    )
                    return
                context.log.info(f"wait_until: condition={component.condition!r} not yet met (attempt {attempts}), polling again in {min(component.poll_seconds, remaining):.1f}s")
                time.sleep(min(component.poll_seconds, remaining))

        return dg.Definitions(assets=[_wait_until])


_TEMPLATED_FIELDS = ("wait_for_asset", "wait_for_job", "wait_partition", "wait_since", "file_pattern", "command", "sftp_path", "s3_key", "gcs_blob_name", "http_url", "http_headers", "azure_path")


def _render_condition(component, context):
    """template_vars: a copy of the component with run-time `{name}` values substituted into the
    condition's target fields (rendered once, at the start of the step)."""
    tokens = _run_template_vars(context)
    update = {}
    for name in _TEMPLATED_FIELDS:
        value = getattr(component, name)
        if value is not None:
            update[name] = _render_run_template(value, tokens)
    return component.model_copy(update=update)


def _describe_target(component) -> str:
    for name in _TEMPLATED_FIELDS:
        value = getattr(component, name)
        if value and name != "http_headers":
            return f" ({name}={value!r})"
    return ""


def _resolve_reference_time(context: dg.AssetExecutionContext) -> datetime:
    """Priority 1: this run's `logical_date` tag (set by cron_schedule's/interval_schedule's
    add_logical_date_tag/add_interval_tags), matching the convention python_callable_asset/
    conditional_asset already use. Priority 2: this step's own start time."""
    tagged = (context.run.tags or {}).get("logical_date")
    if tagged:
        return datetime.fromisoformat(tagged)
    return datetime.now(_dt_timezone.utc)


def _unpack_poke_value(ret):
    """Airflow PokeReturnValue semantics for a callable's return -> (is_done, value).

    - an object with an `is_done` attribute (Airflow's PokeReturnValue or a look-alike):
      (is_done, xcom_value)
    - a dict with an 'is_done' key: (is_done, xcom_value)
    - a 2-tuple / list (is_done, value)
    - anything else: (truthy, the value itself)
    """
    if hasattr(ret, "is_done") and not isinstance(ret, (dict, str, bytes)):
        return bool(ret.is_done), getattr(ret, "xcom_value", None)
    if isinstance(ret, dict) and "is_done" in ret:
        return bool(ret["is_done"]), ret.get("xcom_value")
    if isinstance(ret, (tuple, list)) and len(ret) == 2 and isinstance(ret[0], bool):
        return ret[0], ret[1]
    return bool(ret), ret


def _poke_callable(component):
    """condition='callable': returns (met, hard_fail, value). Without return_check_value only an
    `is_done` object is unpacked (it is judged by is_done, never by plain truthiness) and value is
    always None -- the previous behavior for every other return."""
    fn = _resolve_callable(component.callable_path)
    try:
        ret = fn()
    except Exception as exc:  # noqa: BLE001
        return False, f"{type(exc).__name__}: {exc}", None
    if component.return_check_value:
        met, value = _unpack_poke_value(ret)
        return met, None, value
    if hasattr(ret, "is_done") and not isinstance(ret, (dict, str, bytes)):
        return bool(ret.is_done), None, None
    return bool(ret), None, None


def _open_sftp(component, connection):
    """(SFTP client, what to close after it): the connection's, or one made from the component's own settings."""
    if connection is not None:
        sftp = connection.get_client()
        return sftp, sftp.get_channel().get_transport()
    import paramiko

    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    connect_kwargs: dict = {
        "username": _require_env(component.sftp_username_env_var),
        "port": component.sftp_port,
    }
    if component.sftp_private_key_env_var:
        connect_kwargs["key_filename"] = _require_env(component.sftp_private_key_env_var)
    elif component.sftp_password_env_var:
        connect_kwargs["password"] = _require_env(component.sftp_password_env_var)
    ssh.connect(_require_env(component.sftp_host_env_var), **connect_kwargs)
    return ssh.open_sftp(), ssh


def _made_elsewhere(component, instance):
    """(whether the asset or run waited for is there, why waiting makes no sense any more). Dagster keeps both in one place for every code location."""
    after = None
    if component.wait_since:
        at = datetime.fromisoformat(component.wait_since.strip().replace("Z", "+00:00"))
        after = (at if at.tzinfo else at.replace(tzinfo=_dt_timezone.utc)).timestamp() + component.wait_since_offset_seconds
    if component.condition == "asset_updated":
        found = instance.fetch_materializations(
            dg.AssetRecordsFilter(
                asset_key=dg.AssetKey.from_user_string(component.wait_for_asset),
                asset_partitions=[component.wait_partition] if component.wait_partition else None,
            ), limit=1).records
        return bool(found) and (after is None or found[0].timestamp >= after), None
    done = {dg.DagsterRunStatus.SUCCESS, dg.DagsterRunStatus.FAILURE, dg.DagsterRunStatus.CANCELED}
    records = instance.get_run_records(
        filters=dg.RunsFilter(
            job_name=component.wait_for_job, statuses=sorted(done, key=str),
            tags={"dagster/partition": component.wait_partition} if component.wait_partition else None,
        ), limit=50)
    records = [r for r in records if after is None or (r.end_time or 0) >= after]
    if any(r.dagster_run.status == dg.DagsterRunStatus.SUCCESS for r in records):
        return True, None
    if records and component.wait_fail_if_failed:
        return False, f"the run {records[0].dagster_run.run_id} of {component.wait_for_job} ended {records[0].dagster_run.status.value}"
    return False, None


def _check_condition(component, reference_time: datetime, connection=None, instance=None):
    """Returns (met: bool, hard_fail: Optional[str])."""
    if component.condition == "callable":
        met, hard_fail, _value = _poke_callable(component)
        return met, hard_fail

    if component.condition == "shell_exit_zero":
        import subprocess
        proc = subprocess.run(
            component.command, shell=True, executable="/bin/bash",
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
        )
        if proc.returncode == 0:
            return True, None
        if component.retry_exit_code is not None and proc.returncode == component.retry_exit_code:
            return False, None
        return False, f"command exited {proc.returncode}: {proc.stderr.strip()[:500]}"

    if component.condition == "file_exists":
        import glob
        import os
        matches = glob.glob(component.file_pattern)
        if component.minimum_size is not None:
            matches = [m for m in matches if os.path.isfile(m) and os.path.getsize(m) >= component.minimum_size]
        if component.min_age_seconds is not None or component.max_age_seconds is not None:
            now = time.time()
            aged = []
            for m in matches:
                try:
                    age = now - os.path.getmtime(m)
                except OSError:  # removed between glob and stat
                    continue
                if component.min_age_seconds is not None and age < component.min_age_seconds:
                    continue
                if component.max_age_seconds is not None and age > component.max_age_seconds:
                    continue
                aged.append(m)
            matches = aged
        return bool(matches), None

    if component.condition == "time_of_day":
        from zoneinfo import ZoneInfo
        tz = ZoneInfo(component.timezone) if component.timezone else _dt_timezone.utc
        now = datetime.now(tz)
        hh, mm = (int(p) for p in component.time_of_day.split(":"))
        target = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        return now >= target, None

    if component.condition == "delay":
        target = reference_time + timedelta(seconds=component.delay_seconds)
        now = datetime.now(reference_time.tzinfo or _dt_timezone.utc)
        return now >= target, None

    if component.condition in ("asset_updated", "job_succeeded"):
        return _made_elsewhere(component, instance)

    if component.condition == "sftp_file_exists":
        import fnmatch
        import posixpath

        ssh = None
        try:
            sftp, ssh = _open_sftp(component, connection)
            try:
                if component.sftp_match_mode == "exact":
                    sftp.stat(component.sftp_path)
                    return True, None
                dirname = posixpath.dirname(component.sftp_path) or "."
                basename = posixpath.basename(component.sftp_path)
                entries = sftp.listdir(dirname)
                if component.sftp_match_mode == "prefix":
                    return any(e.startswith(basename) for e in entries), None
                return any(fnmatch.fnmatch(e, basename) for e in entries), None
            except FileNotFoundError:
                return False, None
            finally:
                sftp.close()
        except FileNotFoundError:
            return False, None
        except Exception as exc:  # noqa: BLE001
            return False, f"{type(exc).__name__}: {exc}"
        finally:
            if ssh is not None:
                ssh.close()

    if component.condition == "s3_key_exists":
        import fnmatch
        import re

        import boto3
        from botocore.exceptions import ClientError

        s3_client_kwargs = {}
        if component.aws_region:
            s3_client_kwargs["region_name"] = component.aws_region
        s3_client = boto3.client("s3", **s3_client_kwargs)
        try:
            if component.s3_match_mode == "exact":
                s3_client.head_object(Bucket=component.s3_bucket, Key=component.s3_key)
                return True, None
            if component.s3_match_mode == "prefix":
                resp = s3_client.list_objects_v2(Bucket=component.s3_bucket, Prefix=component.s3_key, MaxKeys=1)
                return resp.get("KeyCount", 0) > 0, None
            literal_prefix = re.split(r"[*?]", component.s3_key, maxsplit=1)[0]
            paginator = s3_client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=component.s3_bucket, Prefix=literal_prefix):
                for obj in page.get("Contents", []):
                    if fnmatch.fnmatch(obj["Key"], component.s3_key):
                        return True, None
            return False, None
        except ClientError as exc:
            status = exc.response.get("Error", {}).get("Code")
            if status in ("404", "NoSuchKey", "NotFound"):
                return False, None
            return False, f"{type(exc).__name__}: {exc}"

    if component.condition == "gcs_object_exists":
        import fnmatch
        import os
        import re

        from google.cloud import storage

        if component.gcs_credentials_env_var:
            os.environ.setdefault("GOOGLE_APPLICATION_CREDENTIALS", _require_env(component.gcs_credentials_env_var))
        try:
            gcs_client = storage.Client()
            bucket = gcs_client.bucket(component.gcs_bucket)
            if component.gcs_match_mode == "exact":
                return bucket.blob(component.gcs_blob_name).exists(), None
            if component.gcs_match_mode == "prefix":
                return next(iter(gcs_client.list_blobs(bucket, prefix=component.gcs_blob_name, max_results=1)), None) is not None, None
            literal_prefix = re.split(r"[*?]", component.gcs_blob_name, maxsplit=1)[0]
            for blob in gcs_client.list_blobs(bucket, prefix=literal_prefix):
                if fnmatch.fnmatch(blob.name, component.gcs_blob_name):
                    return True, None
            return False, None
        except Exception as exc:  # noqa: BLE001
            return False, f"{type(exc).__name__}: {exc}"

    if component.condition == "http_ok":
        import requests

        session = requests.Session()
        if component.http_auth_type == "basic":
            session.auth = (_require_env(component.http_auth_username_env_var), _require_env(component.http_auth_password_env_var))
        elif component.http_auth_type == "bearer":
            session.headers["Authorization"] = f"Bearer {_require_env(component.http_auth_token_env_var)}"
        try:
            resp = session.request(
                component.http_method, component.http_url,
                headers=component.http_headers, timeout=component.http_timeout_seconds,
            )
            if component.http_success_status_codes is not None:
                return resp.status_code in component.http_success_status_codes, None
            return 200 <= resp.status_code < 300, None
        except requests.RequestException:
            return False, None

    if component.condition == "adls_path_exists":
        try:
            container = _azure_container_client(component)
            return _check_azure_path(component, container), None
        except KeyError as exc:  # unset credential env var
            return False, str(exc)
        except Exception as exc:  # noqa: BLE001
            if _is_azure_not_found(exc):
                return False, None
            return False, f"{type(exc).__name__}: {exc}"
    return False, f"unknown condition: {component.condition!r}"


def _azure_container_client(component):
    """azure-storage-blob ContainerClient for azure_container, from the configured credentials."""
    from azure.storage.blob import BlobServiceClient

    if component.azure_connection_string_env_var:
        service = BlobServiceClient.from_connection_string(_require_env(component.azure_connection_string_env_var))
    else:
        account_url = f"https://{component.azure_account_name}.blob.core.windows.net"
        if component.azure_account_key_env_var:
            credential = _require_env(component.azure_account_key_env_var)
        elif component.azure_sas_token_env_var:
            credential = _require_env(component.azure_sas_token_env_var).lstrip("?")
        elif component.azure_tenant_id_env_var:
            from azure.identity import ClientSecretCredential
            credential = ClientSecretCredential(
                tenant_id=_require_env(component.azure_tenant_id_env_var),
                client_id=_require_env(component.azure_client_id_env_var),
                client_secret=_require_env(component.azure_client_secret_env_var),
            )
        else:
            from azure.identity import DefaultAzureCredential
            credential = DefaultAzureCredential()
        service = BlobServiceClient(account_url=account_url, credential=credential)
    return service.get_container_client(component.azure_container)


def _is_azure_not_found(exc) -> bool:
    return getattr(exc, "status_code", None) == 404 or "NotFound" in type(exc).__name__


def _is_azure_folder_blob(props) -> bool:
    """ADLS Gen2 (hierarchical namespace) directories show up on the blob API as zero-byte blobs
    with metadata hdi_isfolder=true."""
    metadata = (props.get("metadata") if isinstance(props, dict) else getattr(props, "metadata", None)) or {}
    return str(metadata.get("hdi_isfolder", "")).lower() == "true"


def _blob_attr(blob, name):
    return blob.get(name) if isinstance(blob, dict) else getattr(blob, name, None)


def _check_azure_path(component, container) -> bool:
    import fnmatch
    import re

    min_size = component.minimum_size
    path = component.azure_path.lstrip("/")

    def _size_ok(blob) -> bool:
        return min_size is None or (_blob_attr(blob, "size") or 0) >= min_size

    if component.azure_match_mode in ("prefix", "wildcard"):
        literal = path if component.azure_match_mode == "prefix" else re.split(r"[*?]", path, maxsplit=1)[0]
        for blob in container.list_blobs(name_starts_with=literal, include=["metadata"]):
            if _is_azure_folder_blob(blob):
                continue
            name = _blob_attr(blob, "name") or ""
            if component.azure_match_mode == "wildcard" and not fnmatch.fnmatch(name, path):
                continue
            if _size_ok(blob):
                return True
        return False

    # exact: a file, else a folder
    is_dir_blob = False
    if path and not path.endswith("/"):
        try:
            props = container.get_blob_client(path).get_blob_properties()
        except Exception as exc:  # noqa: BLE001
            if not _is_azure_not_found(exc):
                raise
            props = None
        if props is not None:
            if not _is_azure_folder_blob(props):
                return _size_ok(props)
            is_dir_blob = True
    folder = path.rstrip("/") + "/" if path else ""
    children = iter(container.list_blobs(name_starts_with=folder))
    has_child = next(children, None) is not None
    folder_exists = is_dir_blob or has_child
    if not folder_exists:
        return False
    if component.child_items is True:
        return has_child
    if component.child_items is False:
        return not has_child
    return True

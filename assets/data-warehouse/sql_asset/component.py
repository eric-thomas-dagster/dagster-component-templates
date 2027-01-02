"""SqlAssetComponent.

Run one or more SQL statements against ANY already-registered database resource that exposes
`.get_connection()` -- the DBAPI-connection pattern already shared by postgres_resource,
mysql_resource, duckdb_resource, databricks_sql_resource, mssql_resource, oracle_resource,
db2_resource, doris_resource, starburst_resource, starrocks_resource, timescaledb_resource, and
trino_resource and snowflake_resource in this repo. One component instead of a
near-identical `<dialect>_sql_asset` per database.

Snowflake runs on snowflake_resource: session setup (`USE WAREHOUSE ...`) goes in `pre_sql`,
and `num_statements` passes the Snowflake connector's own multi-statement switch
(`cursor.execute(sql, num_statements=0)`) for a `sql`/`sql_file` text holding several
statements. `num_statements` is a driver keyword, not a cross-driver guarantee, so it is
opt-in and unset by default.

Because the underlying drivers differ, two things are intentionally NOT invented into a fake
universal contract here, and are called out in the README instead:
  - Parameter placeholder style (`parameters`) is whatever the underlying driver's DBAPI
    paramstyle is (pyformat for psycopg2/mysql, named/qmark for pyodbc, etc.) -- passed through
    verbatim, not translated.
  - Session setup (`USE`/`SET ...`) is dialect-specific SQL the caller writes themselves via
    `pre_sql`, not a set of structured warehouse/database/schema/role fields (which would only
    make sense for Snowflake-shaped dialects).
"""
import os
import time
from contextlib import nullcontext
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


# BEGIN generic timeout wrapper (inlined per component; keep copies identical — see tests/test_generic_timeout_drift.py)
def _run_with_timeout(fn, timeout_seconds, *args, **kwargs):
    """Bounds how long this step waits for `fn`, raising dg.Failure past timeout_seconds.
    Python threads can't be forcibly killed -- fn keeps running in the background past the
    deadline (same documented trade-off as this repo's own @timeout decorator); this bounds
    the STEP's wait, not the underlying call itself. Deliberately NOT `with ThreadPoolExecutor()`
    -- that form's __exit__ calls shutdown(wait=True), which blocks until the background call
    finishes anyway, silently defeating the timeout for a call that hangs indefinitely."""
    if not timeout_seconds:
        return fn(*args, **kwargs)
    import concurrent.futures
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = executor.submit(fn, *args, **kwargs)
    try:
        result = future.result(timeout=timeout_seconds)
    except concurrent.futures.TimeoutError:
        executor.shutdown(wait=False)
        raise dg.Failure(description=f"Exceeded timeout_seconds={timeout_seconds}.") from None
    executor.shutdown(wait=False)
    return result
# END generic timeout wrapper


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


# BEGIN scaffold partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port_scaffold.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from dagster import (  # noqa: E402,F401
    DailyPartitionsDefinition,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)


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
# END scaffold partitions-def builder


# BEGIN depends-on-past (inlined per component; keep copies identical, see tests/test_depends_on_past.py)
def _depends_on_past_dep(asset_key, partitions_def):
    """Airflow's `depends_on_past`: the AssetDep that makes a time-partitioned asset depend on its own
    previous partition (backfills then run partitions in order). Raises at load for a partitions_def
    that isn't time-window based (static, dynamic, multi), where "previous" has no meaning."""
    import dagster as _dg

    if not isinstance(partitions_def, _dg.TimeWindowPartitionsDefinition):
        raise ValueError(
            "depends_on_past: true needs time-window partitions (partition_type daily / hourly / weekly / "
            f"monthly / cron); this asset's partitions are {type(partitions_def).__name__ if partitions_def else 'none'}."
        )
    return _dg.AssetDep(asset_key, partition_mapping=_dg.TimeWindowPartitionMapping(start_offset=-1, end_offset=-1))


def _check_previous_partition(context, asset_key, partitions_def):
    """Fail the step unless the partition before the run's first partition is materialized. The very
    first partition of the definition goes ahead. Returns the previous key checked (or None)."""
    try:
        window = context.partition_time_window
    except Exception:
        window = None
    if window is None:
        return None
    previous = partitions_def.get_prev_partition_window(window.start)
    if previous is None:
        return None
    prev_key = partitions_def.get_partition_key_for_timestamp(previous.start.timestamp())
    done = context.instance.get_materialized_partitions(asset_key)
    if prev_key not in done:
        raise RuntimeError(
            f"depends_on_past: the previous partition {prev_key!r} of {asset_key.to_user_string()} has not "
            "been materialized, so this partition does not run (Airflow's depends_on_past). Materialize "
            f"{prev_key!r} first, or backfill the range in order."
        )
    return prev_key
# END depends-on-past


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


# BEGIN failure_check (inlined per component; keep copies identical, see tests/test_on_window_closed_drift.py)
def _tolerated_failure_check(asset_key):
    """failure_check='warn': an asset check that fails (WARN) when the asset's latest materialization
    recorded a failure that continue_on_failure tolerated -- metadata `failed: true` (a command) or a
    non-empty `failed_steps` (a task chain)."""
    import dagster as _dg

    @_dg.asset_check(
        asset=asset_key,
        name="tolerated_failure",
        blocking=False,
        description=(
            "Fails with WARN severity when the latest materialization recorded a failure that "
            "continue_on_failure carried on after (metadata `failed` / `failed_steps`)."
        ),
    )
    def _check(context):
        event = context.instance.get_latest_materialization_event(asset_key)
        materialization = event.asset_materialization if event is not None else None
        if materialization is None:
            return _dg.AssetCheckResult(
                passed=True, severity=_dg.AssetCheckSeverity.WARN,
                description="No materialization recorded yet.",
            )
        metadata = materialization.metadata or {}

        def _value(key):
            v = metadata.get(key)
            return getattr(v, "value", v)

        failed = bool(_value("failed"))
        failed_steps = list(_value("failed_steps") or [])
        check_metadata = {"failed": _dg.MetadataValue.bool(failed or bool(failed_steps))}
        if failed_steps:
            check_metadata["failed_steps"] = _dg.MetadataValue.json(failed_steps)
        reason = _value("failure_reason")
        if reason:
            check_metadata["failure_reason"] = _dg.MetadataValue.text(str(reason))
        if failed or failed_steps:
            what = f"steps {failed_steps}" if failed_steps else f"the command ({reason or 'failed'})"
            description = f"The latest materialization carried on after a failure of {what} (continue_on_failure)."
        else:
            description = "The latest materialization recorded no tolerated failure."
        return _dg.AssetCheckResult(
            passed=not (failed or failed_steps), severity=_dg.AssetCheckSeverity.WARN,
            description=description, metadata=check_metadata,
        )

    return _check
# END failure_check


# BEGIN partition_rows (inlined per component; keep copies identical, see tests/test_partition_rows_drift.py)
def _partition_rows_def(partition_rows, partition_type=None, partition_values=None, partition_dimensions=None):
    """partition_rows: [{key: ..., <column>: <value>, ...}] -> a StaticPartitionsDefinition over the
    rows' keys (None when partition_rows is unset). Raises on a row without a key, a duplicate key, or
    partition_rows set together with another partition shape (partition_type other than 'static',
    partition_values, partition_dimensions)."""
    if not partition_rows:
        return None
    if partition_type not in (None, "", "static") or partition_values or partition_dimensions:
        raise ValueError(
            "partition_rows defines static partitions itself (one per row's `key`): leave partition_type "
            "unset (or 'static') and partition_values / partition_dimensions unset."
        )
    keys = []
    for i, row in enumerate(partition_rows):
        if not isinstance(row, dict) or row.get("key") is None or str(row.get("key")).strip() == "":
            raise ValueError(f"partition_rows[{i}] needs a non-empty `key` (the partition key), got {row!r}.")
        key = str(row["key"]).strip()
        if key in keys:
            raise ValueError(f"partition_rows: duplicate key {key!r}.")
        keys.append(key)
    from dagster import StaticPartitionsDefinition as _Static

    return _Static(keys)


def _partition_row(partition_rows, context):
    """The partition_rows row of the run's partition key, as {column: str(value)} (None when
    partition_rows is unset). A run of several partitions at once (a single-run backfill) raises:
    each partition's row is its own set of values."""
    if not partition_rows:
        return None
    keys = []
    for read in (lambda: list(context.partition_keys), lambda: [context.partition_key]):
        try:
            keys = [str(k) for k in read() if k is not None]
        except Exception:
            continue
        if keys:
            break
    if len(keys) != 1:
        raise ValueError(
            f"partition_rows: a run must target exactly one partition (got {keys or 'none'}) -- each "
            "partition's row carries its own values."
        )
    for row in partition_rows:
        if str(row.get("key")).strip() == keys[0]:
            return {str(c): ("" if v is None else str(v)) for c, v in row.items()}
    raise ValueError(f"partition_rows: no row with key {keys[0]!r}.")


def _render_partition_row(value, row):
    """Replace `{partition.<column>}` with that column of the run's partition_rows row, recursively
    through dicts and lists (`{partition.key}` is the key). A column the row doesn't have raises.
    row None (partition_rows unset): value returned unchanged."""
    import re as _re

    if row is None:
        return value
    if isinstance(value, str):
        def _one(match):
            column = match.group(1)
            if column not in row:
                raise ValueError(
                    f"{{partition.{column}}}: partition_rows row {row.get('key')!r} has no column "
                    f"{column!r} (columns: {', '.join(sorted(row))})."
                )
            return row[column]

        return _re.sub(r"\{partition\.([A-Za-z_][A-Za-z0-9_]*)\}", _one, value)
    if isinstance(value, dict):
        return {k: _render_partition_row(v, row) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_render_partition_row(v, row) for v in value)
    return value
# END partition_rows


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


class SqlAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run one or more SQL statements against any registered resource exposing
    `.get_connection()` -- one component serving every DBAPI-style dialect in this repo
    instead of a dialect-specific asset per resource type."""

    asset_key: str = Field(description="Dagster asset key (e.g. 'warehouse/transforms/rollup').")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Key of a registered resource that exposes .get_connection() returning a DBAPI "
            "connection (directly, or via its own @contextmanager). Matches postgres_resource, "
            "mysql_resource, duckdb_resource, databricks_sql_resource, mssql_resource, "
            "oracle_resource, db2_resource, doris_resource, starburst_resource, "
            "starrocks_resource, timescaledb_resource, trino_resource, snowflake_resource (for "
            "Snowflake, put USE statements in pre_sql and set num_statements: 0 to run a "
            "multi-statement sql text). The preferred way to connect. Set exactly one of resource_key / connection_string_env_var "
            "(unless dry_run is True, which needs neither). NOTE: using resource_key means this "
            "asset's required_resource_keys names it, which is Dagster's own hard requirement "
            "for reading a resource dynamically by name -- a project that hasn't registered this "
            "resource yet can't load (dg check defs / dg dev fail) until it is. There's no way "
            "around that specific constraint while using resource_key (confirmed against "
            "Dagster's own execution model: an unrequired resource is never bound into "
            "context.resources at run time, and a fallback resource registered under the same "
            "key here would instead conflict with the project's real one once configured). Use "
            "connection_string_env_var (bypasses Dagster's resource system entirely) or dry_run (never "
            "connects at all) if you need this asset's definitions to load before the resource "
            "is wired up."
        ),
    )
    connection_string_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var holding a SQLAlchemy connection URL (e.g. "
            "'postgresql://user:pass@host/db'), read at RUN time and connected via "
            "sqlalchemy.create_engine(url).raw_connection() -- a plain DBAPI connection, same "
            "shape resource_key's own .get_connection() returns. Unlike resource_key, this "
            "never touches Dagster's resource system at all, so this asset's definitions always "
            "load cleanly regardless of whether the env var is set yet; a missing/empty env var "
            "only fails at materialization time, with a clear message. Set exactly one of "
            "resource_key / connection_string_env_var (unless dry_run is True, which needs "
            "neither). The one field to use when connecting without a resource (named like "
            "sql_monitor's and external_sql_asset's connection_string_env_var)."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    connection_env_var: Optional[str] = Field(
        default=None,
        description="Deprecated alias of `connection_string_env_var` (kept so existing YAML loads). Use `connection_string_env_var`.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    connection_env: Optional[str] = Field(
        default=None,
        description="Deprecated alias of `connection_string_env_var` (kept so existing YAML loads). Use `connection_string_env_var`.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    dry_run: bool = Field(
        default=False,
        description=(
            "Log the fully-resolved SQL (pre_sql + the main statement(s)) and skip actually "
            "running it -- no resource is looked up, no SQLAlchemy engine is created, no "
            "connection is opened at all. Output metadata always includes dry_run so a "
            "materialization history shows which runs were real."
        ),
    )

    sql: Optional[str] = Field(default=None, description="SQL text, run in a single cursor.execute() call unless split_statements is set. Whether multiple ;-separated statements run in one call is otherwise driver-dependent (works for psycopg2/duckdb; most other drivers run only the first). Set exactly one of sql / sql_file / sql_statements.")
    sql_file: Optional[str] = Field(default=None, description="Path (relative to the Dagster process working directory) to a .sql file, read and treated the same as `sql`. Set exactly one of sql / sql_file / sql_statements.")
    sql_statements: Optional[List[str]] = Field(default=None, description="Explicit list of statements, each run as its own cursor.execute() call -- the one way to run multiple statements that works regardless of driver. Set exactly one of sql / sql_file / sql_statements.")
    split_statements: bool = Field(
        default=False,
        description=(
            "Only applies to `sql`/`sql_file` (a single string, possibly containing several "
            "semicolon-separated statements). When True, splits it into individual statements "
            "with `sqlparse.split()` (string-literal/comment aware, unlike a naive ';'.split()) "
            "and runs each as its own cursor.execute() call -- the same guaranteed-multi-statement "
            "behavior `sql_statements` already has, without writing it as a list. Requires the "
            "`sqlparse` package; raises a clear error at materialization time if it isn't "
            "installed. Invalid together with `sql_statements` (already a list of statements)."
        ),
    )
    num_statements: Optional[int] = Field(
        default=None,
        description=(
            "Only applies to `sql`/`sql_file`: pass `num_statements=<n>` to cursor.execute() so a "
            "driver that supports it runs every ;-separated statement of the text in one call. "
            "The Snowflake connector does (0 = any number of statements; it splits the text "
            "itself, quote- and comment-aware). Other drivers reject the keyword. Invalid together "
            "with `sql_statements` or `split_statements`. Unset (default): no keyword is passed."
        ),
    )
    parameters: Optional[Union[Dict[str, Any], List[Any]]] = Field(default=None, description="Bind parameters applied to every statement -- a dict for named placeholders, or a list/tuple for positional ones. Placeholder style is whatever the underlying driver's DBAPI paramstyle is (e.g. pyformat %(name)s for psycopg2/mysql-connector, qmark ? or named :name for pyodbc/oracledb, positional %s for psycopg2) -- passed through as-is, not translated.")
    named_parameters: bool = Field(
        default=False,
        description=(
            "Opt-in: write placeholders as SQLAlchemy-style ':name' whatever the driver, with "
            "`parameters` as a dict. Each statement goes through SQLAlchemy text() and is compiled "
            "to the driver's own DBAPI paramstyle (detected from the connection's driver module, or "
            "set `paramstyle`) before cursor.execute(). Write a literal colon as '\\:'. Default "
            "False: placeholders and parameters go to the driver as-is, exactly as before."
        ),
    )
    paramstyle: Optional[str] = Field(
        default=None,
        description=(
            "With named_parameters: the driver's DBAPI paramstyle ('qmark', 'numeric', 'named', "
            "'format', 'pyformat'), for a driver whose module doesn't expose one. Unset: detected."
        ),
    )
    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: substitute run-time values written as `{name}` into pre_sql and the "
            "main SQL when the run starts: {partition_key}, {partition_date}, "
            "{partition_start}, {partition_end}, {partition_<dimension>}, {ds}, "
            "{ds_nodash}, {ts}, {ts_nodash}, {logical_date}, {data_interval_start}, "
            "{data_interval_end}, {prev_ds}, {next_ds}, {prev_ds_nodash}, {next_ds_nodash}, "
            "{run_id} (a date/time name also takes a strftime format: {ts:%H}, "
            "{logical_date:%Y/%m/%d}) -- write `{ds}`, not `{{ ds }}` (double braces are "
            "rendered by Dagster when the YAML loads, not at run time). Only these names "
            "are replaced, so other braces are left alone. With named_parameters, the same "
            "names are also bind parameters (`:ds`, `:partition_key`, ...) -- prefer those "
            "for values and keep `{name}` for identifiers such as table names. An "
            "unpartitioned run's ds is its schedule tick (else now, UTC) and it has no "
            "{partition_*} values (using one fails the run). Default False: the SQL runs "
            "exactly as written."
        ),
    )
    autocommit: bool = Field(
        default=False,
        description=(
            "Turn the DBAPI connection's autocommit on before any statement runs: each "
            "statement commits as it runs -- needed for statements that can't run inside a "
            "transaction (VACUUM, CREATE DATABASE, CREATE INDEX CONCURRENTLY). A driver "
            "with no autocommit switch logs a warning and runs as before. Default False: "
            "one transaction, committed at the end (or per statement with "
            "commit_per_statement), exactly as before."
        ),
    )
    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', 'dynamic', or None for unpartitioned (default). Use with template_vars to put the run's partition into the SQL, e.g. WHERE d = '{ds}'.",
    )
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
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields.",
    )
    partition_rows: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Row-valued static partitions (a loop over a table): [{key: ..., <column>: "
            "<value>, ...}]. One static partition per row's `key`; a run of a partition substitutes "
            "`{partition.<column>}` with that row's value in pre_sql, the main SQL, `parameters` "
            "values and `script_variables` values (`{partition.key}` is the key), whether or not "
            "template_vars is on. Leave partition_type unset (or 'static') and partition_values / "
            "partition_dimensions unset. A run must target one partition. Unset (default): no row values."
        ),
    )
    backfill_policy: Optional[str] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset: 'single_run' (a whole backfill "
            "range in one run; {partition_key} is then the comma-joined keys and {ds} / "
            "{data_interval_start} / {data_interval_end} span the range) or 'multi_run' (one run "
            "per partition, optionally capped by backfill_policy_max_partitions_per_run). Unset: "
            "Dagster's default (one run per partition)."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )
    pre_sql: Optional[List[str]] = Field(default=None, description="Dialect-specific statements run before the main SQL, e.g. ['SET search_path TO analytics'] (Postgres), ['USE mydb'] (MySQL) or ['USE WAREHOUSE wh', 'USE ROLE analyst'] (Snowflake) -- write whatever your dialect needs; this component doesn't guess it for you.")
    commit_per_statement: bool = Field(
        default=False,
        description=(
            "Commit after EACH statement (pre_sql and main) instead of once at the end. Use this "
            "if a later statement's failure shouldn't roll back earlier statements that already "
            "committed (the default, single final commit, treats the whole run as one transaction "
            "on drivers that support it)."
        ),
    )
    fetch_last_statement_rows: bool = Field(
        default=False,
        description=(
            "If the LAST statement run returns rows (cursor.description is not None after it -- "
            "e.g. a closing SELECT after some setup/DDL statements), fetch them with "
            "cursor.fetchall() and include them in this asset's metadata as `last_statement_rows` "
            "(capped at 1000 rows). Off by default, since calling fetchall() on a cursor that "
            "never returned rows is itself driver-dependent in how it behaves."
        ),
    )
    expose_rows_as_output: bool = Field(
        default=False,
        description=(
            "Requires `fetch_last_statement_rows: true`. When set, the captured rows (same "
            "list-of-dicts shape as `last_statement_rows` metadata, capped at 1000 rows) are "
            "ALSO yielded as this asset's real Output value -- not just metadata -- through "
            "the project's default IO manager, so a downstream asset can declare this one as a "
            "dependency and actually receive the rows. Off by default to preserve existing "
            "metadata-only behavior; when off (or when the last statement returned no rows "
            "this run), the asset yields a plain MaterializeResult exactly as before."
        ),
    )
    return_rows: Literal["none", "single", "all"] = Field(
        default="none",
        description=(
            "Result capture (SSIS Execute SQL Task's ResultSet). 'single': the first row of the "
            "LAST statement's result set, as a dict ({column: value}), becomes this asset's "
            "value -- None when it returned no rows (logged as a warning). 'all': every row, as a "
            "list of dicts. Either way the value goes through the IO manager so a downstream asset "
            "receives it, and metadata gets `row_count`, `columns` and `rows_preview` (first 20 "
            "rows). The last statement must return a result set, else the run fails. A dry run or "
            "a closed window (on_window_closed: continue) yields None / []. Run config can supply "
            "`parameters` (ops: {<op>: {config: {parameters: ...}}}): a dict is merged over the "
            "YAML `parameters` (run config wins), a list replaces them. Invalid together with "
            "expose_rows_as_output. 'none' (default): no rows are fetched, as before."
        ),
    )
    script_variables: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Script variables substituted into the SQL TEXT (pre_sql and the main statements) "
            "before it runs -- Control-M SQLScript `Parameters` / sqlplus substitution variables, "
            "unlike `parameters`, which only binds. {name: value}; each listed name is replaced "
            "where written as sqlplus `&name` or `&&name` (an optional `.` straight after the name "
            "ends it and is removed, as in sqlplus: '&schema..orders' -> 'SALES.orders') or as "
            "`${name}`. Names match case-insensitively; a name not listed is left alone (so "
            "'AT&T' in a literal survives). Values may use the template_vars run tokens ({ds}, "
            "{partition_key}, {run_id}, ...; rendered whether or not template_vars is on) and "
            "{partition.<column>}. The substituted text is not quoted or escaped -- it is SQL. "
            "Unset (default): the SQL runs as written."
        ),
    )

    group_name: str = Field(default="data_warehouse", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")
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
    continue_on_failure: bool = Field(
        default=False,
        description=(
            "If True, a failing run of the SQL (a statement error, a connection error, a timeout) "
            "still materializes the asset successfully, with metadata `failed: true` and "
            "`failure_reason`, so downstream assets keep running (RunMyJobs 'mark completed on "
            "error'). Statements not yet committed are not committed. With return_rows / "
            "expose_rows_as_output the value is None ('single') or []. Off by default (a failure "
            "fails the run)."
        ),
    )
    failure_check: Literal["none", "warn"] = Field(
        default="none",
        description=(
            "'warn': declare an asset check `tolerated_failure` on this asset that fails with WARN "
            "severity when its latest materialization recorded a failure that continue_on_failure "
            "tolerated (metadata `failed: true`), so the carried-on failure shows in the UI. "
            "'none' (default): no check."
        ),
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (e.g. ['postgres']). Auto-includes 'sql' if empty.")

    depends_on_past: bool = Field(default=False, description="Run a partition only after this asset's previous partition has materialized (time-window partitions only): backfills run in order, and a partition fails before doing any work when the previous one is not materialized. The definition's first partition goes ahead.")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient connection failures, warehouse resume delays, etc.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool (a fixed number of slots shared across "
            "every asset/op using the same pool name, e.g. warehouse concurrency limits). "
            "The pool's own slot count is configured at the deployment level "
            "(dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here."
        ),
    )
    resource_gate: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Hold units of named counters and shared/exclusive locks of a resource_gate_resource while this "
            "step runs (Control-M quantitative and control resources: several units, several resources, "
            "shared vs exclusive -- what `pool` can't express). {resource_key: resource_gate (default), "
            "counters: {db_connections: 3}, locks: {gl_ledger: exclusive | shared}, timeout_seconds: 3600 "
            "(unset waits forever)}. The step waits until everything is free, then holds it all; a dry run "
            "or a closed run window takes nothing. Default: none."
        ),
    )

    @model_validator(mode="after")
    def _validate_resource_gate_field(self):
        _validate_resource_gate(self.resource_gate, "SqlAssetComponent")
        return self
    timeout_seconds: Optional[float] = Field(
        default=None,
        description="Kill the wait and fail the run if the SQL hasn't finished after this many seconds. Enforced via a background-thread wrapper -- the underlying query may continue running past the deadline (Python threads can't be forcibly killed, and this does not cancel the query server-side); this bounds the step's wait, not the call itself.",
    )
    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York "
            "mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of "
            "running or failing -- no SQL runs, and real downstream dependents skip too (not "
            "fail). Checked once per materialization, before any statement runs. A malformed "
            "spec fails open (never blocks). Unset (default): always runs."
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds', 'sql_statements', 'pre_sql'), csv=(), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _fold_deprecated_connection_fields(cls, data):
        """connection_env_var / connection_env are older names of connection_string_env_var: copy
        either one into connection_string_env_var (the deprecated key stays set, so build_defs can
        warn)."""
        if not isinstance(data, dict):
            return data
        legacy = [data.get(k) for k in ("connection_env_var", "connection_env") if data.get(k)]
        if not legacy:
            return data
        names = set(legacy) | ({data["connection_string_env_var"]} if data.get("connection_string_env_var") else set())
        if len(names) > 1:
            raise ValueError(
                "SqlAssetComponent: connection_string_env_var, connection_env_var and connection_env name "
                f"different env vars ({sorted(names)}) -- set only connection_string_env_var."
            )
        out = dict(data)
        out["connection_string_env_var"] = legacy[0]
        return out

    @model_validator(mode="after")
    def _validate_num_statements(self):
        if self.num_statements is None:
            return self
        if self.num_statements < 0:
            raise ValueError(f"SqlAssetComponent: num_statements must be 0 or more, got {self.num_statements}.")
        if self.sql_statements:
            raise ValueError("SqlAssetComponent: `num_statements` only applies to `sql`/`sql_file` -- `sql_statements` already runs one statement per call.")
        if self.split_statements:
            raise ValueError("SqlAssetComponent: set either `num_statements` (the driver splits the text) or `split_statements` (sqlparse splits it), not both.")
        return self

    @model_validator(mode="after")
    def _validate_run_window_exclude_dates(self):
        _assert_valid_run_window_calendar(
            self.run_window_exclude_dates, self.run_window_only_on,
            self.run_window_holidays, self.run_window_holiday_calendar,
        )
        return self

    @model_validator(mode="after")
    def _validate_sql_source(self):
        sources = [s for s in (self.sql, self.sql_file, self.sql_statements) if s]
        if len(sources) != 1:
            raise ValueError("SqlAssetComponent: set exactly one of `sql`, `sql_file`, `sql_statements`.")
        if self.split_statements and self.sql_statements:
            raise ValueError("SqlAssetComponent: `split_statements` only applies to `sql`/`sql_file` -- `sql_statements` is already a list of statements.")
        return self

    @model_validator(mode="after")
    def _validate_named_parameters(self):
        if self.paramstyle is not None and self.paramstyle not in _PARAMSTYLES:
            raise ValueError(f"SqlAssetComponent: paramstyle must be one of {list(_PARAMSTYLES)}, got {self.paramstyle!r}.")
        if self.named_parameters and self.parameters is not None and not isinstance(self.parameters, dict):
            raise ValueError("SqlAssetComponent: named_parameters needs `parameters` as a dict ({name: value}).")
        return self

    @model_validator(mode="after")
    def _validate_backfill_policy(self):
        if self.backfill_policy is not None and self.backfill_policy not in ("single_run", "multi_run"):
            raise ValueError(f"SqlAssetComponent: backfill_policy must be 'single_run' or 'multi_run', got {self.backfill_policy!r}.")
        return self

    @model_validator(mode="after")
    def _validate_expose_rows_as_output(self):
        if self.expose_rows_as_output and not self.fetch_last_statement_rows:
            raise ValueError(
                "SqlAssetComponent: `expose_rows_as_output` requires `fetch_last_statement_rows: "
                "true` -- there's nothing to expose otherwise."
            )
        if self.expose_rows_as_output and self.return_rows != "none":
            raise ValueError(
                "SqlAssetComponent: set either `return_rows` or `expose_rows_as_output` -- both make "
                "the rows the asset's value."
            )
        return self

    @model_validator(mode="after")
    def _validate_partition_rows(self):
        if self.partition_rows:
            _partition_rows_def(self.partition_rows, self.partition_type, self.partition_values, self.partition_dimensions)
        return self

    @model_validator(mode="after")
    def _validate_connection_source(self):
        if self.dry_run:
            if self.resource_key and self.connection_string_env_var:
                raise ValueError("SqlAssetComponent: set at most one of `resource_key` or `connection_string_env_var` -- not both.")
            return self  # dry_run never opens a connection -- neither is required
        if bool(self.resource_key) == bool(self.connection_string_env_var):
            raise ValueError("SqlAssetComponent: set exactly one of `resource_key` or `connection_string_env_var` -- not both, not neither.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="SQL Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        for _old in ("connection_env_var", "connection_env"):
            if getattr(component, _old):
                import warnings
                warnings.warn(
                    f"SqlAssetComponent: `{_old}` is deprecated: use `connection_string_env_var` (same value).",
                    DeprecationWarning, stacklevel=2,
                )
        kinds = set(component.kinds) if component.kinds else {"sql"}
        resource_key = component.resource_key
        connection_env = component.connection_string_env_var
        dry_run = component.dry_run
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]
        timeout_seconds = component.timeout_seconds
        run_window = component.run_window
        expose_rows_as_output = component.expose_rows_as_output
        return_rows = component.return_rows
        partition_rows = component.partition_rows
        partitions_def = _partition_rows_def(partition_rows) if partition_rows else _build_partitions_def(
            component.partition_type, component.partition_start, component.partition_values,
            component.dynamic_partition_name, component.partition_dimensions,
            cron_schedule=component.partition_cron_schedule,
            cron_fmt=component.partition_cron_fmt or "%Y-%m-%d",
            end_offset=component.partition_end_offset, timezone=component.partition_timezone,
        )
        backfill_policy = None
        if partitions_def is not None and component.backfill_policy == "single_run":
            backfill_policy = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and component.backfill_policy == "multi_run":
            backfill_policy = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=component.backfill_policy_max_partitions_per_run or 1
            )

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
                description=component.description or "SQL statement(s) against a registered database resource",
                is_required=False,
                kinds=kinds,
                owners=component.owners or None,
                tags=component.asset_tags or None,
                freshness_policy=_freshness_policy_compat(component.freshness_max_lag_minutes, component.freshness_cron) if component.freshness_max_lag_minutes is not None else None,
            ),
        }

        # required_resource_keys is Dagster's own hard constraint for context.resources access --
        # declaring it forces the WHOLE repository/code location to fail loading (confirmed live:
        # DagsterInvalidDefinitionError from get_repository_def(), the same check `dg check defs`
        # and `dg dev` run) until something is registered under that key. There is no supported
        # way to defer that specific check to run time while still using context.resources
        # (Dagster never binds an unrequired resource into context.resources at all, and a
        # fallback resource registered here under the same key would instead COLLIDE with the
        # project's real one once configured -- both confirmed live, not assumed). So this is
        # only ever declared when resource_key is actually the active path (not dry_run, which
        # never touches a connection -- connection_string_env_var also never needs it, since it builds a
        # SQLAlchemy connection directly, bypassing Dagster's resource system entirely). Prefer
        # dry_run or connection_string_env_var over resource_key if you need this asset's definitions to
        # load before a shared resource is wired up project-wide.
        wants_value = expose_rows_as_output or return_rows != "none"

        def _result(metadata: Dict[str, Any], value: Any = None):
            """The step's result: an Output carrying `value` when the rows are the asset's value
            (return_rows / expose_rows_as_output), else a plain MaterializeResult."""
            if not wants_value:
                return dg.MaterializeResult(metadata=metadata)
            if value is None and return_rows != "single":
                value = []
            return dg.Output(value=value, output_name="result", metadata=metadata)

        @dg.multi_asset(
            name=dg.AssetKey(component.asset_key.split("/")).to_python_identifier(),
            outs=outs,
            group_name=component.group_name,
            deps=deps_keys + ([_depends_on_past_dep(dg.AssetKey(component.asset_key.split("/")), partitions_def)] if component.depends_on_past else []),
            required_resource_keys=(
                ({resource_key} if resource_key else set())
                | ({_resource_gate_key(component.resource_gate)} if component.resource_gate else set())
            ) or None if not dry_run else None,
            retry_policy=_retry_policy,
            pool=component.pool,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            # run config: `parameters` (a dict merged over the YAML parameters, or a list replacing them)
            config_schema={"parameters": dg.Field(dg.Any, is_required=False)},
        )
        def _sql_asset(context: dg.AssetExecutionContext):
            gate_spec = component.resource_gate
            if not gate_spec or dry_run or _run_window_closed(
                _gate_time.time(), run_window, exclude_dates=component.run_window_exclude_dates,
                only_on=component.run_window_only_on, holidays=component.run_window_holidays,
                holiday_calendar=component.run_window_holiday_calendar,
            ):
                yield from _sql_asset_body(context)
                return
            with _resource_gate_hold(context, gate_spec):
                yield from _sql_asset_body(context)

        def _sql_asset_body(context: dg.AssetExecutionContext):
            if component.depends_on_past:
                _check_previous_partition(context, dg.AssetKey(component.asset_key.split("/")), partitions_def)
            if _run_window_closed(
                time.time(), run_window, exclude_dates=self.run_window_exclude_dates,
                only_on=self.run_window_only_on, holidays=self.run_window_holidays,
                holiday_calendar=self.run_window_holiday_calendar,
            ):
                context.log.info(
                    f"run_window={run_window!r} run_window_only_on={self.run_window_only_on!r}: outside the "
                    f"configured window -- skipping (not failing)."
                )
                if component.on_window_closed == "continue":
                    context.log.info("on_window_closed='continue': materializing with no work done, so downstream assets run.")
                    yield _result(_window_closed_metadata(run_window, component.run_window_only_on))
                return
            if dry_run:
                yield _dry_run_preview(context)
                return
            try:
                result = _run_with_timeout(_execute, timeout_seconds, context)
            except Exception as e:
                if not component.continue_on_failure:
                    raise
                reason = (getattr(e, "description", None) or f"{type(e).__name__}: {e}")[:2000]
                context.log.warning(f"SQL failed: {reason} -- continue_on_failure=True, materializing anyway.")
                yield _result({
                    "resource_key": dg.MetadataValue.text(resource_key) if resource_key else dg.MetadataValue.null(),
                    "connection_string_env_var": dg.MetadataValue.text(connection_env) if connection_env else dg.MetadataValue.null(),
                    "dry_run": dg.MetadataValue.bool(False),
                    "failed": dg.MetadataValue.bool(True),
                    "failure_reason": dg.MetadataValue.text(reason),
                })
                return
            yield result

        def _template_tokens(context: dg.AssetExecutionContext) -> Optional[Dict[str, str]]:
            """template_vars' run-time values, or None when template_vars is off (SQL untouched)."""
            if not component.template_vars:
                return None
            tokens = _run_template_vars(context)
            context.log.info(f"template_vars: {tokens}")
            return tokens

        def _renderer(context: dg.AssetExecutionContext):
            """One run's text rendering, applied in order: template_vars `{name}` tokens (when on),
            partition_rows `{partition.<column>}`, then script_variables (`&name` / `&&name` / `${name}`)."""
            tokens = _template_tokens(context)
            row = _partition_row(partition_rows, context)
            if row is not None:
                context.log.info(f"partition_rows: row {row}")
            script_values = None
            if component.script_variables:
                run_tokens = tokens if tokens is not None else _run_template_vars(context)
                script_values = {
                    str(name): _render_partition_row(_render_run_template("" if v is None else str(v), run_tokens), row)
                    for name, v in component.script_variables.items()
                }
                context.log.info(f"script_variables: {script_values}")

            def _render(value):
                if tokens is not None:
                    value = _render_run_template(value, tokens)
                value = _render_partition_row(value, row)
                if script_values:
                    value = _substitute_script_variables(value, script_values)
                return value

            _render.row = row
            _render.tokens = tokens
            return _render

        def _pre_sql(render) -> List[str]:
            return list(render(list(component.pre_sql or [])))

        def _resolve_main_statements(render) -> List[str]:
            """The real list of main statements that will each get their own cursor.execute()
            call -- `sql_statements` as-is, or `sql`/`sql_file` split via sqlparse when
            split_statements is set, or `sql`/`sql_file` as a single statement otherwise.
            The run's rendering (template_vars, partition_rows, script_variables) comes first
            (before any split)."""
            if component.sql_statements:
                return list(render(list(component.sql_statements)))
            sql_text = component.sql if component.sql else open(component.sql_file, encoding="utf-8").read()
            sql_text = render(sql_text)
            if component.split_statements:
                try:
                    import sqlparse
                except ImportError:
                    raise dg.Failure(
                        description=(
                            "SqlAssetComponent: split_statements=True requires the `sqlparse` "
                            "package (not installed). Install it, or write the statements out "
                            "explicitly via `sql_statements` instead."
                        ),
                    )
                return [s.strip() for s in sqlparse.split(sql_text) if s.strip()]
            return [sql_text]

        def _dry_run_preview(context: dg.AssetExecutionContext):
            render = _renderer(context)
            if component.sql_file and not component.sql and not os.path.exists(component.sql_file):
                # a dry run renders, it doesn't need the script: report the missing file, don't fail
                context.log.warning(
                    f"[dry_run] sql_file {component.sql_file!r} not found (cwd {os.getcwd()!r}) -- "
                    "nothing to render; a real run would fail here."
                )
                for stmt in _pre_sql(render):
                    context.log.info(f"[dry_run] would run: {stmt}")
                return _result({
                    "dry_run": dg.MetadataValue.bool(True),
                    "statement_count": dg.MetadataValue.int(0),
                    "statements": dg.MetadataValue.json([]),
                    "sql_file": dg.MetadataValue.text(component.sql_file),
                    "sql_file_missing": dg.MetadataValue.bool(True),
                })
            for stmt in _pre_sql(render):
                context.log.info(f"[dry_run] would run: {stmt}")
            statements = _resolve_main_statements(render)
            for stmt in statements:
                context.log.info(f"[dry_run] would run: {stmt}")
            return _result({
                "dry_run": dg.MetadataValue.bool(True),
                "statement_count": dg.MetadataValue.int(len(statements)),
                "statements": dg.MetadataValue.json(statements),
            })

        def _resolve_connection(context: dg.AssetExecutionContext):
            """Returns a context manager yielding a raw DBAPI connection (.cursor()/.commit()/
            .close()) from whichever of resource_key / connection_string_env_var is configured.
            connection_string_env_var is resolved here, at RUN time, with a clear dg.Failure if the env
            var turns out to be unset -- it never touches Dagster's resource system at all.
            resource_key, when active, is guaranteed bound by this point: the decorator above
            only declares required_resource_keys for this path, so a missing resource is caught
            at definition-load time instead (see build_defs's own comment on why that can't be
            deferred further for resource_key specifically)."""
            if connection_env:
                from sqlalchemy import create_engine

                url = dg.EnvVar(connection_env).get_value()
                if not url:
                    raise dg.Failure(
                        description=(
                            f"SqlAssetComponent: connection_string_env_var={connection_env!r} is set but that "
                            "environment variable is empty/unset. Set it to a SQLAlchemy connection "
                            "URL (e.g. 'postgresql://user:pass@host/db')."
                        ),
                    )
                return nullcontext(create_engine(url).raw_connection())

            resource = getattr(context.resources, resource_key)
            if not hasattr(resource, "get_connection"):
                raise ValueError(
                    f"resource {resource_key!r} must expose .get_connection() "
                    f"(returning a DBAPI connection, directly or via its own @contextmanager)."
                )
            # Same acquisition idiom as database_query's sink path: some resources' own
            # get_connection() is already a context manager (e.g. trino/starburst), others
            # return a raw driver connection object directly -- normalize both to `with ... as conn`.
            raw_or_cm = resource.get_connection()
            # A raw connection (psycopg2's too) is closed here, and its own `with` can't end on a closed one.
            return raw_or_cm if hasattr(raw_or_cm, "__enter__") and not hasattr(raw_or_cm, "cursor") else nullcontext(raw_or_cm)

        def _execute(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            commit_per_statement = component.commit_per_statement

            def _maybe_commit():
                if not commit_per_statement:
                    return
                try:
                    conn.commit()
                except Exception as e:  # not every dialect supports/needs commit (e.g. autocommit engines)
                    context.log.debug(f"conn.commit() raised (tolerated): {e}")

            render = _renderer(context)
            tokens = render.tokens
            parameters = component.parameters
            run_parameters = None
            try:
                run_parameters = (context.op_execution_context.op_config or {}).get("parameters")
            except Exception:
                run_parameters = None
            if run_parameters is not None:
                if isinstance(run_parameters, dict) and isinstance(parameters, dict):
                    parameters = {**parameters, **run_parameters}
                else:
                    parameters = run_parameters
                context.log.info(f"parameters from run config: {list(run_parameters) if isinstance(run_parameters, dict) else len(run_parameters)}")
            parameters = _render_partition_row(parameters, render.row)
            if tokens is not None and component.named_parameters:
                # every template var is also a :name bind parameter; explicit parameters win
                parameters = {**tokens, **(parameters or {})}
            with _resolve_connection(context) as conn:
                if component.autocommit:
                    _enable_autocommit(conn, context)
                cursor = conn.cursor()
                last_statement_rows = None
                returned = None  # return_rows: (columns, rows)
                try:
                    for stmt in _pre_sql(render):
                        context.log.info(stmt)
                        cursor.execute(stmt)
                        _maybe_commit()

                    statements = _resolve_main_statements(render)
                    results: List[Dict[str, Any]] = []
                    style = None
                    if component.named_parameters and parameters:
                        style = component.paramstyle or _detect_paramstyle(conn)
                        if style is None:
                            raise ValueError(
                                "SqlAssetComponent: named_parameters couldn't detect the driver's DBAPI "
                                f"paramstyle from {type(conn).__module__}.{type(conn).__name__} -- set `paramstyle`."
                            )
                    # num_statements (sql/sql_file only, validated): the driver's own multi-statement keyword
                    exec_kwargs = {"num_statements": component.num_statements} if component.num_statements is not None else {}
                    for i, stmt in enumerate(statements):
                        context.log.info(stmt)
                        if style is not None:
                            bound_sql, bound_params = _bind_named(stmt, dict(parameters), style)
                            cursor.execute(bound_sql, bound_params, **exec_kwargs)
                        elif parameters:
                            cursor.execute(stmt, parameters, **exec_kwargs)
                        else:
                            cursor.execute(stmt, **exec_kwargs)
                        results.append({"statement": stmt, "rowcount": getattr(cursor, "rowcount", None)})
                        _read_past_results(cursor, to_result_set=True)
                        is_last = i == len(statements) - 1
                        if is_last and return_rows != "none":
                            if cursor.description is None:
                                raise ValueError(
                                    f"SqlAssetComponent: return_rows={return_rows!r} but the last statement "
                                    "returned no result set (end the SQL with a SELECT)."
                                )
                            columns = [d[0] for d in cursor.description]
                            fetched = cursor.fetchmany(1) if return_rows == "single" else cursor.fetchall()
                            returned = (columns, [dict(zip(columns, row)) for row in fetched])
                            if component.fetch_last_statement_rows:
                                last_statement_rows = returned[1][:1000]
                        elif is_last and component.fetch_last_statement_rows and cursor.description is not None:
                            columns = [d[0] for d in cursor.description]
                            rows = cursor.fetchmany(1000)
                            last_statement_rows = [dict(zip(columns, row)) for row in rows]
                        _read_past_results(cursor)
                        _maybe_commit()

                    if not commit_per_statement:
                        try:
                            conn.commit()
                        except Exception as e:  # not every dialect supports/needs commit (e.g. autocommit engines)
                            context.log.debug(f"conn.commit() raised (tolerated): {e}")
                finally:
                    try:
                        cursor.close()
                    except Exception:
                        pass
                    try:
                        conn.close()  # tolerated even if the resource's own CM closes it again on exit
                    except Exception:
                        pass

            metadata: Dict[str, Any] = {
                "resource_key": dg.MetadataValue.text(resource_key) if resource_key else dg.MetadataValue.null(),
                "connection_string_env_var": dg.MetadataValue.text(connection_env) if connection_env else dg.MetadataValue.null(),
                "dry_run": dg.MetadataValue.bool(False),
                "statement_count": dg.MetadataValue.int(len(results)),
                "results": dg.MetadataValue.json(results),
            }
            if last_statement_rows is not None:
                metadata["last_statement_rows"] = dg.MetadataValue.json(_json_safe(last_statement_rows))
            if returned is not None:
                columns, rows = returned
                metadata["row_count"] = dg.MetadataValue.int(len(rows))
                metadata["columns"] = dg.MetadataValue.json(columns)
                metadata["rows_preview"] = dg.MetadataValue.json(_json_safe(rows[:20]))
                if return_rows == "single":
                    if not rows:
                        context.log.warning("return_rows='single': the last statement returned no rows -- the asset value is None.")
                    return dg.Output(value=rows[0] if rows else None, output_name="result", metadata=metadata)
                return dg.Output(value=rows, output_name="result", metadata=metadata)
            if expose_rows_as_output and last_statement_rows is not None:
                return dg.Output(value=last_statement_rows, output_name="result", metadata=metadata)
            return dg.MaterializeResult(metadata=metadata)

        defs_kwargs: Dict[str, Any] = {"assets": [_sql_asset]}
        if component.failure_check == "warn":
            defs_kwargs["asset_checks"] = [_tolerated_failure_check(dg.AssetKey(component.asset_key.split("/")))]
        return dg.Definitions(**defs_kwargs)


def _json_safe(value):
    """Rows as JSON-serializable metadata (Decimal, datetime, bytes ... become strings)."""
    import json

    return json.loads(json.dumps(value, default=str))


def _substitute_script_variables(value, values: Dict[str, str]):
    """script_variables: replace sqlplus `&name` / `&&name` (an optional `.` right after the name ends
    it and is dropped, as in sqlplus) and `${name}` with values[name], recursively through lists.
    Names match case-insensitively; a name not in `values` is left exactly as written."""
    import re as _re

    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_script_variables(v, values) for v in value)
    if not isinstance(value, str) or not values:
        return value
    lowered = {str(k).lower(): v for k, v in values.items()}

    def _one(match):
        name = match.group(1) or match.group(3)
        if name.lower() not in lowered:
            return match.group(0)
        return lowered[name.lower()]

    return _re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|(&&?)([A-Za-z_][A-Za-z0-9_$#]*)\.?", _one, value)


# named_parameters helpers (resolved at run time; kept below the class, away from the shared blocks)
_PARAMSTYLES = ("qmark", "numeric", "named", "format", "pyformat")


def _read_past_results(cursor, to_result_set: bool = False) -> None:
    """SQL Server drivers report an error in a later statement of a procedure or batch only when the cursor is read past
    the results before it; otherwise a procedure that failed half-way looks like a success. With to_result_set, stops at
    the first result set. Does nothing on other drivers."""
    target = getattr(cursor, "driver_cursor", None) or cursor
    if type(target).__module__.split(".")[0] not in ("pyodbc", "pymssql"):
        return
    if to_result_set and cursor.description is not None:
        return
    while cursor.nextset():
        if to_result_set and cursor.description is not None:
            return


def _detect_paramstyle(conn) -> Optional[str]:
    """The DBAPI paramstyle of a connection's driver module, walking up its module path
    (psycopg2.extensions -> psycopg2, trino.dbapi, sqlite3, duckdb, ...). A SQLAlchemy pooled
    raw_connection() is unwrapped to its driver connection first."""
    import importlib
    import sys

    target = getattr(conn, "driver_connection", None) or getattr(conn, "dbapi_connection", None) or conn
    parts = (type(target).__module__ or "").split(".")
    while parts:
        name = ".".join(parts)
        module = sys.modules.get(name)
        if module is None:
            try:
                module = importlib.import_module(name)
            except Exception:
                module = None
        style = getattr(module, "paramstyle", None) if module is not None else None
        if style in _PARAMSTYLES:
            return style
        parts.pop()
    return None


def _enable_autocommit(conn, context) -> None:
    """autocommit: switch the underlying DBAPI connection to autocommit. psycopg/pyodbc/oracledb/
    snowflake-style drivers have an `autocommit` attribute, pymysql/mysqlclient an `autocommit()`
    method, sqlite3 uses isolation_level=None. A SQLAlchemy pooled raw_connection() is unwrapped
    to its driver connection first. No switch at all: warn and carry on."""
    target = getattr(conn, "driver_connection", None) or getattr(conn, "dbapi_connection", None) or conn
    try:
        if (type(target).__module__ or "").split(".")[0] == "sqlite3":
            target.isolation_level = None
            return
        current = getattr(target, "autocommit", None)
        if callable(current):
            current(True)
        else:
            target.autocommit = True
    except Exception as e:
        context.log.warning(
            f"autocommit: {type(target).__module__}.{type(target).__name__} has no autocommit switch ({e}); "
            "running with the driver's default transaction behaviour."
        )


def _bind_named(stmt: str, params: Dict[str, Any], paramstyle: str):
    """Compile `:name` placeholders through SQLAlchemy text() into the driver's own paramstyle.
    Returns (sql, params) -- a dict for named/pyformat, a list for qmark/format/numeric. A literal
    colon that isn't a placeholder is written '\\:' (text()'s own escape); with format/pyformat
    a literal '%' is doubled for the driver automatically."""
    from sqlalchemy import text
    from sqlalchemy.engine.default import DefaultDialect

    dialect = DefaultDialect(paramstyle=paramstyle)
    compiled = text(stmt).compile(dialect=dialect)
    missing = [k for k in compiled.binds if k not in params]
    if missing:
        raise ValueError(f"named_parameters: statement uses :{', :'.join(missing)} but parameters has no such key(s)")
    bound = compiled.construct_params(params)
    if dialect.positional:
        return compiled.string, [bound[k] for k in compiled.positiontup]
    return compiled.string, bound

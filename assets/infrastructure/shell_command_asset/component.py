"""ShellCommandAssetComponent.

Run a shell command (or multiline script) as a Dagster asset -- the Airflow `BashOperator` /
`@task.bash` equivalent. Runs via `subprocess.Popen(cmd, shell=True, executable="/bin/bash")`
(NOT `dagster-shell`'s `execute_shell_command` -- an earlier version of this docstring claimed
that; the code has always used subprocess directly, and `dagster-shell`'s last release pins
`dagster==1.9.13`, so it's not even installable alongside a current dagster). The command runs
with `bash -c` specifically (not the OS default `/bin/sh`, which on many Linux distros is
`dash` and rejects bashisms like `[[ ]]`/`${var:-default}`), matching Airflow's `BashOperator`
default executable. On Windows (no /bin/bash) the default is Git for Windows' bash, else cmd;
`interpreter` picks another interpreter (sh, zsh, ksh, csh, tcsh, pwsh, powershell, cmd, perl,
python) and `script` runs a multi-line body from a temp file. Captured stdout/stderr in the run log, exit code -> asset success/failure,
optional cwd + env vars (merged with the parent process's own environment, same as Airflow).
"""
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from pydantic import Field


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
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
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


# BEGIN interpreter support (inlined per component; shell_command_asset and task_chain_asset carry the same copy)
_INTERPRETER_FLAVORS = ("bash", "sh", "zsh", "ksh", "csh", "tcsh", "pwsh", "powershell", "cmd", "perl", "python")
_POSIX_SHELL_FLAVORS = ("bash", "sh", "zsh", "ksh", "csh", "tcsh")
_SCRIPT_SUFFIXES = {
    "bash": ".sh", "sh": ".sh", "zsh": ".sh", "ksh": ".sh", "csh": ".csh", "tcsh": ".csh",
    "pwsh": ".ps1", "powershell": ".ps1", "cmd": ".cmd", "perl": ".pl", "python": ".py",
}


class _InterpreterNotFound(Exception):
    pass


def _interpreter_flavor(interpreter: str) -> str:
    """Map an interpreter name or executable path ('pwsh', '/usr/bin/ksh', 'C:/Git/bin/bash.exe',
    'python3') to one of _INTERPRETER_FLAVORS. Raises ValueError for anything else."""
    import os as _os

    name = _os.path.basename(str(interpreter).strip().replace("\\", "/")).lower()
    if name.endswith(".exe"):
        name = name[:-4]
    if name.startswith("python"):
        name = "python"
    if name not in _INTERPRETER_FLAVORS:
        raise ValueError(
            f"interpreter={interpreter!r} is not supported; use one of {list(_INTERPRETER_FLAVORS)} "
            "(a name, or a path to one of those executables)."
        )
    return name


def _find_windows_bash():
    """Git for Windows' bash, skipping System32's WSL launcher (bash.exe there runs inside a
    Linux distro, with a different filesystem and environment)."""
    import os as _os
    import shutil as _shutil

    found = _shutil.which("bash")
    system_root = (_os.environ.get("SystemRoot") or r"C:\Windows").lower()
    if found and not _os.path.abspath(found).lower().startswith(_os.path.join(system_root, "system32").lower()):
        return found
    for base in (_os.environ.get("ProgramFiles"), _os.environ.get("ProgramW6432"), _os.environ.get("LOCALAPPDATA")):
        if not base:
            continue
        for rel in (("Git", "bin", "bash.exe"), ("Programs", "Git", "bin", "bash.exe")):
            candidate = _os.path.join(base, *rel)
            if _os.path.isfile(candidate):
                return candidate
    return None


def _resolve_interpreter(interpreter):
    """(flavor, executable path) for `interpreter`; None means the platform default: bash
    (/bin/bash on POSIX; Git Bash on Windows, or cmd when no Git Bash is installed)."""
    import os as _os
    import shutil as _shutil
    import sys as _sys

    if not interpreter:
        if _os.name != "nt":
            return "bash", ("/bin/bash" if _os.path.exists("/bin/bash") else (_shutil.which("bash") or "/bin/bash"))
        bash = _find_windows_bash()
        if bash:
            return "bash", bash
        return "cmd", _os.environ.get("COMSPEC") or "cmd.exe"
    flavor = _interpreter_flavor(interpreter)
    raw = str(interpreter).strip()
    if "/" in raw or "\\" in raw:
        if not _os.path.isfile(raw):
            raise _InterpreterNotFound(f"interpreter path {raw!r} does not exist")
        return flavor, raw
    if flavor == "python" and raw.lower() == "python":
        return flavor, _sys.executable
    if flavor == "cmd":
        return flavor, _os.environ.get("COMSPEC") or _shutil.which("cmd") or "cmd.exe"
    if flavor == "bash" and _os.name == "nt":
        found = _find_windows_bash()
    else:
        found = _shutil.which(raw)
    if not found:
        raise _InterpreterNotFound(f"interpreter {raw!r} was not found on PATH")
    return flavor, found


def _build_interpreter_argv(flavor: str, executable: str, command=None, script_path=None):
    """Popen args for running an inline `command` or a script file with this interpreter. cmd
    returns a single string (cmd.exe's own quoting rules, the same form subprocess's shell=True
    builds); every other flavor an argv list."""
    import os as _os

    if script_path is not None:
        if flavor == "cmd":
            return f'"{executable}" /d /c "{script_path}"'
        if flavor in ("pwsh", "powershell"):
            argv = [executable, "-NoProfile", "-NonInteractive"]
            if _os.name == "nt":
                argv += ["-ExecutionPolicy", "Bypass"]
            return argv + ["-File", script_path]
        if flavor in _POSIX_SHELL_FLAVORS and _os.name == "nt":
            script_path = script_path.replace("\\", "/")  # Git Bash reads C:/... paths
        return [executable, script_path]
    if flavor == "cmd":
        return f'"{executable}" /d /s /c "{command}"'
    if flavor in ("pwsh", "powershell"):
        return [executable, "-NoProfile", "-NonInteractive", "-Command", command]
    if flavor == "perl":
        return [executable, "-e", command]
    return [executable, "-c", command]  # POSIX shells and python


def _write_script_file(flavor: str, script: str) -> str:
    """Write `script` to a temp file with the interpreter's usual extension; caller deletes it."""
    import tempfile as _tempfile

    newline = "\r\n" if flavor == "cmd" else "\n"
    with _tempfile.NamedTemporaryFile(
        "w", suffix=_SCRIPT_SUFFIXES.get(flavor, ".txt"), prefix="dagster_script_",
        delete=False, encoding="utf-8", newline=newline,
    ) as fh:
        fh.write(script)
        return fh.name


def _kill_process_tree(proc) -> None:
    """Kill a timed-out child. On Windows, also its children (taskkill /T): killing only the
    shell would leave e.g. `sleep` holding the output pipe open until it finished on its own."""
    import os as _os
    import subprocess as _subprocess

    if _os.name == "nt":
        try:
            _subprocess.run(["taskkill", "/T", "/F", "/PID", str(proc.pid)], capture_output=True, timeout=30)
        except Exception:
            pass
    try:
        proc.kill()
    except Exception:
        pass
# END interpreter support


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


def _wrap_run_as_user(popen_args, popen_kwargs, user: str, env_names, sudo: str = "sudo"):
    """run_as_user: (argv, popen kwargs) running popen_args as `user` via `sudo -n -u <user> -- ...`.
    The default `shell=True` form becomes `<bash> -c <command>`; env_vars names are kept with
    --preserve-env (sudo resets the environment otherwise)."""
    if isinstance(popen_args, str):
        if not popen_kwargs.get("shell"):
            raise ValueError("run_as_user cannot wrap a cmd.exe command line (run_as_user is POSIX only).")
        argv = [popen_kwargs["executable"], "-c", popen_args]
    else:
        argv = list(popen_args)
    prefix = [sudo, "-n", "-u", user]
    if env_names:
        prefix.append("--preserve-env=" + ",".join(sorted(env_names)))
    return prefix + ["--"] + argv, {}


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


def _env_text(value) -> str:
    """An upstream value as the text of an environment variable."""
    import json

    if value is None:
        return ""
    if isinstance(value, (dict, list, tuple, bool)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return str(value)


def _latest_metadata_value(context, source_key, metadata_key: str, name: str):
    """env_from_upstream's metadata form: one metadata entry of an asset's latest materialization."""
    event = context.instance.get_latest_materialization_event(source_key)
    materialization = event.asset_materialization if event else None
    if materialization is None:
        raise dg.Failure(description=f"env_from_upstream[{name!r}]: asset {source_key.to_user_string()!r} has never been materialized.")
    if metadata_key not in materialization.metadata:
        raise dg.Failure(description=(
            f"env_from_upstream[{name!r}]: the latest materialization of {source_key.to_user_string()!r} has no metadata "
            f"{metadata_key!r} (it has: {', '.join(sorted(materialization.metadata)) or 'none'})."
        ))
    return materialization.metadata[metadata_key].value


class ShellCommandAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a shell command as a Dagster asset via `subprocess.Popen(..., shell=True, executable="/bin/bash")`
    -- the Airflow `BashOperator` / `@task.bash` equivalent. `interpreter` / `script` run it
    with another interpreter (sh, ksh, csh, pwsh, cmd, perl, python, ...) or as a script file,
    on Linux, macOS and Windows."""

    asset_name: str = Field(description="Dagster asset name.")
    command: Optional[str] = Field(
        default=None,
        description=(
            "Shell command (or multiline script) to execute, run via `bash -c`. Supports "
            "`{partition_key}` when `partition_type` is set. Required unless "
            "`command_asset_key` is set (in which case the upstream asset's value IS the "
            "command -- `command` is then a fallback used only if that upstream value is "
            "falsy)."
        ),
    )
    command_asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Upstream asset key whose materialized value becomes the command string to run. "
            "Adds that asset as a dependency automatically."
        ),
    )
    interpreter: Optional[str] = Field(
        default=None,
        description=(
            "Interpreter that runs `command` (or `script`): one of bash, sh, zsh, ksh, csh, tcsh, "
            "pwsh, powershell, cmd, perl, python -- or a path to one of those executables (e.g. "
            "'/usr/bin/ksh', 'C:/Program Files/Git/bin/bash.exe'). An inline `command` is passed "
            "with the interpreter's own inline flag (`-c`; pwsh `-Command`; cmd `/c`; perl `-e`); "
            "a `script` is written to a temp file and run as a file. 'python' alone means the "
            "Python running Dagster. Unset (default): bash, exactly as before on Linux/macOS "
            "(`/bin/bash -c`); on Windows, Git for Windows' bash when installed, else cmd."
        ),
    )
    script: Optional[str] = Field(
        default=None,
        description=(
            "Script body (multi-line) written to a temporary file with the interpreter's usual "
            "extension (.sh, .ps1, .cmd, .pl, .py, ...), run as `<interpreter> <file>`, then "
            "deleted. Use instead of `command` for scripts that need a real file (pwsh "
            "param blocks, perl/csh scripts, cmd batch labels). Supports `{partition_key}`. "
            "Takes precedence over `command`/`command_asset_key` when set."
        ),
    )
    cwd: Optional[str] = Field(default=None, description="Working directory for the command.")
    env_vars: Optional[Dict[str, str]] = Field(default=None, description="Additional env vars to pass to the shell (merged with the parent process's own environment).")
    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: besides {partition_key} (always substituted on a partitioned run, as "
            "before), substitute these run-time values written as `{name}` into command, "
            "script, cwd and env_vars values: {partition_date}, {partition_start}, "
            "{partition_end}, {partition_<dimension>}, {ds}, {ds_nodash}, {ts}, "
            "{ts_nodash}, {logical_date}, {data_interval_start}, {data_interval_end}, "
            "{prev_ds}, {next_ds}, {prev_ds_nodash}, {next_ds_nodash}, {run_id} (a "
            "date/time name also takes a strftime format: {ts:%H}, "
            "{logical_date:%Y/%m/%d}, and ts / logical_date a time zone first: "
            "{ts@America/New_York:%Y-%m-%d}) -- write `{ds}`, not `{{ ds }}` (double braces are "
            "rendered by Dagster when the YAML loads, not at run time). Only these names "
            "are replaced: awk's '{print $1}', JSON and `${ds}` (shell expansion) are left "
            "alone. An unpartitioned run's ds is its schedule tick (else now, UTC) and it "
            "has no {partition_*} values (using one fails the run). Default False: only "
            "{partition_key}, exactly as before."
        ),
    )
    skip_on_exit_code: Optional[int] = Field(
        default=None,
        description=(
            "Exit code treated as a no-op success instead of a failure (unset by default, so "
            "every nonzero exit code fails the run; set it to opt in, e.g. 99). The asset "
            "still materializes successfully; metadata records `skipped: true` and the exit "
            "code. See on_skip_exit_code to skip the downstream assets instead."
        ),
    )
    on_skip_exit_code: Literal["continue", "skip_downstream"] = Field(
        default="continue",
        description=(
            "What the skip_on_exit_code exit code does to the assets after this one. 'continue' "
            "(default, unchanged behaviour): the asset materializes (metadata `skipped: true`), so "
            "downstream assets run. 'skip_downstream': this asset and everything after it are "
            "marked skipped -- the asset is not materialized (an asset observation records "
            "`skipped: true` and the exit code), so Dagster skips every asset that depends on it in "
            "the same run."
        ),
    )
    timeout_seconds: Optional[int] = Field(
        default=None,
        description="Kill the command and fail the run if it runs longer than this many seconds. Unset: no timeout.",
    )
    success_exit_codes: Optional[List[int]] = Field(
        default=None,
        description=(
            "Additional exit codes treated as a normal, successful materialization -- unlike "
            "skip_on_exit_code, no 'skipped' metadata marker, just success. For legacy scripts "
            "that exit nonzero on 'nothing to do' and should count as success, not a no-op. "
            "Checked before skip_on_exit_code and before the exit-code!=0 failure; 0 is always "
            "success and never needs to be listed here."
        ),
    )
    fail_on_output_pattern: Optional[str] = Field(
        default=None,
        description=(
            "Regular expression searched (Python `re`, multiline) in the command's stdout and "
            "stderr. A match fails the run even when the exit code is 0 (or a success/skip "
            "code) -- for legacy scripts that print ERROR but exit 0. Unset (default): only the "
            "exit code decides."
        ),
    )
    succeed_on_output_pattern: Optional[str] = Field(
        default=None,
        description=(
            "Regular expression searched (Python `re`, multiline) in the command's stdout and "
            "stderr. A match makes a nonzero exit a success (metadata "
            "`succeeded_on_output_pattern: true`) -- Control-M's 'On output <pattern> -> Set To "
            "OK'. fail_on_output_pattern, a timeout and skip_on_exit_code are checked first and "
            "win. Unset (default): only the exit code decides."
        ),
    )
    run_as_user: Optional[str] = Field(
        default=None,
        description=(
            "Run the command (or script) as this OS user: POSIX only, wrapped as "
            "`sudo -n -u <user> -- <interpreter> ...`. sudoers must let the code location's user "
            "run the interpreter as that user without a password (NOPASSWD); `-n` makes a "
            "missing rule fail at once instead of prompting. sudo resets the environment, so "
            "env_vars are passed with `--preserve-env=<names>` (sudoers needs SETENV or env_keep "
            "for them). A `script` temp file is made readable by that user. Fails the run on "
            "Windows or when sudo is not installed. Unset (default): runs as the current user."
        ),
    )
    continue_on_failure: bool = Field(
        default=False,
        description=(
            "If True, a failing command (nonzero exit not covered by success_exit_codes / "
            "skip_on_exit_code, a fail_on_output_pattern match, or a timeout) still materializes "
            "the asset successfully, with metadata `failed: true`, `exit_code` and "
            "`failure_reason`, so downstream assets keep running. Off by default (a failure "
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
    dry_run: bool = Field(
        default=False,
        description="If True, log the fully-resolved command (after {partition_key} substitution) and skip actually running it -- no subprocess is spawned. Output metadata always includes dry_run so a materialization history shows which runs were real.",
    )
    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York "
            "mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of "
            "running or failing -- the command does not run, and real downstream dependents "
            "skip too (not fail). Checked once per materialization, before dry_run or the "
            "command itself. A malformed spec fails open (never blocks). Unset (default): "
            "always runs."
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
            "Dagster's native named concurrency pool (a fixed number of slots shared "
            "across every asset/op using the same pool name). The pool's own slot count "
            "is configured at the deployment level (dagster.yaml's concurrency: pools:, "
            "or the Dagster+ UI), not here."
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
        _validate_resource_gate(self.resource_gate, "ShellCommandAssetComponent")
        return self
    return_last_stdout_line: bool = Field(
        default=False,
        description="Return the command's last non-empty stdout line as this asset's materialized value (via the IO manager), not just metadata, so a downstream asset can take it as an input the usual way. Mirrors what a source system's last line of output is read as by its own downstream steps. Off by default.",
    )
    parse_json_output: bool = Field(
        default=False,
        description="Only with return_last_stdout_line: if that last line parses as valid JSON, return the parsed value instead of the raw string. Falls back to the raw string when it isn't valid JSON.",
    )
    cron_schedule: Optional[str] = Field(
        default=None,
        description=(
            "Cron expression (e.g. '0 */6 * * *') to run this asset on a schedule, wrapped in "
            "an asset job targeting just this asset. Unset (default): no schedule is created -- "
            "materialize manually, via a sensor, or via another schedule targeting this asset."
        ),
    )
    schedule_job_name: Optional[str] = Field(
        default=None,
        description="Name for the asset job the schedule targets, when cron_schedule is set. Defaults to '{asset_name}_job'.",
    )
    schedule_default_status: str = Field(
        default="STOPPED",
        description="STOPPED | RUNNING -- initial status of the schedule created from cron_schedule.",
    )
    group_name: str = Field(default="shell", description="Asset group.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage (in addition to command_asset_key, which is added automatically).")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'dynamic', 'multi', or None for unpartitioned. With a partition type set, `{partition_key}` is substituted into `command`/`cwd`.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 (default): a time-based partition set only ever holds COMPLETED windows. 1: include the current, still-in-progress window.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the partitions definition (defaults to UTC).")
    partition_start: Optional[str] = Field(default=None, description="Partition start date in ISO format, e.g. '2024-01-01'. Required when partition_type is time-based.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Multi-axis partition spec. Overrides flat fields when set.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static or multi partitioning.")
    partition_rows: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Row-valued static partitions (a loop over a table): a list of rows, each "
            "`{key: <partition key>, <column>: <value>, ...}`. The row keys become a static "
            "partitions definition (leave partition_type unset or 'static', and partition_values / "
            "partition_dimensions unset). On a run of one partition, `{partition.<column>}` is "
            "replaced by that row's value in command, script, cwd and env_vars values (wherever "
            "`{partition_key}` works; `{partition.key}` is the key). A column the row lacks, or a run of "
            "several keys at once (a single-run backfill), fails the run. Unset (default): no change."
        ),
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(default=None, description="Backfill execution strategy for a partitioned asset.")
    backfill_policy_max_partitions_per_run: Optional[int] = Field(default=None, description="For backfill_policy='multi_run' only.")

    depends_on_past: bool = Field(default=False, description="Run a partition only after this asset's previous partition has materialized (time-window partitions only): backfills run in order, and a partition fails before doing any work when the previous one is not materialized. The definition's first partition goes ahead.")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Auto-inferred from component name when unset.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")
    env_from_config: Optional[Dict[str, Optional[str]]] = Field(
        default=None,
        description=(
            "Environment variables whose values are given when the run is launched, as this step's run config: "
            "{NAME: default}. A null default makes the value required: the run can't be launched without it, and an "
            "empty value fails the step before the command starts. Overrides env_vars with the same name."
        ),
    )
    env_from_upstream: Optional[Dict[str, Union[str, Dict[str, str]]]] = Field(
        default=None,
        description=(
            "Environment variables filled from upstream assets: {NAME: asset_key} passes the asset's value (its IO "
            "manager output, e.g. of a shell_command_asset with return_last_stdout_line), {NAME: {asset: asset_key, "
            "metadata_key: file_path}} a metadata entry of its latest materialization. Text and numbers are passed as "
            "text, lists and objects as JSON, null as an empty string. Adds the asset as a dependency. Overrides "
            "env_vars and env_from_config with the same name."
        ),
    )
    on_success_asset_keys: Optional[List[str]] = Field(
        default=None,
        description=(
            "Extra assets materialized only when the command really ran and succeeded: not on a failure (even with "
            "continue_on_failure), a skip exit code, a closed run window or a dry run. Assets that depend on them "
            "react to the success itself, not to this step having finished. A job that selects this asset must "
            "select them too."
        ),
    )
    automation_condition: Optional[Any] = Field(
        default=None,
        description=(
            "AutomationCondition for this asset. In YAML, write as a Jinja template against "
            "the dg namespace, e.g. '{{ dg.AutomationCondition.eager() }}' -- Dagster's "
            "component loader resolves it to the actual AutomationCondition object."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="after")
    def _validate_run_window_exclude_dates(self):
        _assert_valid_run_window_calendar(
            self.run_window_exclude_dates, self.run_window_only_on,
            self.run_window_holidays, self.run_window_holiday_calendar,
        )
        return self

    @model_validator(mode="after")
    def _validate_command_source(self):
        if not self.command and not self.command_asset_key and not self.script:
            raise ValueError("ShellCommandAssetComponent: set `command`, `script` or `command_asset_key`.")
        return self

    @model_validator(mode="after")
    def _validate_env_sources_and_success_assets(self):
        import re as _re

        for field in ("env_from_config", "env_from_upstream"):
            for name in getattr(self, field) or {}:
                if not _re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", name):
                    raise ValueError(f"{field}: {name!r} is not a valid environment variable name.")
        for name, source in (self.env_from_upstream or {}).items():
            if isinstance(source, dict) and (set(source) != {"asset", "metadata_key"} or not all(source.values())):
                raise ValueError(f"env_from_upstream[{name!r}]: give an asset key, or {{asset: ..., metadata_key: ...}}.")
        keys = [k.strip("/") for k in self.on_success_asset_keys or []]
        if len(set(keys)) != len(keys) or self.asset_name.strip("/") in keys:
            raise ValueError("on_success_asset_keys: each key must be listed once and differ from asset_name.")
        return self

    @model_validator(mode="after")
    def _validate_interpreter(self):
        import re as _re

        if self.interpreter:
            _interpreter_flavor(self.interpreter)
        if self.fail_on_output_pattern:
            try:
                _re.compile(self.fail_on_output_pattern)
            except _re.error as e:
                raise ValueError(f"fail_on_output_pattern is not a valid regular expression: {e}") from e
        if self.succeed_on_output_pattern:
            try:
                _re.compile(self.succeed_on_output_pattern)
            except _re.error as e:
                raise ValueError(f"succeed_on_output_pattern is not a valid regular expression: {e}") from e
        if self.run_as_user is not None and not _re.match(r"^[A-Za-z0-9_][A-Za-z0-9_.-]*\$?$", self.run_as_user):
            raise ValueError(f"run_as_user={self.run_as_user!r} is not a valid OS user name.")
        if self.partition_rows:
            _partition_rows_def(self.partition_rows, self.partition_type, self.partition_values, self.partition_dimensions)
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Shell Command Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        static_cmd = self.command
        cwd = self.cwd
        env_vars = self.env_vars or {}
        skip_on_exit_code = self.skip_on_exit_code
        success_exit_codes = self.success_exit_codes
        dry_run = self.dry_run
        run_window = self.run_window
        timeout_seconds = self.timeout_seconds
        return_last_stdout_line = self.return_last_stdout_line
        parse_json_output = self.parse_json_output
        interpreter = self.interpreter
        static_script = self.script
        fail_on_output_pattern = self.fail_on_output_pattern
        succeed_on_output_pattern = self.succeed_on_output_pattern
        continue_on_failure = self.continue_on_failure
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (self.deps or [])]

        asset_key = dg.AssetKey.from_user_string(self.asset_name)
        ins = {}
        if self.command_asset_key:
            ins["_command_upstream"] = dg.AssetIn(key=dg.AssetKey.from_user_string(self.command_asset_key))
        # env_from_upstream: one input per asset whose VALUE is used (an asset can be only one input of a step);
        # an asset of which only metadata is read is a plain dependency.
        env_inputs: Dict[str, str] = {}
        env_metadata: Dict[str, Any] = {}
        for name, source in (self.env_from_upstream or {}).items():
            if isinstance(source, dict):
                env_metadata[name] = (dg.AssetKey.from_user_string(source["asset"]), source["metadata_key"])
                continue
            source_key = dg.AssetKey.from_user_string(source)
            input_name = next((n for n, i in ins.items() if i.key == source_key), None)
            if input_name is None:
                input_name = f"_env_upstream_{len(ins)}"
                ins[input_name] = dg.AssetIn(key=source_key)
            env_inputs[name] = input_name
        input_keys = {i.key for i in ins.values()}
        for source_key, _ in env_metadata.values():
            if source_key not in input_keys and source_key not in deps_keys:
                deps_keys.append(source_key)
        deps_keys = [k for k in deps_keys if k not in input_keys]
        config_schema = {
            name: dg.Field(dg.String, is_required=False, default_value=default) if default is not None
            else dg.Field(dg.String, is_required=True)
            for name, default in (self.env_from_config or {}).items()
        }
        success_keys = [dg.AssetKey.from_user_string(k) for k in self.on_success_asset_keys or []]

        partition_rows = self.partition_rows
        partitions_def = _partition_rows_def(partition_rows) if partition_rows else _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
            cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
            end_offset=self.partition_end_offset, timezone=self.partition_timezone,
        )

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        _freshness_policy_obj = (
            _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
            if self.freshness_max_lag_minutes is not None else None
        )

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = dg.BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        outs = {
            "result": dg.AssetOut(
                key=dg.AssetKey.from_user_string(self.asset_name),
                description=self.description or (f"Run shell: {static_cmd[:60]}..." if static_cmd else ("Run script" if static_script else "Run shell command from upstream asset")),
                is_required=False,
                freshness_policy=_freshness_policy_obj,
                owners=self.owners or None,
                tags=self.asset_tags or None,
                kinds=set(self.kinds) if self.kinds else None,
                automation_condition=self.automation_condition,
            ),
        }
        for i, key in enumerate(success_keys):
            outs[f"on_success_{i}"] = dg.AssetOut(
                key=key,
                description=f"Materialized when {self.asset_name} ran and succeeded.",
                is_required=False,
                owners=self.owners or None,
                tags=self.asset_tags or None,
                kinds=set(self.kinds) if self.kinds else None,
            )

        @dg.multi_asset(
            name=dg.AssetKey.from_user_string(self.asset_name).to_python_identifier(),
            outs=outs,
            ins=ins or None,
            config_schema=config_schema or None,
            group_name=self.group_name,
            deps=deps_keys + ([_depends_on_past_dep(dg.AssetKey.from_user_string(self.asset_name), partitions_def)] if self.depends_on_past else []),
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            retry_policy=_retry_policy,
            pool=self.pool,
            required_resource_keys={_resource_gate_key(self.resource_gate)} if (self.resource_gate and not dry_run) else None,
        )
        def _shell_asset(context: dg.AssetExecutionContext, **upstream_kwargs):
            gate_spec = self.resource_gate
            if not gate_spec or dry_run or _run_window_closed(
                _gate_time.time(), run_window, exclude_dates=self.run_window_exclude_dates,
                only_on=self.run_window_only_on, holidays=self.run_window_holidays,
                holiday_calendar=self.run_window_holiday_calendar,
            ):
                yield from _shell_asset_body(context, **upstream_kwargs)
                return
            with _resource_gate_hold(context, gate_spec):
                yield from _shell_asset_body(context, **upstream_kwargs)

        def _shell_asset_body(context: dg.AssetExecutionContext, **upstream_kwargs):
            if self.depends_on_past:
                _check_previous_partition(context, dg.AssetKey.from_user_string(self.asset_name), partitions_def)
            import json
            import os
            import subprocess
            import sys
            import threading
            import time

            if _run_window_closed(
                time.time(), run_window, exclude_dates=self.run_window_exclude_dates,
                only_on=self.run_window_only_on, holidays=self.run_window_holidays,
                holiday_calendar=self.run_window_holiday_calendar,
            ):
                context.log.info(
                    f"run_window={run_window!r} run_window_only_on={self.run_window_only_on!r}: outside the "
                    f"configured window -- skipping (not failing)."
                )
                if self.on_window_closed == "continue":
                    context.log.info("on_window_closed='continue': materializing with no work done, so downstream assets run.")
                    metadata = _window_closed_metadata(run_window, self.run_window_only_on)
                    if return_last_stdout_line:
                        yield dg.Output(None, metadata=metadata)
                    else:
                        yield dg.MaterializeResult(asset_key=asset_key, metadata=metadata)
                return

            upstream_cmd = upstream_kwargs.get("_command_upstream")
            script_body = static_script
            cmd = str(upstream_cmd) if upstream_cmd else static_cmd
            if not cmd and not script_body:
                raise dg.Failure(description="command_asset_key's upstream value was empty/falsy and no fallback `command` was set.")
            run_env_vars = dict(env_vars)
            if context.has_partition_key:
                if cmd:
                    cmd = cmd.replace("{partition_key}", context.partition_key)
                if script_body:
                    script_body = script_body.replace("{partition_key}", context.partition_key)
                if cwd:
                    cwd_resolved = cwd.replace("{partition_key}", context.partition_key)
                else:
                    cwd_resolved = cwd
            else:
                cwd_resolved = cwd
            if partition_rows:
                try:
                    row = _partition_row(partition_rows, context)
                    cmd, script_body, cwd_resolved, run_env_vars = _render_partition_row(
                        [cmd, script_body, cwd_resolved, dict(run_env_vars)], row,
                    )
                except ValueError as e:
                    raise dg.Failure(description=str(e)) from e
            if self.template_vars:
                tokens = _run_template_vars(context)
                cmd, script_body, cwd_resolved, run_env_vars = _render_run_template(
                    [cmd, script_body, cwd_resolved, dict(run_env_vars)], tokens,
                )
            if config_schema:
                launch_values = dict(context.op_execution_context.op_config or {})
                empty = [n for n, default in self.env_from_config.items() if default is None and not launch_values.get(n)]
                if empty:
                    raise dg.Failure(description=f"Required run config value(s) empty: {', '.join(empty)}.")
                run_env_vars.update(launch_values)
            for name, input_name in env_inputs.items():
                run_env_vars[name] = _env_text(upstream_kwargs[input_name])
            for name, (source_key, metadata_key) in ({} if dry_run else env_metadata).items():
                run_env_vars[name] = _env_text(_latest_metadata_value(context, source_key, metadata_key, name))
            run_as_user = self.run_as_user
            as_user = f" as user {run_as_user!r} (sudo -n -u)" if run_as_user else ""

            if dry_run:
                if script_body:
                    context.log.info(f"[dry_run] would run script{as_user} with interpreter={interpreter or '(default)'}:\n{script_body}")
                else:
                    context.log.info(f"[dry_run] would run{as_user}: $ {cmd}")
                metadata = {"dry_run": dg.MetadataValue.bool(True)}
                if return_last_stdout_line:
                    yield dg.Output(None, metadata=metadata)
                else:
                    yield dg.MaterializeResult(asset_key=asset_key, metadata=metadata)
                return

            merged_env = {**os.environ, **run_env_vars}
            sudo_path = None
            if run_as_user:
                import shutil as _shutil

                if os.name == "nt":
                    raise dg.Failure(description=(
                        f"run_as_user={run_as_user!r} is POSIX only (it runs the command through sudo); "
                        "it is not supported on Windows."
                    ))
                sudo_path = _shutil.which("sudo")
                if not sudo_path:
                    raise dg.Failure(description=f"run_as_user={run_as_user!r} needs sudo, which is not installed (not on PATH).")
            try:
                flavor, executable = _resolve_interpreter(interpreter)
            except _InterpreterNotFound as e:
                raise dg.Failure(description=f"Cannot run the command: {e}.") from e
            script_path = None
            if script_body:
                script_path = _write_script_file(flavor, script_body)
                if run_as_user:
                    os.chmod(script_path, 0o644)  # the other user must be able to read it
                print(f"$ {interpreter or flavor} <script {script_path}>{as_user}", flush=True)
            else:
                print(f"$ {cmd}{as_user}", flush=True)
            if script_path is None and not interpreter and os.name != "nt":
                # Unchanged default: executable="/bin/bash" (not the shell=True default of
                # /bin/sh, which on many Linux distros is dash and rejects bashisms like [[ ]] /
                # ${var:-default}) -- matches Airflow's BashOperator default executable.
                popen_args, popen_kwargs = cmd, {"shell": True, "executable": executable}
            else:
                popen_args, popen_kwargs = _build_interpreter_argv(flavor, executable, command=cmd, script_path=script_path), {}
            if run_as_user:
                try:
                    popen_args, popen_kwargs = _wrap_run_as_user(
                        popen_args, popen_kwargs, run_as_user, list(run_env_vars), sudo=sudo_path,
                    )
                except ValueError as e:
                    if script_path:
                        os.unlink(script_path)
                    raise dg.Failure(description=str(e)) from e
            try:
                proc = subprocess.Popen(
                    popen_args, cwd=cwd_resolved, env=merged_env,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    text=True, bufsize=1, encoding="utf-8", errors="replace", **popen_kwargs,
                )
            except OSError as e:
                if script_path:
                    os.unlink(script_path)
                raise dg.Failure(description=f"Could not start the command with interpreter {executable!r}: {e}") from e

            timed_out = {"flag": False}
            timer = None
            if timeout_seconds:
                def _kill():
                    timed_out["flag"] = True
                    _kill_process_tree(proc)
                timer = threading.Timer(timeout_seconds, _kill)
                timer.start()

            try:
                # Stream stdout/stderr through the parent process so the
                # ComputeLogManager captures them. Do NOT `capture_output=True` here
                # — that swallows the streams and starves the CLM.
                # stderr is read on its own thread: a command that writes more to stderr than the OS pipe
                # holds would otherwise block, and this step with it, while stdout is still open.
                stdout_lines = []
                stderr_lines = []

                def _read_stderr():
                    for err_line in proc.stderr or []:
                        stderr_lines.append(err_line)

                stderr_reader = threading.Thread(target=_read_stderr, daemon=True)
                stderr_reader.start()
                for line in proc.stdout or []:
                    sys.stdout.write(line)
                    sys.stdout.flush()
                    stdout_lines.append(line)
                stderr_reader.join()
                stderr_data = "".join(stderr_lines)
                if stderr_data:
                    sys.stderr.write(stderr_data)
                    sys.stderr.flush()
                proc.wait()
            finally:
                if timer:
                    timer.cancel()
                if script_path:
                    try:
                        os.unlink(script_path)
                    except OSError:
                        pass

            def _last_line_value():
                last_line = next((l.rstrip("\n") for l in reversed(stdout_lines) if l.strip()), None)
                if last_line is None:
                    return None
                if parse_json_output:
                    try:
                        return json.loads(last_line)
                    except (TypeError, ValueError):
                        pass
                return last_line

            def _failure_outcome(reason: str):
                """Fail the run, or (continue_on_failure) materialize with the failure recorded."""
                if not continue_on_failure:
                    raise dg.Failure(
                        description=reason,
                        metadata={
                            "exit_code": dg.MetadataValue.int(proc.returncode if proc.returncode is not None else -1),
                            "stderr": dg.MetadataValue.text(stderr_data[:2000]),
                        },
                    )
                context.log.warning(f"{reason} -- continue_on_failure=True, materializing anyway.")
                metadata = {
                    "exit_code": dg.MetadataValue.int(proc.returncode if proc.returncode is not None else -1),
                    "failed": dg.MetadataValue.bool(True),
                    "failure_reason": dg.MetadataValue.text(reason),
                    "dry_run": dg.MetadataValue.bool(False),
                    "stdout_preview": dg.MetadataValue.text("".join(stdout_lines)[:2000]),
                    "stderr": dg.MetadataValue.text(stderr_data[:2000]),
                }
                if return_last_stdout_line:
                    return dg.Output(_last_line_value(), metadata=metadata)
                return dg.MaterializeResult(asset_key=asset_key, metadata=metadata)

            if timed_out["flag"]:
                yield _failure_outcome(f"Shell command timed out after {timeout_seconds}s and was killed.")
                return
            if fail_on_output_pattern:
                import re as _re

                match = _re.search(fail_on_output_pattern, "".join(stdout_lines) + "\n" + stderr_data, _re.MULTILINE)
                if match:
                    yield _failure_outcome(
                        f"Output matched fail_on_output_pattern={fail_on_output_pattern!r} "
                        f"({match.group(0)[:200]!r}); exit code was {proc.returncode}."
                    )
                    return

            if skip_on_exit_code is not None and proc.returncode == skip_on_exit_code and self.on_skip_exit_code == "skip_downstream":
                context.log.info(
                    f"Exit code {proc.returncode} == skip_on_exit_code: on_skip_exit_code='skip_downstream', so the "
                    "asset is not materialized and the assets after it are skipped."
                )
                yield dg.AssetObservation(
                    asset_key=dg.AssetKey.from_user_string(self.asset_name),
                    partition=context.partition_key if context.has_partition_key else None,
                    metadata={
                        "exit_code": dg.MetadataValue.int(proc.returncode),
                        "skipped": dg.MetadataValue.bool(True),
                        "skip_reason": dg.MetadataValue.text("skip_on_exit_code"),
                        "stdout_preview": dg.MetadataValue.text("".join(stdout_lines)[:2000]),
                    },
                )
                return
            if skip_on_exit_code is not None and proc.returncode == skip_on_exit_code:
                metadata = {
                    "exit_code": dg.MetadataValue.int(proc.returncode),
                    "skipped": dg.MetadataValue.bool(True),
                    "dry_run": dg.MetadataValue.bool(False),
                    "stdout_preview": dg.MetadataValue.text("".join(stdout_lines)[:2000]),
                }
                if return_last_stdout_line:
                    yield dg.Output(_last_line_value(), metadata=metadata)
                else:
                    yield dg.MaterializeResult(asset_key=asset_key, metadata=metadata)
                return
            succeeded_on_pattern = False
            if proc.returncode != 0 and not (success_exit_codes and proc.returncode in success_exit_codes):
                if succeed_on_output_pattern:
                    import re as _re

                    match = _re.search(succeed_on_output_pattern, "".join(stdout_lines) + "\n" + stderr_data, _re.MULTILINE)
                    if match:
                        succeeded_on_pattern = True
                        context.log.info(
                            f"Exit code {proc.returncode}, but the output matched succeed_on_output_pattern="
                            f"{succeed_on_output_pattern!r} ({match.group(0)[:200]!r}) -- treated as success."
                        )
                if not succeeded_on_pattern:
                    yield _failure_outcome(f"Shell command exited {proc.returncode}")
                    return
            metadata = {
                "exit_code": dg.MetadataValue.int(proc.returncode),
                "dry_run": dg.MetadataValue.bool(False),
                "stdout_preview": dg.MetadataValue.text("".join(stdout_lines)[:2000]),
            }
            if succeeded_on_pattern:
                metadata["succeeded_on_output_pattern"] = dg.MetadataValue.bool(True)
            if run_as_user:
                metadata["run_as_user"] = dg.MetadataValue.text(run_as_user)
            if return_last_stdout_line:
                yield dg.Output(_last_line_value(), metadata=metadata)
            else:
                yield dg.MaterializeResult(asset_key=asset_key, metadata=metadata)
            for key in success_keys:
                yield dg.MaterializeResult(asset_key=key)

        defs_kwargs: Dict[str, Any] = {"assets": [_shell_asset]}
        if self.failure_check == "warn":
            defs_kwargs["asset_checks"] = [_tolerated_failure_check(dg.AssetKey.from_user_string(self.asset_name))]
        if self.cron_schedule:
            # `asset_name` may be slash-delimited (a hierarchical asset key, e.g. "sh/a") --
            # not a valid job/schedule name on its own, so the auto-derived default sanitizes
            # it the same way the op name above does. An explicit `schedule_job_name` is used
            # verbatim (the user's own responsibility to make it valid).
            _default_job_name = dg.AssetKey.from_user_string(self.asset_name).to_python_identifier()
            job = dg.define_asset_job(
                name=self.schedule_job_name or f"{_default_job_name}_job",
                selection=dg.AssetSelection.assets(asset_key, *success_keys),
            )
            schedule = dg.ScheduleDefinition(
                name=f"{self.schedule_job_name or _default_job_name}_schedule",
                cron_schedule=self.cron_schedule,
                job=job,
                default_status=(
                    dg.DefaultScheduleStatus.RUNNING
                    if self.schedule_default_status.upper() == "RUNNING"
                    else dg.DefaultScheduleStatus.STOPPED
                ),
            )
            defs_kwargs["jobs"] = [job]
            defs_kwargs["schedules"] = [schedule]
        return dg.Definitions(**defs_kwargs)

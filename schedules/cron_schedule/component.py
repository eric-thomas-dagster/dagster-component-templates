"""CronScheduleComponent.

Defines a `ScheduleDefinition` + an underlying job that materializes the
configured asset keys and/or runs the configured asset check keys whenever
the cron expression fires. Replaces the ad-hoc `dg launch --assets '*'`
pattern with a real Dagster schedule that shows up in the UI.

When time-based partition fields are supplied, the component switches
to `build_schedule_from_partitioned_job` so each tick auto-targets the
most-recent finished partition — `ScheduleDefinition` against a
partitioned job errors with "no partition key provided" on every tick.
"""
from datetime import datetime
from typing import Any, Dict, List, Optional

import dagster as dg
from dagster import (
    AssetCheckKey,
    AssetKey,
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    ScheduleDefinition,
    build_schedule_from_partitioned_job,
    define_asset_job,
)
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
    end_date=None,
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
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone, end_date=end_date)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone, end_date=end_date)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone, end_date=end_date)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone, end_date=end_date)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone, end=end_date)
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


def _decompose_cron_to_time_args(cron_expression: str, cadence: str) -> dict:
    """Decompose a cron expression into build_schedule_from_partitioned_job args.

    `build_schedule_from_partitioned_job` REJECTS the raw `cron_schedule` kwarg
    for time-partitioned jobs (Dagster raises "Cannot provide cron_schedule or
    execution_timezone to build_schedule_from_partitioned_job for a time-
    partitioned job"). It only accepts positional offset args — minute_of_hour,
    hour_of_day, day_of_week, day_of_month — which Dagster combines with the
    partitions_def cadence to compute the final cron.

    Extracts the fixed positions from the user's cron and returns them as
    a dict suitable for **-splat into the partitioned-job builder. Raises
    ValueError if the cron uses list / range / step values in a fixed field
    (only single integers supported for offset args).
    """
    parts = cron_expression.split()
    if len(parts) != 5:
        return {}
    minute, hour, dom, _mon, dow = parts

    def _as_int(field: str, name: str) -> Optional[int]:
        if field == "*" or field.startswith("*/"):
            return None
        if any(c in field for c in ",-/"):
            raise ValueError(
                f"cron field {name}={field!r} must be a single integer for "
                f"partitioned schedules — Dagster's partitioned-job builder "
                f"accepts one value per field, not lists / ranges / steps."
            )
        return int(field)

    kwargs: dict = {}
    m = _as_int(minute, "minute")
    h = _as_int(hour, "hour")
    if cadence == "hourly":
        if m is not None:
            kwargs["minute_of_hour"] = m
    elif cadence == "daily":
        if m is not None:
            kwargs["minute_of_hour"] = m
        if h is not None:
            kwargs["hour_of_day"] = h
    elif cadence == "weekly":
        if m is not None:
            kwargs["minute_of_hour"] = m
        if h is not None:
            kwargs["hour_of_day"] = h
        d = _as_int(dow, "day_of_week")
        if d is not None:
            kwargs["day_of_week"] = d
    elif cadence == "monthly":
        if m is not None:
            kwargs["minute_of_hour"] = m
        if h is not None:
            kwargs["hour_of_day"] = h
        d = _as_int(dom, "day_of_month")
        if d is not None:
            kwargs["day_of_month"] = d
    return kwargs


def _validate_cron_for_cadence(cron_expression: str, cadence: str) -> None:
    """Loosely validate a user-supplied cron against a partitions_def cadence.

    Strict equality is overkill — many cron values fire once per period.
    What we check is that the cron's tick-rate matches the partitions_def:
      hourly  → cron fires once/hour: minute fixed, hour wild
      daily   → cron fires once/day:  minute + hour both fixed
      weekly  → cron fires once/week: minute + hour fixed + day-of-week fixed
      monthly → cron fires once/month: minute + hour + day-of-month fixed

    Raises ValueError on mismatch so misconfigurations are loud, not silent.
    """
    parts = cron_expression.split()
    if len(parts) != 5:
        raise ValueError(
            f"cron_expression must have 5 fields (m h dom mon dow); got "
            f"{len(parts)}: {cron_expression!r}"
        )
    minute, hour, dom, _mon, dow = parts

    def _wild(field: str) -> bool:
        return field == "*" or field.startswith("*/")

    def _fixed(field: str) -> bool:
        return not _wild(field)

    if cadence == "hourly":
        if not (_fixed(minute) and _wild(hour)):
            raise ValueError(
                f"cron_expression {cron_expression!r} fires more (or less) than "
                f"once per hour but partitions_def is hourly. Expected "
                f"'M * * * *' shape."
            )
    elif cadence == "daily":
        # Restricted-day crons ('M H * * 1-5', 'M H 1,15 * *') are accepted: they fire at most
        # once per day, and each tick targets the partition window as of that tick.
        if not (_fixed(minute) and _fixed(hour)) or any(c in minute + hour for c in ",-/"):
            raise ValueError(
                f"cron_expression {cron_expression!r} doesn't fire at most once per day "
                f"but partitions_def is daily. Expected 'M H * * *' shape (day of month, month "
                f"and day of week may be restricted, e.g. 'M H * * 1-5')."
            )
    elif cadence == "weekly":
        if not (_fixed(minute) and _fixed(hour) and _wild(dom) and _fixed(dow)):
            raise ValueError(
                f"cron_expression {cron_expression!r} doesn't fire once per week "
                f"but partitions_def is weekly. Expected 'M H * * D' shape."
            )
    elif cadence == "monthly":
        if not (_fixed(minute) and _fixed(hour) and _fixed(dom) and _wild(dow)):
            raise ValueError(
                f"cron_expression {cron_expression!r} doesn't fire once per month "
                f"but partitions_def is monthly. Expected 'M H D * *' shape."
            )


def _parse_iso_datetime(value: str):
    """Parse an end_date field value. Accepts a bare date ('2026-06-01') or a full
    ISO datetime; a value with no timezone is assumed UTC, matching this component's
    other timezone-less string fields."""
    from datetime import datetime, timezone
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


# BEGIN calendar-condition helpers (inlined per component; kept identical in
# automation_condition_applicator -- see its tests/test_calendar_block_drift.py)
_CALENDAR_CONDITIONS = ("last_day_of_month", "last_business_day_of_month", "first_business_day_of_month")
_CALENDAR_WEEKDAYS = {"mon": 0, "tue": 1, "wed": 2, "thu": 3, "fri": 4, "sat": 5, "sun": 6}
_CALENDAR_WEEKDAY_FULL = {
    "monday": "mon", "tuesday": "tue", "wednesday": "wed", "thursday": "thu",
    "friday": "fri", "saturday": "sat", "sunday": "sun",
}
# Same calendar vocabulary as the run_window_only_on field of the run-window asset components
# (the original three *_of_month names stay accepted).
_CALENDAR_ALIASES = {
    "last_day_of_month": "month_end",
    "last_business_day_of_month": "last_business_day",
    "first_business_day_of_month": "first_business_day",
}
_CALENDAR_NAMED = frozenset(
    {"month_start", "month_end", "first_business_day", "last_business_day", "business_day",
     "weekend", "holiday"} | set(_CALENDAR_WEEKDAYS)
)
_CALENDAR_VOCABULARY = (
    "last_day_of_month, last_business_day_of_month, first_business_day_of_month, month_start, "
    "month_end, first_business_day, last_business_day, business_day, weekend, holiday, "
    "mon..sun (or monday..sunday), day_of_month:N (1..31, or -1..-31 from the month end; "
    "-1 = last day)"
)


def _normalize_calendar_condition(condition: str) -> str:
    key = condition.strip().lower()
    key = _CALENDAR_WEEKDAY_FULL.get(key, key)
    key = _CALENDAR_ALIASES.get(key, key)
    if key.startswith("day_of_month:"):
        key = "day_of_month:" + key.split(":", 1)[1].strip()
    return key


def _assert_valid_calendar_condition(condition: str) -> None:
    key = _normalize_calendar_condition(condition)
    if key in _CALENDAR_NAMED:
        return
    if key.startswith("day_of_month:"):
        try:
            n = int(key.split(":", 1)[1])
        except ValueError:
            n = 0
        if n != 0 and -31 <= n <= 31:
            return
        raise ValueError(
            f"calendar_condition={condition!r}: day_of_month:N needs N in 1..31 or -1..-31 "
            f"(-1 = last day of the month)."
        )
    raise ValueError(f"calendar_condition must be one of: {_CALENDAR_VOCABULARY}; got {condition!r}.")


def _load_holiday_calendar(name: str, years):
    """Build the holiday calendar named by holiday_calendar via the optional `holidays` package
    (imported lazily): an ISO country code with an optional subdivision ('US', 'DE-BY',
    'GB-ENG'; subdivision matched case-insensitively) or a financial market ('NYSE'). Raises
    ImportError if the package is missing, ValueError for an unknown code."""
    import holidays as _holidays_pkg

    code, _, subdiv = name.strip().partition("-")
    code, subdiv = code.strip().upper(), (subdiv.strip() or None)
    if code in _holidays_pkg.list_supported_financial():
        if subdiv:
            raise ValueError(f"holiday_calendar={name!r}: financial market calendars take no subdivision.")
        return _holidays_pkg.financial_holidays(code, years=years)
    countries = _holidays_pkg.list_supported_countries()
    if code not in countries:
        raise ValueError(
            f"holiday_calendar={name!r}: unknown country/market code {code!r} -- use an ISO "
            f"country code with an optional subdivision (e.g. 'US', 'DE-BY', 'GB-ENG') or a "
            f"financial market (e.g. 'NYSE')."
        )
    if subdiv:
        by_upper = {s.upper(): s for s in countries[code]}
        if subdiv.upper() not in by_upper:
            raise ValueError(
                f"holiday_calendar={name!r}: unknown subdivision {subdiv!r} for {code}; "
                f"known: {', '.join(countries[code])}."
            )
        subdiv = by_upper[subdiv.upper()]
    return _holidays_pkg.country_holidays(code, subdiv=subdiv, years=years)


def _holiday_set(day, holidays=None, holiday_calendar=None) -> set:
    """ISO date strings counted as holidays around `day` (its year, and the next or previous one
    near New Year): `holidays` plus the named calendar's dates. A calendar that fails at tick time (package missing, unknown code) is skipped and
    only the explicit dates are used -- never fails the tick."""
    result = {str(h).strip() for h in (holidays or [])}
    if holiday_calendar:
        try:
            from datetime import timedelta as _td
            cal = _load_holiday_calendar(holiday_calendar, sorted({(day + _td(days=n)).year for n in (-15, 0, 15)}))
            result.update(d.isoformat() for d in cal.keys())
        except Exception:
            pass
    return result


_MOVES = ("next", "previous")
_NOT_MOVABLE = ("first_business_day", "last_business_day", "business_day", "weekend", "holiday")


def _assert_valid_move(move, condition) -> None:
    """move_to_business_day: 'next' or 'previous', with a calendar_condition that names a day."""
    if move is None:
        return
    if move not in _MOVES:
        raise ValueError(f"move_to_business_day must be 'next' or 'previous'; got {move!r}.")
    if not condition:
        raise ValueError(
            "move_to_business_day needs calendar_condition to name the day that moves, e.g. 'day_of_month:15'."
        )
    if _normalize_calendar_condition(condition) in _NOT_MOVABLE:
        raise ValueError(
            f"move_to_business_day has no effect with calendar_condition={condition!r}: use it with "
            "'day_of_month:N', 'month_start', 'month_end' or a weekday ('mon'..'sun')."
        )


def _calendar_day_matches(condition: str, day, holiday_set=None, move=None) -> bool:
    """_calendar_condition_matches, with move_to_business_day: a matching day that is a weekend day
    or holiday counts on the next (or previous) business day instead."""
    if not move:
        return _calendar_condition_matches(condition, day, holiday_set)
    from datetime import timedelta as _td

    def _is_business(d) -> bool:
        return _calendar_condition_matches("business_day", d, holiday_set)

    if not _is_business(day):
        return False
    step, d = _td(days=-1 if move == "next" else 1), day
    for _ in range(31):  # this day, then the closed days right before (or after) it
        if _calendar_condition_matches(condition, d, holiday_set):
            return True
        d += step
        if _is_business(d):
            return False
    return False


def _calendar_condition_matches(condition: str, day, holiday_set=None) -> bool:
    """`day` is a datetime.date (the tick's own scheduled_execution_time date). 'business day' is
    Mon-Fri and, when holiday_set is non-empty (holidays / holiday_calendar), not a holiday;
    with no holidays it is plain Mon-Fri (weekday() < 5), exactly as before."""
    import calendar as _calendar_mod

    holiday_set = holiday_set or set()

    def _is_business(d) -> bool:
        return d.weekday() < 5 and d.isoformat() not in holiday_set

    key = _normalize_calendar_condition(condition)
    days_in_month = _calendar_mod.monthrange(day.year, day.month)[1]

    if key == "month_end":
        return day.day == days_in_month
    if key == "month_start":
        return day.day == 1
    if key == "last_business_day":
        for n in range(days_in_month, 0, -1):  # walk back from month-end past Sat/Sun/holidays
            if _is_business(day.replace(day=n)):
                return day.day == n
        return False
    if key == "first_business_day":
        for n in range(1, days_in_month + 1):  # walk forward from the 1st past Sat/Sun/holidays
            if _is_business(day.replace(day=n)):
                return day.day == n
        return False
    if key == "business_day":
        return _is_business(day)
    if key == "weekend":
        return day.weekday() >= 5
    if key == "holiday":
        return day.isoformat() in holiday_set
    if key in _CALENDAR_WEEKDAYS:
        return day.weekday() == _CALENDAR_WEEKDAYS[key]
    if key.startswith("day_of_month:"):
        n = int(key.split(":", 1)[1])
        return day.day == (n if n > 0 else days_in_month + 1 + n)

    raise ValueError(f"unknown calendar_condition: {condition!r}")  # unreachable -- validated at model-validation time
# END calendar-condition helpers


def _tick_time(sched_context):
    """The tick's own scheduled_execution_time (falls back to now, UTC, for a context built with
    none, e.g. a manual evaluation in a test)."""
    from datetime import timezone as _tz
    when = getattr(sched_context, "_scheduled_execution_time", None)
    if when is None:
        try:
            when = sched_context.scheduled_execution_time  # raises when none was set
        except Exception:  # noqa: BLE001
            when = None
    return when or datetime.now(_tz.utc)


def _last_partition_window_at(partitions_def, when):
    """(window, keys) of the last partition window as of `when` -- the tick's
    scheduled_execution_time, not the wall clock, so a late, caught-up or past tick gets its
    own partition. Newer Dagster reads the effective time from partition_loading_context (the
    same thing build_schedule_from_partitioned_job does); older Dagster takes current_time."""
    plc = getattr(dg, "partition_loading_context", None)
    if plc is not None:
        with plc(effective_dt=when):
            window = partitions_def.get_last_partition_window()
            keys = list(partitions_def.get_partition_keys_in_time_window(window)) if window else []
        return window, keys
    window = partitions_def.get_last_partition_window(current_time=when)
    keys = list(partitions_def.get_partition_keys_in_time_window(window)) if window else []
    return window, keys


_IF_RUNNING_MODES = ("allow", "skip", "queue")
IF_RUNNING_TAG_KEY = "if_running/job"


def _target_job_has_active_run(sched_context, job_name: str) -> bool:
    """if_running='skip': does `job_name` have a run that is queued or in progress? Fails open
    (False: launch) on an instance-query error, so an introspection problem never silently
    stops a schedule."""
    try:
        return bool(sched_context.instance.get_run_records(
            filters=dg.RunsFilter(
                job_name=job_name,
                statuses=[
                    dg.DagsterRunStatus.NOT_STARTED, dg.DagsterRunStatus.QUEUED,
                    dg.DagsterRunStatus.STARTING, dg.DagsterRunStatus.STARTED,
                ],
            ),
            limit=1,
        ))
    except Exception:  # noqa: BLE001
        return False


def _cron_restricts_days(cron_expression: str) -> bool:
    """True when a 5-field cron restricts the day of month, month or day of week (e.g.
    '0 2 * * 1-5', '0 2 1,15 * *'), i.e. it does not fire every day."""
    parts = (cron_expression or "").split()
    if len(parts) != 5:
        return False
    return any(f not in ("*", "*/1") for f in parts[2:5])


def _tick_skip_reason(sched_context, tick, *, end=None, start=None, only_on=None, skip_on=None, skip_first=False,
                      sched_name=None, cal=None, hol=None, hol_cal=None, move=None, if_running="allow",
                      job_name=None):
    """The per-tick gates shared by both execution functions; a SkipReason, or None to run."""
    if end and tick >= end:
        return dg.SkipReason(f"past end_date {end.isoformat()}")
    if start and tick < start:
        return dg.SkipReason(f"before start_date {start.isoformat()}")
    day = tick.date()
    if only_on and day.isoformat() not in only_on:
        return dg.SkipReason(f"{day.isoformat()} is not in only_on_dates")
    if skip_on and day.isoformat() in skip_on:
        return dg.SkipReason(f"{day.isoformat()} is in skip_dates")
    if skip_first and not _schedule_already_fired_before(sched_context, sched_name):
        return dg.SkipReason("skip_first_tick=true -- skipping this schedule's first-ever tick")
    if cal:
        hs = _holiday_set(day, hol, hol_cal) if (hol or hol_cal) else None
        if not _calendar_day_matches(cal, day, hs, move):
            moved = f" (moved to the {move} business day)" if move else ""
            return dg.SkipReason(f"calendar_condition={cal!r}{moved} doesn't match this tick's date")
    if if_running == "skip" and job_name and _target_job_has_active_run(sched_context, job_name):
        return dg.SkipReason(f"if_running=skip: job {job_name!r} already has a queued or in-progress run")
    return None


def _schedule_already_fired_before(sched_context, schedule_name: str) -> bool:
    """skip_first_tick: has this schedule EVER requested a run before -- Dagster's own
    'dagster/schedule_name' tag, queried via run history, not a fixed delay or a new state file.
    Fails open (treated as "yes, it has") on any instance-query error, so an introspection
    problem skips nothing rather than silently skipping every tick forever."""
    try:
        return bool(sched_context.instance.get_run_records(
            filters=dg.RunsFilter(tags={"dagster/schedule_name": schedule_name}), limit=1,
        ))
    except Exception:  # noqa: BLE001
        return True


def _build_once_sensor(schedule_name: str, job, default_status, tags, description=None, run_config=None):
    """cadence='once': a sensor with a persistent cursor flag -- fires a single
    RunRequest the first time it evaluates while RUNNING, then SkipReason forever
    after. Verified live: tick 1 returns a RunRequest and sets the cursor; tick 2+
    (even across a fresh SensorEvaluationContext given the same cursor) returns
    SkipReason. This mirrors Airflow's @once schedule -- a one-time trigger, not a
    recurring cadence -- so it builds a sensor, not a ScheduleDefinition."""
    import dagster as dg

    @dg.sensor(job=job, name=f"{schedule_name}_sensor", default_status=default_status, description=description)
    def _once_sensor(context: dg.SensorEvaluationContext):
        if context.cursor == "fired":
            return dg.SkipReason(
                "cadence='once': already fired its single run; this sensor never "
                "fires again (mirrors Airflow's @once schedule)."
            )
        context.update_cursor("fired")
        return dg.RunRequest(run_key=schedule_name, tags=tags or {}, run_config=run_config or {})

    return _once_sensor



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


class CronScheduleComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run an asset and/or asset check selection on a cron schedule.

    Two modes — both share the same field surface:
      1. Un-partitioned (default): `ScheduleDefinition(job=..., cron_schedule=...)`.
         `cron_expression` is required.
      2. Time-partitioned (opt-in via `partition_type`/`partition_dimensions`):
         `build_schedule_from_partitioned_job`. `cron_expression` becomes
         optional — Dagster infers cadence from the partitions_def. Each
         tick auto-targets the most-recent finished partition.
    """

    schedule_name: str = Field(description="Unique schedule name shown in the UI.")
    cron_expression: Optional[str] = Field(
        default=None,
        description=(
            "Cron expression (5 fields: m h dom mon dow). E.g. '0 9 * * *' "
            "= daily 09:00. REQUIRED when no partition fields are set; "
            "OPTIONAL in the partitioned-job path (cadence is inferred from "
            "the partitions_def). If supplied in the partitioned path, "
            "validated against the partitions_def cadence."
        ),
    )
    asset_keys: Optional[List[str]] = Field(
        default=None,
        description="Slash-separated asset keys to materialize on each tick. Set this, asset_check_keys, or both.",
    )
    asset_check_keys: Optional[List[str]] = Field(
        default=None,
        description=(
            "Asset check keys to run on each tick, as '<asset_key>:<check_name>' "
            "(asset key segments slash-separated, e.g. 'marts/orders:row_count_check'). "
            "Runs just the check -- via Dagster's real AssetSelection.checks(...), "
            "confirmed to execute with zero re-materialization of the parent asset "
            "-- for periodic re-validation without re-running the (possibly "
            "expensive) materialization. Combine with asset_keys to also "
            "materialize other assets in the same tick."
        ),
    )
    job_name: Optional[str] = Field(
        default=None,
        description=(
            "Name of the underlying job THIS component builds internally (defaults to "
            "'<schedule_name>_job'), over asset_keys/asset_check_keys. Mutually exclusive "
            "with existing_job_name -- set this only when this component is ALSO defining "
            "the job, not when it's referencing one defined elsewhere."
        ),
    )
    existing_job_name: Optional[str] = Field(
        default=None,
        description=(
            "Name of an EXISTING job defined by another component instance (e.g. asset_job) "
            "in the same code location, instead of this component building its own job. When "
            "set, no job is built here -- the bare name string is passed through to Dagster's "
            "own `ScheduleDefinition(job_name=...)` constructor kwarg, which Dagster resolves "
            "against the repository's actual job definitions at tick-evaluation time (confirmed "
            "live: ScheduleDefinition stores it as a by-name AutomationTarget and resolves it via "
            "`repository_def.get_job(job_name)`, not by re-defining a new job object here) -- so "
            "it correctly targets whatever job another component instance actually defined under "
            "that name, with zero name collision. Mutually exclusive with asset_keys, "
            "asset_check_keys, and job_name (those all build a NEW job; this targets one that "
            "already exists). Not supported with partition_type/partition_dimensions (the "
            "partitioned-job path needs this component's own partitions_def-aware job to resolve "
            "each tick's partition window) or cadence='once' (which builds its own one-shot job "
            "internally)."
        ),
    )
    execution_timezone: Optional[str] = Field(
        default=None,
        description=(
            "IANA timezone for cron evaluation, e.g. 'America/Los_Angeles'. "
            "Applied in the un-partitioned path (Dagster falls back to UTC "
            "when None). Silently IGNORED in the partitioned path — Dagster's "
            "build_schedule_from_partitioned_job forbids execution_timezone "
            "for time-partitioned jobs and uses the partitions_def's own "
            "timezone instead. Also accepts `timezone` as a config key (the cross-component "
            "name -- see FIELD_CONVENTIONS.md's 'Timezone fields' section): routed here when "
            "partition_type is unset, or to partition_timezone when it is set -- see that "
            "field's own description."
        ),
    )
    timezone: Optional[str] = Field(
        default=None,
        description=(
            "Cross-component config key (see FIELD_CONVENTIONS.md's 'Timezone fields' section) "
            "routed to execution_timezone or partition_timezone depending on partition_type -- "
            "never read directly (see those two fields' own descriptions and "
            "_route_timezone_alias). Declared as a real field (rather than a plain Field alias) "
            "because execution_timezone/partition_timezone are genuinely different fields used "
            "in different code paths, so a single AliasChoices would be ambiguous between them; "
            "this field exists only so Dagster's Resolver accepts the config key at all, so the "
            "routing validator below can then dispatch its value correctly."
        ),
    )
    default_status: str = Field(default="STOPPED", description="'RUNNING' (live) or 'STOPPED' (dormant; user must enable).")
    description: Optional[str] = Field(default=None, description="Schedule description, for someone browsing the catalog (mirrors a DAG's own description). Distinct from `tags`, which are RUN tags applied to runs this schedule creates, not catalog metadata on the schedule itself.")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Tags applied to runs created by this schedule.")

    cadence: str = Field(
        default="scheduled",
        description=(
            "'scheduled' (default): normal cron/partitioned schedule, as below. "
            "'once': fires a single run the first time this component's sensor "
            "evaluates while RUNNING, then never fires again. Builds a sensor "
            "instead of a schedule, so it's mutually exclusive with "
            "cron_expression, partition_type/partition_dimensions, end_date, and "
            "add_logical_date_tag (none of those apply to a one-shot trigger)."
        ),
    )
    end_date: Optional[str] = Field(
        default=None,
        description=(
            "ISO date or datetime (e.g. '2026-06-01'; a value with no timezone "
            "is assumed UTC) after which this schedule stops firing. "
            "Un-partitioned: each tick is skipped once scheduled_execution_time "
            "reaches this date. Partitioned: ALSO passed to the partitions_def's "
            "own end_date (no partition past it is ever offered), in addition to "
            "the same tick-level skip. Only valid with cadence='scheduled'; "
            "requires cron_expression to be set explicitly even in the "
            "partitioned path (the auto-inferred-cadence cron used when "
            "end_date/add_logical_date_tag are both unset doesn't apply here)."
        ),
    )
    add_logical_date_tag: bool = Field(
        default=False,
        description=(
            "If true, tags each run with 'logical_date', the timestamp "
            "that identifies the run. Partitioned: the partition window's "
            "start. Un-partitioned: the scheduled trigger time. Only "
            "valid with cadence='scheduled'; requires cron_expression in "
            "the partitioned path (see end_date)."
        ),
    )
    add_interval_tags: bool = Field(
        default=False,
        description=(
            "If true, also tags each run with 'data_interval_start' / "
            "'data_interval_end' (ISO8601) -- the window of data this run "
            "covers, for pipelines that process 'the interval that just "
            "ended' rather than a single point in time. Only meaningful for "
            "a partitioned schedule (the un-partitioned path has no interval "
            "concept -- a plain cron tick is a single trigger instant, not a "
            "window); requires partition_type/partition_dimensions to be set, "
            "and (like add_logical_date_tag) requires cron_expression "
            "explicitly in that path."
        ),
    )
    skip_first_tick: bool = Field(
        default=False,
        description=(
            "If true, the first tick this schedule ever fires for is skipped instead of launching a "
            "run -- avoids a long/expensive run firing immediately right after a fresh deploy, for a "
            "schedule whose cadence (e.g. weekly) means that first tick often lands soon after "
            "activation. Detected by querying run history for any PRIOR run tagged with this "
            "schedule's name (Dagster's own 'dagster/schedule_name' tag) -- not a fixed delay, so it "
            "correctly skips exactly once per activation (including after a daemon restart) and never "
            "skips again once a run has actually been requested."
        ),
    )

    calendar_condition: Optional[str] = Field(
        default=None,
        description=(
            "'last_day_of_month' | 'last_business_day_of_month' | 'first_business_day_of_month', "
            "or the run_window calendar vocabulary: 'month_start', 'month_end', "
            "'first_business_day', 'last_business_day', 'business_day', 'weekend', 'holiday', a "
            "weekday 'mon'..'sun', or 'day_of_month:N' (1..31, or -1..-31 from the month end). "
            "When set, each tick is ADDITIONALLY gated by this calendar check (on the tick's own "
            "scheduled_execution_time date, in execution_timezone) on top of cron_expression -- cron "
            "alone can't express 'the actual last day of the month' (28-31, varies) or a business-day "
            "boundary. Typical use: set cron_expression to fire on every CANDIDATE day near the "
            "boundary (e.g. '0 23 28-31 * *' for last_day_of_month, '0 9 1-3 * *' for "
            "first_business_day_of_month) and this filters every other candidate tick down to a "
            "SkipReason, leaving exactly the one true match. 'business day' means Mon-Fri, minus any "
            "dates in holidays / holiday_calendar when set (then widen the candidate cron, e.g. "
            "26-31 or 1-5). Only valid with cadence='scheduled'; requires "
            "cron_expression explicitly in the partitioned path (see end_date)."
        ),
    )
    move_to_business_day: Optional[str] = Field(
        default=None,
        description=(
            "'next' or 'previous': when the day named by calendar_condition ('day_of_month:N', "
            "'month_start', 'month_end' or a weekday) is a weekend day or holiday, run on the next "
            "(or previous) business day instead. Unset (default): run on the named day, whatever it "
            "is. The cron must also fire on the days it can move to, so use every day, e.g. "
            "cron_expression '0 2 * * *' with calendar_condition 'day_of_month:15'."
        ),
    )
    holidays: Optional[List[str]] = Field(
        default=None,
        description=(
            "Holiday dates (ISO 'YYYY-MM-DD'). Together with holiday_calendar's dates they make "
            "calendar_condition's business-day rules (last_business_day_of_month, "
            "first_business_day_of_month, business_day) skip holidays, and are what "
            "calendar_condition 'holiday' matches. Requires calendar_condition. With holidays "
            "the candidate cron must be WIDER, since the true business day can move further "
            "from the month boundary: e.g. '0 23 26-31 * *' for last_business_day_of_month, "
            "'0 9 1-5 * *' for first_business_day_of_month. Unset (and no holiday_calendar) -> "
            "business day = Mon-Fri, as before."
        ),
    )
    holiday_calendar: Optional[str] = Field(
        default=None,
        description=(
            "Public-holiday calendar by name, from the optional `holidays` package (pip install "
            "holidays): an ISO country code with an optional subdivision ('US', 'DE-BY', "
            "'GB-ENG') or a financial market ('NYSE'). Its dates are added to `holidays`. "
            "Requires calendar_condition. Checked when the component loads (clear error if the "
            "package is missing or the code is unknown); if it fails at tick time, only "
            "`holidays` is used."
        ),
    )
    start_date: Optional[str] = Field(
        default=None,
        description=(
            "ISO date or datetime (e.g. '2026-03-01'; no timezone = UTC) before which this "
            "schedule does not fire: each tick whose scheduled_execution_time is earlier is "
            "skipped. Does not change partition_start. "
            "Only valid with cadence='scheduled'."
        ),
    )
    only_on_dates: Optional[List[str]] = Field(
        default=None,
        description=(
            "Run only on these dates (ISO 'YYYY-MM-DD'): a tick whose date (the tick's own "
            "scheduled_execution_time, in execution_timezone) is not listed is skipped. For a "
            "named calendar of run dates. Combines "
            "with calendar_condition (both must match) and with the cron, which must still fire "
            "on those days. Only valid with cadence='scheduled'."
        ),
    )
    skip_dates: Optional[List[str]] = Field(
        default=None,
        description=(
            "Never run on these dates (ISO 'YYYY-MM-DD'): a tick whose date (the tick's own "
            "scheduled_execution_time, in execution_timezone) is listed is skipped. The opposite of "
            "only_on_dates; combines with it, with calendar_condition and with the cron. Only valid "
            "with cadence='scheduled'."
        ),
    )
    if_running: str = Field(
        default="allow",
        description=(
            "What a tick does when the target job already has a run queued or in progress: "
            "'allow' (default, today's behaviour: launch anyway), 'skip' (skip the tick, looked "
            "up in run history by job name), or 'queue' (launch, tagged "
            f"'{IF_RUNNING_TAG_KEY}: <job name>', so an instance run-queue limit on that tag "
            "runs one at a time: run_queue.tag_concurrency_limits: [{key: "
            f"'{IF_RUNNING_TAG_KEY}', value: {{applyLimitPerUniqueValue: true}}, limit: 1}}] in "
            "dagster.yaml; a component cannot set that instance setting)."
        ),
    )
    run_config: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Dagster run config passed with every run this schedule (or the cadence='once' "
            "sensor) requests, e.g. {ops: {my_asset: {config: {mode: full}}}} or "
            "{resources: {...}}. In the partitioned path, setting this requires cron_expression "
            "(the run config rides on a per-tick execution function, like end_date)."
        ),
    )

    partition_type: Optional[str] = Field(
        default=None,
        description=(
            "Partition type: 'daily', 'weekly', 'monthly', 'hourly', "
            "'static', 'multi', 'dynamic', or None for unpartitioned. "
            "Note: only time-based types ('daily'/'weekly'/'monthly'/"
            "'hourly') work with this schedule's partitioned-job path — "
            "'static' / 'dynamic' raise ValueError."
        ),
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
        description="IANA timezone for the underlying Daily/Weekly/Monthly/Hourly/cron partitions definition "
        "(defaults to UTC when unset, matching Dagster's own default). Also accepts `timezone` as a config "
        "key when partition_type is set (routed to execution_timezone instead when it is unset) -- see that "
        "field's own description.",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start in ISO format (e.g. '2024-01-01' or '2024-01-01-00:00' for hourly). Required for time-based types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning. Only used if you also set partition_type='multi' (and even then the schedule rejects pure static — see partition_type).",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'). NOTE: the schedule rejects dynamic-only partitions.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )

    @model_validator(mode="before")
    @classmethod
    def _route_timezone_alias(cls, data):
        """`timezone` (the cross-component config name -- see FIELD_CONVENTIONS.md's 'Timezone
        fields' section) isn't a single field here: execution_timezone (un-partitioned path) and
        partition_timezone (partitioned path) are genuinely different fields used in different
        code paths (execution_timezone is silently IGNORED once partition_type is set). A plain
        AliasChoices would be ambiguous between the two, so this routes a bare `timezone` input
        to whichever one actually applies, based on partition_type, instead -- consuming it out
        of `data` entirely, so the real `timezone` field (declared only so Dagster's Resolver
        accepts the key at all -- an undeclared key is rejected as extra_forbidden by the
        Resolver's own type-derived shadow model before this validator would ever run) is left
        at its None default."""
        if not isinstance(data, dict) or "timezone" not in data:
            return data
        data = dict(data)
        tz = data.pop("timezone")
        target = "partition_timezone" if data.get("partition_type") else "execution_timezone"
        existing = data.get(target)
        if existing is not None and existing != tz:
            raise ValueError(
                f"cron_schedule: `timezone` ({tz!r}) conflicts with an explicitly-set `{target}` "
                f"({existing!r}) -- `timezone` routes to `{target}` here (based on whether "
                f"partition_type is set); set only one of the two."
            )
        data[target] = tz
        return data

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('only_on_dates', 'skip_dates'), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="after")
    def _validate_cadence(self):
        if self.cadence not in ("scheduled", "once"):
            raise ValueError(f"cadence must be 'scheduled' or 'once', got {self.cadence!r}.")
        if self.cadence == "once":
            if self.cron_expression:
                raise ValueError("cadence='once' fires via a one-time sensor, not a cron tick -- unset cron_expression.")
            if self.partition_type or self.partition_dimensions:
                raise ValueError("cadence='once' fires a single ad hoc run with no partition key -- unset partition_type/partition_dimensions.")
            if self.end_date:
                raise ValueError("cadence='once' has no recurring ticks to stop -- unset end_date.")
            if self.add_logical_date_tag:
                raise ValueError("cadence='once' has no scheduled trigger time or partition window to tag -- unset add_logical_date_tag.")
            if self.add_interval_tags:
                raise ValueError("cadence='once' has no interval to tag -- unset add_interval_tags.")
            if self.skip_first_tick:
                raise ValueError("cadence='once' has only one tick, ever -- skip_first_tick would skip it entirely. Unset skip_first_tick.")
            if self.calendar_condition:
                raise ValueError("cadence='once' has no recurring calendar to gate -- unset calendar_condition.")
            if self.start_date or self.only_on_dates or self.skip_dates:
                raise ValueError("cadence='once' has no recurring ticks to gate -- unset start_date/only_on_dates/skip_dates.")
            if self.if_running != "allow":
                raise ValueError("cadence='once' fires a single run -- unset if_running.")
        if self.if_running not in _IF_RUNNING_MODES:
            raise ValueError(f"if_running must be one of {', '.join(_IF_RUNNING_MODES)}; got {self.if_running!r}.")
        if self.start_date:
            try:
                _parse_iso_datetime(self.start_date)
            except ValueError:
                raise ValueError(f"start_date: {self.start_date!r} is not an ISO date or datetime.")
        for field in ("only_on_dates", "skip_dates"):
            for d in getattr(self, field) or []:
                try:
                    datetime.strptime(str(d).strip(), "%Y-%m-%d")
                except ValueError:
                    raise ValueError(f"{field}: {d!r} is not an ISO 'YYYY-MM-DD' date.")
        if self.add_interval_tags and not (self.partition_type or self.partition_dimensions):
            raise ValueError("add_interval_tags requires partition_type/partition_dimensions -- the un-partitioned path has no interval, only a single trigger instant.")
        if self.calendar_condition:
            _assert_valid_calendar_condition(self.calendar_condition)
        _assert_valid_move(self.move_to_business_day, self.calendar_condition)
        if (self.holidays or self.holiday_calendar) and not self.calendar_condition:
            raise ValueError(
                "holidays / holiday_calendar only affect calendar_condition -- set calendar_condition "
                "(e.g. 'business_day' to skip holidays, or 'last_business_day_of_month')."
            )
        for h in self.holidays or []:
            try:
                datetime.strptime(str(h).strip(), "%Y-%m-%d")
            except ValueError:
                raise ValueError(f"holidays: {h!r} is not an ISO 'YYYY-MM-DD' date.")
        if self.holiday_calendar:
            try:
                _load_holiday_calendar(self.holiday_calendar, [datetime.now().year])
            except ImportError:
                raise ValueError(
                    f"holiday_calendar={self.holiday_calendar!r} needs the optional `holidays` "
                    f"package: pip install holidays (or list the dates in `holidays` instead)."
                )
        if (
            self.calendar_condition
            and _normalize_calendar_condition(self.calendar_condition) == "holiday"
            and not (self.holidays or self.holiday_calendar)
        ):
            raise ValueError("calendar_condition='holiday' needs holidays and/or holiday_calendar.")
        if self.existing_job_name:
            if self.asset_keys or self.asset_check_keys:
                raise ValueError(
                    "existing_job_name references a job defined elsewhere by name -- unset "
                    "asset_keys/asset_check_keys (this component then builds no job of its own)."
                )
            if self.job_name:
                raise ValueError(
                    "existing_job_name and job_name are mutually exclusive -- job_name names a "
                    "NEW job this component builds internally; existing_job_name instead "
                    "references one already defined by another component instance (e.g. "
                    "asset_job) by its own name string. Set only one."
                )
            if self.cadence == "once":
                raise ValueError(
                    "cadence='once' builds its own one-shot job internally -- it can't target "
                    "an externally-defined job by name. Unset existing_job_name or use "
                    "cadence='scheduled'."
                )
            if self.partition_type or self.partition_dimensions:
                raise ValueError(
                    "existing_job_name isn't supported with partition_type/partition_dimensions "
                    "-- the partitioned-job path needs this component's OWN partitions_def-aware "
                    "job (to resolve each tick's partition window), which an externally-defined "
                    "job can't supply. Unset partition_type/partition_dimensions, or build the "
                    "job elsewhere with its own partitions_def and reference it via a plain "
                    "(un-partitioned) schedule instead."
                )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Cron Schedule', editable=True)

    @staticmethod
    def _parse_check_key(raw: str) -> AssetCheckKey:
        """Parse '<asset_key>:<check_name>' (asset key segments slash-separated)
        into a real AssetCheckKey. Splits on the LAST colon so a check name
        can't accidentally swallow part of the asset key."""
        asset_part, sep, check_name = raw.rpartition(":")
        if not sep or not asset_part or not check_name:
            raise ValueError(
                f"asset_check_keys entry {raw!r} must be '<asset_key>:<check_name>', "
                f"e.g. 'marts/orders:row_count_check'."
            )
        return AssetCheckKey(AssetKey.from_user_string(asset_part), check_name)

    def _build_selection(self, targets: List[AssetKey]) -> AssetSelection:
        """Union of the asset selection and the check selection -- confirmed
        via dg.AssetSelection.checks(...) that a check-only selection runs
        just the check, with zero re-materialization of its parent asset."""
        # required_multi_asset_neighbors(): a multi-asset that can't be subset (e.g. context_engineering_pipeline
        # with per_step_ops builds its step assets together) must be selected whole, or Dagster refuses to
        # build the job. Adds nothing for ordinary assets, so selections that worked before are unchanged.
        selection = AssetSelection.assets(*targets).required_multi_asset_neighbors() if targets else None
        if self.asset_check_keys:
            check_keys = [self._parse_check_key(k) for k in self.asset_check_keys]
            check_selection = AssetSelection.checks(*check_keys)
            selection = check_selection if selection is None else selection | check_selection
        if selection is None:
            raise ValueError("Set at least one of asset_keys or asset_check_keys.")
        return selection

    def build_defs(self, context: dg.ComponentLoadContext) -> Definitions:
        if self.existing_job_name:
            # Referencing a job defined elsewhere by name -- this component builds no job
            # of its own, so there's no asset/check selection to assemble here.
            targets: List[AssetKey] = []
            selection = None
        else:
            targets = [AssetKey.from_user_string(k) for k in (self.asset_keys or [])]
            selection = self._build_selection(targets)
        _job_name = self.job_name or f"{self.schedule_name}_job"
        _default_status = (
            DefaultScheduleStatus.RUNNING
            if self.default_status.upper() == "RUNNING"
            else DefaultScheduleStatus.STOPPED
        )

        if self.cadence == "once":
            job = define_asset_job(name=_job_name, selection=selection)
            _default_sensor_status = (
                dg.DefaultSensorStatus.RUNNING
                if self.default_status.upper() == "RUNNING"
                else dg.DefaultSensorStatus.STOPPED
            )
            sensor = _build_once_sensor(self.schedule_name, job, _default_sensor_status, self.tags, description=self.description, run_config=self.run_config)
            return Definitions(sensors=[sensor], jobs=[job])

        _end_dt = _parse_iso_datetime(self.end_date) if self.end_date else None
        _start_dt = _parse_iso_datetime(self.start_date) if self.start_date else None
        _only_on = frozenset(str(d).strip() for d in self.only_on_dates) if self.only_on_dates else None
        _skip_on = frozenset(str(d).strip() for d in self.skip_dates) if self.skip_dates else None
        _target_job = self.existing_job_name or _job_name
        _tags_eff = dict(self.tags) if isinstance(self.tags, dict) else (self.tags or {})
        if self.if_running == "queue" and isinstance(_tags_eff, dict):
            _tags_eff[IF_RUNNING_TAG_KEY] = _target_job
        _gates = dict(
            end=_end_dt, start=_start_dt, only_on=_only_on, skip_on=_skip_on, skip_first=self.skip_first_tick,
            sched_name=self.schedule_name, cal=self.calendar_condition, hol=self.holidays,
            hol_cal=self.holiday_calendar, move=self.move_to_business_day, if_running=self.if_running, job_name=_target_job,
        )
        _advanced = bool(
            _end_dt or _start_dt or _only_on or _skip_on or self.add_logical_date_tag or self.add_interval_tags
            or self.skip_first_tick or self.calendar_condition or self.if_running == "skip"
        )

        _is_partitioned = bool(self.partition_type or self.partition_dimensions)

        if _is_partitioned:
            # build_schedule_from_partitioned_job is for time-based
            # partitions only. Surface static/dynamic loudly instead of
            # building a schedule that errors at tick time.
            if self.partition_type in ("static", "dynamic"):
                raise ValueError(
                    f"partition_type={self.partition_type!r} is not supported "
                    f"by CronScheduleComponent — build_schedule_from_partitioned_job "
                    f"requires a time-based partitions_def "
                    f"(daily/weekly/monthly/hourly). For static/dynamic "
                    f"partitions, use the un-partitioned schedule path and "
                    f"select specific partition keys downstream."
                )

            partitions_def = _build_partitions_def(
                self.partition_type,
                self.partition_start,
                self.partition_values,
                self.dynamic_partition_name,
                self.partition_dimensions,

    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
    end_date=self.end_date,
)

            # Validate user-supplied cron against the partitions_def cadence.
            # Inferred from partition_type (multi-dimension cadence is the
            # cadence of the time axis if present; otherwise skip the check).
            _cadence = self.partition_type if self.partition_type in (
                "hourly", "daily", "weekly", "monthly", "cron"
            ) else None
            if _cadence is None and self.partition_dimensions:
                _time_axes = [
                    d.get("type") for d in self.partition_dimensions
                    if d.get("type") in ("hourly", "daily", "weekly", "monthly", "cron")
                ]
                _cadence = _time_axes[0] if _time_axes else None

            # A cron-type partition axis's own cadence can't be decomposed into
            # build_schedule_from_partitioned_job's minute_of_hour/hour_of_day offset kwargs
            # below -- Dagster's own TimeWindowPartitionsDefinition.get_cron_schedule() only
            # recognizes basic hourly/daily/weekly/monthly cron shapes via its schedule_type
            # property (confirmed by reading that property's real regexes); a restricted cron
            # like '0 0 * * 1-5' (weekdays only) has schedule_type=None, so get_cron_schedule()
            # raises the moment any offset arg is passed. Before this fix, _cadence was always
            # None for partition_type='cron' (it wasn't in the recognized-cadence tuple above),
            # so the `if self.cron_expression and _cadence:` guard below never even fired --
            # cron_expression was silently DROPPED, and the schedule ticked at the
            # partitions_def's own native cadence (e.g. midnight) instead of the user's
            # configured time: a real, reported bug. Now that _cadence can be 'cron', route
            # this combination through the same _advanced ScheduleDefinition+execution_fn path
            # already built for end_date/calendar_condition/etc instead of the decomposition
            # path below: it uses cron_expression directly via ScheduleDefinition(cron_schedule=...),
            # no decomposition, no rejection risk.
            if _cadence == "cron" and self.cron_expression:
                _advanced = True
            if _cadence == "daily" and self.cron_expression and _cron_restricts_days(self.cron_expression):
                # 'M H * * 1-5' etc.: build_schedule_from_partitioned_job's offset args can't
                # express restricted days, so use the cron directly; each tick targets the
                # partition window as of that tick (partition_end_offset: 1 -> the tick's own day).
                _advanced = True
            if self.run_config:
                # build_schedule_from_partitioned_job has no run_config hook -- use the
                # execution_fn path, whose RunRequest carries it.
                _advanced = True

            if self.cron_expression and _cadence and not self.calendar_condition:
                # calendar_condition's whole point is a cron that fires on SEVERAL candidate days
                # per period (e.g. '1-3' for first_business_day_of_month, '28-31' for
                # last_day_of_month) -- the "fires exactly once per period" check below would
                # always reject that on purpose; calendar_condition's own per-tick gate (see
                # _execution_fn below) is what narrows candidates down to the one true match.
                _validate_cron_for_cadence(self.cron_expression, _cadence)

            job = define_asset_job(
                name=_job_name,
                selection=selection,
                partitions_def=partitions_def,
            )

            if _advanced:
                # end_date / add_logical_date_tag need a per-tick execution_fn
                # (to skip past end_date, and/or to tag the resolved window's
                # start) -- build_schedule_from_partitioned_job below has
                # neither hook, so this path resolves the partition window
                # itself instead, verified live via ScheduleDefinition's own
                # execution_fn + evaluate_tick against a real partitioned job.
                if not self.cron_expression:
                    raise ValueError(
                        "cron_expression is required when using end_date/start_date/only_on_dates/skip_dates/"
                        "add_logical_date_tag/skip_first_tick/calendar_condition/run_config/"
                        "if_running=skip with a partitioned schedule -- the "
                        "auto-inferred-cadence cron used when none of those is set doesn't apply "
                        "to this manually-built path."
                    )
                _pd, _tag, _interval_tag, _tags = partitions_def, self.add_logical_date_tag, self.add_interval_tags, _tags_eff
                _rc = self.run_config

                def _execution_fn(sched_context, _pd=_pd, _tag=_tag, _interval_tag=_interval_tag, _tags=_tags, _rc=_rc, _gates=_gates):
                    tick = _tick_time(sched_context)
                    skip = _tick_skip_reason(sched_context, tick, **_gates)
                    if skip is not None:
                        return skip
                    # The partition as of the tick, not the wall clock (a late, caught-up or
                    # past tick gets its own partition).
                    window, keys = _last_partition_window_at(_pd, tick)
                    if window is None:
                        return dg.SkipReason("no completed partition yet")
                    if not keys:
                        return dg.SkipReason("no partition keys in the most recent completed window")
                    merged_tags = dict(_tags or {})
                    if _tag:
                        merged_tags["logical_date"] = window.start.isoformat()
                    if _interval_tag:
                        merged_tags["data_interval_start"] = window.start.isoformat()
                        merged_tags["data_interval_end"] = window.end.isoformat()
                    return dg.RunRequest(partition_key=keys[-1], tags=merged_tags, run_config=_rc or {})

                sched = ScheduleDefinition(
                    name=self.schedule_name,
                    cron_schedule=self.cron_expression,
                    job=job,
                    execution_timezone=self.execution_timezone or "UTC",
                    execution_fn=_execution_fn,
                    default_status=_default_status,
                    description=self.description,
                )
            else:
                # build_schedule_from_partitioned_job REJECTS a raw cron_schedule
                # kwarg for time-partitioned jobs — it only accepts positional
                # offset args (minute_of_hour / hour_of_day / day_of_week /
                # day_of_month), which Dagster combines with the partitions_def
                # cadence to compute the final cron. Decompose the user's cron
                # into those positional args when supplied.
                _time_kwargs: dict = {}
                if self.cron_expression and _cadence:
                    _time_kwargs = _decompose_cron_to_time_args(self.cron_expression, _cadence)

                sched = build_schedule_from_partitioned_job(
                    job=job,
                    name=self.schedule_name,
                    default_status=_default_status,
                    tags=_tags_eff,
                    description=self.description,
                    **_time_kwargs,
                )
        else:
            if not self.cron_expression:
                raise ValueError(
                    "cron_expression is required when no partition fields are set."
                )
            if self.existing_job_name:
                # By-name reference to a job defined elsewhere (e.g. by an asset_job
                # component instance) -- pass the bare name through to Dagster's own
                # ScheduleDefinition(job_name=...) resolution instead of building a job here.
                job = None
                _job_kwarg: Dict[str, Any] = {"job_name": self.existing_job_name}
            else:
                job = define_asset_job(
                    name=_job_name,
                    selection=selection,
                )
                _job_kwarg = {"job": job}
            if _advanced:
                _tag, _tags, _rc = self.add_logical_date_tag, _tags_eff, self.run_config

                def _execution_fn(sched_context, _tag=_tag, _tags=_tags, _rc=_rc, _gates=_gates):
                    tick = _tick_time(sched_context)
                    skip = _tick_skip_reason(sched_context, tick, **_gates)
                    if skip is not None:
                        return skip
                    merged_tags = dict(_tags or {})
                    if _tag:
                        merged_tags["logical_date"] = tick.isoformat()
                    return dg.RunRequest(tags=merged_tags, run_config=_rc or {})

                sched = ScheduleDefinition(
                    name=self.schedule_name,
                    cron_schedule=self.cron_expression,
                    **_job_kwarg,
                    execution_timezone=self.execution_timezone or "UTC",
                    execution_fn=_execution_fn,
                    default_status=_default_status,
                    description=self.description,
                )
            else:
                sched = ScheduleDefinition(
                    name=self.schedule_name,
                    cron_schedule=self.cron_expression,
                    **_job_kwarg,
                    execution_timezone=self.execution_timezone or "UTC",
                    default_status=_default_status,
                    tags=_tags_eff,
                    description=self.description,
                    **({"run_config": self.run_config} if self.run_config else {}),
                )
        return Definitions(schedules=[sched], jobs=([job] if job is not None else []))

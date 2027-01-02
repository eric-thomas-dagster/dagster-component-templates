"""TaskChainAssetComponent.

Run an ORDERED list of heterogeneous steps (shell `command`, `sql`, `python` callable, `email`, or
`sap_job`) as a
single Dagster asset -- what a job scheduler like RunMyJobs/AutoSys/Control-M calls "one job with
multiple sequential steps." Each step runs in order; the first step to fail stops the chain (its
own `success_exit_codes`/`skip_on_exit_code` can still count a nonzero shell exit as success,
same contract as `shell_command_asset`'s own fields). Per step, `timeout_seconds`, `retries` and
`continue_on_failure` override that: a step can time out on its own, be retried on its own, or
fail without stopping the chain.

Step-dispatch pattern (keyed-dict-by-type) and `steps:` field mirror
`context_engineering_pipeline`'s own `steps:`/`_FRAME_OPS`, scaled down to this component's own
step types instead of that pipeline's dataframe-transform ops.

No inline `schedule:` block -- this repo's own convention is "schedules are their own component
type, pointed at asset_keys" (see `schedules/cron_schedule`), not config embedded on the asset
itself. Pair this component with a `CronScheduleComponent` instance naming this asset's key.

`run_window` (skip cleanly, not fail, outside a configured time window) reuses
`sensors/event_automation`'s own `business_hours_only` parser verbatim (same `"HH:MM-HH:MM tz
[days]"` format, same fail-open-on-malformed-input behavior) and the clean-skip mechanism
`assets/infrastructure/conditional_asset` already proved real: a `@dg.multi_asset` with exactly
one `AssetOut(is_required=False)`, where the skip path logs and returns with no `yield` at all --
the run still succeeds, the asset simply isn't materialized that tick, and real downstream
dependents skip too (not fail). A plain single-output `@dg.asset` has no equivalent clean-skip.
"""
import importlib
import json
import os
import subprocess
import sys
import time as _time_module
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


def _build_partitions_def(
    partition_type, partition_start, partition_values, dynamic_partition_name, partition_dimensions,
    cron_schedule=None, cron_fmt="%Y-%m-%d", end_offset=0, timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields (same shape as
    shell_command_asset/python_callable_asset's own copy of this helper)."""
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    if partition_dimensions and partition_type:
        raise ValueError("Set either partition_type (flat-fields shape) or partition_dimensions (multi-axis shape), not both.")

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
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01').")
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
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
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


def _resolve_callable(callable_path: str):
    if ":" not in callable_path:
        raise ValueError(f"callable_path must be 'module.path:function_name', got {callable_path!r}")
    mod_path, fn_name = callable_path.split(":", 1)
    mod = importlib.import_module(mod_path)
    return getattr(mod, fn_name)


_VALID_STEP_TYPES = ("command", "sql", "python", "email", "sap_job")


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


class TaskChainAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run an ordered list of `command`/`sql`/`python`/`email`/`sap_job` steps as one Dagster asset -- what a job
    scheduler like RunMyJobs/AutoSys/Control-M calls "one job with multiple sequential steps."
    See module docstring."""

    asset_key: str = Field(description="Dagster asset key (e.g. 'infra/nightly_batch').")
    steps: List[Dict[str, Any]] = Field(
        description=(
            "Ordered list of step dicts, each `{id, type, ...type-specific fields}`. Steps run "
            "in order; the FIRST step to fail stops the chain (a later step never runs) and "
            "fails the whole asset. `type`:\n"
            "Every step also accepts `timeout_seconds` (fail the step past this many seconds; "
            "a command step's process is killed), `retries` (re-run a failed step this many "
            "more times before giving up; default 0), `retry_delay_seconds` (default 0) and "
            "`continue_on_failure` (record the step as failed and carry on with the next step; "
            "the asset still materializes, with the failure in `step_results`/`failed_steps`).\n"
            "- `command`: `command` or `script` (one required; supports `{partition_key}`), "
            "`interpreter` (bash, sh, zsh, ksh, csh, tcsh, pwsh, powershell, cmd, perl, "
            "python, or a path to one; default bash -- `/bin/bash -c` on Linux/macOS, Git Bash "
            "else cmd on Windows; `script` is written to a temp file and run as a file), "
            "`cwd`, `env_vars`, `success_exit_codes` (List[int], additional codes treated as "
            "success), `skip_on_exit_code` (int, treated as a no-op success), "
            "`fail_on_output_pattern` (regex; a match in stdout/stderr fails the step even on "
            "exit 0).\n"
            "- `sql`: exactly one of `resource_key` (a registered resource exposing "
            ".get_connection()) or `connection_env_var` (env var holding a SQLAlchemy URL, "
            "connected directly -- no Dagster resource needed; the old key `connection_env` "
            "still works too, for back-compat), unless the chain's own `dry_run` is True, "
            "which needs neither. Plus exactly one of `sql`/`sql_file`/`sql_statements`, "
            "`parameters`, `pre_sql` (same shapes as `sql_asset`). A sql step's `resource_key` "
            "is only ever declared as a required_resource_key when it's actually in play (not "
            "dry_run) -- see `sql_asset`'s own README for why that specific constraint can't "
            "be deferred further; `connection_env_var` or the chain's `dry_run` avoid it "
            "entirely.\n"
            "- `python`: `callable_path` (required, 'module.path:function_name'), `args`, "
            "`kwargs` (same shape as `python_callable_asset`'s static-call mode -- no "
            "execution-context injection here; use `python_callable_asset` directly for that).\n"
            "- `email`: send one email over SMTP (smtplib, no resource needed): `to` "
            "(required; list or comma-separated), `cc`, `bcc`, `subject` (required), `body`, "
            "`html_body`, `from_addr` (default: the SMTP username), `smtp_host` or "
            "`smtp_host_env_var` (required), `smtp_port` (default 587; 465 for "
            "smtp_security=ssl), `smtp_security` (starttls default | ssl | none), "
            "`smtp_username_env_var`, `smtp_password_env_var`. `{partition_key}` is "
            "substituted into subject/body.\n"
            "- `sap_job`: start an SAP background job over XBP and wait for it (same calls as "
            "`sap_job_trigger_asset`'s background_job mode): `resource_key` (a registered "
            "sap_rfc_resource; not needed under the chain's dry_run), `job_name` (required), "
            "and `job_count` (start that scheduled job) or `program_name` (+ `variant_name`; "
            "create a one-step job). `copy_job: true` (needs `job_count`) copies that template "
            "job with BAPI_XBP_JOB_COPY (to `target_job_name`, default job_name) and starts "
            "the copy, leaving the template untouched. Optional `external_user_name` (default "
            "DAGSTER), `target_server`, `job_class`, `poll_interval_seconds` (default 15), "
            "`timeout_seconds` (wait limit, default 3600), `success_statuses` (default ['F']), "
            "`failure_statuses` (default ['A']), "
            "`xmi_ext_company`/`xmi_ext_product`/`xmi_interface`/`xmi_version`."
        ),
    )

    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York mon,tue,wed,thu,fri'). "
            "Outside this window, the asset SKIPS cleanly instead of running or failing -- no steps "
            "execute, and real downstream dependents skip too (not fail). Checked once per "
            "materialization, before any step runs, not per-step. A malformed spec fails open (never "
            "blocks). Unset (default): always runs."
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
    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: besides {partition_key} (always substituted into command/email steps on "
            "a partitioned run, as before), substitute these run-time values written as "
            "`{name}` into every step's command, script, cwd, env_vars, sql, sql_statements, "
            "pre_sql, subject, body and html_body: {partition_date}, {partition_start}, "
            "{partition_end}, {partition_<dimension>}, {ds}, {ds_nodash}, {ts}, {ts_nodash}, "
            "{logical_date}, {data_interval_start}, {data_interval_end}, {prev_ds}, "
            "{next_ds}, {prev_ds_nodash}, {next_ds_nodash}, {run_id} (a date/time name also "
            "takes a strftime format: {ts:%H}, {logical_date:%Y/%m/%d}) -- write `{ds}`, not "
            "`{{ ds }}` (double braces are rendered by Dagster when the YAML loads, not at "
            "run time). Only these names are replaced: awk's '{print $1}', JSON and `${ds}` "
            "are left alone. An unpartitioned run's ds is its schedule tick (else now, UTC) "
            "and it has no {partition_*} values (using one fails the run). Default False: "
            "only {partition_key}, exactly as before."
        ),
    )
    dry_run: bool = Field(
        default=False,
        description="If True, log every step's 'would run' summary (the fully-resolved command/sql/callable) and skip executing any of them -- no subprocess, no SQL, no callable invocation. Output metadata always includes dry_run so a materialization history shows which runs were real.",
    )

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Auto-includes 'task_chain' if empty.")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'dynamic', 'multi', or None for unpartitioned. With a partition type set, `{partition_key}` is substituted into any `command` step's `command`/`cwd`.")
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
            "replaced by that row's value in every step field except id and type (command, "
            "script, cwd, env_vars, sql, sql_statements, pre_sql, parameters, subject, body, "
            "sap_job job_name / program_name / variant_name, python args / kwargs, ...); "
            "`{partition.key}` is the key. A column the row lacks, or a run of several "
            "keys at once, fails the run. Unset (default): no change."
        ),
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(default=None, description="Backfill execution strategy for a partitioned asset.")
    backfill_policy_max_partitions_per_run: Optional[int] = Field(default=None, description="For backfill_policy='multi_run' only.")

    depends_on_past: bool = Field(default=False, description="Run a partition only after this asset's previous partition has materialized (time-window partitions only): backfills run in order, and a partition fails before doing any work when the previous one is not materialized. The definition's first partition goes ahead.")
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Retries the WHOLE chain from step 1, not just the failing step.")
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
            "Dagster's native named concurrency pool (a fixed number of slots shared across every "
            "asset/op using the same pool name). The pool's own slot count is configured at the "
            "deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here."
        ),
    )
    timeout_seconds: Optional[float] = Field(
        default=None,
        description="Kill the wait and fail the run if the WHOLE chain (every step) hasn't finished after this many seconds. Enforced via a background-thread wrapper -- a step may continue running past the deadline (Python threads can't be forcibly killed); this bounds the asset's wait, not any one step. Unset: no timeout.",
    )

    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")
    failure_check: Literal["none", "warn"] = Field(
        default="none",
        description=(
            "'warn': declare an asset check `tolerated_failure` on this asset that fails with WARN "
            "severity when its latest materialization recorded a step failure that a step's "
            "continue_on_failure tolerated (metadata `failed_steps`), so the carried-on failure "
            "shows in the UI. 'none' (default): no check."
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=("deps", "owners", "kinds"), csv=("partition_values",), tags=("asset_tags",))

    @model_validator(mode="after")
    def _validate_run_window_exclude_dates(self):
        _assert_valid_run_window_calendar(
            self.run_window_exclude_dates, self.run_window_only_on,
            self.run_window_holidays, self.run_window_holiday_calendar,
        )
        if self.partition_rows:
            _partition_rows_def(self.partition_rows, self.partition_type, self.partition_values, self.partition_dimensions)
        return self

    @model_validator(mode="after")
    def _validate_steps(self):
        if not self.steps:
            raise ValueError("TaskChainAssetComponent: `steps` must have at least one entry.")
        seen_ids: set = set()
        for i, step in enumerate(self.steps):
            step_id = step.get("id")
            step_type = step.get("type")
            if not step_id or not isinstance(step_id, str):
                raise ValueError(f"TaskChainAssetComponent: steps[{i}] is missing a (string) `id`.")
            if step_id in seen_ids:
                raise ValueError(f"TaskChainAssetComponent: duplicate step id {step_id!r}.")
            seen_ids.add(step_id)
            if step_type not in _VALID_STEP_TYPES:
                raise ValueError(f"TaskChainAssetComponent: steps[{i!r}] (id={step_id!r}) has type={step_type!r}; must be one of {_VALID_STEP_TYPES}.")
            _validate_common_step_options(step, step_id)
            if step_type == "command":
                if not step.get("command") and not step.get("script"):
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=command) requires `command` (or `script`).")
                if step.get("interpreter"):
                    try:
                        _interpreter_flavor(step["interpreter"])
                    except ValueError as e:
                        raise ValueError(f"TaskChainAssetComponent: step {step_id!r}: {e}") from e
                if step.get("fail_on_output_pattern"):
                    import re as _re
                    try:
                        _re.compile(step["fail_on_output_pattern"])
                    except _re.error as e:
                        raise ValueError(f"TaskChainAssetComponent: step {step_id!r}: fail_on_output_pattern is not a valid regular expression: {e}") from e
            elif step_type == "email":
                if not _as_address_list(step.get("to")):
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=email) requires `to`.")
                if not step.get("subject"):
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=email) requires `subject`.")
                if not step.get("smtp_host") and not step.get("smtp_host_env_var"):
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=email) requires `smtp_host` or `smtp_host_env_var`.")
                if (step.get("smtp_security") or "starttls") not in ("starttls", "ssl", "none"):
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=email): smtp_security must be starttls, ssl or none.")
            elif step_type == "sap_job":
                if not step.get("job_name"):
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=sap_job) requires `job_name`.")
                if not step.get("job_count") and not step.get("program_name"):
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=sap_job) requires `job_count` or `program_name`.")
                if step.get("copy_job") and not step.get("job_count"):
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=sap_job): copy_job requires `job_count` (the template job to copy).")
                if not self.dry_run and not step.get("resource_key"):
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=sap_job) requires `resource_key` (unless the chain's own dry_run is True).")
            elif step_type == "sql":
                has_resource_key = bool(step.get("resource_key"))
                has_connection_env = bool(_step_connection_env_var(step))
                if has_resource_key and has_connection_env:
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=sql) must set at most one of `resource_key` or `connection_env_var`.")
                if not self.dry_run and not has_resource_key and not has_connection_env:
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=sql) requires `resource_key` or `connection_env_var` (unless the chain's own dry_run is True).")
                sources = [s for s in (step.get("sql"), step.get("sql_file"), step.get("sql_statements")) if s]
                if len(sources) != 1:
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=sql) must set exactly one of `sql`, `sql_file`, `sql_statements`.")
            elif step_type == "python":
                if not step.get("callable_path"):
                    raise ValueError(f"TaskChainAssetComponent: step {step_id!r} (type=python) requires `callable_path`.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Task Chain Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        key = dg.AssetKey(component.asset_key.split("/"))
        kinds = set(component.kinds) if component.kinds else {"task_chain"}
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]
        steps = component.steps
        run_window = component.run_window
        dry_run = component.dry_run
        timeout_seconds = component.timeout_seconds

        # Only declared when actually needed (a sql step using resource_key, and not dry_run --
        # which never touches a connection). Declaring it unconditionally would force Dagster to
        # validate every sql step's resource is registered at REPOSITORY-DEF resolution time (dg
        # check defs / dg dev), even for a step using connection_env_var instead, or a chain that's
        # only ever run with dry_run=True -- same constraint, and same fix, as SqlAssetComponent's
        # own resource_key/connection_env_var/dry_run fields; see that component's README for why
        # this can't be deferred further for resource_key specifically.
        sql_resource_keys = set() if dry_run else {s["resource_key"] for s in steps if s.get("type") in ("sql", "sap_job") and s.get("resource_key")}

        partition_rows = component.partition_rows
        partitions_def = _partition_rows_def(partition_rows) if partition_rows else _build_partitions_def(
            component.partition_type, component.partition_start, component.partition_values,
            component.dynamic_partition_name, component.partition_dimensions,
            cron_schedule=component.partition_cron_schedule, cron_fmt=component.partition_cron_fmt or "%Y-%m-%d",
            end_offset=component.partition_end_offset, timezone=component.partition_timezone,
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

        _freshness_policy_obj = (
            _freshness_policy_compat(component.freshness_max_lag_minutes, component.freshness_cron)
            if component.freshness_max_lag_minutes is not None else None
        )

        _backfill_policy_obj = None
        if partitions_def is not None and component.backfill_policy == "single_run":
            _backfill_policy_obj = dg.BackfillPolicy.single_run()
        elif partitions_def is not None and component.backfill_policy == "multi_run":
            _backfill_policy_obj = dg.BackfillPolicy.multi_run(max_partitions_per_run=component.backfill_policy_max_partitions_per_run or 1)

        out = dg.AssetOut(
            key=key,
            description=component.description or f"Task chain ({len(steps)} step(s)): " + " → ".join(s["id"] for s in steps),
            is_required=False,  # required for a clean run_window skip -- see module docstring
            group_name=component.group_name,
            owners=component.owners or None,
            tags=component.asset_tags or None,
            kinds=kinds,
            freshness_policy=_freshness_policy_obj,
        )

        @dg.multi_asset(
            name=key.to_python_identifier(),
            outs={"result": out},
            deps=deps_keys + ([_depends_on_past_dep(key, partitions_def)] if component.depends_on_past else []),
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            retry_policy=_retry_policy,
            pool=component.pool,
            required_resource_keys=sql_resource_keys,
        )
        def _task_chain_asset(context: dg.AssetExecutionContext):
            if component.depends_on_past:
                _check_previous_partition(context, key, partitions_def)
            if _run_window_closed(
                _time_module.time(), run_window, exclude_dates=self.run_window_exclude_dates,
                only_on=self.run_window_only_on, holidays=self.run_window_holidays,
                holiday_calendar=self.run_window_holiday_calendar,
            ):
                context.log.info(
                    f"run_window={run_window!r} run_window_only_on={self.run_window_only_on!r}: outside the "
                    f"configured window -- skipping (not failing)."
                )
                if component.on_window_closed == "continue":
                    context.log.info("on_window_closed='continue': materializing with no step run, so downstream assets run.")
                    yield dg.Output(
                        None, output_name="result",
                        metadata=_window_closed_metadata(run_window, self.run_window_only_on),
                    )
                return  # skip_downstream: no yield at all -- clean skip, see module docstring

            partition_key = context.partition_key if context.has_partition_key else None
            run_steps = steps
            if partition_rows:
                try:
                    row = _partition_row(partition_rows, context)
                    run_steps = [
                        {k: (v if k in ("id", "type") else _render_partition_row(v, row)) for k, v in step.items()}
                        for step in run_steps
                    ]
                except ValueError as e:
                    raise dg.Failure(description=str(e)) from e
            if self.template_vars:
                tokens = _run_template_vars(context)
                run_steps = [_render_step_templates(step, tokens) for step in steps]

            if dry_run:
                for step in run_steps:
                    context.log.info(f"[dry_run] step {step['id']!r} (type={step['type']}): would run {_describe_step(step, partition_key)}")
                yield dg.Output(None, output_name="result", metadata={"dry_run": dg.MetadataValue.bool(True)})
                return

            step_results = _run_with_timeout(_run_all_steps, timeout_seconds, run_steps, partition_key, context)
            metadata = {"dry_run": dg.MetadataValue.bool(False), "step_results": dg.MetadataValue.json(step_results)}
            failed_steps = [r["id"] for r in step_results if r.get("status") == "failed"]
            if failed_steps:
                metadata["failed_steps"] = dg.MetadataValue.json(failed_steps)
            yield dg.Output(None, output_name="result", metadata=metadata)

        if component.failure_check == "warn":
            return dg.Definitions(assets=[_task_chain_asset], asset_checks=[_tolerated_failure_check(key)])
        return dg.Definitions(assets=[_task_chain_asset])


def _describe_step(step: dict, partition_key: Optional[str]) -> str:
    if step["type"] == "command":
        if step.get("script"):
            return f"script with interpreter={step.get('interpreter') or '(default)'}:\n{_substitute_partition_key(step['script'], partition_key)}"
        return f"$ {_substitute_partition_key(step['command'], partition_key)}"
    if step["type"] == "email":
        return f"email to={_as_address_list(step.get('to'))} subject={_substitute_partition_key(step.get('subject') or '', partition_key)!r}"
    if step["type"] == "sap_job":
        if step.get("copy_job"):
            action = f"copy job {step['job_name']}/{step['job_count']} and start the copy"
        elif step.get("job_count"):
            action = f"start job {step['job_name']}/{step['job_count']}"
        else:
            action = f"create+start job {step['job_name']} program={step.get('program_name')} variant={step.get('variant_name') or '(default)'}"
        return f"SAP XBP: {action}"
    if step["type"] == "sql":
        sql_text = step.get("sql") or (step.get("sql_statements") or [""])[0] or f"<{step.get('sql_file')}>"
        return sql_text
    return f"{step['callable_path']}(args={step.get('args') or []}, kwargs={list((step.get('kwargs') or {}))})"


_TEMPLATED_STEP_KEYS = ("command", "script", "cwd", "env_vars", "sql", "sql_statements", "pre_sql", "subject", "body", "html_body")


def _render_step_templates(step: dict, tokens: dict) -> dict:
    """template_vars: a copy of the step with its text fields rendered (other keys untouched)."""
    return {k: (_render_run_template(v, tokens) if k in _TEMPLATED_STEP_KEYS else v) for k, v in step.items()}


def _substitute_partition_key(text: str, partition_key: Optional[str]) -> str:
    return text.replace("{partition_key}", partition_key) if partition_key else text


def _run_all_steps(steps: List[dict], partition_key: Optional[str], context: dg.AssetExecutionContext) -> List[dict]:
    """Runs every step in order; the FIRST to fail (after its own `retries`) raises dg.Failure
    immediately (later steps never run) -- unless that step sets `continue_on_failure`, in which
    case it is recorded as failed and the chain carries on. Returns the per-step result list for
    every step that DID run (including the failing one's own partial result, attached to the
    Failure's metadata)."""
    results: List[dict] = []
    for step in steps:
        t0 = _time_module.time()
        attempts_allowed = 1 + int(step.get("retries") or 0)
        retry_delay = float(step.get("retry_delay_seconds") or 0)
        attempt = 0
        while True:
            attempt += 1
            try:
                detail = _run_one_step(step, partition_key, context)
                failure = None
                break
            except _StepFailure as e:
                failure = e
                if attempt < attempts_allowed:
                    context.log.warning(f"task_chain step {step['id']!r} failed (attempt {attempt}/{attempts_allowed}): {e} -- retrying")
                    if retry_delay:
                        _time_module.sleep(retry_delay)
                    continue
                break
        extra = {"attempts": attempt} if attempts_allowed > 1 else {}
        if failure is not None:
            results.append({"id": step["id"], "type": step["type"], "status": "failed", "duration_seconds": round(_time_module.time() - t0, 3), **extra, **failure.detail})
            if step.get("continue_on_failure"):
                results[-1]["continued"] = True
                results[-1].setdefault("error", str(failure)[:2000])
                context.log.warning(f"task_chain step {step['id']!r} (type={step['type']}) failed: {failure} -- continue_on_failure, carrying on")
                continue
            raise dg.Failure(
                description=f"task_chain step {step['id']!r} (type={step['type']}) failed: {failure}",
                metadata={"step_results": dg.MetadataValue.json(results)},
            ) from failure
        results.append({"id": step["id"], "type": step["type"], "status": "success", "duration_seconds": round(_time_module.time() - t0, 3), **extra, **detail})
    return results


def _run_one_step(step: dict, partition_key: Optional[str], context: dg.AssetExecutionContext) -> dict:
    step_type = step["type"]
    if step_type == "command":
        return _run_command_step(step, partition_key, context)  # kills its own process on timeout
    if step_type == "sap_job":
        return _run_sap_job_step(step, context)  # timeout_seconds is its poll limit
    if step_type == "sql":
        fn, args = _run_sql_step, (step, context)
    elif step_type == "email":
        fn, args = _run_email_step, (step, partition_key, context)
    else:
        fn, args = _run_python_step, (step, context)
    return _call_with_step_timeout(fn, step.get("timeout_seconds"), *args)


def _call_with_step_timeout(fn, timeout_seconds, *args):
    """Per-step version of _run_with_timeout: same background-thread trade-off (the call keeps
    running past the deadline), but raises _StepFailure so retries/continue_on_failure apply."""
    if not timeout_seconds:
        return fn(*args)
    import concurrent.futures
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = executor.submit(fn, *args)
    try:
        return future.result(timeout=float(timeout_seconds))
    except concurrent.futures.TimeoutError:
        raise _StepFailure(f"timed out after {timeout_seconds}s", {"timed_out": True}) from None
    finally:
        executor.shutdown(wait=False)


def _validate_common_step_options(step: dict, step_id: str) -> None:
    t = step.get("timeout_seconds")
    if t is not None and (isinstance(t, bool) or not isinstance(t, (int, float)) or t <= 0):
        raise ValueError(f"TaskChainAssetComponent: step {step_id!r}: timeout_seconds must be a positive number.")
    r = step.get("retries")
    if r is not None and (isinstance(r, bool) or not isinstance(r, int) or r < 0):
        raise ValueError(f"TaskChainAssetComponent: step {step_id!r}: retries must be a non-negative integer.")
    d = step.get("retry_delay_seconds")
    if d is not None and (isinstance(d, bool) or not isinstance(d, (int, float)) or d < 0):
        raise ValueError(f"TaskChainAssetComponent: step {step_id!r}: retry_delay_seconds must be a non-negative number.")
    c = step.get("continue_on_failure")
    if c is not None and not isinstance(c, bool):
        raise ValueError(f"TaskChainAssetComponent: step {step_id!r}: continue_on_failure must be true or false.")


def _as_address_list(value) -> List[str]:
    if not value:
        return []
    if isinstance(value, str):
        value = value.split(",")
    return [str(v).strip() for v in value if str(v).strip()]


class _StepFailure(Exception):
    def __init__(self, message: str, detail: Optional[dict] = None):
        super().__init__(message)
        self.detail = detail or {}


def _run_command_step(step: dict, partition_key: Optional[str], context: dg.AssetExecutionContext) -> dict:
    import re as _re
    import threading

    script_body = _substitute_partition_key(step["script"], partition_key) if step.get("script") else None
    cmd = _substitute_partition_key(step["command"], partition_key) if step.get("command") else None
    cwd = _substitute_partition_key(step["cwd"], partition_key) if step.get("cwd") else None
    merged_env = {**os.environ, **(step.get("env_vars") or {})}
    interpreter = step.get("interpreter")
    try:
        flavor, executable = _resolve_interpreter(interpreter)
    except _InterpreterNotFound as e:
        raise _StepFailure(str(e)) from e
    script_path = _write_script_file(flavor, script_body) if script_body else None
    if script_path is None and not interpreter and os.name != "nt":
        # unchanged default: bash -c (see shell_command_asset), not /bin/sh
        context.log.info(f"[{step['id']}] $ {cmd}")
        popen_args, popen_kwargs = cmd, {"shell": True, "executable": executable}
    else:
        context.log.info(f"[{step['id']}] $ {cmd}" if script_path is None else f"[{step['id']}] {interpreter or flavor} <script>")
        popen_args, popen_kwargs = _build_interpreter_argv(flavor, executable, command=cmd, script_path=script_path), {}
    timed_out = {"flag": False}
    timer = None
    try:
        try:
            proc = subprocess.Popen(
                popen_args, cwd=cwd, env=merged_env,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1,
                encoding="utf-8", errors="replace", **popen_kwargs,
            )
        except OSError as e:
            raise _StepFailure(f"could not start the command with {executable!r}: {e}") from e
        step_timeout = step.get("timeout_seconds")
        if step_timeout:
            def _kill():
                timed_out["flag"] = True
                _kill_process_tree(proc)
            timer = threading.Timer(float(step_timeout), _kill)
            timer.start()
        stdout_lines = []
        for line in proc.stdout or []:
            sys.stdout.write(line)
            stdout_lines.append(line)
        stderr_data = (proc.stderr.read() if proc.stderr else "") or ""
        proc.wait()
    finally:
        if timer:
            timer.cancel()
        if script_path:
            try:
                os.unlink(script_path)
            except OSError:
                pass

    if timed_out["flag"]:
        raise _StepFailure(f"timed out after {step.get('timeout_seconds')}s (process killed)", {"exit_code": proc.returncode, "timed_out": True, "stderr": stderr_data[:2000]})
    pattern = step.get("fail_on_output_pattern")
    if pattern:
        match = _re.search(pattern, "".join(stdout_lines) + "\n" + stderr_data, _re.MULTILINE)
        if match:
            raise _StepFailure(
                f"output matched fail_on_output_pattern={pattern!r} ({match.group(0)[:200]!r})",
                {"exit_code": proc.returncode, "stderr": stderr_data[:2000]},
            )

    skip_on_exit_code = step.get("skip_on_exit_code")
    success_exit_codes = step.get("success_exit_codes") or []
    detail = {"exit_code": proc.returncode}
    if skip_on_exit_code is not None and proc.returncode == skip_on_exit_code:
        detail["skipped"] = True
        return detail
    if proc.returncode != 0 and proc.returncode not in success_exit_codes:
        raise _StepFailure(f"exit code {proc.returncode}", {"exit_code": proc.returncode, "stderr": stderr_data[:2000]})
    return detail


def _run_email_step(step: dict, partition_key: Optional[str], context: dg.AssetExecutionContext) -> dict:
    import smtplib
    from email.message import EmailMessage

    def _env(name_key):
        name = step.get(name_key)
        return os.environ.get(name) if name else None

    host = step.get("smtp_host") or _env("smtp_host_env_var")
    if not host:
        raise _StepFailure(f"smtp_host_env_var={step.get('smtp_host_env_var')!r} is empty/unset")
    security = step.get("smtp_security") or "starttls"
    port = int(step.get("smtp_port") or (465 if security == "ssl" else 587))
    username = _env("smtp_username_env_var")
    password = _env("smtp_password_env_var")
    to = _as_address_list(step.get("to"))
    cc = _as_address_list(step.get("cc"))
    bcc = _as_address_list(step.get("bcc"))
    from_addr = step.get("from_addr") or username
    if not from_addr:
        raise _StepFailure("email step needs `from_addr` (or smtp_username_env_var to default it from)")

    msg = EmailMessage()
    msg["From"] = from_addr
    msg["To"] = ", ".join(to)
    if cc:
        msg["Cc"] = ", ".join(cc)
    msg["Subject"] = _substitute_partition_key(step["subject"], partition_key)
    msg.set_content(_substitute_partition_key(step.get("body") or "", partition_key))
    if step.get("html_body"):
        msg.add_alternative(_substitute_partition_key(step["html_body"], partition_key), subtype="html")

    try:
        smtp_cls = smtplib.SMTP_SSL if security == "ssl" else smtplib.SMTP
        with smtp_cls(host, port, timeout=60) as server:
            if security == "starttls":
                server.starttls()
            if username and password:
                server.login(username, password)
            server.send_message(msg, from_addr=from_addr, to_addrs=to + cc + bcc)
    except Exception as e:
        raise _StepFailure(f"SMTP send failed: {e}") from e
    context.log.info(f"[{step['id']}] email sent to {len(to + cc + bcc)} recipient(s): {msg['Subject']!r}")
    return {"recipients": len(to + cc + bcc), "subject": str(msg["Subject"])}


def _check_bapi_return(result, call_name: str) -> None:
    """Raise _StepFailure if a BAPI's RETURN parameter has a TYPE E/A row (standard BAPI
    convention; same check as sap_job_trigger_asset)."""
    ret = result.get("RETURN") if isinstance(result, dict) else None
    if not ret:
        return
    rows = ret if isinstance(ret, list) else [ret]
    errors = [r for r in rows if isinstance(r, dict) and str(r.get("TYPE", "")).strip().upper() in ("E", "A")]
    if errors:
        raise _StepFailure(f"{call_name} failed: " + "; ".join(str(r.get("MESSAGE", r)) for r in errors))


def _run_sap_job_step(step: dict, context: dg.AssetExecutionContext) -> dict:
    """XBP background job: same call sequence as sap_job_trigger_asset's background_job mode
    (plus copy_job -> BAPI_XBP_JOB_COPY). NOT verified against a live SAP system."""
    resource = getattr(context.resources, step["resource_key"])
    job_name = step["job_name"]
    user = step.get("external_user_name") or "DAGSTER"
    target_server = step.get("target_server")
    interface = step.get("xmi_interface") or "XBP"
    poll_interval = float(step.get("poll_interval_seconds") or 15)
    wait_limit = float(step.get("timeout_seconds") or 3600)
    success = {str(x).upper() for x in (step.get("success_statuses") or ["F"])}
    failure = {str(x).upper() for x in (step.get("failure_statuses") or ["A"])}
    try:
        cm = resource.connection()
    except Exception as e:
        raise _StepFailure(f"could not open the SAP connection: {e}") from e
    with cm as conn:
        try:
            _check_bapi_return(conn.call(
                "BAPI_XMI_LOGON",
                EXTCOMPANY=step.get("xmi_ext_company") or "Dagster",
                EXTPRODUCT=step.get("xmi_ext_product") or "dagster-community-components",
                INTERFACE=interface,
                VERSION=step.get("xmi_version") or "3.0",
            ), "BAPI_XMI_LOGON")
            run_job_name = job_name
            if step.get("copy_job"):
                copy_params: Dict[str, Any] = {
                    "SOURCE_JOBNAME": job_name, "SOURCE_JOBCOUNT": step["job_count"], "EXTERNAL_USER_NAME": user,
                }
                if step.get("target_job_name"):
                    copy_params["TARGET_JOBNAME"] = step["target_job_name"]
                    run_job_name = step["target_job_name"]
                copy_result = conn.call("BAPI_XBP_JOB_COPY", **copy_params)
                _check_bapi_return(copy_result, "BAPI_XBP_JOB_COPY")
                jobcount = copy_result.get("TARGET_JOBCOUNT")
                if not jobcount:
                    raise _StepFailure("BAPI_XBP_JOB_COPY returned no TARGET_JOBCOUNT")
            elif step.get("job_count"):
                jobcount = step["job_count"]
            else:
                open_params: Dict[str, Any] = {"JOBNAME": job_name, "EXTERNAL_USER_NAME": user}
                if step.get("job_class"):
                    open_params["JOBCLASS"] = step["job_class"]
                open_result = conn.call("BAPI_XBP_JOB_OPEN", **open_params)
                _check_bapi_return(open_result, "BAPI_XBP_JOB_OPEN")
                jobcount = open_result.get("JOBCOUNT")
                add_params: Dict[str, Any] = {
                    "JOBNAME": job_name, "JOBCOUNT": jobcount, "EXTERNAL_USER_NAME": user,
                    "ABAP_PROGRAM_NAME": step["program_name"],
                }
                if step.get("variant_name"):
                    add_params["ABAP_VARIANT_NAME"] = step["variant_name"]
                _check_bapi_return(conn.call("BAPI_XBP_JOB_ADD_ABAP_STEP", **add_params), "BAPI_XBP_JOB_ADD_ABAP_STEP")
                close_params: Dict[str, Any] = {"JOBNAME": job_name, "JOBCOUNT": jobcount, "EXTERNAL_USER_NAME": user}
                if target_server:
                    close_params["TARGET_SERVER"] = target_server
                _check_bapi_return(conn.call("BAPI_XBP_JOB_CLOSE", **close_params), "BAPI_XBP_JOB_CLOSE")
            start_params: Dict[str, Any] = {"JOBNAME": run_job_name, "JOBCOUNT": jobcount, "EXTERNAL_USER_NAME": user}
            if target_server:
                start_params["TARGET_SERVER"] = target_server
            _check_bapi_return(conn.call("BAPI_XBP_JOB_START_IMMEDIATELY", **start_params), "BAPI_XBP_JOB_START_IMMEDIATELY")
            context.log.info(f"[{step['id']}] SAP job started: {run_job_name}/{jobcount}")

            elapsed = 0.0
            while elapsed < wait_limit:
                _time_module.sleep(poll_interval)
                elapsed += poll_interval
                try:
                    status_data = conn.call("BAPI_XBP_JOB_STATUS_GET", JOBNAME=run_job_name, JOBCOUNT=jobcount, EXTERNAL_USER_NAME=user)
                except Exception as e:
                    context.log.warning(f"[{step['id']}] SAP poll error: {e}")
                    continue
                status = str(status_data.get("STATUS", "")).strip().upper()
                if status in success:
                    return {"sap_job_name": run_job_name, "sap_job_count": str(jobcount), "sap_status": status}
                if status in failure:
                    raise _StepFailure(
                        f"SAP job {run_job_name}/{jobcount} status={status}",
                        {"sap_job_name": run_job_name, "sap_job_count": str(jobcount), "sap_status": status},
                    )
            raise _StepFailure(
                f"SAP job {run_job_name}/{jobcount} did not finish within {wait_limit:g}s",
                {"sap_job_name": run_job_name, "sap_job_count": str(jobcount), "timed_out": True},
            )
        except _StepFailure:
            raise
        except Exception as e:
            raise _StepFailure(str(e)) from e
        finally:
            try:
                conn.call("BAPI_XMI_CLOSE", INTERFACE=interface)
            except Exception as e:
                context.log.warning(f"BAPI_XMI_CLOSE failed (non-fatal): {e}")


def _step_connection_env_var(step: dict) -> Optional[str]:
    """`connection_env_var` is the canonical key (credential-naming convention: a secret from
    the environment is always `<thing>_env_var`); `connection_env` is accepted too since steps
    are a raw dict (no Pydantic Field to attach a validation_alias to), for back-compat with
    YAML written before the rename."""
    return step.get("connection_env_var") or step.get("connection_env")


def _run_sql_step(step: dict, context: dg.AssetExecutionContext) -> dict:
    connection_env = _step_connection_env_var(step)
    if connection_env:
        from sqlalchemy import create_engine

        url = dg.EnvVar(connection_env).get_value()
        if not url:
            raise _StepFailure(f"connection_env_var={connection_env!r} is set but that environment variable is empty/unset")
        acquire = nullcontext(create_engine(url).raw_connection())
    else:
        resource_key = step["resource_key"]
        resource = getattr(context.resources, resource_key)
        if not hasattr(resource, "get_connection"):
            raise _StepFailure(f"resource {resource_key!r} must expose .get_connection()")
        raw_or_cm = resource.get_connection()
        # A raw connection (psycopg2's too) is closed here, and its own `with` can't end on a closed one.
        acquire = raw_or_cm if hasattr(raw_or_cm, "__enter__") and not hasattr(raw_or_cm, "cursor") else nullcontext(raw_or_cm)
    statement_count = 0
    try:
        with acquire as conn:
            cursor = conn.cursor()
            try:
                for stmt in (step.get("pre_sql") or []):
                    context.log.info(stmt)
                    cursor.execute(stmt)
                parameters = step.get("parameters")
                if step.get("sql_statements"):
                    for stmt in step["sql_statements"]:
                        context.log.info(stmt)
                        cursor.execute(stmt, parameters) if parameters else cursor.execute(stmt)
                        statement_count += 1
                else:
                    sql_text = step["sql"] if step.get("sql") else open(step["sql_file"], encoding="utf-8").read()
                    context.log.info(sql_text)
                    cursor.execute(sql_text, parameters) if parameters else cursor.execute(sql_text)
                    statement_count += 1
                try:
                    conn.commit()
                except Exception as e:  # not every dialect supports/needs commit
                    context.log.debug(f"conn.commit() raised (tolerated): {e}")
            finally:
                try:
                    cursor.close()
                except Exception:
                    pass
                try:
                    conn.close()
                except Exception:
                    pass
    except _StepFailure:
        raise
    except Exception as e:
        raise _StepFailure(str(e)) from e
    return {"statement_count": statement_count}


def _run_python_step(step: dict, context: dg.AssetExecutionContext) -> dict:
    fn = _resolve_callable(step["callable_path"])
    args = step.get("args") or []
    kwargs = step.get("kwargs") or {}
    try:
        result = fn(*args, **kwargs)
    except Exception as e:
        raise _StepFailure(str(e)) from e
    context.log.info(f"[{step['id']}] {step['callable_path']} returned: {result!r}"[:500])
    return {"result_repr": repr(result)[:500]}

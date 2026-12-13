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
# fail-open-on-malformed-input behavior, just renamed for this field's own name)
_WEEKDAY_MAP = {"mon": 0, "tue": 1, "wed": 2, "thu": 3, "fri": 4, "sat": 5, "sun": 6}
_NAMED_EXCLUDE_RULES = frozenset(
    {"last_business_day", "first_business_day", "month_end", "month_start", "weekend"}
)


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


def _date_matches_named_exclude_rule(local: datetime, rule: str) -> bool:
    """True if local's resolved-tz calendar date matches a recurring named exclusion rule
    (evaluated fresh every call against local's own year/month -- never a one-off date)."""
    import calendar

    if rule == "weekend":
        return local.weekday() >= 5  # Sat=5, Sun=6
    last_day = calendar.monthrange(local.year, local.month)[1]
    if rule == "month_start":
        return local.day == 1
    if rule == "month_end":
        return local.day == last_day
    if rule == "first_business_day":
        day = 1
        while local.replace(day=day).weekday() >= 5:
            day += 1
        return local.day == day
    if rule == "last_business_day":
        day = last_day
        while local.replace(day=day).weekday() >= 5:
            day -= 1
        return local.day == day
    return False


def _is_in_run_window(now_ts: float, spec: str, exclude_dates: Optional[List[str]] = None) -> bool:
    """True if now_ts falls in the daily window (and optional day-of-week list), and its
    resolved-tz calendar date is not excluded by exclude_dates -- each entry is either a
    literal ISO 'YYYY-MM-DD' date (e.g. a one-off holiday) or one of the named recurring
    rules in _NAMED_EXCLUDE_RULES (e.g. 'month_end', 'last_business_day', 'weekend'), each
    re-evaluated against the current month/week rather than a fixed date. Fails open (returns
    True -- never blocks) on a malformed spec or any unexpected error."""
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
        if exclude_dates:
            today = local.strftime("%Y-%m-%d")
            for entry in exclude_dates:
                if entry in _NAMED_EXCLUDE_RULES:
                    if _date_matches_named_exclude_rule(local, entry):
                        return False
                elif entry == today:
                    return False
        cur_min = local.hour * 60 + local.minute
        if weekdays is not None and local.weekday() not in weekdays:
            return False
        if start_min <= end_min:
            return start_min <= cur_min < end_min
        return cur_min >= start_min or cur_min < end_min  # overnight window, e.g. 22:00-06:00
    except Exception:
        return True


def _assert_valid_run_window_exclude_dates(exclude_dates):
    """Rejects a run_window_exclude_dates entry that isn't a real, parseable 'YYYY-MM-DD'
    date or one of the supported named recurring rules (e.g. a typo'd rule name) -- confirmed
    real-world gap: an unrecognized value was silently ACCEPTED at config time and then
    matched nothing in _is_in_run_window's checks, so it silently excluded nothing at runtime
    -- no error, no warning. Named/relative calendar rules (last_business_day,
    first_business_day, month_end, month_start, weekend) ARE supported -- each is resolved
    fresh every run against the asset's current month/week, recurring, not a one-off date."""
    for d in exclude_dates or []:
        if not isinstance(d, str):
            raise ValueError(
                f"run_window_exclude_dates entries must be ISO 'YYYY-MM-DD' date strings or "
                f"one of {sorted(_NAMED_EXCLUDE_RULES)}, got {d!r}"
            )
        if d in _NAMED_EXCLUDE_RULES:
            continue
        try:
            datetime.strptime(d, "%Y-%m-%d")
        except ValueError:
            raise ValueError(
                f"run_window_exclude_dates: {d!r} is not a valid 'YYYY-MM-DD' date or one of "
                f"the supported named rules {sorted(_NAMED_EXCLUDE_RULES)}."
            )
# END run_window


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
            "`{partition_key}` when `partition_type` is set. Required unless `command_asset_key` "
            "is set (in which case the upstream asset's value IS the command, Airflow "
            "`@task.bash`-style -- `command` is then a fallback used only if that upstream value "
            "is falsy)."
        ),
    )
    command_asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Upstream asset key whose materialized value becomes the command string to run -- "
            "mirrors Airflow's `@task.bash`, where the decorated Python callable's return value "
            "IS the command. Adds that asset as a dependency automatically."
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
    skip_on_exit_code: Optional[int] = Field(
        default=None,
        description=(
            "Exit code treated as a no-op success instead of a failure (Airflow's "
            "BashOperator default is 99 -- not defaulted here since this component predates "
            "this field and existing YAML may rely on every nonzero exit code failing the "
            "run; set explicitly to opt in, e.g. 99 for Airflow parity). The asset still "
            "materializes successfully; metadata records `skipped: true` and the exit code."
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
            "'month_start', 'weekend' -- re-evaluated every run against the current month/"
            "week. Matched against run_window's own timezone. Ignored if run_window is unset."
        ),
    )
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool (e.g. Airflow's `pool` -- a fixed "
            "number of slots shared across every asset/op using the same pool name). The "
            "pool's own slot count is configured at the deployment level (dagster.yaml's "
            "concurrency: pools:, or the Dagster+ UI), not here."
        ),
    )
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
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(default=None, description="Backfill execution strategy for a partitioned asset.")
    backfill_policy_max_partitions_per_run: Optional[int] = Field(default=None, description="For backfill_policy='multi_run' only.")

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

    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Auto-inferred from component name when unset.")
    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")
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
        _assert_valid_run_window_exclude_dates(self.run_window_exclude_dates)
        return self

    @model_validator(mode="after")
    def _validate_command_source(self):
        if not self.command and not self.command_asset_key and not self.script:
            raise ValueError("ShellCommandAssetComponent: set `command`, `script` or `command_asset_key`.")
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
        continue_on_failure = self.continue_on_failure
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (self.deps or [])]

        ins = None
        if self.command_asset_key:
            ins = {"_command_upstream": dg.AssetIn(key=dg.AssetKey.from_user_string(self.command_asset_key))}

        partitions_def = _build_partitions_def(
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

        @dg.multi_asset(
            name=dg.AssetKey.from_user_string(self.asset_name).to_python_identifier(),
            outs=outs,
            ins=ins,
            group_name=self.group_name,
            deps=deps_keys,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            retry_policy=_retry_policy,
            pool=self.pool,
        )
        def _shell_asset(context: dg.AssetExecutionContext, **upstream_kwargs):
            import json
            import os
            import subprocess
            import sys
            import threading
            import time

            if run_window and not _is_in_run_window(time.time(), run_window, exclude_dates=self.run_window_exclude_dates):
                context.log.info(f"run_window={run_window!r}: outside the configured window -- skipping (not failing).")
                return

            upstream_cmd = upstream_kwargs.get("_command_upstream")
            script_body = static_script
            cmd = str(upstream_cmd) if upstream_cmd else static_cmd
            if not cmd and not script_body:
                raise dg.Failure(description="command_asset_key's upstream value was empty/falsy and no fallback `command` was set.")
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

            if dry_run:
                if script_body:
                    context.log.info(f"[dry_run] would run script with interpreter={interpreter or '(default)'}:\n{script_body}")
                else:
                    context.log.info(f"[dry_run] would run: $ {cmd}")
                metadata = {"dry_run": dg.MetadataValue.bool(True)}
                if return_last_stdout_line:
                    yield dg.Output(None, metadata=metadata)
                else:
                    yield dg.MaterializeResult(metadata=metadata)
                return

            merged_env = {**os.environ, **env_vars}
            try:
                flavor, executable = _resolve_interpreter(interpreter)
            except _InterpreterNotFound as e:
                raise dg.Failure(description=f"Cannot run the command: {e}.") from e
            script_path = None
            if script_body:
                script_path = _write_script_file(flavor, script_body)
                print(f"$ {interpreter or flavor} <script {script_path}>", flush=True)
            else:
                print(f"$ {cmd}", flush=True)
            if script_path is None and not interpreter and os.name != "nt":
                # Unchanged default: executable="/bin/bash" (not the shell=True default of
                # /bin/sh, which on many Linux distros is dash and rejects bashisms like [[ ]] /
                # ${var:-default}) -- matches Airflow's BashOperator default executable.
                popen_args, popen_kwargs = cmd, {"shell": True, "executable": executable}
            else:
                popen_args, popen_kwargs = _build_interpreter_argv(flavor, executable, command=cmd, script_path=script_path), {}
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
                stdout_lines = []
                for line in proc.stdout or []:
                    sys.stdout.write(line)
                    sys.stdout.flush()
                    stdout_lines.append(line)
                stderr_data = (proc.stderr.read() if proc.stderr else "") or ""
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
                return dg.MaterializeResult(metadata=metadata)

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
                    yield dg.MaterializeResult(metadata=metadata)
                return
            if proc.returncode != 0 and not (success_exit_codes and proc.returncode in success_exit_codes):
                yield _failure_outcome(f"Shell command exited {proc.returncode}")
                return
            metadata = {
                "exit_code": dg.MetadataValue.int(proc.returncode),
                "dry_run": dg.MetadataValue.bool(False),
                "stdout_preview": dg.MetadataValue.text("".join(stdout_lines)[:2000]),
            }
            if return_last_stdout_line:
                yield dg.Output(_last_line_value(), metadata=metadata)
            else:
                yield dg.MaterializeResult(metadata=metadata)

        defs_kwargs: Dict[str, Any] = {"assets": [_shell_asset]}
        if self.cron_schedule:
            # `asset_name` may be slash-delimited (a hierarchical asset key, e.g. "sh/a") --
            # not a valid job/schedule name on its own, so the auto-derived default sanitizes
            # it the same way the op name above does. An explicit `schedule_job_name` is used
            # verbatim (the user's own responsibility to make it valid).
            _default_job_name = dg.AssetKey.from_user_string(self.asset_name).to_python_identifier()
            job = dg.define_asset_job(
                name=self.schedule_job_name or f"{_default_job_name}_job",
                selection=dg.AssetSelection.assets(dg.AssetKey.from_user_string(self.asset_name)),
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

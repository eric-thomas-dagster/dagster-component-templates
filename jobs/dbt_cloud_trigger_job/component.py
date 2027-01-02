"""DbtCloudTriggerJobComponent.

Trigger a dbt Cloud job run from a Dagster op-job — the missing "Dagster
kicks off dbt Cloud" primitive.

The community registry today has:

  - `dbt_cloud_resource` — registers `dagster_dbt.DbtCloudResource`.
  - `dbt_cloud_job_sensor` — polls dbt Cloud → triggers a DAGSTER job
     when a dbt Cloud run completes (dbt Cloud → Dagster direction).
  - `dbt_run_job` — runs dbt CORE via subprocess. Not dbt Cloud.

None of those cover the case of "Dagster observes an upstream event
(e.g. a Snowpipe load), and wants to kick off a dbt Cloud job." This
component wraps `DbtCloudResource.run_job_and_poll(job_id, ...)` behind
a Dagster op-job so YAML gets you:

    type: dagster_community_components.DbtCloudTriggerJobComponent
    attributes:
      job_name: dbt_build_scenario1_job
      dbt_cloud_job_id: 67890
      dbt_cloud_resource_key: dbt_cloud_resource
      wait_for_completion: true
      cause: "Triggered by Dagster on Snowpipe load event"

Downstream, any Dagster mechanism that targets an op-job by name can
invoke this — sensors, schedules, run-launcher, human triggers in the
UI. Combined with `snowflake_workspace polling_sensor: true` on the
Snowpipe side, this closes the "trigger dbt Cloud on Snowpipe load
evidence" pattern with pure YAML.

Emits per-model `AssetMaterialization` events for keys listed in
`emit_materializations_for` so the dbt Cloud run participates in the
Dagster asset graph even though the job shape doesn't declare assets.
"""

import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple

import dagster as dg
from pydantic import Field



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


class DbtCloudTriggerJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Kick off a dbt Cloud job from a Dagster op-job.

    Wraps `DbtCloudResource.run_job_and_poll` — synchronous by default
    (waits until the dbt Cloud run terminates before the Dagster op
    completes). Set `wait_for_completion: false` for async fire-and-
    forget behavior (returns as soon as dbt Cloud accepts the trigger).
    """

    job_name: Optional[str] = Field(
        default=None,
        description="Dagster op-job name. Use this in sensor/schedule "
        "`job_name:` fields to target this job for triggering. Required "
        "unless `asset_name` is set.",
    )
    dbt_cloud_job_id: int = Field(
        description="dbt Cloud job ID to trigger (numeric — from the dbt "
        "Cloud UI URL or the dbt Cloud REST API)."
    )
    dbt_cloud_resource_key: str = Field(
        default="dbt_cloud_resource",
        description="Resource key of a registered `dagster_dbt.DbtCloudResource` "
        "(commonly via the `dbt_cloud_resource` community component).",
    )
    wait_for_completion: bool = Field(
        default=True,
        description="If true, the op blocks until the dbt Cloud run "
        "terminates (uses `run_job_and_poll`). If false, the op returns "
        "as soon as dbt Cloud accepts the trigger (uses `run_job`).",
    )
    poll_interval_seconds: float = Field(
        default=10.0,
        description="Seconds between polls to dbt Cloud for run status. "
        "Ignored when `wait_for_completion: false`.",
    )
    poll_timeout_seconds: Optional[float] = Field(
        default=None,
        description="Overall timeout (seconds) for a synchronous run. "
        "None = no timeout (dbt Cloud runs can be long). Ignored when "
        "`wait_for_completion: false`.",
    )
    step_timeout_seconds: Optional[int] = Field(
        default=None,
        description=(
            "Dagster's own run-monitoring step timeout -- an EXTERNAL wall-clock bound "
            "enforced by Dagster's execution machinery (the `dagster/max_runtime` run tag, "
            "checked by the run-monitoring daemon's `check_run_timeout`), NOT by this "
            "component's own code. Different from `poll_timeout_seconds`: that one bounds "
            "how long THIS OP's code polls dbt Cloud's API for job completion -- a timeout "
            "the op's own poll loop enforces. This one is a safety net for when the op hangs "
            "somewhere else entirely (e.g. a stuck HTTP socket before the poll loop even "
            "starts, or anything else in the op blocking indefinitely) that "
            "`poll_timeout_seconds` cannot catch, because the op never gets control back to "
            "check it. On the op-job shape (`job_name`), this is wired onto the job's tags, "
            "which become the run's tags, so the run-monitoring daemon enforces it directly. "
            "On the asset shape (`asset_name`), Dagster does not automatically promote an "
            "op's own tags onto the run's tags, so this is set as an op tag for visibility "
            "only; for real enforcement also apply the same `dagster/max_runtime` tag on "
            "whatever schedule/sensor/run_config launches the materialization (see README). "
            "Requires the run-monitoring daemon to be enabled in the deployment (on by "
            "default in Dagster+; OSS needs `run_monitoring: enabled: true` in dagster.yaml)."
        ),
    )
    cause: str = Field(
        default="Triggered by Dagster",
        description="dbt Cloud's `cause` field on the run — a short string "
        "shown in the dbt Cloud UI explaining WHY the run started.",
    )
    steps_override: Optional[List[str]] = Field(
        default=None,
        description="dbt Cloud per-run `steps_override` — replaces the job's "
        "configured steps for this run only. E.g. `['dbt build --select tag:hourly']`.",
    )
    schema_override: Optional[str] = Field(
        default=None,
        description="dbt Cloud per-run `schema_override` — target schema for "
        "this run only. Useful for branch-deployment isolation.",
    )
    git_branch: Optional[str] = Field(
        default=None,
        description="dbt Cloud per-run `git_branch` — run against this branch "
        "instead of the job's configured branch.",
    )
    git_sha: Optional[str] = Field(
        default=None,
        description="dbt Cloud per-run `git_sha` — run against this exact commit.",
    )
    emit_materializations_for: Optional[List[str]] = Field(
        default=None,
        description="Optional list of asset keys (slash-separated form, e.g. "
        "'mart/daily_summary'). After the dbt Cloud run succeeds, the op "
        "emits one `AssetMaterialization` event per key so the run edges "
        "into Dagster's asset graph. Requires `wait_for_completion: true`.",
    )
    schedule: Optional[str] = Field(
        default=None,
        description="Optional cron string (e.g. '0 3 * * *'). If set, "
        "attaches a `ScheduleDefinition` that triggers this job on cron. "
        "Ignored when `asset_name` is set (use an automation condition or "
        "a separate schedule/sensor targeting the asset instead).",
    )
    default_status: str = Field(
        default="STOPPED",
        description="Initial schedule status: STOPPED or RUNNING.",
    )
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Dagster job tags — applied to every run of this job.",
    )
    asset_name: Optional[str] = Field(
        default=None,
        description="If set, this component emits a real materializable "
        "`@dg.asset` (with `deps`) instead of a plain op-job — so the "
        "triggered dbt Cloud run can sit in the asset graph with upstream "
        "dependencies, be targeted by automation conditions, etc. `job_name` "
        "is ignored when this is set (no op-job/schedule is created). Richer "
        "per-run trigger fields (`cause`/`schema_override`/`git_branch`/"
        "`git_sha`) are still forwarded via the real dbt Cloud REST API's "
        "trigger-run endpoint; `enriched_dbt_cloud_workspace`'s own "
        "`mirror_jobs: executable` mode only forwards `steps_override` to "
        "the newer Cloud v2 client, so use this instead when you need those.",
    )
    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream asset keys (slash-separated form, e.g. "
        "'raw/snowpipe_landing'). Only used when `asset_name` is set.",
    )
    group_name: Optional[str] = Field(
        default=None, description="Asset group name. Only used when `asset_name` is set.",
    )
    description: Optional[str] = Field(
        default=None,
        description=(
            "Description shown in the Dagster UI -- on the asset (asset shape) or on the job and "
            "its op (job shape). Unset: 'Triggers dbt Cloud job <id> and waits for completion.' "
            "on the asset, no description on the job (as before)."
        ),
    )
    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners -- team names ('team:analytics') or email addresses. Only used when `asset_name` is set (op-jobs have no owners).",
    )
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
            "If True, a failed dbt Cloud call (the run errored or was cancelled, a poll timeout, an "
            "API error) still succeeds, with metadata `failed: true` and `failure_reason`, so "
            "downstream assets keep running (RunMyJobs 'mark completed on error'). Asset shape: the "
            "asset materializes; job shape: the op succeeds with that output metadata. Off by "
            "default (a failure fails the run)."
        ),
    )
    failure_check: Literal["none", "warn"] = Field(
        default="none",
        description=(
            "'warn': declare an asset check `tolerated_failure` on this asset that fails with WARN "
            "severity when its latest materialization recorded a failure that continue_on_failure "
            "tolerated (metadata `failed: true`), so the carried-on failure shows in the UI. Asset "
            "shape (`asset_name`) only. 'none' (default): no check."
        ),
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Key-value tags on the asset in the Dagster catalog. Only used when `asset_name` is set; for the job shape use `tags` (run tags).",
    )

    dry_run: bool = Field(
        default=False,
        description=(
            "Log what would be triggered (job id, cause, any per-run overrides) and skip the "
            "actual dbt Cloud API call -- no resource is looked up, nothing goes over the "
            "network. Output metadata always includes dry_run so a materialization/run history "
            "shows which runs were real."
        ),
    )
    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York "
            "mon,tue,wed,thu,fri'). Outside this window, the run SKIPS cleanly instead of "
            "triggering or failing -- dbt Cloud is not called. Asset shape (`asset_name`): "
            "the asset yields no materialization and real downstream dependents skip too "
            "(not fail). Job shape (`job_name`): the op succeeds without triggering and logs "
            "why (metadata run_window/skipped=true). Checked once per run, before dry_run or "
            "the trigger itself. A malformed spec fails open (never blocks). Unset (default): "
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
    partition_type: Optional[str] = Field(
        default=None,
        description=(
            "Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static', 'multi', "
            "'dynamic', or None for unpartitioned (default). Partitioning this asset lets it share a "
            "partitioned job (e.g. a daily-partitioned job) with other partitioned assets -- Dagster "
            "refuses a partitioned schedule over unpartitioned assets. Asset shape (`asset_name`) "
            "only. A run of a partition substitutes `{partition_key}` in cause, steps_override, "
            "schema_override, git_branch and git_sha."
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
            "`{partition.<column>}` with that row's value in cause, steps_override, schema_override, "
            "git_branch and git_sha (`{partition.key}` is the key). Asset shape (`asset_name`) only. "
            "Leave partition_type unset (or 'static') and partition_values / partition_dimensions "
            "unset. A run must target one partition. Unset (default): no row values."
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
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool (a fixed number of slots shared across "
            "every asset/op using the same pool name, e.g. a dbt Cloud account-level "
            "concurrent-run cap). The pool's own slot count is configured at the deployment "
            "level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here."
        ),
    )
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners'), csv=(), tags=('tags', 'asset_tags'))

    @model_validator(mode="after")
    def _validate_run_window_exclude_dates(self):
        _assert_valid_run_window_calendar(
            self.run_window_exclude_dates, self.run_window_only_on,
            self.run_window_holidays, self.run_window_holiday_calendar,
        )
        return self

    @model_validator(mode="after")
    def _require_job_name_or_asset_name(self):
        if not self.asset_name and not self.job_name:
            raise ValueError("Set either `job_name` (op-job shape) or `asset_name` (asset shape).")
        return self

    @model_validator(mode="after")
    def _validate_asset_shape_only_fields(self):
        partitioned = bool(self.partition_type or self.partition_dimensions or self.partition_rows)
        if not self.asset_name and (partitioned or self.failure_check != "none"):
            raise ValueError(
                "DbtCloudTriggerJobComponent: the partition fields and failure_check need the asset "
                "shape (`asset_name`)."
            )
        if self.partition_rows:
            _partition_rows_def(self.partition_rows, self.partition_type, self.partition_values, self.partition_dimensions)
        if self.backfill_policy is not None and self.backfill_policy not in ("single_run", "multi_run"):
            raise ValueError(f"DbtCloudTriggerJobComponent: backfill_policy must be 'single_run' or 'multi_run', got {self.backfill_policy!r}.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dbt Cloud Trigger Job', editable=True)

    def _run_window_is_closed(self, context) -> bool:
        """True (and logs why) when run_window / run_window_only_on say this run should skip."""
        if _run_window_closed(
            time.time(), self.run_window, exclude_dates=self.run_window_exclude_dates,
            only_on=self.run_window_only_on, holidays=self.run_window_holidays,
            holiday_calendar=self.run_window_holiday_calendar,
        ):
            context.log.info(
                f"run_window={self.run_window!r} run_window_only_on={self.run_window_only_on!r}: outside the "
                f"configured window -- skipping (not failing); dbt Cloud job {self.dbt_cloud_job_id} not triggered."
            )
            return True
        return False

    def _for_partition(self, context, partitioned: bool):
        """This component with the run's partition substituted into the dbt Cloud call's text fields:
        `{partition_key}` (a partitioned run) and `{partition.<column>}` (partition_rows)."""
        if not partitioned:
            return self
        row = _partition_row(self.partition_rows, context)
        try:
            key = context.partition_key
        except Exception:
            key = None

        def _render(value):
            value = _render_partition_row(value, row)
            return _replace_partition_key(value, key) if key is not None else value

        update = {
            name: _render(getattr(self, name))
            for name in ("cause", "steps_override", "schema_override", "git_branch", "git_sha")
            if getattr(self, name) is not None
        }
        return self.model_copy(update=update)

    def _run_trigger_tolerant(self, context, resource) -> Dict[str, Any]:
        """_run_trigger, or (continue_on_failure) the failure recorded as metadata instead of raised."""
        try:
            return self._run_trigger(context, resource)
        except Exception as e:
            if not self.continue_on_failure:
                raise
            reason = (getattr(e, "description", None) or f"{type(e).__name__}: {e}")[:2000]
            context.log.warning(f"dbt Cloud job {self.dbt_cloud_job_id} failed: {reason} -- continue_on_failure=True, carrying on.")
            return {
                "dry_run": dg.MetadataValue.bool(False),
                "dbt_cloud/job_id": self.dbt_cloud_job_id,
                "failed": dg.MetadataValue.bool(True),
                "failure_reason": dg.MetadataValue.text(reason),
            }

    def _run_trigger(self, context, resource) -> Dict[str, Any]:
        """Trigger + (optionally) poll the dbt Cloud job; return a metadata dict.
        Shared by the op-job shape and the asset shape -- same trigger logic either way."""
        _self = self

        # Build **kwargs for the dbt Cloud API's `run_job` / `run_job_and_poll`
        # -- only forward fields the user actually set, so dbt Cloud's own
        # defaults win otherwise.
        kwargs: Dict[str, Any] = {"cause": _self.cause}
        if _self.steps_override is not None:
            kwargs["steps_override"] = _self.steps_override
        if _self.schema_override is not None:
            kwargs["schema_override"] = _self.schema_override
        if _self.git_branch is not None:
            kwargs["git_branch"] = _self.git_branch
        if _self.git_sha is not None:
            kwargs["git_sha"] = _self.git_sha

        if _self.dry_run:
            context.log.info(
                f"[dry_run] would trigger dbt Cloud job {_self.dbt_cloud_job_id} "
                f"(wait_for_completion={_self.wait_for_completion}): {kwargs}"
            )
            return {
                "dry_run": dg.MetadataValue.bool(True),
                "dbt_cloud/job_id": _self.dbt_cloud_job_id,
            }

        if _self.wait_for_completion:
            context.log.info(
                f"Triggering dbt Cloud job {_self.dbt_cloud_job_id} "
                f"(waiting up to {_self.poll_timeout_seconds or 'unlimited'}s)"
            )
            output = resource.run_job_and_poll(
                job_id=_self.dbt_cloud_job_id,
                poll_interval=_self.poll_interval_seconds,
                poll_timeout=_self.poll_timeout_seconds,
                **kwargs,
            )
            # `output` is a DbtCloudOutput with .run_details (dict) +
            # .result (parsed run_results.json when available).
            run_details = getattr(output, "run_details", {}) or {}
            run_id = run_details.get("id")
            run_url = (
                run_details.get("href")
                or resource.build_url_for_job(_self.dbt_cloud_job_id)
            )
            status = run_details.get("status_humanized", "unknown")
            context.log.info(f"dbt Cloud run {run_id} finished: status={status!r}")

            metadata = {
                "dry_run": dg.MetadataValue.bool(False),
                "dbt_cloud/run_id": run_id,
                "dbt_cloud/run_url": dg.MetadataValue.url(run_url) if run_url else "n/a",
                "dbt_cloud/job_id": _self.dbt_cloud_job_id,
                "dbt_cloud/status": status,
            }

            # Emit per-model materialization events so this run edges into
            # the asset graph. `context.log_event` doesn't require declaring
            # these as outputs on the op -- cleaner than yielding
            # AssetMaterialization from a plain @op. (Only meaningful in the
            # op-job shape; the asset shape already IS an asset.)
            for key_str in _self.emit_materializations_for or []:
                context.log_event(
                    dg.AssetMaterialization(
                        asset_key=dg.AssetKey.from_user_string(key_str),
                        description=(
                            f"Materialized via dbt Cloud job {_self.dbt_cloud_job_id} "
                            f"(run {run_id})"
                        ),
                        metadata={
                            "dbt_cloud/run_id": run_id,
                            "dbt_cloud/run_url": dg.MetadataValue.url(run_url) if run_url else "n/a",
                            "dbt_cloud/status": status,
                        },
                    )
                )
            return metadata
        else:
            context.log.info(
                f"Triggering dbt Cloud job {_self.dbt_cloud_job_id} (async — not waiting)"
            )
            run = resource.run_job(job_id=_self.dbt_cloud_job_id, **kwargs)
            run_id = run.get("id") if isinstance(run, dict) else None
            return {
                "dry_run": dg.MetadataValue.bool(False),
                "dbt_cloud/run_id": run_id,
                "dbt_cloud/job_id": _self.dbt_cloud_job_id,
                "dbt_cloud/mode": "async",
            }

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        resource_key = self.dbt_cloud_resource_key
        dry_run = self.dry_run
        _has_run_window = bool(self.run_window or self.run_window_only_on)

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

        # Dagster's `dagster/max_runtime` run tag -- checked by the run-monitoring daemon's
        # `check_run_timeout` (dagster._daemon.monitoring.run_monitoring) against the RUN's
        # own tags, not the op's. On the asset shape this can only be set as an op tag (no
        # job is built here), which Dagster does NOT promote to a run tag by itself -- see
        # the `step_timeout_seconds` field docstring for what the caller still has to do.
        _step_timeout_tag: Dict[str, str] = (
            {"dagster/max_runtime": str(self.step_timeout_seconds)}
            if self.step_timeout_seconds is not None
            else {}
        )

        if self.asset_name:
            partitions_def = _partition_rows_def(self.partition_rows) if self.partition_rows else _build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values,
                self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule,
                cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            )
            backfill_policy = None
            if partitions_def is not None and self.backfill_policy == "single_run":
                backfill_policy = dg.BackfillPolicy.single_run()
            elif partitions_def is not None and self.backfill_policy == "multi_run":
                backfill_policy = dg.BackfillPolicy.multi_run(
                    max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
                )

            @dg.asset(
                key=dg.AssetKey.from_user_string(self.asset_name),
                group_name=self.group_name,
                deps=[dg.AssetKey.from_user_string(d) for d in (self.deps or [])],
                required_resource_keys=None if dry_run else {resource_key},
                retry_policy=_retry_policy,
                pool=self.pool,
                op_tags=_step_timeout_tag or None,
                description=self.description or f"Triggers dbt Cloud job {self.dbt_cloud_job_id} and waits for completion.",
                owners=self.owners or None,
                tags=self.asset_tags or None,
                # Only with a run window configured: lets the asset skip (no materialization,
                # downstream skips) outside the window. Unset -> required output, as before.
                output_required=not _has_run_window,
                partitions_def=partitions_def,
                backfill_policy=backfill_policy,
                freshness_policy=(
                    _freshness_policy_compat(_self.freshness_max_lag_minutes, _self.freshness_cron)
                    if _self.freshness_max_lag_minutes is not None else None
                ),
            )
            def _dbt_cloud_trigger_asset(context: dg.AssetExecutionContext):
                if _has_run_window and _self._run_window_is_closed(context):
                    if _self.on_window_closed == "continue":
                        context.log.info("on_window_closed='continue': materializing with no dbt Cloud call, so downstream assets run.")
                        metadata = _window_closed_metadata(_self.run_window, _self.run_window_only_on)
                        metadata["dbt_cloud/job_id"] = _self.dbt_cloud_job_id
                        yield dg.MaterializeResult(metadata=metadata)
                    return
                resource = None if dry_run else getattr(context.resources, resource_key)
                metadata = _self._for_partition(context, partitions_def is not None)._run_trigger_tolerant(context, resource)
                yield dg.MaterializeResult(metadata=metadata)

            asset_defs_kwargs: Dict[str, Any] = {"assets": [_dbt_cloud_trigger_asset]}
            if _self.failure_check == "warn":
                asset_defs_kwargs["asset_checks"] = [_tolerated_failure_check(dg.AssetKey.from_user_string(self.asset_name))]
            return dg.Definitions(**asset_defs_kwargs)

        @dg.op(
            name=f"{self.job_name}_op",
            required_resource_keys=None if dry_run else {resource_key},
            retry_policy=_retry_policy,
            pool=self.pool,
            description=self.description,
        )
        def _trigger_op(context: dg.OpExecutionContext) -> None:
            if _has_run_window and _self._run_window_is_closed(context):
                context.add_output_metadata({
                    "run_window/skipped": dg.MetadataValue.bool(True),
                    "dbt_cloud/job_id": _self.dbt_cloud_job_id,
                })
                return
            resource = None if dry_run else getattr(context.resources, resource_key)
            metadata = _self._run_trigger_tolerant(context, resource)
            context.add_output_metadata(metadata)

        _job_tags: Dict[str, Any] = {**(self.tags or {}), **_step_timeout_tag}

        @dg.job(name=self.job_name, tags=_job_tags or None, description=self.description)
        def _the_job() -> None:
            _trigger_op()

        defs_kwargs: Dict[str, Any] = {"jobs": [_the_job]}

        if self.schedule:
            default_status = (
                dg.DefaultScheduleStatus.RUNNING
                if self.default_status.upper() == "RUNNING"
                else dg.DefaultScheduleStatus.STOPPED
            )
            defs_kwargs["schedules"] = [
                dg.ScheduleDefinition(
                    name=f"{self.job_name}_schedule",
                    cron_schedule=self.schedule,
                    job=_the_job,
                    default_status=default_status,
                )
            ]

        return dg.Definitions(**defs_kwargs)


def _replace_partition_key(value, key):
    """`{partition_key}` -> the run's partition key, recursively through dicts and lists."""
    if isinstance(value, str):
        return value.replace("{partition_key}", str(key))
    if isinstance(value, dict):
        return {k: _replace_partition_key(v, key) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_replace_partition_key(v, key) for v in value)
    return value

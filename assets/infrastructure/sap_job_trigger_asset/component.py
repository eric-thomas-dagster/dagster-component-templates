"""SAP Job Trigger Asset Component.

Starts an SAP background job (via the SAP-documented XBP -- External Background
Processing -- interface used by third-party schedulers such as RunMyJobs,
Control-M, Automic, Redwood) or a BW process chain, then polls until it
finishes, raising with the SAP job/chain log on failure. Dagster owns the
schedule; SAP executes the work -- the same "trigger external job, poll,
surface the vendor's own error" shape as abinitio_run_asset, just over RFC
instead of REST.

Connection comes from `sap_rfc_resource_key` (a registered sap_rfc_resource).
Install pyrfc + the SAP NW RFC SDK first -- see `sap_rfc_resource`'s README.

NOT verified against a live SAP system -- no pyrfc/SAP sandbox is available in
this repo's development environment (the same constraint sap_rfc_ingestion
already documents). BAPI_XMI_LOGON/BAPI_XMI_CLOSE and the BAPI_XBP_* family are
SAP's own publicly documented External Interface for job scheduling (XBP),
not a guess at an undocumented API. The exact shape of each BAPI's RETURN
table (TYPE/ID/NUMBER/MESSAGE) follows SAP's standard BAPI convention and is
checked generically.

The RSPC_API_* process-chain function modules are widely used in practice
(BW consulting references and third-party function-module catalogs, not an
SAP-supported external interface the way XBP is) -- confirm their exact
signature on your BW release before relying on process_chain mode. Their
importing/exporting parameter names below (I_CHAIN/I_LOGID/E_LOGID/E_STATUS/
E_T_LOG) are taken from those community/catalog sources, not SAP's own
documentation, so they are more trustworthy than a guess but still worth
checking against SE37 on your system: RSPC_API_CHAIN_START takes I_CHAIN
(+ optional I_T_VARIABLES/I_SYNCHRONOUS/I_SIMULATE/I_NOPLAN), returns
E_LOGID, and raises the ABAP exception FAILED on error (surfaced by the RFC
layer itself, not a RETURN table). RSPC_API_CHAIN_GET_STATUS (not
RSPC_API_CHAIN_STATUS, which does not exist) takes I_CHAIN/I_LOGID and
returns E_STATUS/E_MANUAL_ABORT/E_MESSAGE. RSPC_API_CHAIN_GET_LOG (not
RSPC_API_CHAIN_VIEW_LOG, which does not exist) takes I_CHAIN/I_LOGID and
returns a table, E_T_LOG. `status_field`/`success_statuses`/
`failure_statuses` are deliberately configurable rather than hardcoded,
since the exact status vocabulary a given system returns can vary --
process_chain's defaults (G/F success, R/X/J failure) are themselves
forum-sourced, not SAP-documented.
"""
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


def _check_bapi_return(result: dict, call_name: str) -> None:
    """Raise if a BAPI's RETURN parameter signals an error -- the standard BAPI RETURN-table
    convention ({TYPE, ID, NUMBER, MESSAGE, ...} structs; TYPE one of
    S(uccess)/W(arning)/E(rror)/A(bort)/I(nfo)). A BAPI with no RETURN parameter at all is a
    no-op here."""
    ret = result.get("RETURN") if isinstance(result, dict) else None
    if not ret:
        return
    rows = ret if isinstance(ret, list) else [ret]
    errors = [r for r in rows if isinstance(r, dict) and str(r.get("TYPE", "")).strip().upper() in ("E", "A")]
    if errors:
        messages = "; ".join(str(r.get("MESSAGE", r)) for r in errors)
        raise Exception(f"{call_name} failed: {messages}")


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


class SapJobTriggerAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Start an SAP background job or BW process chain and wait for it to finish.

    Two target types:

    **`target_type: background_job`** -- logs on via the XBP external interface
    (`BAPI_XMI_LOGON`), then either starts an already-scheduled job immediately
    (`job_count` set -- `BAPI_XBP_JOB_START_IMMEDIATELY`) or creates and starts a
    new one-step job (`program_name` set -- `BAPI_XBP_JOB_OPEN` /
    `BAPI_XBP_JOB_ADD_ABAP_STEP` / `BAPI_XBP_JOB_CLOSE` / `BAPI_XBP_JOB_START_IMMEDIATELY`),
    polls `BAPI_XBP_JOB_STATUS_GET` (one-character STATUS: P/S/Y/R/F/A), and on
    failure reads `BAPI_XBP_JOB_JOBLOG_READ`.

    ```yaml
    type: dagster_community_components.SapJobTriggerAssetComponent
    attributes:
      asset_key: sap/nightly_close
      sap_rfc_resource_key: sap_ecc
      target_type: background_job
      job_name: ZNIGHTLY_CLOSE
      program_name: ZNIGHTLY_CLOSE_PROG
      variant_name: PROD_VARIANT
      poll_interval_seconds: 30
      timeout_seconds: 7200
    ```

    **`target_type: process_chain`** -- starts a BW process chain
    (`RSPC_API_CHAIN_START`) and polls its status
    (`RSPC_API_CHAIN_GET_STATUS`), reading `RSPC_API_CHAIN_GET_LOG` on failure.

    ```yaml
    type: dagster_community_components.SapJobTriggerAssetComponent
    attributes:
      asset_key: sap/bw_daily_chain
      sap_rfc_resource_key: sap_bw
      target_type: process_chain
      process_chain_id: ZDAILY_LOAD_CHAIN
    ```
    """

    asset_key: str = Field(description="Dagster asset key (e.g. 'sap/nightly_close').")
    sap_rfc_resource_key: str = Field(
        description="Key of a registered sap_rfc_resource (provides the RFC connection)."
    )

    target_type: Literal["background_job", "process_chain"] = Field(
        default="background_job",
        description=(
            "'background_job': start an ABAP background job via the XBP (External Background "
            "Processing) interface. 'process_chain': start a BW process chain."
        ),
    )

    # --- background_job mode -------------------------------------------------
    job_name: Optional[str] = Field(
        default=None,
        description="ABAP background job name (background_job mode; required then).",
    )
    job_count: Optional[str] = Field(
        default=None,
        description=(
            "If set, start this already-scheduled job (job_name + job_count) immediately via "
            "BAPI_XBP_JOB_START_IMMEDIATE, instead of creating a new one-step job. Takes "
            "precedence over program_name/variant_name when both are set."
        ),
    )
    program_name: Optional[str] = Field(
        default=None,
        description=(
            "ABAP program to run as the job's one step, used when job_count is unset -- a new "
            "job is opened (BAPI_XBP_JOB_OPEN), this program added as its only step "
            "(BAPI_XBP_JOB_ADD_STEP), then closed and started immediately (BAPI_XBP_JOB_CLOSE)."
        ),
    )
    variant_name: Optional[str] = Field(
        default=None,
        description="ABAP program variant (optional; program_name's own default variant is used when unset).",
    )
    copy_job: bool = Field(
        default=False,
        description=(
            "Run a TEMPLATE job: copy the existing job job_name/job_count with BAPI_XBP_JOB_COPY "
            "(the copy gets a new job count, in status scheduled), start the copy with "
            "BAPI_XBP_JOB_START_IMMEDIATELY and poll the copy -- the template itself is never "
            "started, so it can be reused every run (RunMyJobs/Control-M 'run copy of job'). "
            "Requires job_count. Default False: job_count's job is started directly, as before."
        ),
    )
    copy_target_job_name: Optional[str] = Field(
        default=None,
        description="copy_job only: name for the copied job (BAPI_XBP_JOB_COPY's TARGET_JOBNAME). Unset: the copy keeps job_name.",
    )

    # --- background_job extensions (all opt-in; NOT verified against a live SAP system) ---
    operation: Literal["run", "monitor", "raise_event", "watch_event"] = Field(
        default="run",
        description=(
            "background_job mode only. 'run' (default): start a job as before. 'monitor': start "
            "nothing -- poll the existing job job_name + job_count (or job_count_selector) until it "
            "finishes. 'raise_event': raise the SAP background event event_id (+ event_param) with "
            "BAPI_XBP_EVENT_RAISE and materialize. 'watch_event': wait until event_id (+ event_param) "
            "is raised in SAP (polls event_history_function for an entry not there when the run started)."
        ),
    )
    job_count_selector: Optional[Literal["first_scheduled", "last_scheduled", "first", "last"]] = Field(
        default=None,
        description=(
            "Resolve the job count at run time by job name (Control-M R3 COPY/monitor 'JobCount' "
            "other than SpecificJob) instead of a fixed job_count: BAPI_XBP_JOB_SELECT with "
            "job_name, ordered by job count. '*_scheduled' selects among jobs in status scheduled "
            "(P) only. Used with copy_job, a plain start, or operation 'monitor'."
        ),
    )
    job_select_params: Optional[Dict[str, Any]] = Field(
        default=None,
        description="job_count_selector only: extra/overriding fields of BAPI_XBP_JOB_SELECT's JOB_SELECT_PARAM (e.g. USERNAME).",
    )
    steps: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "Create a job with several steps (instead of program_name's one ABAP step). Each item: "
            "{type: abap, program, variant?, variant_parameters?, sap_user?, language?} -> "
            "BAPI_XBP_JOB_ADD_ABAP_STEP; {type: external_program, program, parameters?, target_host?, "
            "wait_for_termination? (default true)} -> BAPI_XBP_JOB_ADD_EXT_STEP (EXT_PROGRAM_NAME); "
            "{type: external_command, command, parameters?, operating_system?, target_host?} -> "
            "BAPI_XBP_JOB_ADD_EXT_STEP (EXT_COMMAND_NAME, an SM69 command). Every step also takes "
            "params: {RFC_PARAM: value} merged last, to fix a parameter name on your release."
        ),
    )
    variant_parameters: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Set the variant's selection values at run time before the step is added "
            "(Control-M VariantParameters): BAPI_XBP_VARIANT_CHANGE on program_name/variant_name. "
            "A value is a parameter (scalar), a list (several EQ rows of a select-option) or a "
            "dict {low, high?, sign? (I), option? (EQ/BT...), kind? (P/S)}. Needs variant_name. "
            "Values take {partition_key} / {partition.<column>} in a partitioned run."
        ),
    )
    variant_change_function: str = Field(
        default="BAPI_XBP_VARIANT_CHANGE",
        description="Function module used by variant_parameters (XBP 3.0).",
    )
    variant_change_table: str = Field(
        default="SELINFO",
        description="Name of the selection-table parameter variant_parameters' rows are passed in (rows: SELNAME, KIND, SIGN, OPTION, LOW, HIGH). Check it in SE37 on your release.",
    )
    start_condition: Literal["immediately", "after_event"] = Field(
        default="immediately",
        description=(
            "'immediately' (default, as before): BAPI_XBP_JOB_START_IMMEDIATELY. 'after_event' "
            "(Control-M StartCondition AfterEvent): the created/copied job is released to start when "
            "SAP event start_event_id (+ start_event_param) is raised -- BAPI_XBP_JOB_HEADER_MODIFY "
            "with the event in JOB_HEADER -- then polled until it finishes (timeout_seconds applies)."
        ),
    )
    start_event_id: Optional[str] = Field(default=None, description="start_condition 'after_event': the SAP event ID (SM62).")
    start_event_param: Optional[str] = Field(default=None, description="start_condition 'after_event': the event parameter (optional).")
    start_condition_params: Optional[Dict[str, Any]] = Field(
        default=None,
        description="start_condition 'after_event': extra/overriding parameters of BAPI_XBP_JOB_HEADER_MODIFY (e.g. a different JOB_HEADER field name on your release).",
    )
    event_id: Optional[str] = Field(default=None, description="operation 'raise_event' / 'watch_event': the SAP event ID.")
    event_param: Optional[str] = Field(default=None, description="operation 'raise_event' / 'watch_event': the event parameter (optional).")
    event_history_function: str = Field(
        default="BAPI_XBP_BTC_EVTHISTORY_GET",
        description="operation 'watch_event': function module that lists raised events (XBP 3.0 event history). Rows are matched on EVENTID/EVTID and EVENTPARM/EVTPARM.",
    )
    wait_for_child_jobs: bool = Field(
        default=False,
        description=(
            "Spawned-job detection (Control-M DetectSpawnedJob): after the job finishes, list the "
            "jobs it spawned (BAPI_XBP_JOB_CHILDREN_GET, XBP 3.0 parent/child; the parent-child "
            "function must be switched on in SAP) and wait for each; any child failing fails the run."
        ),
    )
    job_log_to_run_log: bool = Field(
        default=False,
        description="Copy the SAP job log (BAPI_XBP_JOB_JOBLOG_READ) into the Dagster run log after the job ends (Control-M PostJobAction JobLog). Default False: read only on failure, as before.",
    )
    job_log_path: Optional[str] = Field(
        default=None,
        description="Also write the job log to this local file after the job ends. Tokens: {job_name}, {job_count}, {run_id}.",
    )
    spool_path: Optional[str] = Field(
        default=None,
        description="Write the spool list of step spool_step_number (BAPI_XBP_JOB_SPOOLLIST_READ) to this local file after a successful job (Control-M PostJobAction Spool). Tokens as job_log_path.",
    )
    spool_step_number: int = Field(default=1, description="spool_path only: the job step whose spool list is read.")

    # --- process_chain mode --------------------------------------------------
    process_chain_id: Optional[str] = Field(
        default=None,
        description="BW process chain technical ID (process_chain mode; required then).",
    )
    restart_failed_chain_attempts: int = Field(
        default=0,
        description=(
            "process_chain only: when the chain fails, restart it from the failed process up to this "
            "many times (RSPC_API_CHAIN_RESTART with the run's log id, Control-M RerunOption) and keep "
            "polling the same run. Default 0: a failure fails the asset, as before."
        ),
    )

    # --- XBP external-interface logon (background_job mode only) ------------
    xmi_ext_company: str = Field(
        default="Dagster",
        description="BAPI_XMI_LOGON EXTCOMPANY value -- required by the XBP interface; identifies the calling external company/organization.",
    )
    xmi_ext_product: str = Field(
        default="dagster-community-components",
        description="BAPI_XMI_LOGON EXTPRODUCT value -- required by the XBP interface; identifies the calling external product.",
    )
    xmi_interface: str = Field(
        default="XBP",
        description="BAPI_XMI_LOGON INTERFACE value -- the external interface this component identifies itself as.",
    )
    xmi_version: str = Field(default="3.0", description="BAPI_XMI_LOGON VERSION value.")
    external_user_name: str = Field(
        default="DAGSTER",
        description=(
            "EXTERNAL_USER_NAME sent on every XBP call -- required by BAPI_XBP_JOB_OPEN / "
            "_ADD_ABAP_STEP / _CLOSE / _START_IMMEDIATELY; optional on _STATUS_GET / "
            "_JOBLOG_READ (sent there too, for consistency)."
        ),
    )
    target_server: Optional[str] = Field(
        default=None,
        description="Optional application server to run the job on (BAPI_XBP_JOB_START_IMMEDIATELY / _CLOSE's TARGET_SERVER).",
    )
    job_class: Optional[str] = Field(
        default=None,
        description="Optional ABAP job class (BAPI_XBP_JOB_OPEN's JOBCLASS, e.g. 'A'/'B'/'C').",
    )

    # --- Polling --------------------------------------------------------------
    poll_interval_seconds: float = Field(default=15.0, description="Seconds between status polls.")
    timeout_seconds: int = Field(
        default=3600,
        description="Max seconds to wait for the job/chain to finish before raising a timeout error.",
    )
    status_field: Optional[str] = Field(
        default=None,
        description=(
            "Field name read off the status-poll response to determine job/chain state. Defaults "
            "by target_type when unset: background_job -> 'STATUS' (BAPI_XBP_JOB_STATUS_GET's "
            "documented one-character STATUS code); process_chain -> 'E_STATUS' "
            "(RSPC_API_CHAIN_GET_STATUS's exporting parameter)."
        ),
    )
    success_statuses: Optional[List[str]] = Field(
        default=None,
        description=(
            "status_field values (case-insensitive) treated as success. Defaults by target_type "
            "when unset: background_job -> ['F'] (BAPI_XBP_JOB_STATUS_GET's documented "
            "one-character STATUS code for 'finished'); process_chain -> ['G','F'] (forum-sourced "
            "RSPCLOGCHAIN/RSPC_API_CHAIN_GET_STATUS codes for 'completed' -- not SAP-documented; "
            "confirm on your BW system)."
        ),
    )
    failure_statuses: Optional[List[str]] = Field(
        default=None,
        description=(
            "status_field values (case-insensitive) treated as failure. Any other value keeps "
            "polling. Defaults by target_type when unset: background_job -> ['A'] ('cancelled'); "
            "process_chain -> ['R','X','J'] (forum-sourced 'ended with errors'/'cancelled' codes "
            "-- not SAP-documented)."
        ),
    )
    trigger_params: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Extra kwargs merged into the trigger call (e.g. job-step print parameters not covered by variant_name).",
    )

    dry_run: bool = Field(
        default=False,
        description=(
            "Log what would be triggered and skip opening a connection entirely -- no resource "
            "is looked up, no RFC call is made. Output metadata always includes dry_run so a "
            "materialization history shows which runs were real."
        ),
    )
    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '22:00-05:00 Europe/Berlin "
            "mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of "
            "triggering or failing -- no SAP job/chain is started, and real downstream "
            "dependents skip too (not fail). Checked once per materialization, before any RFC "
            "call. A malformed spec fails open (never blocks). Unset (default): always runs."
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
            "refuses a partitioned schedule over unpartitioned assets. A run of a partition "
            "substitutes `{partition_key}` in job_name, program_name, variant_name, "
            "copy_target_job_name, process_chain_id and trigger_params values."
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
            "`{partition.<column>}` with that row's value in job_name, program_name, variant_name, "
            "copy_target_job_name, process_chain_id and trigger_params values (`{partition.key}` is the "
            "key) -- e.g. a loop of SAP_AbapRun over rows of program + variant. "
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
            "every asset/op using the same pool name, e.g. a cap on concurrent SAP "
            "background-job triggers). The pool's own slot count is configured at the "
            "deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not "
            "here."
        ),
    )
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

    group_name: Optional[str] = Field(default="sap", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(
        default=None, description="Asset owners -- team names ('team:analytics') or email addresses."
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
            "If True, a failed SAP run (a failure status, a BAPI error, a timeout, a manual abort) "
            "still materializes the asset successfully, with metadata `failed: true` and "
            "`failure_reason` (the job log included), so downstream assets keep running (RunMyJobs "
            "'mark completed on error'). Off by default (a failure fails the run)."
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
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None, description="Additional key-value tags applied to the asset in the Dagster catalog."
    )
    kinds: Optional[List[str]] = Field(
        default=None, description="Asset kinds for the catalog. Auto-includes 'sap' if empty."
    )

    retry_policy_max_retries: Optional[int] = Field(
        default=None, description="Max retries on asset failure. Defines a RetryPolicy."
    )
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
        if isinstance(data, dict) and isinstance(data.get("job_count"), int) and not isinstance(data.get("job_count"), bool):
            # JOBCOUNT is CHAR 8 of digits: an unquoted 00123456 reads as 123456, so pad it back.
            data = {**data, "job_count": str(data["job_count"]).zfill(8)}
        return coerce_field_shapes(
            data,
            lists=("deps", "owners", "kinds", "success_statuses", "failure_statuses"),
            tags=("asset_tags",),
            # SAP ids and names are strings, but a YAML scalar like 12345678 (or a Jinja-rendered
            # '12345678') reaches the model as an int: accept it and keep it as text.
            strs=(
                "job_count", "job_name", "copy_target_job_name", "job_class", "program_name",
                "variant_name", "process_chain_id", "event_id", "event_param", "start_event_id",
                "start_event_param", "target_server", "external_user_name", "spool_path",
            ),
        )

    @model_validator(mode="after")
    def _validate_run_window_exclude_dates(self):
        _assert_valid_run_window_calendar(
            self.run_window_exclude_dates, self.run_window_only_on,
            self.run_window_holidays, self.run_window_holiday_calendar,
        )
        return self

    @model_validator(mode="after")
    def _validate_target(self):
        if self.target_type == "background_job":
            name = "SapJobTriggerAssetComponent"
            if self.operation in ("raise_event", "watch_event"):
                if not self.event_id:
                    raise ValueError(f"{name}: operation={self.operation!r} requires event_id.")
                return self
            if not self.job_name:
                raise ValueError(f"{name}: target_type='background_job' requires job_name.")
            has_count = bool(self.job_count or self.job_count_selector)
            if self.operation == "monitor":
                if not has_count:
                    raise ValueError(f"{name}: operation='monitor' requires job_count or job_count_selector.")
            else:
                if self.copy_job and not has_count:
                    raise ValueError(
                        f"{name}: copy_job requires job_count or job_count_selector (the template job to copy)."
                    )
                if not has_count and not self.program_name and not self.steps:
                    raise ValueError(
                        f"{name}: target_type='background_job' requires job_count "
                        "(start an already-scheduled job), program_name (create+start a new one-step job) "
                        "or steps (create+start a job with several steps)."
                    )
            if self.program_name and self.steps:
                raise ValueError(f"{name}: set program_name or steps, not both.")
            for i, step in enumerate(self.steps or []):
                kind = step.get("type", "abap")
                if kind not in ("abap", "external_program", "external_command"):
                    raise ValueError(f"{name}: steps[{i}].type must be abap, external_program or external_command, got {kind!r}.")
                need = "command" if kind == "external_command" else "program"
                if not step.get(need):
                    raise ValueError(f"{name}: steps[{i}] ({kind}) requires {need}.")
                if step.get("variant_parameters") and not step.get("variant"):
                    raise ValueError(f"{name}: steps[{i}].variant_parameters requires variant.")
            if self.variant_parameters and not self.variant_name:
                raise ValueError(f"{name}: variant_parameters requires variant_name (the variant to change).")
            if self.start_condition == "after_event" and not self.start_event_id:
                raise ValueError(f"{name}: start_condition='after_event' requires start_event_id.")
        else:
            if not self.process_chain_id:
                raise ValueError("SapJobTriggerAssetComponent: target_type='process_chain' requires process_chain_id.")
        return self

    @model_validator(mode="after")
    def _validate_partitions(self):
        if self.partition_rows:
            _partition_rows_def(self.partition_rows, self.partition_type, self.partition_values, self.partition_dimensions)
        if self.backfill_policy is not None and self.backfill_policy not in ("single_run", "multi_run"):
            raise ValueError(f"SapJobTriggerAssetComponent: backfill_policy must be 'single_run' or 'multi_run', got {self.backfill_policy!r}.")
        return self

    @model_validator(mode="after")
    def _apply_status_defaults(self):
        if self.status_field is None:
            self.status_field = "STATUS" if self.target_type == "background_job" else "E_STATUS"
        if self.success_statuses is None:
            self.success_statuses = ["F"] if self.target_type == "background_job" else ["G", "F"]
        if self.failure_statuses is None:
            self.failure_statuses = ["A"] if self.target_type == "background_job" else ["R", "X", "J"]
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Sap Job Trigger Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        kinds = set(component.kinds) if component.kinds else {"sap"}
        dry_run = component.dry_run
        run_window = component.run_window
        rk = component.sap_rfc_resource_key
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]
        partitions_def = _partition_rows_def(component.partition_rows) if component.partition_rows else _build_partitions_def(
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
                description=component.description
                or f"Trigger and wait for SAP {component.target_type} ({component.job_name or component.process_chain_id})",
                is_required=False,
                kinds=kinds,
                owners=component.owners or None,
                tags=component.asset_tags or None,
                freshness_policy=_freshness_policy_compat(component.freshness_max_lag_minutes, component.freshness_cron) if component.freshness_max_lag_minutes is not None else None,
            ),
        }

        @dg.multi_asset(
            name=dg.AssetKey(component.asset_key.split("/")).to_python_identifier(),
            outs=outs,
            group_name=component.group_name,
            deps=deps_keys,
            required_resource_keys=({rk} | ({_resource_gate_key(component.resource_gate)} if component.resource_gate else set())) if not dry_run else None,
            retry_policy=_retry_policy,
            pool=component.pool,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
        )
        def _sap_job_trigger_asset(context: dg.AssetExecutionContext):
            gate_spec = component.resource_gate
            if not gate_spec or dry_run or _run_window_closed(
                time.time(), run_window, exclude_dates=self.run_window_exclude_dates,
                only_on=self.run_window_only_on, holidays=self.run_window_holidays,
                holiday_calendar=self.run_window_holiday_calendar,
            ):
                yield from _sap_job_trigger_asset_body(context)
                return
            with _resource_gate_hold(context, gate_spec):
                yield from _sap_job_trigger_asset_body(context)

        def _sap_job_trigger_asset_body(context: dg.AssetExecutionContext):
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
                    yield dg.MaterializeResult(metadata=_window_closed_metadata(run_window, component.run_window_only_on))
                return
            run_component = _for_partition(context)
            if dry_run:
                yield _dry_run_preview(context, run_component)
                return
            try:
                result = _execute(context, run_component)
            except Exception as e:
                if not component.continue_on_failure:
                    raise
                reason = (getattr(e, "description", None) or f"{type(e).__name__}: {e}")[:2000]
                context.log.warning(f"SAP run failed: {reason} -- continue_on_failure=True, materializing anyway.")
                yield dg.MaterializeResult(metadata={
                    "sap/target_type": dg.MetadataValue.text(run_component.target_type),
                    "sap/job_name": dg.MetadataValue.text(run_component.job_name or ""),
                    "sap/process_chain_id": dg.MetadataValue.text(run_component.process_chain_id or ""),
                    "dry_run": dg.MetadataValue.bool(False),
                    "failed": dg.MetadataValue.bool(True),
                    "failure_reason": dg.MetadataValue.text(reason),
                })
                return
            yield result

        def _for_partition(context: dg.AssetExecutionContext):
            """The component with this run's partition substituted into its SAP names:
            `{partition_key}` (a partitioned run) and `{partition.<column>}` (partition_rows)."""
            if partitions_def is None:
                return component
            row = _partition_row(component.partition_rows, context)
            try:
                key = context.partition_key
            except Exception:
                key = None

            def _render(value):
                value = _render_partition_row(value, row)
                return _replace_partition_key(value, key) if key is not None else value

            update = {
                name: _render(getattr(component, name))
                for name in _PARTITION_RENDERED_FIELDS if getattr(component, name) is not None
            }
            if row is not None:
                context.log.info(f"partition_rows: row {row}")
            return component.model_copy(update=update)

        def _dry_run_preview(context: dg.AssetExecutionContext, component) -> dg.MaterializeResult:
            if component.target_type == "background_job" and component.operation in ("raise_event", "watch_event"):
                verb = "raise" if component.operation == "raise_event" else "wait for"
                context.log.info(f"[dry_run] would XMI-logon then {verb} SAP event {component.event_id} ({component.event_param or ''})")
            elif component.target_type == "background_job":
                count = component.job_count or (f"<{component.job_count_selector}>" if component.job_count_selector else None)
                action = (
                    f"monitor job_count={count} (start nothing)"
                    if component.operation == "monitor"
                    else f"copy job_count={count} (BAPI_XBP_JOB_COPY) and start the copy"
                    if component.copy_job
                    else f"start job_count={count}"
                    if count
                    else f"create+start a job with {len(component.steps)} step(s)"
                    if component.steps
                    else f"create+start program={component.program_name} variant={component.variant_name or '(default)'}"
                )
                if component.start_condition == "after_event" and component.operation != "monitor":
                    action += f" after SAP event {component.start_event_id}"
                if component.variant_parameters:
                    action += f" with variant values {sorted(component.variant_parameters)}"
                context.log.info(f"[dry_run] would XMI-logon then {action} for job_name={component.job_name}")
            else:
                context.log.info(f"[dry_run] would start process_chain_id={component.process_chain_id}")
            metadata = {
                "dry_run": dg.MetadataValue.bool(True),
                "sap/target_type": dg.MetadataValue.text(component.target_type),
            }
            if partitions_def is not None:
                metadata["sap/job_name"] = dg.MetadataValue.text(component.job_name or "")
                metadata["sap/program_name"] = dg.MetadataValue.text(component.program_name or "")
                metadata["sap/variant_name"] = dg.MetadataValue.text(component.variant_name or "")
            return dg.MaterializeResult(metadata=metadata)

        def _execute(context: dg.AssetExecutionContext, component) -> dg.MaterializeResult:
            resource = getattr(context.resources, rk)
            eu = component.external_user_name
            with resource.connection() as conn:
                run_id = None
                run_job_name = component.job_name  # the copy's name under copy_job
                jobcount = component.job_count
                restarts = 0

                def _call(fn, **kwargs):
                    result = conn.call(fn, **kwargs)
                    _check_bapi_return(result, fn)
                    return result

                def _start(name, count, extra=None):
                    """Start (or release on an event) an existing/created/copied job."""
                    if component.start_condition == "after_event":
                        header: Dict[str, Any] = {"EVENTID": component.start_event_id}
                        if component.start_event_param:
                            header["EVENTPARM"] = component.start_event_param
                        params: Dict[str, Any] = {
                            "JOBNAME": name, "JOBCOUNT": count, "EXTERNAL_USER_NAME": eu, "JOB_HEADER": header,
                        }
                        params.update(component.start_condition_params or {})
                        _call("BAPI_XBP_JOB_HEADER_MODIFY", **params)
                        context.log.info(
                            f"Job {name}/{count} released to start after SAP event {component.start_event_id}"
                            + (f" ({component.start_event_param})" if component.start_event_param else "")
                        )
                        return
                    params = {"JOBNAME": name, "JOBCOUNT": count, "EXTERNAL_USER_NAME": eu}
                    if component.target_server:
                        params["TARGET_SERVER"] = component.target_server
                    params.update(extra or {})
                    _call("BAPI_XBP_JOB_START_IMMEDIATELY", **params)

                def _change_variant(program, variant, values):
                    rows = _variant_selection_rows(values)
                    _call(
                        component.variant_change_function,
                        ABAP_PROGRAM_NAME=program, ABAP_VARIANT_NAME=variant, EXTERNAL_USER_NAME=eu,
                        **{component.variant_change_table: rows},
                    )
                    context.log.info(f"Variant {program}/{variant}: set {', '.join(r['SELNAME'] for r in rows)}")

                def _add_step(count, step):
                    kind = step.get("type", "abap")
                    params: Dict[str, Any] = {"JOBNAME": component.job_name, "JOBCOUNT": count, "EXTERNAL_USER_NAME": eu}
                    if kind == "abap":
                        if step.get("variant_parameters"):
                            _change_variant(step["program"], step["variant"], step["variant_parameters"])
                        params["ABAP_PROGRAM_NAME"] = step["program"]
                        if step.get("variant"):
                            params["ABAP_VARIANT_NAME"] = step["variant"]
                        if step.get("sap_user"):
                            params["SAP_USER_NAME"] = step["sap_user"]
                        if step.get("language"):
                            params["LANGUAGE"] = step["language"]
                        fn = "BAPI_XBP_JOB_ADD_ABAP_STEP"
                    elif kind == "external_program":
                        params["EXT_PROGRAM_NAME"] = step["program"]
                        if step.get("parameters"):
                            params["EXT_PROGRAM_PARAMETERS"] = str(step["parameters"])
                        if step.get("target_host"):
                            params["TARGET_HOST"] = step["target_host"]
                        params["WAIT_FOR_TERMINATION"] = "X" if step.get("wait_for_termination", True) else ""
                        fn = "BAPI_XBP_JOB_ADD_EXT_STEP"
                    else:  # external_command (an SM69 command)
                        params["EXT_COMMAND_NAME"] = step["command"]
                        if step.get("parameters"):
                            params["EXT_COMMAND_PARAMETERS"] = str(step["parameters"])
                        if step.get("operating_system"):
                            params["OPERATING_SYSTEM"] = step["operating_system"]
                        if step.get("target_host"):
                            params["TARGET_HOST"] = step["target_host"]
                        fn = "BAPI_XBP_JOB_ADD_EXT_STEP"
                    params.update(step.get("params") or {})
                    _call(fn, **params)

                def _select_job_count(name):
                    scheduled_only = component.job_count_selector.endswith("_scheduled")
                    select: Dict[str, Any] = {"JOBNAME": name, "USERNAME": "*"}
                    flags = ("PRELIM",) if scheduled_only else ("PRELIM", "SCHEDUL", "READY", "RUNNING", "FINISHED", "ABORTED")
                    select.update({f: "X" for f in flags})
                    select.update(component.job_select_params or {})
                    result = _call("BAPI_XBP_JOB_SELECT", JOB_SELECT_PARAM=select, EXTERNAL_USER_NAME=eu)
                    rows = [r for r in (result.get("SELECTED_JOBS") or []) if isinstance(r, dict) and r.get("JOBCOUNT")]
                    rows = [r for r in rows if str(r.get("JOBNAME", name)).strip() == name]
                    if scheduled_only:
                        rows = [r for r in rows if str(r.get("STATUS", "P")).strip().upper() == "P"]
                    if not rows:
                        raise Exception(
                            f"job_count_selector={component.job_count_selector!r}: BAPI_XBP_JOB_SELECT found no "
                            f"{'scheduled ' if scheduled_only else ''}job named {name!r}."
                        )
                    rows.sort(key=lambda r: str(r["JOBCOUNT"]).strip())
                    chosen = rows[0] if component.job_count_selector.startswith("first") else rows[-1]
                    count = str(chosen["JOBCOUNT"]).strip()
                    context.log.info(f"job_count_selector={component.job_count_selector!r}: {name} -> job count {count} (of {len(rows)})")
                    return count

                def _status_of(name, count):
                    data = conn.call("BAPI_XBP_JOB_STATUS_GET", JOBNAME=name, JOBCOUNT=count, EXTERNAL_USER_NAME=eu)
                    return str(data.get(component.status_field, "")).strip().upper()

                def _read_joblog(name, count):
                    log_result = conn.call("BAPI_XBP_JOB_JOBLOG_READ", JOBNAME=name, JOBCOUNT=count, EXTERNAL_USER_NAME=eu)
                    lines = log_result.get("JOB_PROTOCOL") or log_result.get("JOB_PROTOCOL_NEW") or []
                    return "\n".join(str(l.get("MESSAGE", l)) if isinstance(l, dict) else str(l) for l in lines)

                def _token_path(path):
                    return path.format(job_name=run_job_name or "", job_count=jobcount or "", run_id=run_id or "")

                def _write(path, text):
                    import os
                    target = _token_path(path)
                    parent = os.path.dirname(target)
                    if parent:
                        os.makedirs(parent, exist_ok=True)
                    with open(target, "w", encoding="utf-8") as f:
                        f.write(text)
                    return target

                def _after_success(metadata):
                    """Spawned jobs, job log and spool copies after the job finished OK (background_job)."""
                    succ = {s.upper() for s in component.success_statuses}
                    fail = {s.upper() for s in component.failure_statuses}
                    if component.wait_for_child_jobs:
                        res = _call("BAPI_XBP_JOB_CHILDREN_GET", JOBNAME=run_job_name, JOBCOUNT=jobcount, EXTERNAL_USER_NAME=eu)
                        children = [
                            (str(c.get("JOBNAME", "")).strip(), str(c.get("JOBCOUNT", "")).strip())
                            for c in (res.get("JOB_CHILDREN") or []) if isinstance(c, dict)
                        ]
                        pending = dict.fromkeys(children)
                        waited = 0.0
                        failed = []
                        while pending and waited <= component.timeout_seconds:
                            for child in list(pending):
                                try:
                                    status = _status_of(*child)
                                except Exception as e:
                                    context.log.warning(f"child {child}: poll error {e}")
                                    continue
                                if status in succ:
                                    pending.pop(child)
                                elif status in fail:
                                    pending.pop(child)
                                    failed.append((child, status))
                            if pending:
                                time.sleep(component.poll_interval_seconds)
                                waited += component.poll_interval_seconds
                        if failed:
                            detail = "; ".join(f"{n}/{c} status={s}: {_read_joblog(n, c)}" for (n, c), s in failed)
                            raise Exception(f"SAP job {run_job_name}/{jobcount}: spawned job(s) failed: {detail}")
                        if pending:
                            raise Exception(f"SAP job {run_job_name}/{jobcount}: spawned job(s) still running after {component.timeout_seconds}s: {list(pending)}")
                        metadata["sap/child_jobs"] = dg.MetadataValue.json([f"{n}/{c}" for n, c in children])
                    if component.job_log_to_run_log or component.job_log_path:
                        text = _read_joblog(run_job_name, jobcount)
                        if component.job_log_to_run_log:
                            context.log.info(f"SAP job log {run_job_name}/{jobcount}:\n{text}")
                        if component.job_log_path:
                            metadata["sap/job_log_path"] = dg.MetadataValue.path(_write(component.job_log_path, text))
                    if component.spool_path:
                        res = _call(
                            "BAPI_XBP_JOB_SPOOLLIST_READ", JOBNAME=run_job_name, JOBCOUNT=jobcount,
                            EXTERNAL_USER_NAME=eu, STEP_NUMBER=component.spool_step_number,
                        )
                        rows = res.get("SPOOL_LIST") or res.get("SPOOL_LIST_PLAIN") or []

                        def _line(r):
                            if isinstance(r, dict):
                                for key in ("LINE", "LINES", "TEXT"):
                                    if key in r:
                                        return str(r[key])
                                return " ".join(str(v) for v in r.values())
                            return str(r)

                        metadata["sap/spool_path"] = dg.MetadataValue.path(_write(component.spool_path, "\n".join(_line(r) for r in rows)))
                    return metadata

                try:
                    if component.target_type == "background_job":
                        _call(
                            "BAPI_XMI_LOGON",
                            EXTCOMPANY=component.xmi_ext_company,
                            EXTPRODUCT=component.xmi_ext_product,
                            INTERFACE=component.xmi_interface,
                            VERSION=component.xmi_version,
                        )

                        if component.operation == "raise_event":
                            params: Dict[str, Any] = {"EVENTID": component.event_id, "EXTERNAL_USER_NAME": eu}
                            if component.event_param:
                                params["EVENTPARM"] = component.event_param
                            params.update(component.trigger_params or {})
                            _call("BAPI_XBP_EVENT_RAISE", **params)
                            context.log.info(f"Raised SAP event {component.event_id} ({component.event_param or ''})")
                            return dg.MaterializeResult(metadata={
                                "sap/target_type": dg.MetadataValue.text("background_job"),
                                "sap/operation": dg.MetadataValue.text("raise_event"),
                                "sap/event_id": dg.MetadataValue.text(component.event_id),
                                "sap/event_param": dg.MetadataValue.text(component.event_param or ""),
                                "dry_run": dg.MetadataValue.bool(False),
                            })

                        if component.operation == "watch_event":
                            def _event_rows():
                                params = {"EXTERNAL_USER_NAME": eu}
                                params.update(component.trigger_params or {})
                                result = _call(component.event_history_function, **params)
                                for value in result.values():
                                    if isinstance(value, list):
                                        return [r for r in value if isinstance(r, dict)]
                                return []

                            def _matches(r):
                                rid = str(r.get("EVENTID", r.get("EVTID", ""))).strip()
                                rparm = str(r.get("EVENTPARM", r.get("EVTPARM", ""))).strip()
                                return rid == component.event_id and (component.event_param is None or rparm == component.event_param)

                            def _ident(r):
                                return tuple(sorted((k, str(v)) for k, v in r.items()))

                            seen = {_ident(r) for r in _event_rows() if _matches(r)}
                            waited = 0.0
                            while waited < component.timeout_seconds:
                                time.sleep(component.poll_interval_seconds)
                                waited += component.poll_interval_seconds
                                try:
                                    new = [r for r in _event_rows() if _matches(r) and _ident(r) not in seen]
                                except Exception as e:
                                    context.log.warning(f"Poll error: {e}")
                                    continue
                                if new:
                                    context.log.info(f"SAP event {component.event_id} raised: {new[0]}")
                                    return dg.MaterializeResult(metadata={
                                        "sap/target_type": dg.MetadataValue.text("background_job"),
                                        "sap/operation": dg.MetadataValue.text("watch_event"),
                                        "sap/event_id": dg.MetadataValue.text(component.event_id),
                                        "sap/event_param": dg.MetadataValue.text(component.event_param or ""),
                                        "sap/event": dg.MetadataValue.json({k: str(v) for k, v in new[0].items()}),
                                        "dry_run": dg.MetadataValue.bool(False),
                                    })
                            raise Exception(
                                f"SAP event {component.event_id} ({component.event_param or 'any parameter'}) was not "
                                f"raised within {component.timeout_seconds}s."
                            )

                        if component.job_count_selector:
                            jobcount = _select_job_count(component.job_name)

                        if component.operation == "monitor":
                            context.log.info(f"Monitoring existing SAP job {run_job_name}/{jobcount} (nothing started)")
                        elif component.copy_job:
                            copy_params: Dict[str, Any] = {
                                "SOURCE_JOBNAME": component.job_name,
                                "SOURCE_JOBCOUNT": jobcount,
                                "EXTERNAL_USER_NAME": eu,
                            }
                            if component.copy_target_job_name:
                                copy_params["TARGET_JOBNAME"] = component.copy_target_job_name
                            copy_result = _call("BAPI_XBP_JOB_COPY", **copy_params)
                            new_count = copy_result.get("TARGET_JOBCOUNT")
                            if not new_count:
                                raise Exception("BAPI_XBP_JOB_COPY returned no TARGET_JOBCOUNT")
                            copied_job_name = component.copy_target_job_name or component.job_name
                            context.log.info(
                                f"Copied template job {component.job_name}/{jobcount} -> {copied_job_name}/{new_count}"
                            )
                            run_job_name, jobcount = copied_job_name, new_count
                            _start(run_job_name, jobcount, component.trigger_params)
                        elif jobcount:
                            _start(component.job_name, jobcount, component.trigger_params)
                        else:
                            open_params: Dict[str, Any] = {"JOBNAME": component.job_name, "EXTERNAL_USER_NAME": eu}
                            if component.job_class:
                                open_params["JOBCLASS"] = component.job_class
                            open_result = _call("BAPI_XBP_JOB_OPEN", **open_params)
                            jobcount = open_result.get("JOBCOUNT")
                            if component.steps:
                                for step in component.steps:
                                    _add_step(jobcount, step)
                            else:
                                if component.variant_parameters:
                                    _change_variant(component.program_name, component.variant_name, component.variant_parameters)
                                step_params: Dict[str, Any] = {
                                    "JOBNAME": component.job_name,
                                    "JOBCOUNT": jobcount,
                                    "EXTERNAL_USER_NAME": eu,
                                    "ABAP_PROGRAM_NAME": component.program_name,
                                }
                                if component.variant_name:
                                    step_params["ABAP_VARIANT_NAME"] = component.variant_name
                                step_params.update(component.trigger_params or {})
                                _call("BAPI_XBP_JOB_ADD_ABAP_STEP", **step_params)

                            close_params: Dict[str, Any] = {
                                "JOBNAME": component.job_name,
                                "JOBCOUNT": jobcount,
                                "EXTERNAL_USER_NAME": eu,
                            }
                            if component.target_server:
                                close_params["TARGET_SERVER"] = component.target_server
                            _call("BAPI_XBP_JOB_CLOSE", **close_params)
                            _start(component.job_name, jobcount)
                        run_id = str(jobcount)
                        context.log.info(f"SAP background job {'monitored' if component.operation == 'monitor' else 'triggered'}. job_name={run_job_name} jobcount={run_id}")

                        def _poll():
                            return conn.call(
                                "BAPI_XBP_JOB_STATUS_GET",
                                JOBNAME=run_job_name,
                                JOBCOUNT=jobcount,
                                EXTERNAL_USER_NAME=eu,
                            )

                        def _joblog():
                            try:
                                return _read_joblog(run_job_name, jobcount)
                            except Exception as e:
                                return f"(could not read job log: {e})"
                    else:
                        params = {"I_CHAIN": component.process_chain_id}
                        params.update(component.trigger_params or {})
                        start_result = conn.call("RSPC_API_CHAIN_START", **params)
                        run_id = str(start_result.get("E_LOGID") or component.process_chain_id)
                        context.log.info(
                            f"SAP process chain triggered. process_chain_id={component.process_chain_id} run_id={run_id}"
                        )

                        def _poll():
                            return conn.call(
                                "RSPC_API_CHAIN_GET_STATUS", I_CHAIN=component.process_chain_id, I_LOGID=run_id,
                            )

                        def _joblog():
                            try:
                                log_result = conn.call(
                                    "RSPC_API_CHAIN_GET_LOG", I_CHAIN=component.process_chain_id, I_LOGID=run_id,
                                )
                                lines = log_result.get("E_T_LOG") or []
                                def _line_text(l):
                                    if not isinstance(l, dict):
                                        return str(l)
                                    for key in ("MESSAGE", "MSGTEXT", "TEXT", "VALUE"):
                                        if key in l:
                                            return str(l[key])
                                    return str(l)
                                return "\n".join(_line_text(l) for l in lines)
                            except Exception as e:
                                return f"(could not read process chain log: {e})"

                    elapsed = 0.0
                    while elapsed < component.timeout_seconds:
                        time.sleep(component.poll_interval_seconds)
                        elapsed += component.poll_interval_seconds
                        try:
                            status_data = _poll()
                        except Exception as e:
                            context.log.warning(f"Poll error: {e}")
                            continue
                        raw_status = str(status_data.get(component.status_field, "")).strip().upper()
                        context.log.info(f"SAP {component.target_type} {run_id} status: {raw_status or '(empty)'}")
                        if component.target_type == "process_chain" and isinstance(status_data, dict) and status_data.get("E_MANUAL_ABORT"):
                            # RSPC_API_CHAIN_GET_STATUS's manual-abort flag -- treat as failure even
                            # if E_STATUS hasn't settled into one of failure_statuses yet.
                            log_text = _joblog()
                            raise Exception(
                                f"SAP process_chain {run_id} manually aborted (E_MANUAL_ABORT). {log_text}"
                            )
                        if raw_status in {s.upper() for s in component.success_statuses}:
                            metadata = {
                                "sap/target_type": dg.MetadataValue.text(component.target_type),
                                "sap/run_id": dg.MetadataValue.text(run_id),
                                "sap/status": dg.MetadataValue.text(raw_status),
                                "sap/job_name": dg.MetadataValue.text(run_job_name or ""),
                                "sap/process_chain_id": dg.MetadataValue.text(component.process_chain_id or ""),
                                "dry_run": dg.MetadataValue.bool(False),
                            }
                            if component.target_type == "background_job":
                                if component.operation != "run":
                                    metadata["sap/operation"] = dg.MetadataValue.text(component.operation)
                                metadata = _after_success(metadata)
                            elif restarts:
                                metadata["sap/restarts"] = dg.MetadataValue.int(restarts)
                            return dg.MaterializeResult(metadata=metadata)
                        if raw_status in {s.upper() for s in component.failure_statuses}:
                            if component.target_type == "process_chain" and restarts < component.restart_failed_chain_attempts:
                                restarts += 1
                                context.log.warning(
                                    f"SAP process_chain {run_id} status={raw_status}: restarting from the failed "
                                    f"process (RSPC_API_CHAIN_RESTART, attempt {restarts}/{component.restart_failed_chain_attempts}). "
                                    f"{_joblog()}"
                                )
                                restart_result = conn.call(
                                    "RSPC_API_CHAIN_RESTART", I_CHAIN=component.process_chain_id, I_LOGID=run_id,
                                )
                                if isinstance(restart_result, dict) and restart_result.get("E_LOGID"):
                                    run_id = str(restart_result["E_LOGID"])
                                continue
                            log_text = _joblog()
                            raise Exception(
                                f"SAP {component.target_type} {run_id} status={raw_status}. {log_text}"
                            )
                        # anything else (scheduled/released/ready/running/queued...) -- keep polling

                    log_text = _joblog()
                    raise Exception(
                        f"SAP {component.target_type} {run_id} timed out after {component.timeout_seconds}s. "
                        f"Last log:\n{log_text}"
                    )
                finally:
                    if component.target_type == "background_job":
                        try:
                            conn.call("BAPI_XMI_CLOSE", INTERFACE=component.xmi_interface)
                        except Exception as e:
                            context.log.warning(f"BAPI_XMI_CLOSE failed (non-fatal): {e}")

        defs_kwargs: Dict[str, Any] = {"assets": [_sap_job_trigger_asset]}
        if component.failure_check == "warn":
            defs_kwargs["asset_checks"] = [_tolerated_failure_check(dg.AssetKey(component.asset_key.split("/")))]
        return dg.Definitions(**defs_kwargs)


# the fields a partitioned run substitutes `{partition_key}` / `{partition.<column>}` into
_PARTITION_RENDERED_FIELDS = (
    "job_name", "program_name", "variant_name", "copy_target_job_name", "process_chain_id", "trigger_params",
    "variant_parameters", "steps", "event_param", "start_event_param", "job_log_path", "spool_path",
)


def _variant_selection_rows(values):
    """variant_parameters -> selection-table rows (SELNAME, KIND, SIGN, OPTION, LOW, HIGH): a scalar is
    a parameter (KIND P, I EQ value), a list several I EQ rows of a select-option (KIND S), a dict
    {low, high?, sign?, option?, kind?} one row (option BT when high is set, else EQ)."""
    rows = []
    for name, value in (values or {}).items():
        if isinstance(value, dict):
            high = value.get("high")
            rows.append({
                "SELNAME": str(name),
                "KIND": str(value.get("kind") or ("S" if high is not None or "option" in value else "P")),
                "SIGN": str(value.get("sign") or "I"),
                "OPTION": str(value.get("option") or ("BT" if high is not None else "EQ")),
                "LOW": "" if value.get("low") is None else str(value.get("low")),
                "HIGH": "" if high is None else str(high),
            })
        elif isinstance(value, (list, tuple)):
            for item in value:
                rows.append({"SELNAME": str(name), "KIND": "S", "SIGN": "I", "OPTION": "EQ", "LOW": str(item), "HIGH": ""})
        else:
            rows.append({"SELNAME": str(name), "KIND": "P", "SIGN": "I", "OPTION": "EQ", "LOW": "" if value is None else str(value), "HIGH": ""})
    return rows


def _replace_partition_key(value, key):
    """`{partition_key}` -> the run's partition key, recursively through dicts and lists."""
    if isinstance(value, str):
        return value.replace("{partition_key}", str(key))
    if isinstance(value, dict):
        return {k: _replace_partition_key(v, key) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_replace_partition_key(v, key) for v in value)
    return value

"""SqlAssetComponent.

Run one or more SQL statements against ANY already-registered database resource that exposes
`.get_connection()` -- the DBAPI-connection pattern already shared by postgres_resource,
mysql_resource, duckdb_resource, databricks_sql_resource, mssql_resource, oracle_resource,
db2_resource, doris_resource, starburst_resource, starrocks_resource, timescaledb_resource, and
trino_resource in this repo. One component instead of twelve near-identical
`<dialect>_sql_asset`s.

Snowflake is intentionally NOT included here: `snowflake_sql_asset` already covers it with
Snowflake-specific niceties this component doesn't attempt to generalize -- the real
`cursor.execute(sql, num_statements=0)` auto-multi-statement-split and `%(name)s` pyformat
parameters are Snowflake-connector-specific, not a cross-driver guarantee. Use
`snowflake_sql_asset` for Snowflake; use this component for everything else.

Because the underlying drivers differ, two things are intentionally NOT invented into a fake
universal contract here, and are called out in the README instead:
  - Parameter placeholder style (`parameters`) is whatever the underlying driver's DBAPI
    paramstyle is (pyformat for psycopg2/mysql, named/qmark for pyodbc, etc.) -- passed through
    verbatim, not translated.
  - Session setup (`USE`/`SET ...`) is dialect-specific SQL the caller writes themselves via
    `pre_sql`, not a set of structured warehouse/database/schema/role fields (which would only
    make sense for Snowflake-shaped dialects).
"""
import time
from contextlib import nullcontext
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple, Union

import dagster as dg
from pydantic import AliasChoices, Field, model_validator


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
            "starrocks_resource, timescaledb_resource, trino_resource. For Snowflake, use "
            "snowflake_sql_asset instead. Set exactly one of resource_key / connection_string_env_var "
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
        validation_alias=AliasChoices("connection_string_env_var", "connection_env_var", "connection_env"),
        description=(
            "Env var holding a SQLAlchemy connection URL (e.g. "
            "'postgresql://user:pass@host/db'), read at RUN time and connected via "
            "sqlalchemy.create_engine(url).raw_connection() -- a plain DBAPI connection, same "
            "shape resource_key's own .get_connection() returns. Unlike resource_key, this "
            "never touches Dagster's resource system at all, so this asset's definitions always "
            "load cleanly regardless of whether the env var is set yet; a missing/empty env var "
            "only fails at materialization time, with a clear message. Set exactly one of "
            "resource_key / connection_string_env_var (unless dry_run is True, which needs "
            "neither). Named to match sql_monitor's and external_sql_asset's own "
            "connection_string_env_var convention. (Accepts the old `connection_env_var` and "
            "`connection_env` YAML keys too, for back-compat.)"
        ),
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
    pre_sql: Optional[List[str]] = Field(default=None, description="Dialect-specific statements run before the main SQL, e.g. ['SET search_path TO analytics'] (Postgres) or ['USE mydb'] (MySQL) -- write whatever your dialect needs; this component doesn't guess it for you.")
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
            "list-of-dicts shape as `last_statement_rows` metadata, capped at 1000 rows) are ALSO "
            "yielded as this asset's real Output value -- not just metadata -- through the "
            "project's default IO manager, so a downstream asset can declare this one as a "
            "dependency and actually receive the rows (Dagster's equivalent of Airflow's XCom "
            "return-value passthrough for SQLExecuteQueryOperator). Off by default to preserve "
            "existing metadata-only behavior; when off (or when the last statement returned no "
            "rows this run), the asset yields a plain MaterializeResult exactly as before."
        ),
    )

    group_name: str = Field(default="data_warehouse", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog (e.g. ['postgres']). Auto-includes 'sql' if empty.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient connection failures, warehouse resume delays, etc.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own "
            "BashOperator default), 'linear', or 'exponential'. null/None is treated the same "
            "as 'fixed'."
        ),
    )
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool (e.g. Airflow's `pool` -- a fixed "
            "number of slots shared across every asset/op using the same pool name, e.g. "
            "warehouse concurrency limits). The pool's own slot count is configured at the "
            "deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here."
        ),
    )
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
    def _validate_expose_rows_as_output(self):
        if self.expose_rows_as_output and not self.fetch_last_statement_rows:
            raise ValueError(
                "SqlAssetComponent: `expose_rows_as_output` requires `fetch_last_statement_rows: "
                "true` -- there's nothing to expose otherwise."
            )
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
        kinds = set(component.kinds) if component.kinds else {"sql"}
        resource_key = component.resource_key
        connection_env = component.connection_string_env_var
        dry_run = component.dry_run
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]
        timeout_seconds = component.timeout_seconds
        run_window = component.run_window
        expose_rows_as_output = component.expose_rows_as_output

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
        @dg.multi_asset(
            name=dg.AssetKey(component.asset_key.split("/")).to_python_identifier(),
            outs=outs,
            group_name=component.group_name,
            deps=deps_keys,
            required_resource_keys={resource_key} if (resource_key and not dry_run) else None,
            retry_policy=_retry_policy,
            pool=component.pool,
        )
        def _sql_asset(context: dg.AssetExecutionContext):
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
            if dry_run:
                yield _dry_run_preview(context)
                return
            yield _run_with_timeout(_execute, timeout_seconds, context)

        def _resolve_main_statements() -> List[str]:
            """The real list of main statements that will each get their own cursor.execute()
            call -- `sql_statements` as-is, or `sql`/`sql_file` split via sqlparse when
            split_statements is set, or `sql`/`sql_file` as a single statement otherwise."""
            if component.sql_statements:
                return list(component.sql_statements)
            sql_text = component.sql if component.sql else open(component.sql_file).read()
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

        def _dry_run_preview(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            for stmt in (component.pre_sql or []):
                context.log.info(f"[dry_run] would run: {stmt}")
            statements = _resolve_main_statements()
            for stmt in statements:
                context.log.info(f"[dry_run] would run: {stmt}")
            return dg.MaterializeResult(metadata={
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
            return raw_or_cm if hasattr(raw_or_cm, "__enter__") else nullcontext(raw_or_cm)

        def _execute(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            commit_per_statement = component.commit_per_statement

            def _maybe_commit():
                if not commit_per_statement:
                    return
                try:
                    conn.commit()
                except Exception as e:  # not every dialect supports/needs commit (e.g. autocommit engines)
                    context.log.debug(f"conn.commit() raised (tolerated): {e}")

            with _resolve_connection(context) as conn:
                cursor = conn.cursor()
                last_statement_rows = None
                try:
                    for stmt in (component.pre_sql or []):
                        context.log.info(stmt)
                        cursor.execute(stmt)
                        _maybe_commit()

                    statements = _resolve_main_statements()
                    results: List[Dict[str, Any]] = []
                    style = None
                    if component.named_parameters and component.parameters:
                        style = component.paramstyle or _detect_paramstyle(conn)
                        if style is None:
                            raise ValueError(
                                "SqlAssetComponent: named_parameters couldn't detect the driver's DBAPI "
                                f"paramstyle from {type(conn).__module__}.{type(conn).__name__} -- set `paramstyle`."
                            )
                    for i, stmt in enumerate(statements):
                        context.log.info(stmt)
                        if style is not None:
                            bound_sql, bound_params = _bind_named(stmt, dict(component.parameters), style)
                            cursor.execute(bound_sql, bound_params)
                        elif component.parameters:
                            cursor.execute(stmt, component.parameters)
                        else:
                            cursor.execute(stmt)
                        results.append({"statement": stmt, "rowcount": getattr(cursor, "rowcount", None)})
                        is_last = i == len(statements) - 1
                        if is_last and component.fetch_last_statement_rows and cursor.description is not None:
                            columns = [d[0] for d in cursor.description]
                            rows = cursor.fetchmany(1000)
                            last_statement_rows = [dict(zip(columns, row)) for row in rows]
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
                metadata["last_statement_rows"] = dg.MetadataValue.json(last_statement_rows)
            if expose_rows_as_output and last_statement_rows is not None:
                return dg.Output(value=last_statement_rows, output_name="result", metadata=metadata)
            return dg.MaterializeResult(metadata=metadata)

        return dg.Definitions(assets=[_sql_asset])


# named_parameters helpers (resolved at run time; kept below the class, away from the shared blocks)
_PARAMSTYLES = ("qmark", "numeric", "named", "format", "pyformat")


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

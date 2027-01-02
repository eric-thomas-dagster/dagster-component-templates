"""SqlToFileAssetComponent.

Run a SQL query against a registered warehouse/database resource (or a raw connection URL env
var) and write the result set to a file -- local path or an fsspec URI (s3://, gs://,
abfss://.../abfs://.../az://...). The reverse direction of `adls_to_database_asset`/
`cloud_storage_copy_asset`'s `sink_table`: a Copy activity whose SINK is a file, not a table.

Three things combined from established sibling conventions in this repo, not invented fresh:
  - SQL source dispatch (resource_key -- .get_engine()/.get_connection()/.get_client() -- OR
    database_url_env_var) is the same shape as data_masking's own `_ingest_warehouse_query`.
  - File-sink writing (fsspec URI + Azure credential env vars) is the same shape as
    cloud_storage_copy_asset's own `_write_dataframe`/`_azure_storage_options`.
  - run_window / pool / dry_run / retry_policy / partitioning are the same shape as sql_asset's.
"""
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


# BEGIN azure storage options (inlined per component; keep copies identical -- see
# tests/test_azure_storage_options_drift.py. fsspec storage_options built only when explicit Azure
# credential env vars are configured for an abfs://.../abfss://.../az://... URI -- ambient fsspec
# credential discovery applies otherwise, same as every other scheme already relies on.
def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    value = dg.EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


def _azure_storage_options(uri: str, *, account_name_env_var=None, account_key_env_var=None, connection_string_env_var=None) -> Optional[Dict[str, str]]:
    """fsspec storage_options for an abfs://.../abfss://.../az://... URI, built only when Azure credential env
    vars are configured for it. Returns None for a non-Azure URI, or an Azure one with no explicit credentials
    configured (fsspec's ambient credential discovery applies then, same as the read side already relies on)."""
    if not uri.lower().startswith(("abfs://", "abfss://", "az://")):
        return None
    opts: Dict[str, str] = {}
    if account_name_env_var:
        opts["account_name"] = _require_env(account_name_env_var)
    if connection_string_env_var:
        opts["connection_string"] = _require_env(connection_string_env_var)
    elif account_key_env_var:
        opts["account_key"] = _require_env(account_key_env_var)
    return opts or None
# END azure storage options


def _azure_extra_storage_options(uri: str, base: Optional[Dict[str, str]], *, sas_token_env_var=None, tenant_id_env_var=None, client_id_env_var=None, client_secret_env_var=None) -> Optional[Dict[str, str]]:
    """Adds SAS-token / service-principal credentials to the fsspec storage_options for an Azure URI
    (adlfs accepts sas_token, and tenant_id + client_id + client_secret). Returns `base` unchanged when
    none of these env vars is configured or the URI isn't Azure."""
    if not uri.lower().startswith(("abfs://", "abfss://", "az://")):
        return base
    opts: Dict[str, str] = dict(base or {})
    if sas_token_env_var:
        opts["sas_token"] = _require_env(sas_token_env_var).lstrip("?")
    if tenant_id_env_var:
        opts["tenant_id"] = _require_env(tenant_id_env_var)
    if client_id_env_var:
        opts["client_id"] = _require_env(client_id_env_var)
    if client_secret_env_var:
        opts["client_secret"] = _require_env(client_secret_env_var)
    return opts or None


# Named line terminators: Dagster's YAML resolution turns a whitespace-only string ("\n", "\r\n")
# into None before the component sees it, so defs.yaml needs a name (or escape text) that survives.
_LINE_TERMINATOR_NAMES = {"lf": "\n", "crlf": "\r\n", "cr": "\r"}


def _resolve_line_terminator(value: Optional[str]) -> Optional[str]:
    """csv_line_terminator -> the characters pandas writes. Accepts 'lf' / 'crlf' / 'cr' (any case),
    the escape text '\\n' / '\\r\\n' / '\\r' (as single-quoted YAML delivers it), or the real
    characters (set from Python). None -> pandas' default (the OS line separator)."""
    if value is None:
        return None
    named = _LINE_TERMINATOR_NAMES.get(value.strip().lower()) if value.strip() else None
    if named is not None:
        return named
    if "\\" in value:
        return value.replace("\\r", "\r").replace("\\n", "\n")
    return value


def _is_plain_int(v) -> bool:
    if isinstance(v, bool):
        return False
    if isinstance(v, int):
        return True
    try:
        import numpy as np
        return isinstance(v, np.integer)
    except ImportError:  # pragma: no cover
        return False


def _frame_with_nullable_ints(rows, columns, coerce_float: bool = True):
    """DataFrame from DB rows, as pd.read_sql builds it, except that a column whose non-null values
    are all integers and that holds a NULL becomes pandas' nullable Int64 (5 stays 5, NULL stays
    null) instead of float64 (5.0 / NaN)."""
    import pandas as pd

    rows = [tuple(r) for r in rows]
    df = pd.DataFrame.from_records(rows, columns=columns, coerce_float=coerce_float)
    for i in range(len(columns)):
        values = [r[i] for r in rows]
        non_null = [v for v in values if v is not None]
        if non_null and len(non_null) < len(values) and all(_is_plain_int(v) for v in non_null):
            try:
                df.isetitem(i, pd.array([None if v is None else int(v) for v in values], dtype="Int64"))
            except (OverflowError, TypeError, ValueError):
                pass  # beyond int64: leave pandas' own inference
    return df


def _read_sql_nullable_ints(query: str, con, params: Optional[Dict[str, Any]] = None, coerce_float: bool = True):
    """Run query on a SQLAlchemy engine or a DBAPI connection and build the frame with
    _frame_with_nullable_ints. Same statement handling as pd.read_sql: with params on an engine,
    SQLAlchemy text() binds (':name'); without, the SQL goes to the driver as-is."""
    if hasattr(con, "connect") and hasattr(con, "dialect"):  # SQLAlchemy engine
        with con.connect() as conn:
            if params:
                from sqlalchemy import text
                result = conn.execute(text(query), dict(params))
            else:
                result = conn.exec_driver_sql(query)
            columns = list(result.keys())
            return _frame_with_nullable_ints(result.fetchall(), columns, coerce_float)
    cur = con.cursor()
    try:
        if params:
            cur.execute(query, dict(params))
        else:
            cur.execute(query)
        columns = [d[0] for d in (cur.description or [])]
        return _frame_with_nullable_ints(cur.fetchall(), columns, coerce_float)
    finally:
        try:
            cur.close()
        except Exception:  # noqa: BLE001
            pass


def _apply_column_mapping(df, column_mapping: Optional[Dict[str, str]]):
    """ADF-style column mapping: {source_column: sink_column}. Only mapped columns are written, in
    the mapping's order. A source column missing from the result set is an error (not silently dropped)."""
    if not column_mapping:
        return df
    missing = [c for c in column_mapping if c not in df.columns]
    if missing:
        raise ValueError(f"column_mapping: source column(s) {missing} not in the query result (columns: {list(df.columns)})")
    return df[list(column_mapping)].rename(columns=column_mapping)


def _json_token(v, date_format: Optional[str], force_ascii: bool, escape_slashes: bool) -> str:
    """One JSON value. Decimal is written as its exact literal (10.50 stays 10.50); NaN/NaT/None as null;
    datetimes as epoch milliseconds (pandas' default) or ISO-8601 with date_format='iso'."""
    import datetime as _dt
    import decimal
    import json as _json
    import math
    import pandas as pd

    if v is None or v is pd.NaT or v is pd.NA:
        return "null"
    if isinstance(v, decimal.Decimal):
        return str(v) if v.is_finite() else "null"
    try:
        import numpy as np
        if isinstance(v, np.generic):
            v = v.item()
    except ImportError:  # pragma: no cover
        pass
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return "null" if (math.isnan(v) or math.isinf(v)) else _json.dumps(v)
    if isinstance(v, (pd.Timestamp, _dt.datetime)):
        ts = pd.Timestamp(v)
        if date_format == "iso":
            out = ts.isoformat(timespec="milliseconds")
        else:
            if ts.tzinfo is not None:
                ts = ts.tz_convert("UTC").tz_localize(None)
            return str(int(ts.value // 1_000_000))
    elif isinstance(v, _dt.date):
        if date_format == "iso":
            out = v.isoformat()
        else:
            return str(int(pd.Timestamp(v).value // 1_000_000))
    elif isinstance(v, str):
        out = v
    elif isinstance(v, (bytes, bytearray)):
        out = bytes(v).decode("utf-8", errors="replace")
    else:
        out = str(v)
    text = _json.dumps(out, ensure_ascii=force_ascii)
    return text.replace("/", "\\/") if escape_slashes else text


def _write_json_records(df, uri: str, *, lines: bool, date_format: Optional[str], force_ascii: bool, escape_slashes: bool,
                        storage_options: Optional[Dict[str, str]] = None):
    """JSON / JSON Lines writer used when preserve_decimals, json_force_ascii=False or json_escape_slashes=False
    is set (pandas' to_json turns Decimal into float and always writes '/' as '\\/')."""
    import fsspec

    keys = [_json_token(str(c), None, force_ascii, escape_slashes) for c in df.columns]
    records = []
    for row in df.itertuples(index=False, name=None):
        body = ",".join(f"{k}:{_json_token(v, date_format, force_ascii, escape_slashes)}" for k, v in zip(keys, row))
        records.append("{" + body + "}")
    text = "".join(r + "\n" for r in records) if lines else "[" + ",".join(records) + "]"
    with fsspec.open(uri, "w", encoding="utf-8", **(storage_options or {})) as f:
        f.write(text)


def _datetimes_as_text(df, fmt: str):
    """csv_datetime_format: write each datetime value on its own. 'str' -> Python's str(value)
    ('2024-01-02 03:04:05' next to '2024-01-02 03:04:05.500000'); any other value is a strftime
    pattern applied per value. pandas otherwise formats a datetime column as a whole, padding every
    value to the column's finest precision ('03:04:05.000'). NULLs stay NULL (csv_null_value applies)."""
    import datetime as _dt
    import pandas as pd

    def _fmt(v):
        if v is None or v is pd.NaT:
            return None
        if isinstance(v, pd.Timestamp):
            v = v.to_pydatetime(warn=False)
        if isinstance(v, (_dt.datetime, _dt.date, _dt.time)):
            return str(v) if fmt == "str" else v.strftime(fmt)
        return v

    out = df.copy()
    for col in out.columns:
        series = out[col]
        if pd.api.types.is_datetime64_any_dtype(series.dtype) or series.dtype == object:
            out[col] = pd.Series([_fmt(v) for v in series.astype(object)], index=series.index, dtype=object)
    return out


def _write_dataframe(df, uri: str, fmt: str, *, compression: Optional[str] = None, storage_options: Optional[Dict[str, str]] = None,
                     csv_options: Optional[Dict[str, Any]] = None, json_date_format: Optional[str] = None,
                     preserve_decimals: bool = False, json_force_ascii: bool = True, json_escape_slashes: bool = True,
                     csv_datetime_format: Optional[str] = None):
    kwargs: Dict[str, Any] = {"storage_options": storage_options} if storage_options else {}
    json_kwargs: Dict[str, Any] = {"date_format": json_date_format} if json_date_format else {}
    if fmt in ("json", "jsonl") and (preserve_decimals or not json_force_ascii or not json_escape_slashes):
        _write_json_records(
            df, uri, lines=(fmt == "jsonl"), date_format=json_date_format, force_ascii=json_force_ascii,
            escape_slashes=json_escape_slashes, storage_options=storage_options,
        )
    elif fmt == "csv":
        if csv_datetime_format:
            df = _datetimes_as_text(df, csv_datetime_format)
        df.to_csv(uri, index=False, compression=compression, **(csv_options or {}), **kwargs)
    elif fmt == "jsonl":
        df.to_json(uri, orient="records", lines=True, **json_kwargs, **kwargs)
    elif fmt == "json":
        df.to_json(uri, orient="records", **json_kwargs, **kwargs)
    elif fmt == "parquet":
        df.to_parquet(uri, compression=compression, **kwargs)
    else:
        raise ValueError(f"Unsupported sink_format: {fmt!r} (supported: csv, jsonl, json, parquet)")


def _run_query(query: str, *, resource_key: Optional[str], database_url_env_var: Optional[str], context, query_params: Optional[Dict[str, Any]] = None,
               nullable_integers: bool = False, preserve_decimals: bool = False):
    """Same dispatch shape as data_masking's own `_ingest_warehouse_query`: a registered resource
    exposing .get_engine() (SQLAlchemy), .get_connection() (DBAPI), or .get_client() (vendor
    client -- BigQuery's .query(sql).to_dataframe(), Redshift's .execute_query(sql,
    fetch_results=True, cursor_factory=RealDictCursor)), or a bare SQLAlchemy engine built from
    database_url_env_var when no Dagster resource is registered."""
    import pandas as pd

    coerce_float = not preserve_decimals

    def _sa_read(engine):
        if nullable_integers:
            return _read_sql_nullable_ints(query, engine, query_params, coerce_float)
        # query_params -> SQLAlchemy text() with :name binds, regardless of the driver's paramstyle.
        if query_params:
            from sqlalchemy import text
            with engine.connect() as conn:
                return pd.read_sql(text(query), conn, params=dict(query_params), coerce_float=coerce_float)
        return pd.read_sql(query, engine, coerce_float=coerce_float)

    if resource_key:
        resource = getattr(context.resources, resource_key)
        if hasattr(resource, "get_engine"):
            return _sa_read(resource.get_engine())
        if hasattr(resource, "get_connection"):
            with resource.get_connection() as conn:
                if nullable_integers:
                    return _read_sql_nullable_ints(query, conn, query_params, coerce_float)
                # A raw DBAPI connection: params go to the driver as-is (its own paramstyle).
                if query_params:
                    return pd.read_sql(query, conn, params=dict(query_params), coerce_float=coerce_float)
                return pd.read_sql(query, conn, coerce_float=coerce_float)
        if hasattr(resource, "get_client"):
            if query_params:
                raise ValueError(
                    f"query_params isn't supported for resource {resource_key!r} (a .get_client() vendor "
                    "client); use a resource exposing .get_engine()/.get_connection() or database_url_env_var."
                )
            client = resource.get_client()
            if hasattr(client, "query"):
                job = client.query(query)
                if hasattr(job, "to_dataframe"):
                    return job.to_dataframe()
            if hasattr(client, "execute_query"):
                try:
                    from psycopg2.extras import RealDictCursor
                    rows = client.execute_query(query, fetch_results=True, cursor_factory=RealDictCursor)
                except ImportError:
                    rows = client.execute_query(query, fetch_results=True)
                records = [dict(r) for r in (rows or [])]
                if nullable_integers and records:
                    columns = list(records[0].keys())
                    return _frame_with_nullable_ints([tuple(r.get(c) for c in columns) for r in records], columns, coerce_float)
                return pd.DataFrame(records)
            raise ValueError(
                f"resource {resource_key!r}'s get_client() returned {type(client).__name__}, "
                "which this component doesn't know how to query (no .query()/.to_dataframe() "
                "or .execute_query() method found)."
            )
        raise ValueError(
            f"resource {resource_key!r} must expose .get_engine() (SQLAlchemy), "
            f".get_connection() (DBAPI), or .get_client() (vendor client); got {type(resource).__name__}"
        )
    if database_url_env_var:
        from sqlalchemy import create_engine
        url = os.environ.get(database_url_env_var, "")
        if not url:
            raise ValueError(f"database_url_env_var {database_url_env_var!r} is unset")
        return _sa_read(create_engine(url))
    raise ValueError("SqlToFileAssetComponent requires 'resource_key' OR 'database_url_env_var' (unless dry_run)")


def _build_partitions_def(
    partition_type, partition_start, partition_values,
    dynamic_partition_name, partition_dimensions,
    cron_schedule=None, cron_fmt="%Y-%m-%d", end_offset=0, timezone=None,
):
    """Standard partitions_def builder, same shape repo-wide -- see cloud_storage_copy_asset's
    own copy for the fuller multi-dimension (partition_dimensions) variant this mirrors."""
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, DynamicPartitionsDefinition,
    )
    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start.")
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
            raise ValueError("static requires values")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("dynamic requires dynamic_partition_name")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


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


class SqlToFileAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Run a SQL query and write the result set to a file -- local path or an fsspec URI (s3://,
    gs://, abfss://.../abfs://.../az://...). The reverse of a Copy activity whose sink is a file
    rather than a table."""

    asset_key: str = Field(description="Dagster asset key (e.g. 'exports/daily_orders').")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Key of a registered resource exposing .get_engine() (SQLAlchemy), .get_connection() "
            "(DBAPI), or .get_client() (vendor client, e.g. BigQuery/Redshift). Set this OR "
            "database_url_env_var (unless dry_run is True, which needs neither)."
        ),
    )
    database_url_env_var: Optional[str] = Field(
        default=None,
        description="Env var with a SQLAlchemy database URL, read at run time. Set this OR resource_key (unless dry_run).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    query: str = Field(description="SQL query. Result set becomes the output file's rows.")

    sink_path: str = Field(
        description=(
            "fsspec URI (s3://, gs://, abfss://..., or a local/plain path) to write the query "
            "result to. '{partition_key}' is templated when partitioned."
        ),
    )
    sink_format: str = Field(
        description="File format: 'csv' | 'jsonl' | 'json' | 'parquet'.",
    )
    sink_compression: Optional[str] = Field(default=None, description="e.g. 'gzip', 'snappy' (parquet).")

    azure_account_name_env_var: Optional[str] = Field(default=None, description="Only used when sink_path is an abfs://.../abfss://... URI.", json_schema_extra={"ui:widget": "env_var"})
    azure_account_key_env_var: Optional[str] = Field(default=None, description="Only used when sink_path is an abfs://.../abfss://... URI (ignored if azure_connection_string_env_var is also set).", json_schema_extra={"ui:widget": "env_var"})
    azure_connection_string_env_var: Optional[str] = Field(default=None, description="Only used when sink_path is an abfs://.../abfss://... URI. Takes precedence over azure_account_key_env_var.", json_schema_extra={"ui:widget": "env_var"})

    azure_sas_token_env_var: Optional[str] = Field(default=None, description="Env var holding an Azure Storage SAS token (with or without the leading '?'). Only used when sink_path is an abfs://.../abfss://.../az://... URI.", json_schema_extra={"ui:widget": "env_var"})
    azure_tenant_id_env_var: Optional[str] = Field(default=None, description="Service-principal auth: env var holding the Azure AD tenant id. Use with azure_client_id_env_var + azure_client_secret_env_var. Only used for abfs://.../abfss://.../az://... URIs.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_id_env_var: Optional[str] = Field(default=None, description="Service-principal auth: env var holding the app (client) id. Only used for abfs://.../abfss://.../az://... URIs.", json_schema_extra={"ui:widget": "env_var"})
    azure_client_secret_env_var: Optional[str] = Field(default=None, description="Service-principal auth: env var holding the client secret. Only used for abfs://.../abfss://.../az://... URIs.", json_schema_extra={"ui:widget": "env_var"})

    query_params: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Bind parameters for the query, e.g. {d: '2026-01-01'} with 'WHERE created >= :d'. With "
            "database_url_env_var or a .get_engine() resource the query runs through SQLAlchemy text(), "
            "so ':name' placeholders work on every driver. With a .get_connection() (raw DBAPI) resource "
            "the params go to the driver as-is, in its own paramstyle. Not supported for .get_client() "
            "resources. Unset (default): the query runs unparameterized, exactly as before."
        ),
    )
    nullable_integers: bool = Field(
        default=False,
        description=(
            "Keep an integer column that holds NULLs as integers (pandas nullable Int64: CSV/JSON write "
            "5, not 5.0; Parquet writes an int64 column) instead of pandas' float64. Applies to "
            "database_url_env_var, .get_engine(), .get_connection() and Redshift-style .execute_query() "
            "sources (BigQuery's to_dataframe() already returns Int64). Default False: pandas.read_sql's "
            "own types, as before."
        ),
    )
    column_mapping: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "ADF-style column mapping {source_column: sink_column}. Only mapped columns are written, "
            "in this order, renamed. A mapped source column missing from the result fails the run. "
            "Unset (default): every column written as-is."
        ),
    )

    csv_delimiter: Optional[str] = Field(default=None, description="sink_format 'csv' only: field delimiter (default ',').")
    csv_quotechar: Optional[str] = Field(default=None, description="sink_format 'csv' only: quote character (default '\"').")
    csv_escapechar: Optional[str] = Field(default=None, description="sink_format 'csv' only: escape character (default none).")
    csv_header: bool = Field(default=True, description="sink_format 'csv' only: write the header row (default True).")
    csv_encoding: Optional[str] = Field(default=None, description="sink_format 'csv' only: file encoding, e.g. 'utf-8-sig', 'latin-1' (default utf-8).")
    csv_line_terminator: Optional[str] = Field(
        default=None,
        description=(
            "sink_format 'csv' only: line terminator. In defs.yaml use 'lf' (\\n), 'crlf' (\\r\\n) or 'cr' "
            "(\\r): a double-quoted \"\\n\" in YAML is whitespace, which Dagster drops before the component "
            "sees it. The escape text '\\n' / '\\r\\n' (single-quoted YAML) also works. Unset (default): "
            "the OS line separator, pandas' default."
        ),
    )
    csv_null_value: Optional[str] = Field(default=None, description="sink_format 'csv' only: text written for nulls, e.g. '\\N' (default empty string).")
    csv_datetime_format: Optional[str] = Field(
        default=None,
        description=(
            "sink_format 'csv' only: how each datetime value is written. 'str': Python's str(value), each "
            "value on its own ('2024-01-02 03:04:05' next to '2024-01-02 03:04:05.500000'), as a Python "
            "csv.writer copy writes it. Any other text: a strftime pattern applied per value (e.g. "
            "'%Y-%m-%dT%H:%M:%S'). Unset (default, as before): pandas formats a datetime column as a whole, "
            "so '03:04:05' becomes '03:04:05.000' next to a value with fractional seconds."
        ),
    )
    json_date_format: Optional[str] = Field(
        default=None,
        description=(
            "sink_format 'json'/'jsonl' only: 'iso' writes dates/timestamps as ISO-8601 strings; 'epoch' "
            "as epoch milliseconds (pandas' default, used when unset). sink_format 'json' is ADF's "
            "arrayOfObjects pattern, 'jsonl' its setOfObjects."
        ),
    )
    json_force_ascii: bool = Field(
        default=True,
        description=(
            "sink_format 'json'/'jsonl' only. True (default, as before): non-ASCII characters are written as "
            "\\u escapes. False: written as UTF-8 text, as ADF does."
        ),
    )
    json_escape_slashes: bool = Field(
        default=True,
        description=(
            "sink_format 'json'/'jsonl' only. True (default, as before): '/' is written as '\\/' (pandas' "
            "behaviour). False: '/' is written as-is, as ADF does."
        ),
    )
    preserve_decimals: bool = Field(
        default=False,
        description=(
            "Keep DECIMAL/NUMERIC/MONEY values exactly as the database returns them (10.50 stays 10.50) "
            "instead of converting them to float (10.5). CSV writes the exact text, JSON/JSON Lines the exact "
            "number literal, Parquet a decimal column. Default False: pandas' float conversion, as before. "
            "Not applied to BigQuery .get_client() sources (to_dataframe() already returns Decimal for NUMERIC)."
        ),
    )

    dry_run: bool = Field(
        default=False,
        description="Log the query and resolved sink_path and skip actually running it -- no resource is looked up, no connection opened, nothing written.",
    )
    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York "
            "mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of "
            "running or failing -- no query runs, no file is written, and real downstream "
            "dependents skip too. Checked once per materialization. A malformed spec fails open "
            "(never blocks). Unset (default): always runs."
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
        description="Dagster's native named concurrency pool -- a cap on concurrent exports sharing the same pool name. The pool's own slot count is configured at the deployment level, not here.",
    )

    group_name: str = Field(default="ingestion", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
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
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Auto-includes 'sql' if empty.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'cron' / 'static' / 'dynamic' / None for unpartitioned.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'. e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 (default): a time-based partition set only ever holds COMPLETED windows. 1: include the current, in-progress window.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the underlying partitions definition (defaults to UTC).")
    partition_start: Optional[str] = Field(default=None, description="Partition start date in ISO format. Required for time-based partition types.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static partitioning.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.")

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
        return self

    @model_validator(mode="after")
    def _validate_connection_source(self):
        if self.dry_run:
            if self.resource_key and self.database_url_env_var:
                raise ValueError("SqlToFileAssetComponent: set at most one of resource_key or database_url_env_var -- not both.")
            return self
        if bool(self.resource_key) == bool(self.database_url_env_var):
            raise ValueError("SqlToFileAssetComponent: set exactly one of resource_key or database_url_env_var -- not both, not neither.")
        return self

    @model_validator(mode="after")
    def _validate_file_options(self):
        if self.json_date_format is not None and self.json_date_format not in ("iso", "epoch"):
            raise ValueError(f"SqlToFileAssetComponent: json_date_format must be 'iso' or 'epoch', got {self.json_date_format!r}.")
        for name in ("csv_delimiter", "csv_quotechar", "csv_escapechar"):
            v = getattr(self, name)
            if v is not None and len(v) != 1:
                raise ValueError(f"SqlToFileAssetComponent: {name} must be a single character, got {v!r}.")
        return self

    def _csv_options(self) -> Dict[str, Any]:
        opts: Dict[str, Any] = {}
        if self.csv_delimiter is not None:
            opts["sep"] = self.csv_delimiter
        if self.csv_quotechar is not None:
            opts["quotechar"] = self.csv_quotechar
        if self.csv_escapechar is not None:
            opts["escapechar"] = self.csv_escapechar
        if not self.csv_header:
            opts["header"] = False
        if self.csv_encoding is not None:
            opts["encoding"] = self.csv_encoding
        if self.csv_line_terminator is not None:
            opts["lineterminator"] = _resolve_line_terminator(self.csv_line_terminator)
        if self.csv_null_value is not None:
            opts["na_rep"] = self.csv_null_value
        return opts

    @model_validator(mode="after")
    def _validate_sink_format(self):
        if self.sink_format not in ("csv", "jsonl", "json", "parquet"):
            raise ValueError(f"SqlToFileAssetComponent: sink_format must be one of csv/jsonl/json/parquet, got {self.sink_format!r}.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="SQL to File Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        kinds = set(component.kinds) if component.kinds else {"sql"}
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

        partitions_def = _build_partitions_def(
            component.partition_type, component.partition_start, component.partition_values,
            component.dynamic_partition_name, None,
            cron_schedule=component.partition_cron_schedule,
            cron_fmt=component.partition_cron_fmt or "%Y-%m-%d",
            end_offset=component.partition_end_offset, timezone=component.partition_timezone,
        )

        required_resource_keys = {component.resource_key} if (component.resource_key and not component.dry_run) else None
        _has_run_window = bool(component.run_window or component.run_window_only_on)

        @dg.asset(
            key=dg.AssetKey(component.asset_key.split("/")),
            description=component.description or f"SQL query result -> {component.sink_path}",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or None,
            tags=component.asset_tags or None,
            kinds=kinds,
            partitions_def=partitions_def,
            required_resource_keys=required_resource_keys,
            retry_policy=_retry_policy,
            pool=component.pool,
            # Only with a window configured: lets on_window_closed='skip_downstream' skip (no
            # materialization, downstream skips). Unset -> required output, as before.
            output_required=not _has_run_window,
        )
        def _sql_to_file_asset(context: dg.AssetExecutionContext):
            if _run_window_closed(
                time.time(), component.run_window, exclude_dates=component.run_window_exclude_dates,
                only_on=component.run_window_only_on, holidays=component.run_window_holidays,
                holiday_calendar=component.run_window_holiday_calendar,
            ):
                context.log.info(
                    f"run_window={component.run_window!r} run_window_only_on={component.run_window_only_on!r}: outside the "
                    f"configured window -- skipping (not failing)."
                )
                if component.on_window_closed == "continue":
                    context.log.info("on_window_closed='continue': materializing with no query run and no file written, so downstream assets run.")
                    yield dg.MaterializeResult(metadata=_window_closed_metadata(component.run_window, component.run_window_only_on))
                return  # skip_downstream: no output -> not materialized, downstream skips
            yield _sql_to_file_write(context)

        def _sql_to_file_write(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
            raw_key = context.partition_key if context.has_partition_key else None
            sink_path = component.sink_path.replace("{partition_key}", raw_key) if raw_key is not None else component.sink_path

            if component.dry_run:
                context.log.info(f"[dry_run] would run query and write to {sink_path} ({component.sink_format})")
                context.log.info(f"[dry_run] query: {component.query}")
                return dg.MaterializeResult(metadata={
                    "dry_run": dg.MetadataValue.bool(True),
                    "sink_path": dg.MetadataValue.text(sink_path),
                    "query": dg.MetadataValue.text(component.query),
                })

            df = _run_query(
                component.query, resource_key=component.resource_key,
                database_url_env_var=component.database_url_env_var, context=context,
                query_params=component.query_params, nullable_integers=component.nullable_integers,
                preserve_decimals=component.preserve_decimals,
            )
            df = _apply_column_mapping(df, component.column_mapping)
            sink_opts = _azure_storage_options(
                sink_path, account_name_env_var=component.azure_account_name_env_var,
                account_key_env_var=component.azure_account_key_env_var,
                connection_string_env_var=component.azure_connection_string_env_var,
            )
            sink_opts = _azure_extra_storage_options(
                sink_path, sink_opts, sas_token_env_var=component.azure_sas_token_env_var,
                tenant_id_env_var=component.azure_tenant_id_env_var,
                client_id_env_var=component.azure_client_id_env_var,
                client_secret_env_var=component.azure_client_secret_env_var,
            )
            _write_dataframe(
                df, sink_path, component.sink_format, compression=component.sink_compression, storage_options=sink_opts,
                csv_options=component._csv_options(), json_date_format=component.json_date_format,
                preserve_decimals=component.preserve_decimals, json_force_ascii=component.json_force_ascii,
                json_escape_slashes=component.json_escape_slashes,
                csv_datetime_format=component.csv_datetime_format,
            )
            context.log.info(f"Wrote {len(df)} rows to {sink_path} ({component.sink_format})")
            return dg.MaterializeResult(metadata={
                "sink_path": dg.MetadataValue.text(sink_path),
                "dagster/row_count": dg.MetadataValue.int(len(df)),
                "num_rows": dg.MetadataValue.int(len(df)),
                "num_columns": dg.MetadataValue.int(len(df.columns)),
                "dry_run": dg.MetadataValue.bool(False),
            })

        return dg.Definitions(assets=[_sql_to_file_asset])

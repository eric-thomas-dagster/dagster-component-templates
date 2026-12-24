"""ObjectStoreCopyAssetComponent.

Copy a file/object from one object store to a DIFFERENT one as a Dagster asset -- `s3_copy_object_asset`
and `gcs_copy_asset` are each single-scheme (S3->S3, GCS->GCS only); nothing in this registry copies
S3->GCS, GCS->Azure Blob, a local path->S3, etc. Uses `fsspec` (this registry's established
provider-agnostic storage mechanism -- confirmed against `assets/ai/checkpoint`'s and
`assets/ai/knowledge_graph_builder`'s own `fsspec.core.url_to_fs(url, **storage_options)` convention)
instead of per-vendor SDK calls, so any scheme with an installed fsspec filesystem implementation
(`s3://` via s3fs, `gs://` via gcsfs, `az://`/`abfs://` via adlfs, `file://`/a plain path, `http(s)://`
read-only, ...) works without this component knowing about it specifically.

Streams in `chunk_size_bytes`-sized chunks between two fsspec file-like objects opened in binary mode
-- deliberately NOT `fsspec.core.url_to_fs(...).get()`/a single filesystem's own copy method, since
those assume source and destination are on the SAME filesystem; a cross-scheme copy has no single
filesystem to call a native copy on. This never buffers the whole object in memory regardless of size.

File transfer (SFTP/FTP/FTPS): fsspec ships `sftp://` (needs paramiko) and `ftp://` filesystems, so
`sftp://user@host/path` and `ftp://host/path` work as source or destination; credentials go in
source_storage_options/dest_storage_options (`password`, `key_filename`, `port`, and `tls: true` for FTPS
on ftp://). `wildcard` turns the copy into an mget/mput of every matching file; `after_transfer` deletes,
renames or archives each source file once every file was transferred; `dry_run` lists without touching.

Credentials can also come from env vars named in `source_storage_options_env_vars` /
`dest_storage_options_env_vars` (storage-option key -> env var name, read at run time, never at
load time). `template_vars` puts run-time dates in the URLs (`file_{ds_nodash}.csv`),
`pre_command` / `post_command` run local shell commands around the transfer, `text_mode` converts
line endings (an ASCII transfer), and the run-window fields skip the copy outside a window.

`mode: sync` skips destination files that already match (size + MD5) and, with wildcard, deletes
destination files that have no source (`delete_extra`). `compression` gzips/bz2s/xzs on write, and
`dest_write_options` reaches the destination filesystem's open() (S3 ACL / server-side encryption /
ContentType, GCS content_type / metadata). A single object (no wildcard) and a local file as
source_url (an upload) are both plain source_url / dest_url pairs.

`source_storage_options`/`dest_storage_options` each go through the same bare-`region_name` ->
`client_kwargs.region_name` normalization `checkpoint`'s `_fsspec_storage_options` already fixed (s3fs
has no top-level `region_name` constructor kwarg; it silently discards one passed directly) -- inlined
fresh here per this repo's no-shared-helper-files convention.
"""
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
def _run_template_vars(context):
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
    Logical date: the start of the partition's time window. A partition key that isn't time-based
    but reads as a date ('2026-01-03', '20260103', '2026-01-03-05:00') is used as one. An
    unpartitioned run uses, in order: the `template_vars/logical_date` run tag (ISO date or datetime,
    to pin the business date of a manual rerun), its schedule tick (the dagster/scheduled_execution_time
    tag), else the current UTC time, with data_interval_start == data_interval_end; it has no
    partition_* names. With the run tag `template_vars/interval_cron` (and optionally
    `template_vars/interval_timezone`, default UTC) an unpartitioned run reproduces Airflow 2's data
    interval: data_interval_end = that time, data_interval_start = the cron's previous tick, and
    ds / ts / logical_date = data_interval_start. Set it with cron_schedule's `tags`."""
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
    if partitioned:  # also true for an unpartitioned asset inside a partitioned run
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
    Using either on a name whose value isn't a date/time (run_id, a non-date partition key) raises."""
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
            name, fmt = match.group(1), match.group(2)
            if name in tokens:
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

        return _re.sub(r"(?<!\$)\{([A-Za-z_][A-Za-z0-9_]*)(?::([^{}\n]+))?\}", _one, value)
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


def _fsspec_storage_options(options: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """A bare top-level `region_name` is silently discarded by s3fs (it has no such constructor
    kwarg -- it only honors one nested inside `client_kwargs`, which is what botocore's S3 client
    itself takes). Maps it into `client_kwargs.region_name` so it actually reaches the client,
    without overwriting an explicitly-provided `client_kwargs.region_name`. A no-op for any other
    fsspec filesystem (gcsfs/adlfs/local simply never look for a `region_name` key at all)."""
    out = dict(options or {})
    region_name = out.pop("region_name", None)
    if region_name is not None:
        client_kwargs = dict(out.get("client_kwargs") or {})
        client_kwargs.setdefault("region_name", region_name)
        out["client_kwargs"] = client_kwargs
    return out


class ObjectStoreCopyAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Copy a file/object from one object store to a possibly DIFFERENT one (any two fsspec
    URLs) as a Dagster asset."""

    asset_name: str = Field(description="Dagster asset key.")

    source_url: str = Field(description="Source as any fsspec URL, e.g. 's3://bucket/key', 'gs://bucket/key', 'az://container/key', 'https://host/path', or a plain local path.")
    dest_url: str = Field(description="Destination as any fsspec URL. The destination filesystem must support writing (an http(s):// destination will fail at copy time -- fsspec's HTTP filesystem is read-only).")

    source_storage_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Extra fsspec storage_options for the SOURCE url (credentials, endpoint_url, nested client_kwargs -- e.g. a MinIO-style S3-compatible override). A bare region_name is mapped into client_kwargs.region_name automatically.",
    )
    dest_storage_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Extra fsspec storage_options for the DESTINATION url. Same shape/normalization as source_storage_options -- set independently since source and destination are commonly different providers/accounts.",
    )

    source_storage_options_env_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Credentials for the SOURCE without putting them in YAML: maps an fsspec storage_option key to "
            "the NAME of the env var holding its value, e.g. {'password': 'SFTP_PASSWORD'} or "
            "{'key': 'AWS_ACCESS_KEY_ID', 'secret': 'AWS_SECRET_ACCESS_KEY'} (same shape as "
            "cloud_documents' storage_options_env_vars). Read at run time only; an unset env var fails the "
            "run naming the variable. Merged over source_storage_options (env var values win)."
        ),
    )
    dest_storage_options_env_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description="Same as source_storage_options_env_vars, for the DESTINATION url (merged over dest_storage_options).",
    )
    template_vars: bool = Field(
        default=False,
        description=(
            "Opt-in: substitute run-time values written as `{name}` (the same names as shell_command_asset's "
            "template_vars: {ds}, {ds_nodash}, {ts}, {ts_nodash}, {logical_date}, {data_interval_start}, "
            "{data_interval_end}, {prev_ds}, {next_ds}, {prev_ds_nodash}, {next_ds_nodash}, {partition_key}, "
            "{partition_date}, {partition_start}, {partition_end}, {partition_<dimension>}, {run_id}; a "
            "date/time name also takes a strftime format, e.g. {ds:%Y/%m/%d}) into source_url, dest_url, "
            "wildcard, archive_url, pre_command and post_command -- e.g. source_url: "
            "'sftp://host/out/file_{ds_nodash}.csv'. Only these names are replaced. Default False: used as written."
        ),
    )
    pre_command: Optional[str] = Field(
        default=None,
        description=(
            "Shell command run BEFORE the transfer, on the machine running the Dagster step (the code "
            "location / run worker), not on the source or destination server -- e.g. to stage a file "
            "locally. Runs through the platform shell (sh on Linux/macOS, cmd on Windows); a non-zero exit "
            "fails the run and nothing is copied. Env vars OBJECT_STORE_COPY_SOURCE / OBJECT_STORE_COPY_DEST "
            "hold the (rendered) URLs. dry_run logs it without running it."
        ),
    )
    post_command: Optional[str] = Field(
        default=None,
        description=(
            "Shell command run AFTER every file was copied and after_transfer was applied, on the machine "
            "running the Dagster step (not on a remote server) -- e.g. a local rm / chmod / rename. Same "
            "shell, env vars and failure rule as pre_command; skipped when the copy fails. For a remote "
            "delete / rename / archive of the source use after_transfer instead."
        ),
    )
    text_mode: bool = Field(
        default=False,
        description=(
            "ASCII transfer: convert line endings while copying -- every CRLF, LF or lone CR in the source "
            "becomes `newline` in the destination (still streamed chunk by chunk). For ASCII / UTF-8 text; "
            "other bytes pass through unchanged. Default False: bytes are copied unchanged (binary)."
        ),
    )
    newline: Literal["lf", "crlf"] = Field(
        default="lf",
        description="text_mode only: the destination line ending -- 'lf' (Unix, default) or 'crlf' (Windows).",
    )
    wildcard: Optional[str] = Field(
        default=None,
        description=(
            "Glob pattern (e.g. '*.csv'). When set, source_url and dest_url are DIRECTORIES: every file under "
            "source_url matching the pattern is copied to the same relative path under dest_url (an mget/mput). "
            "Leave unset for the default single-object copy."
        ),
    )
    recursive: bool = Field(default=False, description="wildcard only. Match files in subdirectories of source_url too (a '**/' prefix on wildcard).")
    after_transfer: Literal["none", "delete", "rename", "archive"] = Field(
        default="none",
        description=(
            "What to do with each source file once EVERY file was copied: 'none' (default) leaves it, 'delete' "
            "removes it, 'rename' renames it in place by appending after_transfer_suffix, 'archive' moves it under "
            "archive_url (same relative path, same source filesystem and storage options)."
        ),
    )
    after_transfer_suffix: str = Field(default=".done", description="after_transfer='rename' only. Suffix appended to each source file name.")
    archive_url: Optional[str] = Field(
        default=None,
        description="after_transfer='archive' only (required then). Directory URL on the SOURCE filesystem the copied source files are moved into, e.g. 'sftp://host/outbound/archive'.",
    )
    dry_run: bool = Field(default=False, description="List what would be copied (and the after_transfer action) without writing, deleting or renaming anything. With mode='sync' it still compares source and destination files, to report what it would copy, skip and delete.")
    overwrite: bool = Field(default=True, description="mode='copy': if false, the asset fails rather than overwriting an existing object already at dest_url (checked via the destination filesystem's own .exists(), before any bytes are read from the source). mode='sync': if false, an existing destination file whose content differs from the source is left as it is (skipped, not a failure); if true (default) it is replaced.")
    mode: Literal["copy", "sync"] = Field(
        default="copy",
        description=(
            "'copy' (default): copy every matched file, as before. 'sync': make the destination match the "
            "source -- a destination file that already has the same size and MD5 checksum is skipped (the "
            "checksum comes from the store's listing where it has one, e.g. the GCS md5Hash or a single-part "
            "S3 ETag, otherwise from reading the file), and with wildcard, destination files matching the "
            "same pattern under dest_url that have no source file are deleted (see delete_extra). Works for "
            "any pair of filesystems. Not with text_mode or compression (the written bytes differ from the "
            "source, so nothing would ever match)."
        ),
    )
    delete_extra: bool = Field(
        default=True,
        description=(
            "mode='sync' with wildcard only. True (default): delete destination files that match wildcard "
            "(and recursive) under dest_url but have no source file -- a full mirror. False: keep them -- an "
            "additive sync that only adds and updates files."
        ),
    )
    compression: Optional[Literal["gzip", "bz2", "xz"]] = Field(
        default=None,
        description=(
            "Compress each file while writing it to the destination: 'gzip', 'bz2' or 'xz'. The destination "
            "name is used as written (in wildcard mode each file keeps its relative name), so put the "
            "extension in dest_url yourself. On S3, add {ContentEncoding: gzip} to dest_write_options if "
            "readers should decompress transparently. Unset (default): bytes are written uncompressed."
        ),
    )
    dest_write_options: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Extra keyword arguments for opening each destination file for writing (the destination "
            "filesystem's open(path, 'wb', **options)). Per-object settings go here: on S3 (s3fs) a canned "
            "ACL ({acl: bucket-owner-full-control}) or any PutObject parameter such as {ServerSideEncryption: "
            "aws:kms, SSEKMSKeyId: <key id>, ContentType: text/csv, ContentEncoding: gzip}; on GCS (gcsfs) "
            "{content_type: text/csv, metadata: {...}}. To apply S3 settings to every request instead, put "
            "them in dest_storage_options as s3_additional_kwargs. Default: none."
        ),
    )
    chunk_size_bytes: int = Field(default=8 * 1024 * 1024, description="Streaming copy chunk size (default 8 MiB). The whole object is never buffered in memory regardless of its size.")

    group_name: str = Field(default="infrastructure", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog.")

    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")
    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York "
            "mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of "
            "running or failing -- nothing is copied, and real downstream dependents "
            "skip too (not fail; see on_window_closed). Checked once per materialization, before "
            "dry_run, pre_command or the copy itself. A malformed spec fails open (never blocks). Unset (default): "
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
    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network errors.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: Optional[str] = Field(
        default="fixed",
        description="Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or 'exponential'. null/None is treated the same as 'fixed'.",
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

    pool: Optional[str] = Field(
        default=None,
        description="Dagster's native named concurrency pool (a fixed number of slots shared across every asset/op using the same pool name). The pool's own slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.",
    )
    timeout_seconds: Optional[float] = Field(
        default=None,
        description="Kill the wait and fail the run if the copy hasn't finished after this many seconds. Enforced via a background-thread wrapper -- the underlying copy may continue running past the deadline (Python threads can't be forcibly killed); this bounds the step's wait, not the call itself.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds'), csv=(), tags=('asset_tags', 'source_storage_options_env_vars', 'dest_storage_options_env_vars'))

    @model_validator(mode="after")
    def _validate_urls(self):
        if not self.source_url:
            raise ValueError("ObjectStoreCopyAssetComponent: source_url is required.")
        if not self.dest_url:
            raise ValueError("ObjectStoreCopyAssetComponent: dest_url is required.")
        if self.after_transfer == "archive" and not self.archive_url:
            raise ValueError("ObjectStoreCopyAssetComponent: after_transfer='archive' requires archive_url.")
        if self.after_transfer == "rename" and not self.after_transfer_suffix:
            raise ValueError("ObjectStoreCopyAssetComponent: after_transfer='rename' requires a non-empty after_transfer_suffix.")
        if self.mode == "sync" and (self.text_mode or self.compression):
            raise ValueError("ObjectStoreCopyAssetComponent: mode='sync' compares source and destination bytes, so it can't be combined with text_mode or compression.")
        _assert_valid_run_window_calendar(
            self.run_window_exclude_dates, self.run_window_only_on,
            self.run_window_holidays, self.run_window_holiday_calendar,
        )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Object Store Copy Asset", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        component = self
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (component.deps or [])]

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

        _has_run_window = bool(component.run_window or component.run_window_only_on)

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_name),
            description=component.description or f"Copy {component.source_url} -> {component.dest_url}",
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else None,
            retry_policy=_retry_policy,
            pool=component.pool,
            required_resource_keys={_resource_gate_key(component.resource_gate)} if (component.resource_gate and not component.dry_run) else None,
            freshness_policy=_freshness_policy_compat(component.freshness_max_lag_minutes, component.freshness_cron) if component.freshness_max_lag_minutes is not None else None,
            # Only with a window configured: lets on_window_closed='skip_downstream' skip (no
            # materialization, downstream skips). Unset -> required output, as before.
            output_required=not _has_run_window,
        )
        def _object_store_copy(context: dg.AssetExecutionContext):
            gate_spec = component.resource_gate
            if not gate_spec or component.dry_run or _run_window_closed(
                _gate_time.time(), component.run_window, exclude_dates=component.run_window_exclude_dates,
                only_on=component.run_window_only_on, holidays=component.run_window_holidays,
                holiday_calendar=component.run_window_holiday_calendar,
            ):
                yield from _object_store_copy_body(context)
                return
            with _resource_gate_hold(context, gate_spec):
                yield from _object_store_copy_body(context)

        def _object_store_copy_body(context: dg.AssetExecutionContext):
            import time

            if _run_window_closed(
                time.time(), component.run_window, exclude_dates=component.run_window_exclude_dates,
                only_on=component.run_window_only_on, holidays=component.run_window_holidays,
                holiday_calendar=component.run_window_holiday_calendar,
            ):
                context.log.info(
                    f"run_window={component.run_window!r} run_window_only_on={component.run_window_only_on!r}: outside the "
                    f"configured window -- skipping (not failing), nothing is copied."
                )
                if component.on_window_closed == "continue":
                    context.log.info("on_window_closed='continue': materializing with nothing copied, so downstream assets run.")
                    yield dg.MaterializeResult(metadata=_window_closed_metadata(component.run_window, component.run_window_only_on))
                return  # skip_downstream: no output -> not materialized, downstream skips
            yield _copy_once(_render_paths(component, context) if component.template_vars else component, context)

        return dg.Definitions(assets=[_object_store_copy])


def _copy_once(component, context) -> "dg.MaterializeResult":
    """One transfer: pre_command, the copy (single object or wildcard), after_transfer, post_command.
    `component` already has template_vars rendered into its paths."""
    if component.dry_run:
        for label, cmd in (("pre_command", component.pre_command), ("post_command", component.post_command)):
            if cmd:
                context.log.info(f"[dry_run] would run {label}: $ {cmd}")
    else:
        _run_local_command(component, "pre_command", component.pre_command, context)

    if component.wildcard:
        result = _run_with_timeout(_transfer_matching, component.timeout_seconds, component, context)
        if not component.dry_run:
            _run_local_command(component, "post_command", component.post_command, context)
        return result

    if component.dry_run:
        metadata = {
            "source": dg.MetadataValue.text(component.source_url),
            "destination": dg.MetadataValue.text(component.dest_url),
            "dry_run": dg.MetadataValue.bool(True),
        }
        action = "copy"
        if component.mode == "sync":
            import fsspec

            src_fs, src_path = fsspec.core.url_to_fs(component.source_url, **_storage_options(component, "source"))
            dst_fs, dst_path = fsspec.core.url_to_fs(component.dest_url, **_storage_options(component, "dest"))
            action = _sync_action(component, src_fs, src_path, dst_fs, dst_path)
            metadata["mode"] = dg.MetadataValue.text("sync")
            metadata["sync_action"] = dg.MetadataValue.text(action)
        context.log.info(f"[dry_run] would {action} {component.source_url} -> {component.dest_url}" + (f", then {component.after_transfer} the source" if component.after_transfer != "none" else ""))
        return dg.MaterializeResult(metadata=metadata)

    def _do_copy():
        import fsspec

        src_fs, src_path = fsspec.core.url_to_fs(component.source_url, **_storage_options(component, "source"))
        dst_fs, dst_path = fsspec.core.url_to_fs(component.dest_url, **_storage_options(component, "dest"))

        action = "copy"
        if component.mode == "sync":
            action = _sync_action(component, src_fs, src_path, dst_fs, dst_path)
        elif not component.overwrite and dst_fs.exists(dst_path):
            raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: overwrite=false and an object already exists at {component.dest_url!r}.")

        bytes_copied = 0
        if action == "copy":
            # A real, flat object store (S3/GCS/Azure) has no actual directories -- makedirs()
            # on one is a safe no-op. A local filesystem destination DOES need its parent
            # directory to exist before open(..., "wb") will succeed (unlike a cloud PUT,
            # which has no such precondition) -- without this, writing to a path whose parent
            # doesn't exist yet raises FileNotFoundError.
            _ensure_parent(dst_fs, dst_path)

            with src_fs.open(src_path, "rb") as sf, _open_dest(component, dst_fs, dst_path) as df:
                bytes_copied = _copy_stream(sf, df, component.chunk_size_bytes, _newline_bytes(component))
            context.log.info(f"Copied {component.source_url} -> {component.dest_url} ({bytes_copied} bytes)")
        else:
            context.log.info(f"mode='sync': {component.dest_url} {'is already identical' if action == 'unchanged' else 'exists and overwrite=false'} -- not copied.")
        # A destination kept with different content (overwrite=false) doesn't hold the source's bytes,
        # so its source file is left in place.
        if component.after_transfer != "none" and action != "kept_existing":
            import posixpath
            _after_transfer(component, src_fs, src_path, posixpath.basename(src_path))
        return bytes_copied, action

    bytes_copied, action = _run_with_timeout(_do_copy, component.timeout_seconds)
    _run_local_command(component, "post_command", component.post_command, context)
    metadata = {
        "source": dg.MetadataValue.text(component.source_url),
        "destination": dg.MetadataValue.text(component.dest_url),
        "bytes_copied": dg.MetadataValue.int(bytes_copied),
    }
    if component.mode == "sync":
        metadata["mode"] = dg.MetadataValue.text("sync")
        metadata["sync_action"] = dg.MetadataValue.text(action)
    if component.compression:
        metadata["compression"] = dg.MetadataValue.text(component.compression)
    if component.after_transfer != "none":
        metadata["after_transfer"] = dg.MetadataValue.text(component.after_transfer)
    if component.text_mode:
        metadata["newline"] = dg.MetadataValue.text(component.newline)
    return dg.MaterializeResult(metadata=metadata)


_TEMPLATED_FIELDS = ("source_url", "dest_url", "wildcard", "archive_url", "pre_command", "post_command")


def _render_paths(component, context):
    """template_vars: a copy of the component with run-time `{name}` values in its URLs/commands."""
    tokens = _run_template_vars(context)
    update = {}
    for name in _TEMPLATED_FIELDS:
        value = getattr(component, name)
        if value is not None:
            update[name] = _render_run_template(value, tokens)
    return component.model_copy(update=update)


def _storage_options(component, side: str) -> Dict[str, Any]:
    """`<side>_storage_options` with `<side>_storage_options_env_vars` values (read now, at run time)
    merged over them, then the region_name normalization."""
    options = dict(getattr(component, f"{side}_storage_options") or {})
    for key, env_var in (getattr(component, f"{side}_storage_options_env_vars") or {}).items():
        import os
        value = os.environ.get(env_var)
        if value is None:
            raise dg.Failure(
                description=f"ObjectStoreCopyAssetComponent: {side}_storage_options_env_vars[{key!r}] names env var {env_var!r}, which is not set."
            )
        options[key] = value
    return _fsspec_storage_options(options)


def _run_local_command(component, label: str, cmd: Optional[str], context) -> None:
    """Run pre_command / post_command through the platform shell on the step's own machine."""
    if not cmd:
        return
    import os
    import subprocess

    context.log.info(f"{label}: $ {cmd}")
    env = {**os.environ, "OBJECT_STORE_COPY_SOURCE": component.source_url, "OBJECT_STORE_COPY_DEST": component.dest_url}
    proc = subprocess.run(cmd, shell=True, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace")
    if proc.stdout.strip():
        context.log.info(f"{label} stdout:\n{proc.stdout.strip()[-4000:]}")
    if proc.returncode != 0:
        raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: {label} exited {proc.returncode}: {proc.stderr.strip()[-1000:]}")


def _newline_bytes(component) -> Optional[bytes]:
    if not component.text_mode:
        return None
    return b"\r\n" if component.newline == "crlf" else b"\n"


import contextlib  # noqa: E402


@contextlib.contextmanager
def _open_dest(component, dst_fs, dst_path: str):
    """The destination file opened for writing with dest_write_options, wrapped in a compressor when
    `compression` is set (fsspec's own registered gzip / bz2 / xz writers)."""
    with dst_fs.open(dst_path, "wb", **(component.dest_write_options or {})) as raw:
        if not component.compression:
            yield raw
            return
        from fsspec.compression import compr

        with compr[component.compression](raw, mode="wb") as packed:
            yield packed


def _md5_from_info(info: Dict[str, Any]) -> Optional[str]:
    """A hex MD5 the store already reports in its listing, if any: GCS md5Hash (base64), a single-part S3
    ETag (a multipart ETag has a '-' and is not an MD5), Azure content_settings.content_md5 (bytes)."""
    import base64
    import re

    for key in ("md5Hash", "md5_hash"):
        value = info.get(key)
        if value:
            text = str(value).strip('"')
            if re.fullmatch(r"[0-9a-fA-F]{32}", text):
                return text.lower()
            try:
                raw = base64.b64decode(text, validate=True)
            except Exception:
                raw = b""
            if len(raw) == 16:
                return raw.hex()
    etag = info.get("ETag") or info.get("etag")
    if etag:
        text = str(etag).strip('"')
        if re.fullmatch(r"[0-9a-fA-F]{32}", text):
            return text.lower()
    settings = info.get("content_settings")
    md5 = settings.get("content_md5") if isinstance(settings, dict) else getattr(settings, "content_md5", None)
    if isinstance(md5, (bytes, bytearray)) and len(md5) == 16:
        return bytes(md5).hex()
    return None


def _content_md5(fs, path: str, info: Dict[str, Any], chunk_size_bytes: int) -> str:
    """The file's MD5: from the listing when the store reports one, else by streaming the file."""
    known = _md5_from_info(info)
    if known:
        return known
    import hashlib

    digest = hashlib.md5()
    with fs.open(path, "rb") as f:
        while True:
            chunk = f.read(chunk_size_bytes)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _sync_action(component, src_fs, src_path: str, dst_fs, dst_path: str) -> str:
    """mode='sync' decision for one file: 'copy' (missing or different and overwrite), 'unchanged' (same size
    and MD5) or 'kept_existing' (different, overwrite=false)."""
    try:
        dst_info = dst_fs.info(dst_path)
    except FileNotFoundError:
        return "copy"
    if dst_info.get("type") == "directory":
        return "copy"
    src_info = src_fs.info(src_path)
    same = (
        src_info.get("size") is None or dst_info.get("size") is None or src_info.get("size") == dst_info.get("size")
    ) and _content_md5(src_fs, src_path, src_info, component.chunk_size_bytes) == _content_md5(
        dst_fs, dst_path, dst_info, component.chunk_size_bytes
    )
    if same:
        return "unchanged"
    return "copy" if component.overwrite else "kept_existing"


def _ensure_parent(fs, path: str) -> None:
    import posixpath
    parent = posixpath.dirname(path)
    if parent:
        try:
            fs.makedirs(parent, exist_ok=True)
        except NotImplementedError:
            pass  # some fsspec filesystems (e.g. memory://) don't implement makedirs at all


def _after_transfer(component, src_fs, src_path: str, rel: str) -> None:
    """Apply after_transfer to one source file (on the SOURCE filesystem)."""
    if component.after_transfer == "delete":
        src_fs.rm(src_path)
    elif component.after_transfer == "rename":
        src_fs.mv(src_path, src_path + component.after_transfer_suffix)
    elif component.after_transfer == "archive":
        import fsspec
        _afs, archive_root = fsspec.core.url_to_fs(component.archive_url, **_storage_options(component, "source"))
        target = archive_root.rstrip("/") + "/" + rel
        _ensure_parent(src_fs, target)
        src_fs.mv(src_path, target)


def _transfer_matching(component, context) -> "dg.MaterializeResult":
    """wildcard mode: copy every file under source_url matching wildcard to the same relative path under
    dest_url, then apply after_transfer to each source file once ALL were copied (a failed copy leaves every
    source file in place)."""
    import fsspec

    src_fs, src_root = fsspec.core.url_to_fs(component.source_url, **_storage_options(component, "source"))
    dst_fs, dst_root = fsspec.core.url_to_fs(component.dest_url, **_storage_options(component, "dest"))
    src_root = src_root.rstrip("/")
    dst_root = dst_root.rstrip("/")
    suffix = ("**/" if component.recursive else "") + component.wildcard
    matches = [m for m in sorted(src_fs.glob(f"{src_root}/{suffix}")) if not src_fs.isdir(m)]
    plan = [(m, m[len(src_root):].lstrip("/")) for m in matches]

    sync = component.mode == "sync"
    actions: Dict[str, str] = {}
    extra: List[str] = []
    if sync:
        actions = {rel: _sync_action(component, src_fs, m, dst_fs, f"{dst_root}/{rel}") for m, rel in plan}
        if component.delete_extra:
            source_rels = {rel for _m, rel in plan}
            try:
                dest_matches = [d for d in sorted(dst_fs.glob(f"{dst_root}/{suffix}")) if not dst_fs.isdir(d)]
            except FileNotFoundError:
                dest_matches = []
            extra = [d for d in dest_matches if d[len(dst_root):].lstrip("/") not in source_rels]
    to_copy = [(m, rel) for m, rel in plan if not sync or actions[rel] == "copy"]
    skipped = [rel for _m, rel in plan if sync and actions[rel] != "copy"]
    extra_rels = [d[len(dst_root):].lstrip("/") for d in extra]

    if component.dry_run:
        for _m, rel in plan:
            verb = actions.get(rel, "copy")
            verb = "copy" if verb == "copy" else f"skip ({verb})"
            context.log.info(f"[dry_run] would {verb} {rel} -> {component.dest_url.rstrip('/')}/{rel}" + (f", then {component.after_transfer} the source" if component.after_transfer != "none" else ""))
        for rel in extra_rels:
            context.log.info(f"[dry_run] would delete {component.dest_url.rstrip('/')}/{rel} (no source file)")
        metadata = {
            "source": dg.MetadataValue.text(component.source_url),
            "destination": dg.MetadataValue.text(component.dest_url),
            "wildcard": dg.MetadataValue.text(component.wildcard),
            "files_matched": dg.MetadataValue.int(len(plan)),
            "files": dg.MetadataValue.json([rel for _m, rel in plan]),
            "dry_run": dg.MetadataValue.bool(True),
        }
        if sync:
            metadata.update({
                "mode": dg.MetadataValue.text("sync"),
                "files_to_copy": dg.MetadataValue.int(len(to_copy)),
                "files_to_skip": dg.MetadataValue.int(len(skipped)),
                "files_to_delete": dg.MetadataValue.json(extra_rels),
            })
        return dg.MaterializeResult(metadata=metadata)

    if not sync and not component.overwrite:
        existing = [rel for _m, rel in plan if dst_fs.exists(f"{dst_root}/{rel}")]
        if existing:
            raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: overwrite=false and these already exist under {component.dest_url!r}: {existing}")

    total = 0
    for src_path, rel in to_copy:
        dst_path = f"{dst_root}/{rel}"
        _ensure_parent(dst_fs, dst_path)
        with src_fs.open(src_path, "rb") as sf, _open_dest(component, dst_fs, dst_path) as df:
            total += _copy_stream(sf, df, component.chunk_size_bytes, _newline_bytes(component))
    context.log.info(f"Copied {len(to_copy)} file(s) matching {component.wildcard!r} under {component.source_url} -> {component.dest_url} ({total} bytes)")

    for dst_path in extra:
        dst_fs.rm(dst_path)
    if extra:
        context.log.info(f"mode='sync': deleted {len(extra)} destination file(s) with no source file: {extra_rels}")

    if component.after_transfer != "none":
        for src_path, rel in plan:
            if actions.get(rel) != "kept_existing":
                _after_transfer(component, src_fs, src_path, rel)

    metadata = {
        "source": dg.MetadataValue.text(component.source_url),
        "destination": dg.MetadataValue.text(component.dest_url),
        "wildcard": dg.MetadataValue.text(component.wildcard),
        "files_copied": dg.MetadataValue.int(len(to_copy)),
        "files": dg.MetadataValue.json([rel for _m, rel in to_copy]),
        "bytes_copied": dg.MetadataValue.int(total),
    }
    if sync:
        metadata.update({
            "mode": dg.MetadataValue.text("sync"),
            "files_skipped": dg.MetadataValue.json(skipped),
            "files_deleted": dg.MetadataValue.json(extra_rels),
        })
    if component.compression:
        metadata["compression"] = dg.MetadataValue.text(component.compression)
    if component.after_transfer != "none":
        metadata["after_transfer"] = dg.MetadataValue.text(component.after_transfer)
    if component.text_mode:
        metadata["newline"] = dg.MetadataValue.text(component.newline)
    return dg.MaterializeResult(metadata=metadata)


def _copy_stream(src_file, dst_file, chunk_size_bytes: int, newline: Optional[bytes] = None) -> int:
    """Streams `src_file` -> `dst_file` in `chunk_size_bytes` chunks -- never the whole object in
    memory at once. Returns the total byte count written. A thin wrapper (rather than a bare
    `shutil.copyfileobj(src_file, dst_file, length=chunk_size_bytes)` call) only so tests can assert
    on the real byte count without depending on shutil's own return value (it returns None).

    `newline` (text_mode): every CRLF, LF or lone CR becomes `newline`. A CR at the end of a chunk is
    held back until the next chunk shows whether an LF follows, so a CRLF split across two chunks is
    still one line ending."""
    total = 0
    pending_cr = False
    while True:
        chunk = src_file.read(chunk_size_bytes)
        if not chunk:
            break
        if newline is not None:
            if pending_cr:
                chunk = b"\r" + chunk
            pending_cr = chunk.endswith(b"\r")
            if pending_cr:
                chunk = chunk[:-1]
            chunk = chunk.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
            if newline != b"\n":
                chunk = chunk.replace(b"\n", newline)
        dst_file.write(chunk)
        total += len(chunk)
    if pending_cr:
        dst_file.write(newline)
        total += len(newline)
    return total

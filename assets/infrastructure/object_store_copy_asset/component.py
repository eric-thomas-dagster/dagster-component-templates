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

The library's single file-copy component: `wildcard_folder`, `modified_after`/`modified_before` and
`copy_behavior` (preserve / flatten / merge) shape a wildcard copy; `dest_format` converts each file (read
with source_format and the csv/json read options, written with the dest_csv_*/dest_json_* options);
`dest_table` (instead of dest_url) loads the files into a database table through `table_resource_key` or
`table_url_env_var`; `verify_manifest` adds a manifest hash check; the partition_* fields partition the
asset (paths take the partition through template_vars).

`source_storage_options`/`dest_storage_options` each go through the same bare-`region_name` ->
`client_kwargs.region_name` normalization `checkpoint`'s `_fsspec_storage_options` already fixed (s3fs
has no top-level `region_name` constructor kwarg; it silently discards one passed directly) -- inlined
fresh here per this repo's no-shared-helper-files convention.
"""
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from pydantic import Field, PrivateAttr, field_validator, model_validator



# BEGIN bucket login (inlined per component; keep copies identical, see tests/test_bucket_connections.py)
import contextvars  # noqa: E402

_BUCKET_LOGIN = contextvars.ContextVar("bucket_login", default=None)


def _bucket_login(connection) -> dict:
    """How to open the buckets of a connection: {"protocols": the URLs it is for, "options": what fsspec's driver takes}."""
    import json
    import os

    def get(name):
        """A setting of the connection, or the variable its `<name>_env_var` names."""
        value = getattr(connection, name, None)
        variable = None if value else getattr(connection, f"{name}_env_var", None)
        if variable:
            value = os.environ.get(variable)
            if not value:
                raise ValueError(f"The bucket connection reads {name} from {variable!r}, which is not set.")
        return value or None

    def filled(**options):
        return {k: v for k, v in options.items() if v not in (None, "", {})}

    has = lambda *names: any(hasattr(connection, n) for n in names)  # noqa: E731
    if has("storage_options"):  # a connection of one's own
        own = connection.storage_options
        return {"protocols": None, "options": dict((own() if callable(own) else own) or {})}
    # The address of a store goes into client_kwargs: s3fs before 2023.9 takes it nowhere else.
    if has("access_key") and has("endpoint"):  # MinIO
        address = connection.endpoint if "://" in connection.endpoint else f"{'https' if connection.secure else 'http'}://{connection.endpoint}"
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("access_key"), secret=get("secret_key"), client_kwargs={"endpoint_url": address}, config_kwargs={"s3": {"addressing_style": "path"}})}
    if has("aws_access_key_id", "aws_access_key_id_env_var"):
        style = getattr(connection, "addressing_style", None)
        client = filled(endpoint_url=get("endpoint_url"), region_name=get("region_name"), verify=getattr(connection, "verify", None))
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("aws_access_key_id"), secret=get("aws_secret_access_key"), token=get("aws_session_token"), profile=get("profile_name"),
            client_kwargs=client, anon=getattr(connection, "use_unsigned_session", None) or None,
            use_ssl=False if getattr(connection, "use_ssl", True) is False else None,
            config_kwargs={"s3": {"addressing_style": style}} if style and style != "auto" else None)}
    if has("storage_account_name", "storage_account"):  # Azure: the first way that is filled in, as the connection itself does
        account = get("storage_account_name") or getattr(connection, "storage_account", None)
        if get("connection_string"):
            options = {"connection_string": get("connection_string")}
        elif get("account_key"):
            options = {"account_name": account, "account_key": get("account_key")}
        elif get("sas_token"):
            options = {"account_name": account, "sas_token": get("sas_token")}
        elif get("tenant_id") and get("client_id") and get("client_secret"):
            options = {"account_name": account, "tenant_id": get("tenant_id"), "client_id": get("client_id"), "client_secret": get("client_secret")}
        else:
            options = {"account_name": account, "anon": False}  # this machine's own sign-in
        return {"protocols": ("abfs", "abfss", "az", "adl"), "options": options}
    if has("gcp_credentials", "credentials_env_var", "project"):  # a key's JSON, or the path of its file
        key = getattr(connection, "gcp_credentials", None) or get("credentials")
        return {"protocols": ("gs", "gcs"), "options": filled(
            project=get("project"), token=json.loads(key) if key and key.lstrip().startswith("{") else key)}
    raise TypeError(f"bucket_resource_key: {type(connection).__name__} is not a connection to a bucket. Choose one for S3, MinIO, Google Cloud "
                    "Storage or Azure, or give yours a storage_options() that returns what fsspec's driver takes.")


def _sign_in_to_buckets(context, resource_key) -> None:
    """Whatever opens a bucket starts with this, so it never keeps the sign-in of another component."""
    login = None
    if resource_key:
        # An op gets the client of some connections (dagster-aws, dagster-gcp) in their place: the connection itself is kept beside it.
        kept = getattr(context.resources, "original_resource_dict", None) or {}
        login = _bucket_login(kept.get(resource_key) or getattr(context.resources, resource_key))
    _BUCKET_LOGIN.set(login)


def _bucket_options(url: str) -> dict:
    login = _BUCKET_LOGIN.get()
    return login["options"] if login and (login["protocols"] is None or url.split("://", 1)[0] in login["protocols"]) else {}


def _open_bucket(url: str):
    """fsspec's (filesystem, path) of a bucket URL. Drivers remember listings, and other machines write here too."""
    import fsspec

    fs, path = fsspec.core.url_to_fs(url, **_bucket_options(url))
    fs.invalidate_cache()
    return fs, path
# END bucket login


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


def _known_hosts_policy(spec: str):
    """sftp_known_hosts: a paramiko host-key policy that accepts a server only when its key is in the known_hosts
    file `spec` ('system' = ~/.ssh/known_hosts). fsspec's SFTP filesystem loads no host keys itself, so every
    server reaches this policy; an unknown host or a different key raises and the connection is refused."""
    import os

    import paramiko

    path = os.path.expanduser("~/.ssh/known_hosts") if spec == "system" else os.path.expanduser(spec)

    class _KnownHostsPolicy(paramiko.MissingHostKeyPolicy):
        def missing_host_key(self, client, hostname, key):
            keys = paramiko.HostKeys()
            try:
                keys.load(path)
            except FileNotFoundError:
                raise paramiko.SSHException(f"sftp_known_hosts: {path} does not exist; refusing to connect to {hostname}.") from None
            if keys.check(hostname, key):
                return
            raise paramiko.SSHException(
                f"sftp_known_hosts: the host key of {hostname} is not in {path} (or differs from it); refusing to connect."
            )

    return _KnownHostsPolicy()


def _with_sftp_connection(component, context):
    """sftp_resource_key: the sftp:// addresses of this copy sign in with that connection. Its host is used when the address has
    none (sftp:///files/a.csv). Options given on the component itself win."""
    connection = getattr(context.resources, component.sftp_resource_key)
    login = {"port": connection.port, "username": connection.username}
    if connection.private_key_pem:
        import io

        import paramiko
        for kind in (paramiko.Ed25519Key, paramiko.ECDSAKey, paramiko.RSAKey):
            try:
                login["pkey"] = kind.from_private_key(io.StringIO(connection.private_key_pem))
                break
            except Exception as e:  # noqa: BLE001 -- a key of another kind gives all sorts of errors
                wrong = e
        else:
            raise ValueError(f"sftp_resource_key: the private key could not be read as an Ed25519, ECDSA or RSA key: {wrong}")
    elif connection.private_key_path:
        login["key_filename"] = connection.private_key_path
    elif connection.password:
        login["password"] = connection.password
    if not connection.auto_accept_unknown_host_key:
        login["host_key_policy"] = _known_hosts_policy(connection.known_hosts_path or "system")
    update = {}
    for name in ("source_url", "dest_url", "archive_url"):
        url = getattr(component, name) or ""
        if not url.lower().startswith(("sftp://", "ssh://")):
            continue
        scheme, rest = url.split("://", 1)
        if rest.startswith("/"):
            update[name] = f"{scheme}://{connection.host}{rest}"
        if name != "archive_url":  # the archive is on the source's server
            options = name.replace("_url", "_storage_options")
            update[options] = {**login, **(getattr(component, options) or {})}
    return component.model_copy(update=update)


# ── file selection: wildcard_folder, '?' semantics, modified-time filters ──────────────────────────────────
def _parse_utc(value: Optional[str]):
    """ISO-8601 date/datetime -> tz-aware UTC datetime (naive values are taken as UTC; 'Z' accepted)."""
    if value is None:
        return None
    parsed = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _file_modified(fs, path: str):
    """A file's last-modified time as a tz-aware UTC datetime, across fsspec backends (local, memory, s3fs,
    gcsfs, adlfs report it under different names)."""
    value = None
    try:
        value = fs.modified(path)
    except Exception:  # noqa: BLE001 -- not every backend implements modified(); fall back to info()
        info = fs.info(path)
        for k in ("mtime", "LastModified", "last_modified", "updated", "modified", "created"):
            if info.get(k) is not None:
                value = info[k]
                break
    if value is None:
        raise ValueError(f"Could not read a modified time for {path!r} (needed by modified_after/modified_before).")
    if isinstance(value, (int, float)):
        value = datetime.fromtimestamp(value, tz=timezone.utc)
    elif isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value


def _glob_regex(pattern: str, question_mark: str = "exactly_one"):
    """A compiled regex for a glob pattern (relative path): '**/' = any folders (or none), '*' = any run of
    characters inside one path segment, '[...]' / '[!...]' character classes, and '?' = exactly one character
    (glob) or, with question_mark='zero_or_one', zero or one character."""
    import re as _re
    out: List[str] = []
    i = 0
    while i < len(pattern):
        if pattern.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
            continue
        if pattern.startswith("**", i):
            out.append(".*")
            i += 2
            continue
        c = pattern[i]
        if c == "*":
            out.append("[^/]*")
        elif c == "?":
            out.append("[^/]?" if question_mark == "zero_or_one" else "[^/]")
        elif c == "[" and pattern.find("]", i + 2) != -1:
            j = pattern.find("]", i + 2)
            cls = pattern[i + 1:j]
            if cls.startswith("!"):
                cls = "^" + cls[1:]
            out.append("[" + cls.replace("\\", "\\\\") + "]")
            i = j + 1
            continue
        else:
            out.append(_re.escape(c))
        i += 1
    return _re.compile("".join(out) + r"\Z")


def _wildcard_mode(component) -> bool:
    """source_url / dest_url are directories (wildcard and/or wildcard_folder set)."""
    return bool(component.wildcard or component.wildcard_folder)


def _rel_pattern(component) -> str:
    """The glob, relative to source_url, a wildcard-mode copy matches: wildcard_folder + '**/' + wildcard."""
    folder = (component.wildcard_folder.strip("/") + "/") if component.wildcard_folder else ""
    return folder + ("**/" if component.recursive else "") + (component.wildcard or "*")


def _glob_files(component, fs, root: str) -> List[Tuple[str, str]]:
    """(path, path relative to root) of every file under root matching _rel_pattern, in path order."""
    pattern = _rel_pattern(component)
    regex = None
    if component.wildcard_question_mark == "zero_or_one" and "?" in pattern:
        regex = _glob_regex(pattern, "zero_or_one")
        pattern = pattern.replace("?", "*")  # a superset; the regex keeps the real matches
    out = []
    for m in sorted(fs.glob(f"{root}/{pattern}")):
        if fs.isdir(m):
            continue
        rel = m[len(root):].lstrip("/")
        if regex is not None and not regex.match(rel):
            continue
        out.append((m, rel))
    return out


def _select_files(component, fs, root: str):
    """The files a wildcard-mode copy reads: _glob_files filtered on modified_after (inclusive) /
    modified_before (exclusive). Returns (plan, all_matches, skipped_by_modified). Files named by the run config
    (or gathered across a backfill range) replace the listing and its filters."""
    run_files = getattr(component, "_run_files", None)
    if run_files is not None:
        return list(run_files), list(run_files), 0
    matches = _glob_files(component, fs, root)
    after, before = _parse_utc(component.modified_after), _parse_utc(component.modified_before)
    if after is None and before is None:
        return matches, matches, 0
    plan = []
    skipped = 0
    for path, rel in matches:
        mtime = _file_modified(fs, path)
        if (after is not None and mtime < after) or (before is not None and mtime >= before):
            skipped += 1
            continue
        plan.append((path, rel))
    return plan, matches, skipped


_COMPRESSION_EXTS = (".gz", ".bz2", ".xz", ".zip", ".zst", ".snappy")
_FORMAT_EXTS = {"csv": ".csv", "jsonl": ".jsonl", "json": ".json", "parquet": ".parquet", "avro": ".avro", "orc": ".orc"}


def _split_name(name: str):
    """'a.csv.gz' -> ('a', '.csv.gz'); 'a.csv' -> ('a', '.csv'); 'a' -> ('a', '')."""
    import posixpath
    stem, ext = posixpath.splitext(name)
    if ext.lower() in _COMPRESSION_EXTS:
        stem2, ext2 = posixpath.splitext(stem)
        if ext2:
            return stem2, ext2 + ext
    return stem, ext


def _flatten_names(rels: List[str], on_conflict: str, dest: str) -> List[str]:
    """Destination file names for copy_behavior='flatten'. Unique base names are kept. Names shared by several
    matched files fail (on_conflict='fail') or, with on_conflict='rename', every file sharing that name gets a
    generated unique name: '<stem>_<8 hex chars of a hash of its relative path><ext>' -- stable across reruns,
    since it depends only on the file's own path."""
    import collections
    import hashlib
    import posixpath
    names = [posixpath.basename(r) for r in rels]
    counts = collections.Counter(names)
    dupes = sorted(n for n, c in counts.items() if c > 1)
    if dupes and on_conflict != "rename":
        raise dg.Failure(
            description=f"ObjectStoreCopyAssetComponent: copy_behavior='flatten' would write several files to the "
            f"same name in {dest}: {dupes} (set flatten_name_conflict: rename to give them unique names)."
        )
    out: List[str] = []
    for rel, name in zip(rels, names):
        if counts[name] > 1:
            stem, ext = _split_name(name)
            name = f"{stem}_{hashlib.sha1(rel.encode('utf-8')).hexdigest()[:8]}{ext}"
        out.append(name)
    clash = sorted({n for n in out if out.count(n) > 1})
    if clash:
        raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: copy_behavior='flatten': generated names still collide in {dest}: {clash}")
    return out


def _dest_rels(component, rels: List[str]) -> List[str]:
    """Each file's path relative to dest_url (copy_behavior preserve / flatten, then dest_file_naming when
    converting with dest_format)."""
    import posixpath
    out = _flatten_names(rels, component.flatten_name_conflict, component.dest_url) if component.copy_behavior == "flatten" else list(rels)
    if component.dest_format and component.dest_file_naming != "source_name":
        ext = _FORMAT_EXTS[component.dest_format] if component.dest_file_naming == "format_extension" else component.dest_file_naming
        renamed = []
        for rel in out:
            folder, name = posixpath.split(rel)
            name = _split_name(name)[0] + ext
            renamed.append(posixpath.join(folder, name) if folder else name)
        out = renamed
    return out


# ── reading files into a DataFrame (dest_format / dest_table) ─────────────────────────────────────────────
_SOURCE_FORMATS = ("auto", "csv", "tsv", "json", "jsonl", "parquet", "excel", "avro", "orc", "feather")


def _detect_format(path: str) -> str:
    lower = path.lower()
    if lower.endswith((".gz", ".bz2", ".xz", ".zip")):
        lower = lower.rsplit(".", 1)[0]
    for ext, fmt in (
        (".csv", "csv"), (".tsv", "tsv"), (".jsonl", "jsonl"), (".ndjson", "jsonl"),
        (".json", "json"), (".parquet", "parquet"), (".pq", "parquet"),
        (".xlsx", "excel"), (".xls", "excel"), (".avro", "avro"), (".orc", "orc"),
        (".feather", "feather"), (".arrow", "feather"), (".ipc", "feather"),
    ):
        if lower.endswith(ext):
            return fmt
    raise ValueError(f"Could not detect the format of {path!r} from its extension. Set source_format to one of: {_SOURCE_FORMATS[1:]}")


def _csv_read_kwargs(component, fmt: str) -> Dict[str, Any]:
    """read_csv kwargs from the CSV read options (csv/tsv sources)."""
    kwargs: Dict[str, Any] = {}
    if fmt == "tsv":
        kwargs["delimiter"] = "\t"
    if component.csv_delimiter is not None:
        kwargs["delimiter"] = component.csv_delimiter
    if component.csv_quotechar is not None:
        kwargs["quotechar"] = component.csv_quotechar
    if component.csv_escapechar is not None:
        kwargs["escapechar"] = component.csv_escapechar
    if component.header_row != 0:
        kwargs["header"] = component.header_row
    if component.encoding is not None:
        kwargs["encoding"] = component.encoding
    if component.read_as_text:
        kwargs["dtype"] = str
        kwargs["keep_default_na"] = False
    if component.null_value is not None:
        kwargs["na_values"] = [component.null_value]
    if component.row_delimiter is not None:
        kwargs["lineterminator"] = component.row_delimiter
    dtypes = _dtype_map(component)
    if dtypes:
        kwargs["dtype"] = dtypes
    return kwargs


def _dtype_map(component) -> Optional[Dict[str, str]]:
    """dtype_mapping, unless read_as_text (every column text) overrides it."""
    if component.read_as_text or not component.dtype_mapping:
        return None
    return dict(component.dtype_mapping)


def _autodetect_json_lines(text: str):
    """json_lines='auto': (lines, text) for one file's text. A leading '[' is one JSON array; a file that parses as
    a single JSON object becomes one compact line (one row); anything else is JSON Lines."""
    import json as _json

    stripped = text.lstrip("\ufeff \t\r\n")
    if stripped.startswith("["):
        return False, stripped
    if stripped.startswith("{"):
        try:
            whole = _json.loads(stripped)
        except ValueError:
            whole = None  # several objects: JSON Lines
        if isinstance(whole, dict):
            return True, _json.dumps(whole, ensure_ascii=False)
    return True, stripped


def _read_json_native(text: str, *, lines: bool, as_text: bool):
    """json_native_types: JSON -> DataFrame keeping JSON's own types. A string stays a string ('001' is not 1), an
    integer stays an integer even when other rows have null or lack the key (nullable Int64, not 2.0), a float stays
    a float. Nested objects become 'parent.child' columns; a list (or an object inside a list) becomes its JSON
    text. as_text (read_as_text): every non-null value becomes the text JSON wrote for it (3 -> '3', true -> 'true')."""
    import json as _json

    import pandas as pd

    if lines:
        records = [_json.loads(line) for line in text.splitlines() if line.strip()]
    else:
        parsed = _json.loads(text)
        records = parsed if isinstance(parsed, list) else [parsed]

    def _flatten(obj, prefix, out):
        for k, v in obj.items():
            key = f"{prefix}{k}"
            if isinstance(v, dict) and v:
                _flatten(v, key + ".", out)
            else:
                out[key] = v
        return out

    flat = [_flatten(r, "", {}) if isinstance(r, dict) else {0: r} for r in records]
    columns: List[Any] = []
    for r in flat:
        for k in r:
            if k not in columns:
                columns.append(k)

    def _cell(v):
        if isinstance(v, (list, dict)):
            return _json.dumps(v)
        if as_text and v is not None and not isinstance(v, str):
            return _json.dumps(v)
        return v

    data = {}
    for c in columns:
        values = [_cell(r.get(c)) for r in flat]
        non_null = [v for v in values if v is not None]
        if non_null and all(isinstance(v, int) and not isinstance(v, bool) for v in non_null):
            try:
                data[c] = pd.array(values, dtype="Int64") if len(non_null) < len(values) else pd.array(values, dtype="int64")
                continue
            except (OverflowError, TypeError, ValueError):
                pass
        if non_null and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in non_null):
            data[c] = pd.array([float("nan") if v is None else float(v) for v in values], dtype="float64")
            continue
        data[c] = pd.Series(values, dtype=object)
    return pd.DataFrame(data, columns=columns)


# BEGIN JSON path mappings (inlined per component; the same block is in adls_to_database_asset and
# cloud_storage_copy_asset -- keep the copies identical). ADF Copy activity TabularTranslator semantics:
# `collection_reference` names the array iterated (one row per element); a mapping path starting with '$'
# is read from the document root, any other path from the current element of the collection.
def _parse_json_path(path: str):
    """'$', "$['a']['b']", '$.a.b', "['a']", 'a.b', 'a[0].b', '$.a[0]' -> (from_root, [key or index, ...])."""
    p = (path or "").strip()
    from_root = p.startswith("$")
    if from_root:
        p = p[1:]
    tokens: List[Any] = []
    i = 0
    while i < len(p):
        c = p[i]
        if c == ".":
            i += 1
            continue
        if c == "[":
            if i + 1 < len(p) and p[i + 1] in "'\"":
                q = p[i + 1]
                end = p.index(q, i + 2)
                tokens.append(p[i + 2:end])
                i = p.index("]", end) + 1
            else:
                end = p.index("]", i)
                inner = p[i + 1:end].strip()
                tokens.append(int(inner) if inner.lstrip("-").isdigit() else inner)
                i = end + 1
            continue
        j = i
        while j < len(p) and p[j] not in ".[":
            j += 1
        tokens.append(p[i:j].strip())
        i = j
    return from_root, tokens


def _json_path_get(obj: Any, tokens: List[Any]) -> Any:
    for t in tokens:
        if isinstance(t, int):
            if not isinstance(obj, list) or not -len(obj) <= t < len(obj):
                return None
            obj = obj[t]
        elif isinstance(obj, dict):
            if t not in obj:
                return None
            obj = obj[t]
        else:
            return None
    return obj


def _json_path_rows(documents: List[Any], mappings: List[Dict[str, str]], collection_reference: Optional[str] = None,
                    as_text: bool = False) -> List[Dict[str, Any]]:
    """Rows for `mappings` ([{path, column}]) over JSON `documents`. Without collection_reference, one row per
    document and every path is read from the document. With it, one row per element of the array it names
    (a document whose array is missing or empty gives no row; an object there counts as one element); a
    path starting with '$' reads the document root, any other path the element. An object or array value
    is written as its JSON text; with as_text every non-null value becomes the text JSON wrote for it."""
    import json as _json

    parsed = []
    for m in mappings:
        path = m.get("path") if isinstance(m, dict) else None
        column = m.get("column") if isinstance(m, dict) else None
        if not path or not column:
            raise ValueError(f"json_path_mappings: every entry needs 'path' and 'column' (got {m!r}).")
        parsed.append((column, *_parse_json_path(path)))
    coll_tokens = _parse_json_path(collection_reference)[1] if collection_reference else None

    def _cell(v):
        if isinstance(v, (dict, list)):
            return _json.dumps(v, ensure_ascii=False)
        if as_text and v is not None and not isinstance(v, str):
            return _json.dumps(v)
        return v

    rows: List[Dict[str, Any]] = []
    for doc in documents:
        if coll_tokens is None:
            elements = [doc]
        else:
            coll = _json_path_get(doc, coll_tokens)
            elements = coll if isinstance(coll, list) else ([coll] if isinstance(coll, dict) else [])
        for el in elements:
            rows.append({
                col: _cell(_json_path_get(doc if (from_root or coll_tokens is None) else el, tokens))
                for col, from_root, tokens in parsed
            })
    return rows


def _json_path_frame(text: str, mappings: List[Dict[str, str]], collection_reference: Optional[str] = None,
                     lines: bool = False, as_text: bool = False):
    """DataFrame for json_path_mappings from one file's text: JSON Lines (lines=True) is one document per
    line; otherwise a top-level array is one document per element (ADF arrayOfObjects) and anything else is
    one document. Columns keep JSON's types (integers with nulls become nullable Int64)."""
    import json as _json
    import pandas as pd

    if lines:
        documents = [_json.loads(line) for line in text.splitlines() if line.strip()]
    else:
        parsed = _json.loads(text.lstrip("\ufeff"))
        documents = parsed if isinstance(parsed, list) else [parsed]
    rows = _json_path_rows(documents, mappings, collection_reference, as_text=as_text)
    columns = [m["column"] for m in mappings]
    data = {}
    for c in columns:
        values = [r.get(c) for r in rows]
        non_null = [v for v in values if v is not None]
        if non_null and all(isinstance(v, int) and not isinstance(v, bool) for v in non_null):
            data[c] = pd.array(values, dtype="Int64" if len(non_null) < len(values) else "int64")
        elif non_null and all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in non_null):
            data[c] = pd.array([float("nan") if v is None else float(v) for v in values], dtype="float64")
        else:
            data[c] = pd.Series(values, dtype=object)
    return pd.DataFrame(data, columns=columns)


def _restore_json_path(value: Any) -> Any:
    """Undo Dagster's template rendering of a JSON path. Dagster renders every string attribute of a
    component YAML as a Jinja NativeTemplate, which runs ast.literal_eval on the result: a relative path
    written "['sku']" (the bracket form the docs show) reaches the component as the list ['sku'], "[0]" as
    [0], a key "123" as the int 123. Turn those back into the path text ("['sku']", "[0]", "123")."""
    if isinstance(value, (list, tuple)):
        parts = []
        for t in value:
            if isinstance(t, bool) or not isinstance(t, (str, int)):
                return value  # not something a path renders to: let validation report it
            if isinstance(t, int):
                parts.append(f"[{t}]")
            else:
                q = '"' if "'" in t else "'"
                parts.append(f"[{q}{t}{q}]")
        return "".join(parts)
    if isinstance(value, (bool, int, float)):
        return str(value)
    return value


def _restore_json_path_mappings(value: Any) -> Any:
    """_restore_json_path on every mapping's 'path'; a numeric-looking 'column' ("2024") back to text."""
    if not isinstance(value, list):
        return value
    out = []
    for m in value:
        if isinstance(m, dict):
            m = dict(m)
            if "path" in m:
                m["path"] = _restore_json_path(m["path"])
            if isinstance(m.get("column"), (bool, int, float)):
                m["column"] = str(m["column"])
        out.append(m)
    return out


# END JSON path mappings


def _read_frame(component, fs, path: str):
    """One source file as a DataFrame, in source_format ('auto': from the file's extension) with the read
    options. Compressed text files (.gz, .bz2, .xz, ...) are decompressed on the fly."""
    import io

    import pandas as pd

    fmt = component.source_format if component.source_format != "auto" else _detect_format(path)
    compression = component.source_compression or "infer"
    dtypes = _dtype_map(component)
    lines = fmt == "jsonl" or (fmt == "json" and component.json_lines is True)
    if fmt in ("json", "jsonl") and (component.json_path_mappings or component.json_native_types or component.json_lines == "auto"):
        with fs.open(path, "rb", compression=compression) as f:
            text = f.read().decode(component.encoding or "utf-8-sig")
        if fmt == "json" and component.json_lines == "auto":
            lines, text = _autodetect_json_lines(text)
        elif component.json_path_mappings and not lines:
            stripped = text.lstrip("\ufeff \t\r\n")
            if stripped.startswith("{"):
                import json as _json
                try:
                    _json.loads(stripped)
                except ValueError:
                    lines = True  # several objects, one per line
        if component.json_path_mappings:
            df = _json_path_frame(text, component.json_path_mappings, component.collection_reference,
                                  lines=lines, as_text=component.read_as_text)
        elif component.json_native_types:
            df = _read_json_native(text, lines=lines, as_text=component.read_as_text)
        else:
            kwargs: Dict[str, Any] = {"lines": lines}
            if component.json_orient:
                kwargs["orient"] = component.json_orient
            if component.read_as_text:
                kwargs["dtype"] = str
            elif dtypes:
                kwargs["dtype"] = dtypes
            return pd.read_json(io.StringIO(text), **kwargs)
        return df.astype(dtypes) if dtypes else df
    if fmt in ("csv", "tsv"):
        with fs.open(path, "rb", compression=compression) as f:
            df = pd.read_csv(f, **_csv_read_kwargs(component, fmt))
        if component.header_row is None and component.headerless_column_prefix:
            df.columns = [f"{component.headerless_column_prefix}{i}" for i in range(len(df.columns))]
        return df
    if fmt in ("json", "jsonl"):
        kwargs = {"lines": lines}
        if component.encoding is not None:
            kwargs["encoding"] = component.encoding
        if component.json_orient:
            kwargs["orient"] = component.json_orient
        if component.read_as_text:
            kwargs["dtype"] = str
        elif dtypes:
            kwargs["dtype"] = dtypes
        with fs.open(path, "rb", compression=compression) as f:
            return pd.read_json(f, **kwargs)
    if fmt == "avro":
        import fastavro
        with fs.open(path, "rb") as f:
            return pd.DataFrame(list(fastavro.reader(f)))
    with fs.open(path, "rb") as f:
        data = io.BytesIO(f.read())
    if fmt == "parquet":
        return pd.read_parquet(data)
    if fmt == "excel":
        kwargs = {"sheet_name": 0 if component.sheet_name is None else component.sheet_name}
        if component.header_row != 0:
            kwargs["header"] = component.header_row
        if component.read_as_text:
            kwargs.update(dtype=str, keep_default_na=False, na_values=[""])
        elif dtypes:
            kwargs["dtype"] = dtypes
        if component.null_value is not None:
            kwargs["na_values"] = list(kwargs.get("na_values", [])) + [component.null_value]
        df = pd.read_excel(data, **kwargs)
        if component.header_row is None and component.headerless_column_prefix:
            df.columns = [f"{component.headerless_column_prefix}{i}" for i in range(len(df.columns))]
        return df
    if fmt == "orc":
        return pd.read_orc(data)
    if fmt == "feather":
        return pd.read_feather(data)
    raise ValueError(f"Unsupported source_format: {fmt!r} (supported: {_SOURCE_FORMATS})")


# ── writing a DataFrame in dest_format ─────────────────────────────────────────────────────────────────────
_LINE_TERMINATORS = {"lf": "\n", "crlf": "\r\n", "cr": "\r", "\\n": "\n", "\\r\\n": "\r\n", "\\r": "\r"}
_STREAM_COMPRESSIONS = ("gzip", "bz2", "xz")


def _csv_text(df, component) -> str:
    kwargs: Dict[str, Any] = {"index": False}
    if component.dest_csv_delimiter is not None:
        kwargs["sep"] = component.dest_csv_delimiter
    if component.dest_csv_quotechar is not None:
        kwargs["quotechar"] = component.dest_csv_quotechar
    if component.dest_csv_escapechar is not None:
        kwargs["escapechar"] = component.dest_csv_escapechar
    if component.dest_csv_quote_all:
        import csv as _csv
        kwargs["quoting"] = _csv.QUOTE_ALL
    if not component.dest_csv_header:
        kwargs["header"] = False
    if component.dest_csv_line_terminator is not None:
        value = component.dest_csv_line_terminator
        kwargs["lineterminator"] = _LINE_TERMINATORS.get(value.lower() if value.isalpha() else value, value)
    if component.dest_null_value is not None:
        kwargs["na_rep"] = component.dest_null_value
    return df.to_csv(**kwargs)


def _json_text(df, lines: bool, component) -> str:
    """JSON / JSON Lines records. dest_json_escape_slashes=False re-serializes the records with the standard
    json module (pandas always writes '/' as '\\/')."""
    date_format = component.dest_json_date_format
    force_ascii = component.dest_json_force_ascii
    if component.dest_json_escape_slashes:
        kwargs: Dict[str, Any] = {}
        if date_format is not None:
            kwargs["date_format"] = date_format
        if not force_ascii:
            kwargs["force_ascii"] = False
        return df.to_json(orient="records", lines=lines, **kwargs)
    import json as _json
    records = _json.loads(df.to_json(orient="records", date_format=date_format or "epoch", force_ascii=False))
    dump = lambda obj: _json.dumps(obj, ensure_ascii=force_ascii, separators=(",", ":"))  # noqa: E731
    return "".join(dump(r) + "\n" for r in records) if lines else dump(records)


def _avro_bytes(df, codec: Optional[str]) -> bytes:
    """Avro container bytes, with a nullable record schema inferred from the DataFrame's dtypes."""
    import io
    import re as _re

    import fastavro
    import pandas as pd

    fields = []
    kinds = []
    for col, dtype in df.dtypes.items():
        kind = getattr(dtype, "kind", "O")
        avro_type: Any = {"b": "boolean", "i": "long", "u": "long", "f": "double"}.get(kind, "string")
        if kind == "M":
            avro_type = {"type": "long", "logicalType": "timestamp-micros"}
        name = _re.sub(r"[^A-Za-z0-9_]", "_", str(col)) or "_"
        if name[0].isdigit():
            name = "_" + name
        fields.append({"name": name, "type": ["null", avro_type], "default": None})
        kinds.append(kind)
    records = []
    for row in df.itertuples(index=False, name=None):
        rec = {}
        for field, kind, value in zip(fields, kinds, row):
            if value is None or (not isinstance(value, (list, dict)) and pd.isna(value)):
                rec[field["name"]] = None
            elif kind == "b":
                rec[field["name"]] = bool(value)
            elif kind in "iu":
                rec[field["name"]] = int(value)
            elif kind == "f":
                rec[field["name"]] = float(value)
            elif kind == "M":
                rec[field["name"]] = pd.Timestamp(value).to_pydatetime()
            else:
                rec[field["name"]] = str(value)
        records.append(rec)
    buf = io.BytesIO()
    fastavro.writer(buf, fastavro.parse_schema({"type": "record", "name": "Row", "fields": fields}), records, codec=codec or "null")
    return buf.getvalue()


def _write_frame(component, df, dst_fs, dst_path: str) -> None:
    """Write df to dst_path in dest_format. csv / json / jsonl: `compression` (gzip / bz2 / xz) compresses the
    file. parquet / avro / orc: `compression` is the format's own codec (e.g. snappy, zstd, deflate)."""
    import io

    fmt = component.dest_format
    if fmt == "csv":
        data = _csv_text(df, component).encode(component.dest_encoding or "utf-8")
    elif fmt in ("json", "jsonl"):
        data = _json_text(df, fmt == "jsonl", component).encode("utf-8")
    elif fmt == "parquet":
        buf = io.BytesIO()
        df.to_parquet(buf, index=False, compression=component.compression)
        data = buf.getvalue()
    elif fmt == "avro":
        data = _avro_bytes(df, component.compression)
    elif fmt == "orc":
        buf = io.BytesIO()
        df.to_orc(buf, index=False, engine_kwargs={"compression": component.compression} if component.compression else None)
        data = buf.getvalue()
    else:
        raise ValueError(f"Unsupported dest_format: {fmt!r} (supported: {sorted(_FORMAT_EXTS)})")
    _ensure_parent(dst_fs, dst_path)
    with _open_dest(component, dst_fs, dst_path, compress=fmt in ("csv", "json", "jsonl")) as f:
        f.write(data)


# ── loading a DataFrame into a table (dest_table) ──────────────────────────────────────────────────────────
import contextlib  # noqa: E402


@contextlib.contextmanager
def _engine_scope(engine, dispose: bool):
    try:
        yield engine
    finally:
        if dispose:
            engine.dispose()


def _raise_late_errors(engine):
    """SQL Server drivers report an error in a later statement of a procedure or batch only when the cursor is read past
    the results before it; otherwise a procedure that failed half-way looks like a success. Reads each call's cursor up to
    its first result set, so those errors raise. Does nothing on other databases."""
    if getattr(getattr(engine, "dialect", None), "name", "") == "mssql":
        from sqlalchemy import event

        @event.listens_for(engine, "after_cursor_execute")
        def _read_on(conn, cursor, statement, parameters, context, executemany):
            if executemany or cursor.description is not None or not hasattr(cursor, "nextset"):
                return
            if context is not None and getattr(context, "_rowcount", 0) is None:
                context._rowcount = cursor.rowcount        # keep the first statement's count
            while cursor.description is None and cursor.nextset():
                pass
    return engine


@contextlib.contextmanager
def _table_connection(context, component):
    """The database the table destination writes to: table_resource_key's resource (its get_engine(), else
    an engine on its connection_string, else its get_connection() -- e.g. a DuckDB connection), or an engine
    on the SQLAlchemy URL held by the env var table_url_env_var."""
    from sqlalchemy import create_engine

    if component.table_resource_key:
        key = component.table_resource_key
        resource = getattr(context.resources, key, None)
        if resource is None:
            raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: resource {key!r} is not registered in this project's Definitions.")
        if hasattr(resource, "get_engine"):
            with _engine_scope(_raise_late_errors(resource.get_engine()), dispose=True) as engine:
                yield engine
            return
        url = getattr(resource, "connection_string", None)
        if url:
            with _engine_scope(_raise_late_errors(create_engine(url)), dispose=True) as engine:
                yield engine
            return
        if hasattr(resource, "get_connection"):
            conn = resource.get_connection()
            if hasattr(conn, "__enter__"):
                with conn as c:
                    yield c
            else:
                yield conn
            return
        raise dg.Failure(
            description=f"ObjectStoreCopyAssetComponent: resource {key!r} ({type(resource).__name__}) exposes none of "
            "get_engine(), connection_string or get_connection()."
        )
    import os

    url = os.environ.get(component.table_url_env_var)
    if not url:
        raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: table_url_env_var names env var {component.table_url_env_var!r}, which is not set.")
    with _engine_scope(_raise_late_errors(create_engine(url)), dispose=True) as engine:
        yield engine


def _is_duckdb_like(conn) -> bool:
    return hasattr(conn, "register") and hasattr(conn, "execute") and hasattr(conn, "unregister")


def _exec_sql(conn, sql: str) -> None:
    """Run one SQL script on a DuckDB-style connection, a SQLAlchemy engine/connection, or a DBAPI connection."""
    if _is_duckdb_like(conn):
        conn.execute(sql)
    elif hasattr(conn, "begin") and hasattr(conn, "dialect"):  # SQLAlchemy Engine / Connection
        with conn.begin() as c:
            c.exec_driver_sql(sql)
    else:  # DBAPI connection
        cur = conn.cursor()
        cur.execute(sql)
        conn.commit()


def _load_table(context, component, df) -> Dict[str, Any]:
    """Load df into dest_table (table_schema) with table_if_exists: append / replace / fail / upsert (DELETE the
    rows whose table_upsert_keys match the batch, then INSERT, in one transaction). DuckDB-style connections
    use a registered view (no row-by-row insert); anything else goes through pandas.to_sql."""
    table, schema = component.dest_table, component.table_schema
    qualified = f"{schema}.{table}" if schema else table
    mode = component.table_if_exists
    keys = list(component.table_upsert_keys or [])
    with _table_connection(context, component) as conn:
        if component.table_pre_sql:
            _exec_sql(conn, component.table_pre_sql)
        if _is_duckdb_like(conn):
            exists = True
            try:
                conn.execute(f"SELECT * FROM {qualified} LIMIT 0")
            except Exception:  # noqa: BLE001 -- the table doesn't exist yet
                exists = False
            if mode == "fail" and exists:
                raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: table_if_exists='fail' and {qualified} already exists.")
            conn.register("_object_store_copy_batch", df)
            try:
                if mode == "replace":
                    conn.execute(f"CREATE OR REPLACE TABLE {qualified} AS SELECT * FROM _object_store_copy_batch")
                else:
                    conn.execute(f"CREATE TABLE IF NOT EXISTS {qualified} AS SELECT * FROM _object_store_copy_batch WHERE 1=0")
                    conn.execute("BEGIN TRANSACTION")
                    try:
                        if mode == "upsert":
                            cols = ", ".join(keys)
                            conn.execute(f"DELETE FROM {qualified} WHERE ({cols}) IN (SELECT DISTINCT {cols} FROM _object_store_copy_batch)")
                        conn.execute(f"INSERT INTO {qualified} SELECT * FROM _object_store_copy_batch")
                        conn.execute("COMMIT")
                    except Exception:
                        conn.execute("ROLLBACK")
                        raise
            finally:
                try:
                    conn.unregister("_object_store_copy_batch")
                except Exception:  # noqa: BLE001
                    pass
            path = "duckdb-register"
        elif mode == "upsert":
            if not (hasattr(conn, "begin") and hasattr(conn, "dialect")):
                raise dg.Failure(description="ObjectStoreCopyAssetComponent: table_if_exists='upsert' needs a SQLAlchemy engine (table_url_env_var, or a resource with get_engine() / connection_string) or a DuckDB connection.")
            from sqlalchemy import inspect as _sa_inspect
            from sqlalchemy import text as _sa_text
            if not _sa_inspect(conn).has_table(table, schema=schema):
                df.to_sql(table, conn, schema=schema, if_exists="append", index=False)
            else:
                distinct = df[keys].drop_duplicates()
                with conn.begin() as c:
                    if len(distinct):
                        placeholders = ", ".join(
                            "(" + ", ".join(f":v{i}_{j}" for j in range(len(keys))) + ")" for i in range(len(distinct))
                        )
                        params = {f"v{i}_{j}": (v.item() if hasattr(v, "item") else v)
                                  for i, row in enumerate(distinct.itertuples(index=False)) for j, v in enumerate(row)}
                        c.execute(_sa_text(f"DELETE FROM {qualified} WHERE ({', '.join(keys)}) IN ({placeholders})"), params)
                    df.to_sql(table, c, schema=schema, if_exists="append", index=False)
            path = "sqlalchemy-to_sql"
        else:
            try:
                df.to_sql(table, conn, schema=schema, if_exists=mode, index=False)
            except ValueError as exc:
                if mode == "fail":
                    raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: table_if_exists='fail' and {qualified} already exists.") from exc
                raise
            path = "sqlalchemy-to_sql"
    return {"qualified": qualified, "rows": len(df), "mode": mode if mode != "upsert" else f"upsert({','.join(keys)})", "path": path}


_REDSHIFT_COMPRESSIONS = {".gz": "GZIP", ".bz2": "BZIP2", ".zst": "ZSTD"}
_REDSHIFT_COMPRESSION_NAMES = {"gzip": "GZIP", "bz2": "BZIP2", "zstd": "ZSTD"}


def _redshift_format_clause(component, path: str) -> str:
    """The COPY format clause for one s3 file: FORMAT AS CSV (DELIMITER, IGNOREHEADER from header_row), JSON 'auto'
    or PARQUET, plus GZIP / BZIP2 / ZSTD for a compressed text file."""
    fmt = component.source_format if component.source_format != "auto" else _detect_format(path)
    if fmt in ("csv", "tsv"):
        delimiter = component.csv_delimiter if component.csv_delimiter is not None else ("\t" if fmt == "tsv" else ",")
        clause = "FORMAT AS CSV"
        if delimiter != ",":
            clause += " DELIMITER '" + delimiter.replace("\t", "\\t") + "'"
        if component.header_row is not None:
            clause += f" IGNOREHEADER {component.header_row + 1}"
    elif fmt in ("json", "jsonl"):
        clause = "FORMAT AS JSON 'auto'"
    elif fmt == "parquet":
        return "FORMAT AS PARQUET"
    else:
        raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: table_load_method='redshift_copy' can't load {fmt} files ({path}); use csv, tsv, json/jsonl or parquet.")
    codec = _REDSHIFT_COMPRESSION_NAMES.get(component.source_compression or "") or next(
        (name for ext, name in _REDSHIFT_COMPRESSIONS.items() if path.lower().endswith(ext)), None)
    return clause + (f" {codec}" if codec else "")


def _redshift_copy_load(context, component, plan) -> Dict[str, Any]:
    """table_load_method='redshift_copy': Redshift reads every planned s3 file itself with COPY ... IAM_ROLE (nothing
    is downloaded). table_if_exists: append, replace (TRUNCATE first) or upsert (COPY into a temp staging table,
    DELETE the matching rows, INSERT, in one transaction -- Redshift has no ON CONFLICT). Row counts come from
    pg_last_copy_count()."""
    table, schema = component.dest_table, component.table_schema
    qualified = f"{schema}.{table}" if schema else table
    mode = component.table_if_exists
    keys = list(component.table_upsert_keys or [])
    total = 0
    with _table_connection(context, component) as conn:
        if not (hasattr(conn, "begin") and hasattr(conn, "dialect")):
            raise dg.Failure(description="ObjectStoreCopyAssetComponent: table_load_method='redshift_copy' needs a SQLAlchemy engine (table_url_env_var, or a resource with get_engine() / connection_string).")
        with conn.begin() as c:
            if component.table_pre_sql:
                c.exec_driver_sql(component.table_pre_sql)
            if mode == "replace":
                c.exec_driver_sql(f"TRUNCATE TABLE {qualified}")
            target = qualified
            if mode == "upsert":
                try:
                    run_id = str(context.run.run_id)
                except Exception:  # noqa: BLE001
                    run_id = "run"
                target = f"staging_{table}_{run_id.replace('-', '')[:8]}"
                c.exec_driver_sql(f"CREATE TEMP TABLE {target} (LIKE {qualified})")
            for path, _rel in plan:
                sql = f"COPY {target} FROM 's3://{path.lstrip('/')}' IAM_ROLE '{component.redshift_iam_role}' {_redshift_format_clause(component, path)}"
                if component.redshift_copy_options:
                    sql += f" {component.redshift_copy_options}"
                c.exec_driver_sql(sql)
                total += c.exec_driver_sql("SELECT pg_last_copy_count()").scalar() or 0
            if mode == "upsert":
                join = " AND ".join(f"{qualified}.{k} = {target}.{k}" for k in keys)
                c.exec_driver_sql(f"DELETE FROM {qualified} USING {target} WHERE {join}")
                c.exec_driver_sql(f"INSERT INTO {qualified} SELECT * FROM {target}")
                c.exec_driver_sql(f"DROP TABLE {target}")
    return {"qualified": qualified, "rows": int(total), "mode": mode if mode != "upsert" else f"upsert({','.join(keys)})", "path": "redshift-copy"}


# ── row filter, preview and lineage metadata (dest_format / dest_table) ───────────────────────────────────
def _context_window(context):
    try:
        window = context.partition_time_window
        return window.start, window.end
    except Exception:  # noqa: BLE001 -- not a time-partitioned run
        return None


def _filter_partition_rows(component, context, df):
    """partition_date_column: keep the rows whose date falls in the run's partition time window."""
    col = component.partition_date_column
    if not col:
        return df
    import pandas as pd

    window = getattr(component, "_window", None) or _context_window(context)
    if window is None:
        raise dg.Failure(description="ObjectStoreCopyAssetComponent: partition_date_column needs a run of a time-partitioned asset.")
    if col not in df.columns:
        raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: partition_date_column {col!r} is not a column of the file(s): {list(df.columns)[:50]}")

    def _utc(t):
        t = pd.Timestamp(t)
        return t.tz_convert("UTC") if t.tzinfo is not None else t.tz_localize("UTC")

    start, end = _utc(window[0]), _utc(window[1])
    try:
        values = pd.to_datetime(df[col], errors="coerce", utc=True, format="mixed")
    except (TypeError, ValueError):  # pandas < 2 has no format="mixed"
        values = pd.to_datetime(df[col], errors="coerce", utc=True)
    return df[(values >= start) & (values < end)].reset_index(drop=True)


def _preview_markdown(component, df) -> str:
    """include_preview_metadata: a markdown table of the first preview_rows rows (a random sample of a large batch)."""
    n = component.preview_rows
    sample = df.sample(min(n, len(df))) if len(df) > n * 10 else df.head(n)
    cols = [str(c) for c in sample.columns]
    out = ["| " + " | ".join(cols) + " |", "| " + " | ".join(["---"] * len(cols)) + " |"]
    for row in sample.itertuples(index=False):
        out.append("| " + " | ".join(str(v).replace("|", "\\|") for v in row) + " |")
    return "\n".join(out)


def _lineage_metadata(component) -> Dict[str, Any]:
    """column_lineage -> `dagster/column_lineage` metadata ({output column: [upstream columns]}). The upstream asset is
    the only entry of deps; with several deps a column is named '<asset_key>:<column>'. Returns {} (with a warning)
    when no upstream asset can be resolved."""
    import warnings

    mapping = component.column_lineage
    if not mapping:
        return {}
    ups = [str(u) for u in (component.deps or [])]
    deps: Dict[str, List[Any]] = {}
    for out_col, in_cols in mapping.items():
        refs = []
        for ic in [in_cols] if isinstance(in_cols, str) else in_cols:
            key, _, col = str(ic).rpartition(":")
            if key in ups and col:
                refs.append(dg.TableColumnDep(asset_key=dg.AssetKey.from_user_string(key), column_name=col))
            elif len(ups) == 1:
                refs.append(dg.TableColumnDep(asset_key=dg.AssetKey.from_user_string(ups[0]), column_name=str(ic)))
            else:
                warnings.warn(
                    f"column_lineage ignored: cannot tell which upstream asset {ic!r} belongs to "
                    f"(deps: {ups or 'none'}; use '<asset_key>:<column>' with several deps)"
                )
                return {}
        deps[str(out_col)] = refs
    return {"dagster/column_lineage": dg.MetadataValue.column_lineage(dg.TableColumnLineage(deps))}


# ── files named by the run config (storage monitor sensors) ───────────────────────────────────────────────
class ObjectStoreCopyRunConfig(dg.Config):
    """Run config the storage monitor sensors send (each field optional). The file it names replaces source_url's
    bucket/container and path: s3_monitor {bucket, key, ...}, gcs_monitor {bucket, name, ...}, adls_monitor
    (target_op_name) {container_name, blob_name, blob_size}, sftp_monitor {remote_path, filename, ...}, or a full
    `source_url`. `dest_url` replaces the component's dest_url. `files` is a list of such entries (s3_monitor's business_key_batch mode)."""

    source_url: Optional[str] = None
    dest_url: Optional[str] = None  # replaces the component's dest_url for this run (sftp://user@host:port/path too)
    bucket: Optional[str] = None
    key: Optional[str] = None
    name: Optional[str] = None
    container_name: Optional[str] = None
    blob_name: Optional[str] = None
    container: Optional[str] = None
    file_path: Optional[str] = None
    remote_path: Optional[str] = None
    files: Optional[List[Dict[str, Any]]] = None
    # informational keys the monitors also send (accepted, not used)
    size: Optional[int] = None
    etag: Optional[str] = None
    last_modified: Optional[str] = None
    prefix: Optional[str] = None
    region: Optional[str] = None
    updated: Optional[str] = None
    content_type: Optional[str] = None
    project: Optional[str] = None
    blob_size: Optional[int] = None
    storage_account: Optional[str] = None
    file_name: Optional[str] = None
    directory_path: Optional[str] = None
    filename: Optional[str] = None
    file_size: Optional[int] = None
    modified_time: Optional[int] = None


_RUN_CONFIG_CONTAINER_KEYS = ("bucket", "container_name", "container")
_RUN_CONFIG_PATH_KEYS = ("key", "name", "blob_name", "file_path", "remote_path")


def _run_config_url(source_url: Optional[str], entry: Dict[str, Any]) -> Optional[str]:
    """One run-config entry -> a source URL: its source_url, else source_url with the entry's bucket/container and
    path put in (scheme, account host, port and user stay)."""
    if entry.get("source_url"):
        return str(entry["source_url"])
    container = next((str(entry[k]) for k in _RUN_CONFIG_CONTAINER_KEYS if entry.get(k)), None)
    path = next((str(entry[k]) for k in _RUN_CONFIG_PATH_KEYS if entry.get(k)), None)
    if not path:
        if container:
            raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: the run config names a bucket/container ({container!r}) but no key/path.")
        return None
    from urllib.parse import urlsplit

    parts = urlsplit(source_url or "")
    if len(parts.scheme) <= 1:  # a plain local path (or a Windows drive letter)
        return path
    netloc = parts.netloc
    if container:
        if "@" in netloc and parts.scheme.lower() in ("abfs", "abfss", "az", "wasb", "wasbs"):
            netloc = f"{container}@{netloc.split('@', 1)[1]}"
        else:
            netloc = container
    return f"{parts.scheme}://{netloc}/{path.lstrip('/')}"


def _strip_url(url: str) -> str:
    """An fsspec URL -> its filesystem path, without creating (or connecting) the filesystem."""
    import fsspec

    protocol, _path = fsspec.core.split_protocol(url)
    return fsspec.get_filesystem_class(protocol or "file")._strip_protocol(url)


def _apply_run_config(component, config):
    """(component, urls): the run config's file(s) replace source_url (one file, single-file mode) or the wildcard
    listing (wildcard mode, or several files into dest_table). No file in the run config: unchanged."""
    if config is None or component.operation != "copy":
        return component, []
    data = {k: getattr(config, k, None) for k in type(config).model_fields} if not isinstance(config, dict) else dict(config)
    if data.get("dest_url"):
        component = component.model_copy(update={"dest_url": data["dest_url"]})
    entries = [dict(f) for f in (data.get("files") or [])] or [data]
    urls = [u for u in (_run_config_url(component.source_url, e) for e in entries) if u]
    if not urls:
        return component, []
    if not _wildcard_mode(component) and len(urls) == 1:
        return component.model_copy(update={"source_url": urls[0]}), urls
    if not _wildcard_mode(component) and not component.dest_table:
        raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: the run config names {len(urls)} files; a file destination needs wildcard or wildcard_folder (dest_url a folder) for that.")
    import posixpath

    root = _strip_url(component.source_url).rstrip("/")
    files = []
    for u in urls:
        p = _strip_url(u)
        rel = p[len(root) + 1:] if root and p.startswith(root + "/") else posixpath.basename(p)
        files.append((p, rel))
    out = component.model_copy()
    out._run_files = files
    return out, urls


# ── partitions (standard across this repo's components) ───────────────────────────────────────────────────
def _build_partitions_def(
    partition_type, partition_start, partition_values,
    dynamic_partition_name, partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )
    if partition_dimensions and partition_type:
        raise ValueError("Set either partition_type or partition_dimensions, not both.")

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily": return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly": return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly": return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly": return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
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
                raise ValueError("static partition requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("dynamic partition requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        return MultiPartitionsDefinition({d["name"]: _build_axis(d) for d in partition_dimensions})

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start.")
    if partition_type == "daily": return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly": return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly": return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values: raise ValueError("static requires values")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("dynamic requires dynamic_partition_name")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    raise ValueError(f"unknown partition_type: {partition_type!r}")


# ── verify_manifest asset check ───────────────────────────────────────────────────────────────────────────
def _make_verify_manifest_check(component, asset_key: "dg.AssetKey"):
    """Post-copy integrity check: a manifest (JSON list of {file, hash}) written by the sender lists the files
    that should have landed under dest_url and their hashes. Runs as its own step, so it re-derives the
    destination paths instead of sharing state with the copy."""
    cfg = component.verify_manifest
    hash_field = cfg["hash_field"]
    file_field = cfg.get("file_field", "file")
    algorithm = cfg.get("hash_algorithm", "md5")
    blocking = bool(cfg.get("blocking", True))

    @dg.asset_check(asset=asset_key, name="verify_manifest", blocking=blocking)
    def _check(context: dg.AssetCheckExecutionContext):
        import hashlib
        import json
        import posixpath

        import fsspec

        c = component
        manifest_path = cfg["path"]
        if c.template_vars:
            tokens = _run_template_vars(context)
            c = _render_paths(c, context)
            manifest_path = _render_run_template(manifest_path, tokens)
        dest_opts = _storage_options(c, "dest")

        def _opts_for(uri: str) -> Dict[str, Any]:
            def _scheme(u):
                return u.split("://", 1)[0].lower() if "://" in u else "file"
            if _scheme(uri) == _scheme(c.dest_url):
                return dest_opts
            if _scheme(uri) == _scheme(c.source_url):
                return _storage_options(c, "source")
            return {}

        with fsspec.open(manifest_path, "r", encoding="utf-8", **_opts_for(manifest_path)) as f:
            manifest = json.load(f)

        per_file = _wildcard_mode(c) and c.copy_behavior != "merge"
        dest = c.dest_url.rstrip("/") if per_file else c.dest_url
        missing: List[str] = []
        mismatches: List[str] = []
        for entry in manifest:
            rel_file = entry[file_field]
            if per_file:
                uri = f"{dest}/{rel_file}"
            elif posixpath.basename(str(rel_file)) != posixpath.basename(dest.rstrip("/")):
                missing.append(rel_file)  # one destination file was produced; any other name never was
                continue
            else:
                uri = dest
            digest = hashlib.new(algorithm)
            try:
                with fsspec.open(uri, "rb", **dest_opts) as f:
                    for chunk in iter(lambda: f.read(1024 * 1024), b""):
                        digest.update(chunk)
            except FileNotFoundError:
                missing.append(rel_file)
                continue
            if digest.hexdigest() != entry[hash_field]:
                mismatches.append(rel_file)
        return dg.AssetCheckResult(
            passed=not missing and not mismatches,
            metadata={"manifest_entries": len(manifest), "missing_files": missing, "hash_mismatches": mismatches},
        )

    return _check


class ObjectStoreCopyAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Copy a file/object from one object store to a possibly DIFFERENT one (any two fsspec
    URLs) as a Dagster asset."""

    asset_name: str = Field(description="Dagster asset key.")

    _run_files: Optional[List[Tuple[str, str]]] = PrivateAttr(default=None)
    _window: Optional[Tuple[Any, Any]] = PrivateAttr(default=None)

    operation: Literal["copy", "create_directory"] = Field(
        default="copy",
        description=(
            "'copy' (default): copy, sync, convert or load files from source_url. 'create_directory': create the "
            "folder dest_url, with its parents, and copy nothing (leave source_url and the copy options unset). An "
            "existing folder is used as it is unless fail_if_directory_exists. On object stores without real folders "
            "(S3, GCS, flat Blob storage) nothing is written."
        ),
    )
    fail_if_directory_exists: bool = Field(
        default=False,
        description="operation='create_directory' only. Fail when dest_url already exists (default: use the existing folder).",
    )
    source_url: Optional[str] = Field(
        default=None,
        description=(
            "Source as any fsspec URL, e.g. 's3://bucket/key', 'gs://bucket/key', 'az://container/key', "
            "'https://host/path', or a plain local path. Required unless operation='create_directory'. A run "
            "launched by a storage monitor sensor can name the file in its run config (bucket/key, container_name/"
            "blob_name, remote_path or source_url): that file replaces this URL's bucket/container and path."
        ),
    )
    dest_url: Optional[str] = Field(
        default=None,
        description=(
            "Destination as any fsspec URL (a file; a directory in wildcard mode; the one merged file with "
            "copy_behavior='merge'). The destination filesystem must support writing (an http(s):// destination "
            "will fail at copy time -- fsspec's HTTP filesystem is read-only). Set this OR dest_table."
        ),
    )

    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. source_url or dest_url is a bucket of that kind. The storage options go before it. Default: the machine's own sign-in.")
    sftp_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of an SFTP connection in this project (an sftp_resource component) for the sftp:// addresses. The address may leave its server out: sftp:///files/a.csv. Default: the login in the address and the storage options.")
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
            "wildcard, wildcard_folder, archive_url, pre_command, post_command, modified_after, modified_before, "
            "dest_table, table_pre_sql and table_extra_columns -- e.g. source_url: "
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
    compression: Optional[str] = Field(
        default=None,
        description=(
            "Compress each file while writing it to the destination: 'gzip', 'bz2' or 'xz'. The destination "
            "name is used as written (in wildcard mode each file keeps its relative name), so put the "
            "extension in dest_url yourself. On S3, add {ContentEncoding: gzip} to dest_write_options if "
            "readers should decompress transparently. With dest_format parquet / avro / orc it is instead the "
            "format's own codec (parquet: snappy, gzip, zstd, brotli; avro: deflate, snappy, zstandard; orc: "
            "zstd, snappy, zlib). Unset (default): bytes are written uncompressed."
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

    # ── which files (wildcard mode) ──
    wildcard_folder: Optional[str] = Field(
        default=None,
        description=(
            "Glob for the FOLDERS under source_url whose files are copied, e.g. '2026-*' or 'region=*/day=*'. "
            "Files inside matching folders are matched by wildcard ('*' when only wildcard_folder is set) and keep "
            "their path relative to source_url. Setting it turns on wildcard mode, like wildcard."
        ),
    )
    wildcard_question_mark: Literal["exactly_one", "zero_or_one"] = Field(
        default="exactly_one",
        description="wildcard / wildcard_folder only. What '?' matches: 'exactly_one' (default, glob's meaning) or 'zero_or_one', so 'file?.csv' also matches file.csv (Azure Data Factory's wildcard meaning).",
    )
    modified_after: Optional[str] = Field(
        default=None,
        description="wildcard mode only. Copy only files last modified at or after this ISO-8601 date/datetime (naive = UTC). With template_vars it may hold run-time values, e.g. '{ds}'.",
    )
    modified_before: Optional[str] = Field(
        default=None,
        description="wildcard mode only. Copy only files last modified before this ISO-8601 date/datetime (naive = UTC, exclusive).",
    )
    copy_behavior: Literal["preserve", "flatten", "merge"] = Field(
        default="preserve",
        description=(
            "wildcard mode only. 'preserve' (default): each file lands at its relative path under dest_url. "
            "'flatten': every file lands directly in dest_url under its own file name (two files sharing a name "
            "fail, unless flatten_name_conflict='rename'). 'merge': every matched file is combined, in path order, "
            "into the ONE file dest_url (bytes concatenated; with dest_format the rows are concatenated and "
            "written once). Not with mode='sync'."
        ),
    )
    flatten_name_conflict: Literal["fail", "rename"] = Field(
        default="fail",
        description=(
            "copy_behavior='flatten' only. 'fail' (default): fail when two matched files share a file name. "
            "'rename': each file sharing a name becomes '<stem>_<8 hex chars of a hash of its relative path><ext>', "
            "stable across reruns. Files with a unique name keep it."
        ),
    )
    merge_skip_header_rows: bool = Field(
        default=False,
        description=(
            "copy_behavior='merge' without dest_format only. True: a header-aware merge of CSV-like text -- keep "
            "the first file's first line, drop the first line of every later file, and add a newline between "
            "files when one doesn't end with one. False (default): plain byte concatenation."
        ),
    )

    # ── format conversion: read the files and rewrite them (dest_format) or load them (dest_table) ──
    dest_format: Optional[Literal["csv", "jsonl", "json", "parquet", "avro", "orc"]] = Field(
        default=None,
        description=(
            "Convert while copying: read each source file (source_format and the read options) and write it to "
            "dest_url in this format. 'avro' needs fastavro, 'parquet' / 'orc' need pyarrow. Unset (default): "
            "bytes are copied unchanged. Not with mode='sync' or text_mode."
        ),
    )
    source_format: Literal["auto", "csv", "tsv", "json", "jsonl", "parquet", "excel", "avro", "orc", "feather"] = Field(
        default="auto",
        description="dest_format / dest_table only. Format of the source files; 'auto' (default) detects it from each file's extension (.csv, .tsv, .json, .jsonl/.ndjson, .parquet, .xlsx, .avro, .orc, .feather; a .gz/.bz2/.xz suffix is decompressed).",
    )
    csv_delimiter: Optional[str] = Field(default=None, description="dest_format / dest_table, csv/tsv source only. Column delimiter (default ',' for csv, tab for tsv).")
    csv_quotechar: Optional[str] = Field(default=None, description="dest_format / dest_table, csv/tsv source only. Quote character (default '\"').")
    csv_escapechar: Optional[str] = Field(default=None, description="dest_format / dest_table, csv/tsv source only. Escape character for quote/delimiter characters inside a field.")
    header_row: Optional[int] = Field(
        default=0,
        description="dest_format / dest_table, csv/tsv source only. Row holding the column names (0-indexed, default 0); null for no header row (columns named 0, 1, 2, ... or per headerless_column_prefix).",
    )
    headerless_column_prefix: Optional[str] = Field(
        default=None,
        description="dest_format / dest_table, csv/tsv source with header_row: null only. Name the columns '<prefix>0', '<prefix>1', ...; 'Prop_' gives Azure Data Factory's names for a headerless file.",
    )
    encoding: Optional[str] = Field(default=None, description="dest_format / dest_table, csv/tsv/json/jsonl source only. Text encoding of the source files, e.g. 'utf-8', 'latin-1', 'cp1252' (default utf-8).")
    null_value: Optional[str] = Field(default=None, description="dest_format / dest_table, csv/tsv/excel source only. Cell text read as null, e.g. '\\N' or 'NULL'.")
    read_as_text: bool = Field(
        default=False,
        description="dest_format / dest_table, csv/tsv/json/jsonl/excel source only. Read every column as text (no type inference), so '001' keeps its leading zeros and 'NA' stays the string 'NA' (null_value still becomes null).",
    )
    source_compression: Optional[Literal["gzip", "bz2", "xz", "zip", "zstd"]] = Field(
        default=None,
        description="dest_format / dest_table only. Compression of the source files: 'gzip', 'bz2', 'xz', 'zip' or 'zstd'. Unset (default): detected from the file extension (.gz, .bz2, .xz, ...). Set it for compressed files without such an extension.",
    )
    row_delimiter: Optional[str] = Field(
        default=None,
        description="dest_format / dest_table, csv/tsv source only. Row terminator, one character, e.g. '\\r' for old Mac files. Unset (default): '\\n', '\\r\\n' and '\\r' are all line breaks.",
    )
    dtype_mapping: Optional[Dict[str, str]] = Field(
        default=None,
        description="dest_format / dest_table, csv/tsv/json/jsonl/excel source only. Column types as {column: pandas dtype}, e.g. {id: int64, zip: str}; a JSON string of the same mapping is accepted. Ignored with read_as_text.",
    )
    json_orient: Optional[Literal["records", "split", "index", "columns", "values", "table"]] = Field(
        default=None,
        description="dest_format / dest_table, json source only. pandas read_json orient, e.g. 'records' for a list of row objects. Unset (default): pandas' default.",
    )
    json_lines: Union[bool, Literal["auto"]] = Field(
        default=False,
        description="dest_format / dest_table, json source only. true: a .json file is JSON Lines (one object per line), as with source_format jsonl. 'auto': decided per file -- a file starting with '[' is one array, a file holding one JSON object is one row, anything else is JSON Lines. false (default): one document per file.",
    )
    json_native_types: bool = Field(
        default=False,
        description="dest_format / dest_table, json/jsonl source only. Keep JSON's own types instead of pandas' inference: a string stays a string ('001' stays '001'), an integer stays an integer when other rows have null (nullable Int64), nested objects become 'parent.child' columns and lists JSON text. With read_as_text each value becomes the text JSON wrote for it.",
    )
    sheet_name: Optional[Union[str, int]] = Field(
        default=None,
        description="dest_format / dest_table, excel source only. Worksheet by name ('Orders') or 0-based position (default: the first sheet).",
    )
    partition_date_column: Optional[str] = Field(
        default=None,
        description="dest_format / dest_table, time-partitioned asset. Keep only the rows whose date in this column falls in the run's partition time window (a backfill range keeps the whole range). Ignored when the files are copied without being read.",
    )
    include_preview_metadata: bool = Field(
        default=False,
        description="dest_format / dest_table only. Add a 'preview' metadata table of the rows written: the first preview_rows rows, or a random sample of a large batch.",
    )
    preview_rows: int = Field(default=25, ge=1, le=500, description="include_preview_metadata only. Rows in the preview (default 25).")
    json_path_mappings: Optional[List[Dict[str, str]]] = Field(
        default=None,
        description=(
            "dest_format / dest_table, json/jsonl source only: per-column JSON paths, [{path, column}, ...]. Only "
            "the mapped columns are read, in this order. A path starting with '$' (\"$['Contact']['Email']\", "
            "'$.id') is read from the document root; any other path (\"['sku']\", 'price.amount') from the current "
            "element of collection_reference. Objects and arrays become JSON text."
        ),
    )
    collection_reference: Optional[str] = Field(
        default=None,
        description="With json_path_mappings: the array iterated for rows, e.g. \"$['orders']\" -- one row per element. Unset: one row per document (a file holding a top-level array is one document per element).",
    )
    dest_file_naming: str = Field(
        default="format_extension",
        description=(
            "dest_format in wildcard mode (preserve / flatten) only: how each output file is named. "
            "'format_extension' (default): the source name with its extension (and any compression extension) "
            "replaced by dest_format's, e.g. orders.csv.gz -> orders.parquet. 'source_name': the source name "
            "unchanged. An extension starting with '.', e.g. '.json': that extension instead of dest_format's."
        ),
    )
    dest_csv_delimiter: Optional[str] = Field(default=None, description="dest_format='csv' only. Column delimiter written (default ',').")
    dest_csv_quotechar: Optional[str] = Field(default=None, description="dest_format='csv' only. Quote character written (default '\"').")
    dest_csv_escapechar: Optional[str] = Field(default=None, description="dest_format='csv' only. Escape character written before quote/delimiter characters inside a field (default: quotes are doubled).")
    dest_csv_quote_all: bool = Field(default=False, description="dest_format='csv' only. Quote every field, not just the ones that need it.")
    dest_csv_header: bool = Field(default=True, description="dest_format='csv' only. Write the header row (default true).")
    dest_csv_line_terminator: Optional[str] = Field(default=None, description="dest_format='csv' only. Row separator: 'lf', 'crlf' or 'cr', or the literal characters. Unset: the OS default.")
    dest_null_value: Optional[str] = Field(default=None, description="dest_format='csv' only. Text written for null cells (default: empty).")
    dest_encoding: Optional[str] = Field(default=None, description="dest_format='csv' only. Text encoding of the written file, e.g. 'utf-8', 'utf-8-sig', 'latin-1' (default utf-8).")
    dest_json_date_format: Optional[Literal["epoch", "iso"]] = Field(default=None, description="dest_format json/jsonl only. Datetimes as 'epoch' (milliseconds) or 'iso' (ISO-8601 text). Unset: pandas' default.")
    dest_json_force_ascii: bool = Field(default=True, description="dest_format json/jsonl only. True (default): non-ASCII characters are written as \\u escapes. False: written as UTF-8 text.")
    dest_json_escape_slashes: bool = Field(default=True, description="dest_format json/jsonl only. True (default): '/' is written as '\\/' (pandas' behaviour). False: '/' is written as-is.")

    # ── table destination (instead of dest_url) ──
    dest_table: Optional[str] = Field(
        default=None,
        description=(
            "Table destination: load the source file(s) into this database table instead of copying them to "
            "dest_url. Each file is read with source_format and the read options; in wildcard mode every matched "
            "file's rows go in one load. Needs table_resource_key or table_url_env_var. Set this OR dest_url."
        ),
    )
    table_schema: Optional[str] = Field(default=None, description="dest_table only. Schema of the table (default: the connection's default schema).")
    table_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "dest_table only. Key of a registered database resource to load into, e.g. a postgres_resource, "
            "duckdb_resource or sql_url_resource: its get_engine(), else an engine on its connection_string, else "
            "its get_connection() is used. Set this OR table_url_env_var."
        ),
    )
    table_url_env_var: Optional[str] = Field(
        default=None,
        description="dest_table only. Name of the env var holding the SQLAlchemy URL of the database (e.g. postgresql://..., sqlite:///..., duckdb:///...), read at run time. Set this OR table_resource_key.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    table_if_exists: Literal["append", "replace", "fail", "upsert"] = Field(
        default="append",
        description=(
            "dest_table only. 'append' (default): add the rows (the table is created if missing). 'replace': drop "
            "and recreate the table from these rows. 'fail': fail if the table already exists. 'upsert': delete the "
            "table's rows whose table_upsert_keys match a loaded row, then insert, in one transaction (an "
            "idempotent reload of a partition or file)."
        ),
    )
    table_upsert_keys: Optional[List[str]] = Field(default=None, description="table_if_exists='upsert' only (required then). Columns identifying a row, e.g. ['order_id'].")
    table_column_mapping: Optional[Dict[str, str]] = Field(default=None, description="dest_table only. Rename columns before loading: {file column: table column}. Other columns keep their names.")
    table_extra_columns: Optional[Dict[str, Any]] = Field(default=None, description="dest_table only. Columns to add with the same value in every row, e.g. {load_date: '{ds}', source: 'shop'} with template_vars on.")
    table_pre_sql: Optional[str] = Field(default=None, description="dest_table only. SQL run on the database right before the load, e.g. 'DELETE FROM staging.orders' or 'TRUNCATE TABLE staging.orders'.")
    table_load_method: Literal["insert", "redshift_copy"] = Field(
        default="insert",
        description=(
            "dest_table only. 'insert' (default): read the files and insert their rows (pandas.to_sql, or a registered "
            "view on DuckDB). 'redshift_copy': Amazon Redshift loads the s3:// files itself with COPY ... IAM_ROLE "
            "(nothing is downloaded); needs an s3:// source_url, redshift_iam_role and a SQLAlchemy connection to the "
            "cluster. Format from source_format or each file's extension (csv, tsv, json/jsonl, parquet); a csv/tsv "
            "header_row becomes IGNOREHEADER; .gz / .bz2 / .zst files are decompressed. table_if_exists: append, "
            "replace (TRUNCATE first) or upsert (a staging table, then DELETE matching rows and INSERT in one transaction)."
        ),
    )
    redshift_iam_role: Optional[str] = Field(default=None, description="table_load_method='redshift_copy' only (required then). ARN of the IAM role attached to the Redshift cluster, used as COPY's IAM_ROLE.")
    redshift_copy_options: Optional[str] = Field(default=None, description="table_load_method='redshift_copy' only. Extra COPY options appended as written, e.g. \"TIMEFORMAT 'auto' MAXERROR 10\".")
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as dagster/column_lineage metadata on every materialization: {output column: [upstream columns]}. The upstream asset is the only entry of deps; with several deps, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )
    sftp_known_hosts: Optional[str] = Field(
        default=None,
        description="sftp:// URLs only. Check the server's host key against a known_hosts file: a path, or 'system' for ~/.ssh/known_hosts. A host missing from the file, or with a different key, fails the run. Unset (default): any host key is accepted (fsspec's default).",
    )

    # ── integrity check ──
    verify_manifest: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "File destinations only. Adds an asset check comparing the copied files with a manifest the sender "
            "wrote: a JSON list of {<file_field>: path, <hash_field>: hash} objects. Keys: path (required, the "
            "manifest's URL; read with the destination's storage options when on the destination's filesystem), "
            "hash_field (required), file_field (default 'file'; relative to dest_url in wildcard mode, else "
            "compared with dest_url's file name), hash_algorithm (default 'md5', any hashlib name), blocking "
            "(default true). Fails if a listed file is missing or its hash differs. With template_vars, path "
            "takes run-time values too."
        ),
    )

    # ── partitions ──
    partition_type: Optional[str] = Field(default=None, description="Partition the asset: 'daily', 'weekly', 'monthly', 'hourly', 'cron', 'static' or 'dynamic'. Put the partition in the paths with template_vars: true ({partition_key}, {partition_date}, {partition_<dimension>}).")
    partition_start: Optional[str] = Field(default=None, description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.")
    partition_values: Optional[Any] = Field(default=None, description="partition_type='static' only: the partition keys, as a list or a comma-separated string.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="partition_type='dynamic' only: the DynamicPartitionsDefinition name.")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Multi-axis partitions: a list of {name, type, start, values, dynamic_partition_name, cron_schedule} dicts. Not with partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron'. e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="strftime format for partition keys produced by partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 (default): a time-based partition set only holds COMPLETED windows. 1: include the current, in-progress window.")
    partition_timezone: Optional[str] = Field(default=None, description="IANA timezone for the time-based partitions (default UTC).")
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Partitioned asset only. 'single_run': a backfill is one run over the whole range; with template_vars each "
            "partition's paths are rendered, and a table destination gets every partition's rows in one load (one load "
            "per table when dest_table differs by partition). 'multi_run': one run per partition, or "
            "backfill_policy_max_partitions_per_run per run. Unset (default): Dagster's default."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(default=None, description="backfill_policy='multi_run' only. Partitions per run (default 1).")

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
        return coerce_field_shapes(data, lists=('deps', 'owners', 'kinds', 'table_upsert_keys'), csv=(), tags=('asset_tags', 'source_storage_options_env_vars', 'dest_storage_options_env_vars', 'table_column_mapping'))

    @field_validator("dtype_mapping", mode="before")
    @classmethod
    def _parse_dtype_mapping(cls, v):
        if isinstance(v, str):
            import json as _json
            if not v.strip():
                return None
            try:
                v = _json.loads(v)
            except ValueError as exc:
                raise ValueError(f"dtype_mapping is not a mapping or valid JSON: {exc}") from None
        if isinstance(v, dict):
            return {str(k): str(t) for k, t in v.items()}
        return v

    @field_validator("json_path_mappings", mode="before")
    @classmethod
    def _restore_rendered_json_paths(cls, v):
        return _restore_json_path_mappings(v)

    @field_validator("collection_reference", mode="before")
    @classmethod
    def _restore_rendered_collection_reference(cls, v):
        return _restore_json_path(v)

    @model_validator(mode="after")
    def _validate_destination_and_options(self):
        name = "ObjectStoreCopyAssetComponent"
        if self.operation == "copy" and self.mode == "copy" and (self.source_url or "").endswith("/") and not self.source_url.startswith("http") and not _wildcard_mode(self):
            self.wildcard, self.recursive = "*", True  # a folder: everything in it, not one file with that name
        wildcard_mode = _wildcard_mode(self)
        if not self.dest_url and not self.dest_table:
            raise ValueError(f"{name}: dest_url is required (or dest_table, to load the files into a table instead).")
        if self.dest_url and self.dest_table:
            raise ValueError(f"{name}: set dest_url (copy to files) or dest_table (load into a table), not both.")
        table_fields = ("table_schema", "table_resource_key", "table_url_env_var", "table_upsert_keys", "table_column_mapping", "table_pre_sql", "table_extra_columns")
        if self.dest_table:
            if bool(self.table_resource_key) == bool(self.table_url_env_var):
                raise ValueError(f"{name}: dest_table needs exactly one of table_resource_key or table_url_env_var.")
            for field, bad in (
                ("mode='sync'", self.mode == "sync"), ("text_mode", self.text_mode), ("compression", bool(self.compression)),
                ("dest_format", bool(self.dest_format)), ("dest_write_options", bool(self.dest_write_options)),
                ("copy_behavior flatten/merge", self.copy_behavior != "preserve"), ("verify_manifest", bool(self.verify_manifest)),
                ("overwrite: false (use table_if_exists: fail)", not self.overwrite),
            ):
                if bad:
                    raise ValueError(f"{name}: {field} applies to file destinations, not dest_table.")
        else:
            set_fields = [f for f in table_fields if getattr(self, f)] + (["table_if_exists"] if self.table_if_exists != "append" else [])
            if set_fields:
                raise ValueError(f"{name}: {', '.join(set_fields)} only apply with dest_table.")
        if self.table_if_exists == "upsert" and not self.table_upsert_keys:
            raise ValueError(f"{name}: table_if_exists='upsert' needs table_upsert_keys.")
        if self.table_upsert_keys and self.table_if_exists != "upsert":
            raise ValueError(f"{name}: table_upsert_keys needs table_if_exists='upsert'.")
        converting = bool(self.dest_format or self.dest_table)
        if not converting:
            read_write = [
                f for f, default in (
                    ("source_format", "auto"), ("csv_delimiter", None), ("csv_quotechar", None), ("csv_escapechar", None),
                    ("header_row", 0), ("headerless_column_prefix", None), ("encoding", None), ("null_value", None),
                    ("read_as_text", False), ("json_path_mappings", None), ("collection_reference", None),
                    ("source_compression", None), ("row_delimiter", None), ("dtype_mapping", None), ("json_orient", None),
                    ("json_lines", False), ("json_native_types", False), ("sheet_name", None),
                ) if getattr(self, f) != default
            ]
            if read_write:
                raise ValueError(f"{name}: {', '.join(read_write)} only apply when the files are read (dest_format or dest_table).")
        if not self.dest_format:
            written = [
                f for f, default in (
                    ("dest_file_naming", "format_extension"), ("dest_csv_delimiter", None), ("dest_csv_quotechar", None),
                    ("dest_csv_escapechar", None), ("dest_csv_quote_all", False), ("dest_csv_header", True),
                    ("dest_csv_line_terminator", None), ("dest_null_value", None), ("dest_encoding", None),
                    ("dest_json_date_format", None), ("dest_json_force_ascii", True), ("dest_json_escape_slashes", True),
                ) if getattr(self, f) != default
            ]
            if written:
                raise ValueError(f"{name}: {', '.join(written)} only apply with dest_format.")
        if self.dest_format:
            if self.mode == "sync" or self.text_mode:
                raise ValueError(f"{name}: dest_format rewrites the files, so it can't be combined with mode='sync' or text_mode.")
            v = self.dest_file_naming
            import re as _re
            if v not in ("format_extension", "source_name") and not _re.fullmatch(r"\.[A-Za-z0-9][A-Za-z0-9._-]*", v or ""):
                raise ValueError(f"{name}: dest_file_naming must be 'format_extension', 'source_name' or an extension starting with '.' such as '.json' (got {v!r}).")
        if self.compression and (not self.dest_format or self.dest_format in ("csv", "json", "jsonl")) and self.compression not in _STREAM_COMPRESSIONS:
            raise ValueError(f"{name}: compression must be one of {list(_STREAM_COMPRESSIONS)} (codecs such as snappy are for dest_format parquet / avro / orc).")
        if self.collection_reference and not self.json_path_mappings:
            raise ValueError(f"{name}: collection_reference needs json_path_mappings.")
        if not wildcard_mode:
            for field in ("modified_after", "modified_before"):
                if getattr(self, field):
                    raise ValueError(f"{name}: {field} needs wildcard or wildcard_folder.")
            if self.copy_behavior != "preserve":
                raise ValueError(f"{name}: copy_behavior flatten/merge needs wildcard or wildcard_folder.")
        if self.mode == "sync" and self.copy_behavior != "preserve":
            raise ValueError(f"{name}: mode='sync' keeps each file at its relative path, so it needs copy_behavior='preserve'.")
        if self.merge_skip_header_rows and (self.copy_behavior != "merge" or self.dest_format):
            raise ValueError(f"{name}: merge_skip_header_rows needs copy_behavior='merge' without dest_format (a converted merge writes one header on its own).")
        for field in ("modified_after", "modified_before"):
            value = getattr(self, field)
            if value and not (self.template_vars and "{" in value):
                try:
                    _parse_utc(value)
                except ValueError:
                    raise ValueError(f"{name}: {field}={value!r} is not an ISO-8601 date/datetime.") from None
        if self.verify_manifest is not None:
            if not isinstance(self.verify_manifest, dict) or not self.verify_manifest.get("path") or not self.verify_manifest.get("hash_field"):
                raise ValueError(f"{name}: verify_manifest needs 'path' and 'hash_field'.")
        if self.row_delimiter is not None and len(self.row_delimiter) != 1:
            raise ValueError(f"{name}: row_delimiter must be one character (pandas reads only single-character row terminators), got {self.row_delimiter!r}.")
        if self.partition_date_column and not (self.partition_type or self.partition_dimensions):
            raise ValueError(f"{name}: partition_date_column needs a time-partitioned asset (partition_type or partition_dimensions).")
        if self.table_load_method == "redshift_copy":
            scheme = (self.source_url or "").split("://", 1)[0].lower() if "://" in (self.source_url or "") else ""
            if not self.dest_table:
                raise ValueError(f"{name}: table_load_method='redshift_copy' needs dest_table.")
            if scheme not in ("s3", "s3a"):
                raise ValueError(f"{name}: table_load_method='redshift_copy' needs an s3:// source_url (Redshift COPY reads from S3).")
            if not self.redshift_iam_role:
                raise ValueError(f"{name}: table_load_method='redshift_copy' needs redshift_iam_role.")
            if self.table_if_exists == "fail":
                raise ValueError(f"{name}: table_load_method='redshift_copy' supports table_if_exists append, replace or upsert.")
            unread = [f for f in ("table_column_mapping", "partition_date_column", "json_path_mappings", "dtype_mapping",
                                  "json_native_types", "include_preview_metadata", "read_as_text") if getattr(self, f)]
            if unread:
                raise ValueError(f"{name}: {', '.join(unread)} need the rows to be read, so they don't apply with table_load_method='redshift_copy'.")
        elif self.redshift_iam_role or self.redshift_copy_options:
            raise ValueError(f"{name}: redshift_iam_role / redshift_copy_options need table_load_method='redshift_copy'.")
        return self

    @model_validator(mode="before")
    @classmethod
    def _create_directory_needs_no_source(cls, data):
        # create_directory acts on dest_url alone: check before the copy validators ask for source_url.
        if not isinstance(data, dict) or data.get("operation") != "create_directory":
            return data
        allowed = {
            "asset_name", "operation", "fail_if_directory_exists", "dest_url", "dest_storage_options",
            "dest_storage_options_env_vars", "template_vars", "dry_run", "pre_command", "post_command", "sftp_known_hosts", "sftp_resource_key",
            "timeout_seconds", "pool", "resource_gate", "retry_policy_max_retries", "retry_policy_delay_seconds",
            "retry_policy_backoff", "run_window", "run_window_exclude_dates", "run_window_only_on", "run_window_holidays",
            "run_window_holiday_calendar", "on_window_closed", "group_name", "description", "deps", "owners", "asset_tags",
            "kinds", "freshness_max_lag_minutes", "freshness_cron", "partition_type", "partition_start", "partition_values",
            "dynamic_partition_name", "partition_dimensions", "partition_cron_schedule", "partition_cron_fmt",
            "partition_end_offset", "partition_timezone", "backfill_policy", "backfill_policy_max_partitions_per_run",
        }
        extra = []
        for key, value in data.items():
            if key in allowed or key not in cls.model_fields:
                continue
            if value != cls.model_fields[key].get_default(call_default_factory=True):
                extra.append(key)
        if extra:
            raise ValueError(f"ObjectStoreCopyAssetComponent: operation='create_directory' creates dest_url only; leave {', '.join(sorted(extra))} unset.")
        if not data.get("dest_url"):
            raise ValueError("ObjectStoreCopyAssetComponent: operation='create_directory' needs dest_url (the folder to create).")
        return data

    @model_validator(mode="after")
    def _validate_urls(self):
        if self.fail_if_directory_exists and self.operation != "create_directory":
            raise ValueError("ObjectStoreCopyAssetComponent: fail_if_directory_exists needs operation='create_directory'.")
        if self.operation == "create_directory":
            return self
        if not self.source_url:
            raise ValueError("ObjectStoreCopyAssetComponent: source_url is required.")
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
        _required_keys = set()
        if component.resource_gate and not component.dry_run:
            _required_keys.add(_resource_gate_key(component.resource_gate))
        if component.dest_table and component.table_resource_key and not component.dry_run:
            _required_keys.add(component.table_resource_key)
        if component.bucket_resource_key:
            _required_keys.add(component.bucket_resource_key)
        if component.sftp_resource_key:
            _required_keys.add(component.sftp_resource_key)
        _partitions_def = _build_partitions_def(
            component.partition_type, component.partition_start, component.partition_values,
            component.dynamic_partition_name, component.partition_dimensions,
            cron_schedule=component.partition_cron_schedule,
            cron_fmt=component.partition_cron_fmt or "%Y-%m-%d",
            end_offset=component.partition_end_offset, timezone=component.partition_timezone,
        )
        _asset_key = dg.AssetKey.from_user_string(component.asset_name)
        _backfill_policy = None
        if _partitions_def is not None and component.backfill_policy == "single_run":
            _backfill_policy = dg.BackfillPolicy.single_run()
        elif _partitions_def is not None and component.backfill_policy == "multi_run":
            _backfill_policy = dg.BackfillPolicy.multi_run(max_partitions_per_run=component.backfill_policy_max_partitions_per_run or 1)
        _lineage_md = _lineage_metadata(component)
        _default_description = (
            f"Create directory {component.dest_url}" if component.operation == "create_directory"
            else f"Copy {component.source_url} -> {component.dest_url or component.dest_table}"
        )

        @dg.asset(
            key=_asset_key,
            description=component.description or _default_description,
            group_name=component.group_name,
            deps=deps_keys,
            owners=component.owners or [],
            tags=component.asset_tags or None,
            kinds=set(component.kinds) if component.kinds else None,
            retry_policy=_retry_policy,
            pool=component.pool,
            partitions_def=_partitions_def,
            backfill_policy=_backfill_policy,
            required_resource_keys=_required_keys or None,
            freshness_policy=_freshness_policy_compat(component.freshness_max_lag_minutes, component.freshness_cron) if component.freshness_max_lag_minutes is not None else None,
            # Only with a window configured: lets on_window_closed='skip_downstream' skip (no
            # materialization, downstream skips). Unset -> required output, as before.
            output_required=not _has_run_window,
        )
        def _object_store_copy(context: dg.AssetExecutionContext, config: ObjectStoreCopyRunConfig):
            gate_spec = component.resource_gate
            if not gate_spec or component.dry_run or _run_window_closed(
                _gate_time.time(), component.run_window, exclude_dates=component.run_window_exclude_dates,
                only_on=component.run_window_only_on, holidays=component.run_window_holidays,
                holiday_calendar=component.run_window_holiday_calendar,
            ):
                yield from _object_store_copy_body(context, config)
                return
            with _resource_gate_hold(context, gate_spec):
                yield from _object_store_copy_body(context, config)

        def _object_store_copy_body(context: dg.AssetExecutionContext, config=None):
            import time

            _sign_in_to_buckets(context, component.bucket_resource_key)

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
            keys = _run_partition_keys(context)
            rendered = _render_paths(component, context) if component.template_vars else component
            rendered, run_urls = _apply_run_config(rendered, config)
            if run_urls:
                result = _copy_once(rendered, context)
                result = _with_metadata(result, {"run_config_files": dg.MetadataValue.json(run_urls)})
            elif component.template_vars and len(keys) > 1 and component.operation == "copy":
                result = _copy_range(component, context, keys)
            else:
                result = _copy_once(rendered, context)
            yield _with_metadata(result, _lineage_md)

        checks = [_make_verify_manifest_check(component, _asset_key)] if component.verify_manifest else []
        return dg.Definitions(assets=[_object_store_copy], asset_checks=checks or None)


def _copy_once(component, context) -> "dg.MaterializeResult":
    """One transfer: pre_command, the copy (single object or wildcard), after_transfer, post_command.
    `component` already has template_vars rendered into its paths."""
    if component.sftp_resource_key:
        component = _with_sftp_connection(component, context)
    if component.dry_run:
        for label, cmd in (("pre_command", component.pre_command), ("post_command", component.post_command)):
            if cmd:
                context.log.info(f"[dry_run] would run {label}: $ {cmd}")
    else:
        _run_local_command(component, "pre_command", component.pre_command, context)

    if component.operation == "create_directory":
        result = _run_with_timeout(contextvars.copy_context().run, component.timeout_seconds, _create_directory, component, context)
        if not component.dry_run:
            _run_local_command(component, "post_command", component.post_command, context)
        return result

    if component.dest_format or component.dest_table or _wildcard_mode(component) or component._run_files is not None:
        transfer = _transfer_frames if (component.dest_format or component.dest_table) else _transfer_matching
        result = _run_with_timeout(contextvars.copy_context().run, component.timeout_seconds, transfer, component, context)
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

    bytes_copied, action = _run_with_timeout(contextvars.copy_context().run, component.timeout_seconds, _do_copy)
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


_TEMPLATED_FIELDS = (
    "source_url", "dest_url", "wildcard", "wildcard_folder", "archive_url", "pre_command", "post_command",
    "modified_after", "modified_before", "dest_table", "table_pre_sql", "table_extra_columns",
)


def _create_directory(component, context) -> "dg.MaterializeResult":
    """operation='create_directory': create dest_url with its parents (an existing folder is used, unless
    fail_if_directory_exists). On a store without real folders makedirs is a no-op, so nothing is written."""
    import fsspec

    fs, path = fsspec.core.url_to_fs(component.dest_url, **_storage_options(component, "dest"))
    exists = fs.exists(path)
    metadata = {
        "destination": dg.MetadataValue.text(component.dest_url),
        "operation": dg.MetadataValue.text("create_directory"),
    }
    if exists and not fs.isdir(path):
        raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: operation='create_directory': {component.dest_url} exists and is a file.")
    if component.dry_run:
        context.log.info(f"[dry_run] would create directory {component.dest_url}" + (" (it already exists)" if exists else ""))
        metadata.update({"dry_run": dg.MetadataValue.bool(True), "exists": dg.MetadataValue.bool(bool(exists))})
        return dg.MaterializeResult(metadata=metadata)
    if exists and component.fail_if_directory_exists:
        raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: operation='create_directory': {component.dest_url} already exists (fail_if_directory_exists).")
    if not exists:
        fs.makedirs(path, exist_ok=True)
    context.log.info(f"create_directory {component.dest_url}: {'created' if not exists else 'already exists'}")
    metadata["created"] = dg.MetadataValue.bool(not exists)
    return dg.MaterializeResult(metadata=metadata)


def _with_metadata(result, extra: Dict[str, Any]):
    """The result with extra metadata merged in (column lineage, the run config's files)."""
    if not extra or result is None:
        return result
    return dg.MaterializeResult(metadata={**dict(result.metadata or {}), **extra})


def _run_partition_keys(context) -> List[str]:
    try:
        if context.has_partition_key or context.has_partition_key_range:
            return [str(k) for k in context.partition_keys]
    except Exception:  # noqa: BLE001 -- unpartitioned
        pass
    return []


def _copy_range(component, context, keys: List[str]) -> "dg.MaterializeResult":
    """A backfill range in one run (backfill_policy single_run) with template_vars: each partition's paths are
    rendered. A table destination that is the same for every partition gets every partition's files in one load;
    otherwise each partition is copied (or loaded) on its own and the metadata is summed."""
    import posixpath

    import fsspec

    try:
        pdef = context.assets_def.partitions_def
    except Exception:  # noqa: BLE001
        pdef = None
    rendered = []
    for k in keys:
        rc = _render_paths(component, context, partition_key=k)
        if rc.sftp_resource_key:
            rc = _with_sftp_connection(rc, context)
        try:
            w = pdef.time_window_for_partition_key(k)
            rc._window = (w.start, w.end)
        except Exception:  # noqa: BLE001 -- not time-based
            rc._window = None
        rendered.append(rc)
    if component.dest_table and len({rc.dest_table for rc in rendered}) == 1:
        plan = []
        for rc in rendered:
            fs, root = fsspec.core.url_to_fs(rc.source_url, **_storage_options(rc, "source"))
            if _wildcard_mode(rc):
                plan += _select_files(rc, fs, root.rstrip("/"))[0]
            elif fs.exists(root):
                plan.append((root, posixpath.basename(root.rstrip("/"))))
            else:
                context.log.info(f"No file at {rc.source_url}; partition skipped.")
        base = rendered[0].model_copy()
        base._run_files = plan
        windows = [rc._window for rc in rendered]
        base._window = (windows[0][0], windows[-1][1]) if all(windows) else None
        return _with_metadata(_copy_once(base, context), {"partition_keys": dg.MetadataValue.json(list(keys))})
    results = [_copy_once(rc, context) for rc in rendered]
    metadata: Dict[str, Any] = {"partition_keys": dg.MetadataValue.json(list(keys))}
    for name in ("num_rows", "files_read", "files_copied", "bytes_copied"):
        values = [r.metadata[name] for r in results if name in (r.metadata or {})]
        if values:
            metadata[name] = dg.MetadataValue.int(sum(int(getattr(v, "value", v)) for v in values))
    tables = sorted({str(getattr(r.metadata["table"], "value", r.metadata["table"])) for r in results if "table" in (r.metadata or {})})
    if tables:
        metadata["table"] = dg.MetadataValue.text(tables[0]) if len(tables) == 1 else dg.MetadataValue.json(tables)
    return dg.MaterializeResult(metadata=metadata)


def _render_paths(component, context, partition_key=None):
    """template_vars: a copy of the component with run-time `{name}` values in its URLs/commands (`partition_key`:
    one key of a backfill range)."""
    tokens = _run_template_vars(context, partition_key=partition_key)
    update = {}
    for name in _TEMPLATED_FIELDS:
        value = getattr(component, name)
        if value is not None:
            update[name] = _render_run_template(value, tokens)
    return component.model_copy(update=update)


def _storage_options(component, side: str) -> Dict[str, Any]:
    """`<side>_storage_options` with `<side>_storage_options_env_vars` values (read now, at run time)
    merged over them, then the region_name normalization."""
    url = str(getattr(component, "source_url" if side == "source" else "dest_url") or "")
    options = {**(_bucket_options(url) if "://" in url else {}), **(getattr(component, f"{side}_storage_options") or {})}
    for key, env_var in (getattr(component, f"{side}_storage_options_env_vars") or {}).items():
        import os
        value = os.environ.get(env_var)
        if value is None:
            raise dg.Failure(
                description=f"ObjectStoreCopyAssetComponent: {side}_storage_options_env_vars[{key!r}] names env var {env_var!r}, which is not set."
            )
        options[key] = value
    if component.sftp_known_hosts and url.split("://", 1)[0].lower() in ("sftp", "ssh") and "://" in url:
        options["host_key_policy"] = _known_hosts_policy(component.sftp_known_hosts)
    return _fsspec_storage_options(options)


def _run_local_command(component, label: str, cmd: Optional[str], context) -> None:
    """Run pre_command / post_command through the platform shell on the step's own machine."""
    if not cmd:
        return
    import os
    import subprocess

    context.log.info(f"{label}: $ {cmd}")
    env = {**os.environ, "OBJECT_STORE_COPY_SOURCE": component.source_url, "OBJECT_STORE_COPY_DEST": component.dest_url or component.dest_table}
    proc = subprocess.run(cmd, shell=True, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace")
    if proc.stdout.strip():
        context.log.info(f"{label} stdout:\n{proc.stdout.strip()[-4000:]}")
    if proc.returncode != 0:
        raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: {label} exited {proc.returncode}: {proc.stderr.strip()[-1000:]}")


def _newline_bytes(component) -> Optional[bytes]:
    if not component.text_mode:
        return None
    return b"\r\n" if component.newline == "crlf" else b"\n"


@contextlib.contextmanager
def _open_dest(component, dst_fs, dst_path: str, compress: bool = True):
    """The destination file opened for writing with dest_write_options, wrapped in a compressor when
    `compression` is set (fsspec's own registered gzip / bz2 / xz writers). compress=False: a parquet / avro /
    orc file, whose `compression` is the format's own codec, applied by its writer."""
    with dst_fs.open(dst_path, "wb", **(component.dest_write_options or {})) as raw:
        if not component.compression or not compress:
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


class _Prefixed:
    """A readable whose first read() returns `first`, then reads on from `f` (merge: a peeked chunk)."""

    def __init__(self, first: bytes, f):
        self._first, self._f = first, f

    def read(self, n: int = -1) -> bytes:
        if self._first:
            out, self._first = self._first, b""
            return out
        return self._f.read(n)


class _LastByteWriter:
    """Passes writes through, remembering the last byte written (merge_skip_header_rows' newline check)."""

    def __init__(self, f):
        self._f, self.last = f, b""

    def write(self, data: bytes):
        if data:
            self.last = data[-1:]
        return self._f.write(data)


def _merge_into(component, src_fs, plan, dst_fs, dst_path: str) -> int:
    """copy_behavior='merge' (bytes): every planned file, in order, into the one file dst_path."""
    total = 0
    newline = _newline_bytes(component)
    _ensure_parent(dst_fs, dst_path)
    with _open_dest(component, dst_fs, dst_path) as raw:
        out = _LastByteWriter(raw)
        for i, (src_path, _rel) in enumerate(plan):
            with src_fs.open(src_path, "rb") as sf:
                if component.merge_skip_header_rows and i > 0:
                    sf.readline()  # drop this file's header row (through its \n, so \r\n too)
                first = sf.read(component.chunk_size_bytes)
                if not first:
                    continue
                if component.merge_skip_header_rows and out.last and out.last not in (b"\n", b"\r"):
                    out.write(newline or b"\n")  # the previous file had no trailing newline
                    total += len(newline or b"\n")
                total += _copy_stream(_Prefixed(first, sf), out, component.chunk_size_bytes, newline)
    return total


def _transfer_matching(component, context) -> "dg.MaterializeResult":
    """wildcard mode: copy every file under source_url matching wildcard (inside folders matching wildcard_folder,
    filtered on modified time) to dest_url -- at its relative path (preserve), in dest_url's root (flatten) or
    concatenated into the one file dest_url (merge) -- then apply after_transfer to each source file once ALL were
    copied (a failed copy leaves every source file in place)."""
    import fsspec

    src_fs, src_root = fsspec.core.url_to_fs(component.source_url, **_storage_options(component, "source"))
    dst_fs, dst_root = fsspec.core.url_to_fs(component.dest_url, **_storage_options(component, "dest"))
    src_root = src_root.rstrip("/")
    dst_root = dst_root.rstrip("/")
    wildcard = component.wildcard or "*"
    plan, all_matches, skipped_by_modified = _select_files(component, src_fs, src_root)
    merge = component.copy_behavior == "merge"
    dst_rels = [] if merge else _dest_rels(component, [rel for _m, rel in plan])
    dest_of = {rel: f"{dst_root}/{d}" for (_m, rel), d in zip(plan, dst_rels)}

    sync = component.mode == "sync"
    actions: Dict[str, str] = {}
    extra: List[str] = []
    if sync:
        actions = {rel: _sync_action(component, src_fs, m, dst_fs, dest_of[rel]) for m, rel in plan}
        if component.delete_extra and component._run_files is None:
            # every source match counts, so files left out by modified_after / modified_before are not deleted
            source_rels = {rel for _m, rel in all_matches}
            try:
                dest_matches = _glob_files(component, dst_fs, dst_root)
            except FileNotFoundError:
                dest_matches = []
            extra = [d for d, rel in dest_matches if rel not in source_rels]
    to_copy = [(m, rel) for m, rel in plan if not sync or actions[rel] == "copy"]
    skipped = [rel for _m, rel in plan if sync and actions[rel] != "copy"]
    extra_rels = [d[len(dst_root):].lstrip("/") for d in extra]

    def _extra_metadata(md):
        if component.wildcard_folder:
            md["wildcard_folder"] = dg.MetadataValue.text(component.wildcard_folder)
        if component.copy_behavior != "preserve":
            md["copy_behavior"] = dg.MetadataValue.text(component.copy_behavior)
        if component.copy_behavior == "flatten":
            md["destinations"] = dg.MetadataValue.json([dest_of[rel][len(dst_root):].lstrip("/") for _m, rel in to_copy])
        if component.modified_after or component.modified_before:
            md["files_skipped_by_modified"] = dg.MetadataValue.int(skipped_by_modified)
        return md

    if component.dry_run:
        for _m, rel in plan:
            verb = actions.get(rel, "copy")
            verb = "copy" if verb == "copy" else f"skip ({verb})"
            target = component.dest_url if merge else f"{component.dest_url.rstrip('/')}/{dest_of[rel][len(dst_root):].lstrip('/')}"
            context.log.info(f"[dry_run] would {verb} {rel} -> {target}" + (f", then {component.after_transfer} the source" if component.after_transfer != "none" else ""))
        for rel in extra_rels:
            context.log.info(f"[dry_run] would delete {component.dest_url.rstrip('/')}/{rel} (no source file)")
        metadata = {
            "source": dg.MetadataValue.text(component.source_url),
            "destination": dg.MetadataValue.text(component.dest_url),
            "wildcard": dg.MetadataValue.text(wildcard),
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
        return dg.MaterializeResult(metadata=_extra_metadata(metadata))

    if not sync and not component.overwrite:
        if merge:
            existing = [component.dest_url] if (to_copy and dst_fs.exists(dst_root)) else []
        else:
            existing = [dest_of[rel][len(dst_root):].lstrip("/") for _m, rel in to_copy if dst_fs.exists(dest_of[rel])]
        if existing:
            raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: overwrite=false and these already exist under {component.dest_url!r}: {existing}")

    total = 0
    if merge:
        if to_copy:
            total = _merge_into(component, src_fs, to_copy, dst_fs, dst_root)
    else:
        for src_path, rel in to_copy:
            dst_path = dest_of[rel]
            _ensure_parent(dst_fs, dst_path)
            with src_fs.open(src_path, "rb") as sf, _open_dest(component, dst_fs, dst_path) as df:
                total += _copy_stream(sf, df, component.chunk_size_bytes, _newline_bytes(component))
    context.log.info(f"Copied {len(to_copy)} file(s) matching {wildcard!r} under {component.source_url} -> {component.dest_url} ({total} bytes)")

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
        "wildcard": dg.MetadataValue.text(wildcard),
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
    return dg.MaterializeResult(metadata=_extra_metadata(metadata))


def _transfer_frames(component, context) -> "dg.MaterializeResult":
    """dest_format / dest_table: read the source file(s) into DataFrames and write them in dest_format (one output
    per input, or one merged file) or load them into dest_table (every file's rows in one load). after_transfer
    applies to every read source file once everything was written."""
    import posixpath

    import fsspec
    import pandas as pd

    src_fs, src_root = fsspec.core.url_to_fs(component.source_url, **_storage_options(component, "source"))
    wildcard_mode = _wildcard_mode(component)
    skipped_by_modified = 0
    if wildcard_mode or component._run_files is not None:
        src_root = src_root.rstrip("/")
        plan, _all, skipped_by_modified = _select_files(component, src_fs, src_root)
    else:
        plan = [(src_root, posixpath.basename(src_root.rstrip("/")))]
    target = component.dest_table if component.dest_table else component.dest_url
    metadata: Dict[str, Any] = {
        "source": dg.MetadataValue.text(component.source_url),
        "destination": dg.MetadataValue.text(target),
        "files": dg.MetadataValue.json([rel for _m, rel in plan]),
    }
    if wildcard_mode:
        metadata["wildcard"] = dg.MetadataValue.text(component.wildcard or "*")
        if component.wildcard_folder:
            metadata["wildcard_folder"] = dg.MetadataValue.text(component.wildcard_folder)
        if component.modified_after or component.modified_before:
            metadata["files_skipped_by_modified"] = dg.MetadataValue.int(skipped_by_modified)
    if component.copy_behavior != "preserve":
        metadata["copy_behavior"] = dg.MetadataValue.text(component.copy_behavior)

    if component.dry_run:
        what = f"load into table {component.dest_table}" if component.dest_table else f"convert to {component.dest_format} under {component.dest_url}"
        context.log.info(f"[dry_run] would read {len(plan)} file(s) and {what}: {[rel for _m, rel in plan][:50]}")
        metadata.update({"files_matched": dg.MetadataValue.int(len(plan)), "dry_run": dg.MetadataValue.bool(True)})
        return dg.MaterializeResult(metadata=metadata)

    rows = 0
    preview_df = None
    if component.dest_table and component.table_load_method == "redshift_copy":
        if plan:
            result = _redshift_copy_load(context, component, plan)
            rows = result["rows"]
            context.log.info(f"Redshift COPY loaded {rows} row(s) from {len(plan)} file(s) into {result['qualified']} ({result['mode']})")
            metadata.update({
                "table": dg.MetadataValue.text(result["qualified"]),
                "table_if_exists": dg.MetadataValue.text(result["mode"]),
                "table_load_method": dg.MetadataValue.text("redshift_copy"),
            })
        else:
            context.log.info(f"No file matched under {component.source_url}; nothing loaded.")
    elif component.dest_table:
        frames = [_read_frame(component, src_fs, path) for path, _rel in plan]
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        if frames:
            df = _filter_partition_rows(component, context, df)
        preview_df = df
        if component.table_column_mapping:
            df = df.rename(columns=component.table_column_mapping)
        for name, value in (component.table_extra_columns or {}).items():
            df[name] = value
        if frames:
            result = _load_table(context, component, df)
            rows = result["rows"]
            context.log.info(f"Loaded {rows} row(s) from {len(plan)} file(s) into {result['qualified']} ({result['mode']}, {result['path']})")
            metadata.update({
                "table": dg.MetadataValue.text(result["qualified"]),
                "table_if_exists": dg.MetadataValue.text(result["mode"]),
            })
        else:
            context.log.info(f"No file matched under {component.source_url}; nothing loaded.")
        metadata["num_columns"] = dg.MetadataValue.int(len(df.columns))
    else:
        dst_fs, dst_root = fsspec.core.url_to_fs(component.dest_url, **_storage_options(component, "dest"))
        if not wildcard_mode or component.copy_behavior == "merge":
            outputs = [(dst_root, plan)]
        else:
            dst_root = dst_root.rstrip("/")
            rels = _dest_rels(component, [rel for _m, rel in plan])
            outputs = [(f"{dst_root}/{d}", [item]) for d, item in zip(rels, plan)]
        if not component.overwrite:
            existing = [path for path, items in outputs if items and dst_fs.exists(path)]
            if existing:
                raise dg.Failure(description=f"ObjectStoreCopyAssetComponent: overwrite=false and these already exist: {existing}")
        written = []
        for dst_path, items in outputs:
            if not items:
                continue
            frames = [_read_frame(component, src_fs, path) for path, _rel in items]
            df = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]
            df = _filter_partition_rows(component, context, df)
            preview_df = df
            _write_frame(component, df, dst_fs, dst_path)
            rows += len(df)
            written.append(dst_path)
        context.log.info(f"Wrote {rows} row(s) from {len(plan)} file(s) as {component.dest_format} to {component.dest_url}")
        metadata.update({
            "dest_format": dg.MetadataValue.text(component.dest_format),
            "outputs": dg.MetadataValue.json(written[:500]),
        })
        if component.compression:
            metadata["compression"] = dg.MetadataValue.text(component.compression)

    if component.after_transfer != "none":
        for src_path, rel in plan:
            _after_transfer(component, src_fs, src_path, rel)
        metadata["after_transfer"] = dg.MetadataValue.text(component.after_transfer)
    metadata.update({
        "files_read": dg.MetadataValue.int(len(plan)),
        "num_rows": dg.MetadataValue.int(rows),
        "dagster/row_count": dg.MetadataValue.int(rows),
    })
    if component.include_preview_metadata and preview_df is not None and len(preview_df):
        metadata["preview"] = dg.MetadataValue.md(_preview_markdown(component, preview_df))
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

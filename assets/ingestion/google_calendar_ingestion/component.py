"""GoogleCalendarIngestionComponent — list Google Calendar events.

Service-account-authenticated reader for Google Calendar. Returns a
pandas DataFrame, one row per event in the configured time window.

The SA must be shared on the target calendar (open Google Calendar →
calendar settings → "Share with specific people or groups" → paste
the SA email → "See all event details").
"""

import datetime as _dt
import json
import os
from typing import Any, Dict, List, Optional

import pandas as pd

from dagster import (
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field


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
            raise ValueError(f"partition dim type={t!r} requires 'start'")
        if t == "daily":   return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":  return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly": return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":  return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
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
                raise ValueError("partition dim type='static' requires 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dim type='dynamic' requires a name")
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
        raise ValueError(f"partition_type={partition_type!r} requires partition_start")
    if partition_type == "daily":   return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":  return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":  return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values or not partition_start:
            raise ValueError("partition_type='multi' requires partition_start + partition_values")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


def _flatten_event(ev: Dict[str, Any]) -> Dict[str, Any]:
    """Flatten a Calendar API event resource into a row-friendly dict."""
    start = ev.get("start", {})
    end = ev.get("end", {})
    attendees = ev.get("attendees", []) or []
    organizer = ev.get("organizer", {}) or {}
    return {
        "id":            ev.get("id"),
        "summary":       ev.get("summary"),
        "description":   ev.get("description"),
        "status":        ev.get("status"),
        "start":         start.get("dateTime") or start.get("date"),
        "end":           end.get("dateTime") or end.get("date"),
        "all_day":       "date" in start and "dateTime" not in start,
        "location":      ev.get("location"),
        "organizer":     organizer.get("email"),
        "attendees":     [a.get("email") for a in attendees if a.get("email")],
        "attendee_count": len(attendees),
        "html_link":     ev.get("htmlLink"),
        "hangout_link":  ev.get("hangoutLink"),
        "created":       ev.get("created"),
        "updated":       ev.get("updated"),
    }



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


class GoogleCalendarIngestionComponent(Component, Model, Resolvable):
    """List events from a Google Calendar via a service account.

    Returns a pandas DataFrame, one row per event in the time window. Default
    window is the next 30 days from now; override via `time_min` and `time_max`
    (ISO 8601 datetime strings, RFC3339 — Calendar API requirement).
    """

    asset_name: str = Field(description="Output asset name.")

    # Auth
    credentials: Optional[Dict[str, Any]] = Field(default=None)
    credentials_json_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable that holds the service account's JSON key itself, so no file is needed. That is how it works on Dagster+.",
    )
    credentials_path: Optional[str] = Field(
        default=None,
        description="Path to service-account JSON. Falls back to GOOGLE_APPLICATION_CREDENTIALS.",
    )

    # What to fetch
    calendar_id: str = Field(
        default="primary",
        description=(
            "Calendar ID. Use 'primary' for the SA's own (empty) calendar, OR a "
            "user's email address (the SA must be shared on that user's calendar). "
            "Note: the SA can't see a user's `primary` calendar without delegation; "
            "use the user's email or share a specific named calendar instead."
        ),
    )
    time_min: Optional[str] = Field(
        default=None,
        description="RFC3339 lower bound (e.g. '2026-05-01T00:00:00Z'). Defaults to now. On a partitioned run {partition_key}, {partition_date}, {partition_start} and {partition_end} (and {partition_<dimension>} for multi-partitions) are substituted.",
    )
    time_max: Optional[str] = Field(
        default=None,
        description="RFC3339 upper bound. Defaults to now + 30 days. On a partitioned run {partition_key}, {partition_date}, {partition_start} and {partition_end} (and {partition_<dimension>} for multi-partitions) are substituted.",
    )
    days_ahead: int = Field(
        default=30,
        description="Used when time_max is unset: now → now+days_ahead.",
    )
    max_results: int = Field(
        default=250,
        description="Cap on returned events. Calendar API hard-caps at 2500/page.",
    )
    single_events: bool = Field(
        default=True,
        description="Expand recurring events into individual instances. Recommended True.",
    )
    show_deleted: bool = Field(default=False)

    # Standard Dagster attrs
    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

    partition_type: Optional[str] = Field(default=None)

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
    partition_start: Optional[str] = Field(default=None)
    partition_values: Optional[Union[str, List[str]]] = Field(default=None)
    dynamic_partition_name: Optional[str] = Field(default=None)
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None)

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on asset failure. Useful for transient errors like network glitches or rate limits.",
    )
    retry_policy_delay_seconds: Optional[int] = Field(
        default=None,
        description="Seconds between retries (default 1).",
    )
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )

    include_preview_metadata: bool = Field(
        default=True,
        description="Include a markdown preview of the fetched rows in the materialization metadata.",
    )
    preview_rows: int = Field(
        default=10,
        description="Max rows to include in the preview when include_preview_metadata is True.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners'), csv=('partition_values',), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Google Calendar Ingestion', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
                # calculate_delay(): backoff=None returns the constant base_delay on every
                # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
                # Backoff[...] raised a real KeyError before this fix).
                backoff=(None if (self.retry_policy_backoff or "fixed").lower() == "fixed" else Backoff[(self.retry_policy_backoff or "fixed").upper()]),
            )

        # Read when it runs: a missing key must not stop the whole project from loading.
        def login() -> Dict[str, Any]:
            creds_dict = self.credentials
            if creds_dict is None and self.credentials_json_env_var:
                text = (os.environ.get(self.credentials_json_env_var) or "").strip()
                if not text:
                    raise ValueError(f"The Google key isn't there: {self.credentials_json_env_var} has no value")
                try:
                    creds_dict = json.loads(text)
                except ValueError:
                    creds_dict = None
                if not isinstance(creds_dict, dict):
                    # Never the text itself: it is a key.
                    raise ValueError(f"{self.credentials_json_env_var} should hold the whole JSON key of a Google service account")
            if creds_dict is None:
                cred_path = self.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
                if cred_path:
                    if not os.path.isfile(cred_path):
                        raise FileNotFoundError(f"There is no Google key file at {cred_path}")
                    with open(cred_path, "r", encoding="utf-8") as fh:
                        creds_dict = json.load(fh)
            if creds_dict is None:
                raise ValueError(
                    "GoogleCalendarIngestionComponent: provide one of `credentials`, "
                    "`credentials_json_env_var`, `credentials_path`, or set GOOGLE_APPLICATION_CREDENTIALS."
                )
            return creds_dict

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        asset_name = self.asset_name
        calendar_id = self.calendar_id
        time_min = self.time_min
        time_max = self.time_max
        days_ahead = self.days_ahead
        max_results = self.max_results
        single_events = self.single_events
        show_deleted = self.show_deleted

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Google Calendar events from {calendar_id}.",
            group_name=self.group_name,
            kinds={"google", "calendar"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            partitions_def=partitions_def,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
        )
        def _asset(context: AssetExecutionContext):
            try:
                from google.oauth2 import service_account
                from googleapiclient.discovery import build
            except ImportError:
                raise ImportError(
                    "Install google-auth and google-api-python-client: "
                    "pip install google-auth google-api-python-client"
                )

            scopes = ["https://www.googleapis.com/auth/calendar.readonly"]
            creds_dict = login()
            sa_creds = service_account.Credentials.from_service_account_info(
                creds_dict, scopes=scopes,
            )
            svc = build("calendar", "v3", credentials=sa_creds, cache_discovery=False)

            now = _dt.datetime.now(_dt.timezone.utc)
            tmin = _substitute_partition(time_min, _partition_vars(context)) or now.isoformat().replace("+00:00", "Z")
            if _substitute_partition(time_max, _partition_vars(context)):
                tmax = _substitute_partition(time_max, _partition_vars(context))
            else:
                tmax = (now + _dt.timedelta(days=days_ahead)).isoformat().replace("+00:00", "Z")

            context.log.info(
                f"Calendar list: calendar_id={calendar_id!r}, "
                f"time_min={tmin}, time_max={tmax}, max_results={max_results}"
            )

            events: List[Dict[str, Any]] = []
            page_token = None
            while len(events) < max_results:
                try:
                    resp = svc.events().list(
                        calendarId=calendar_id,
                        timeMin=tmin,
                        timeMax=tmax,
                        maxResults=min(2500, max_results - len(events)),
                        singleEvents=single_events,
                        showDeleted=show_deleted,
                        orderBy="startTime" if single_events else None,
                        pageToken=page_token,
                    ).execute()
                except Exception as e:
                    err_str = str(e)
                    if "403" in err_str and "SERVICE_DISABLED" in err_str:
                        context.log.error(
                            "Calendar API not enabled on the SA's project. The "
                            "error message above includes the activation URL."
                        )
                    elif "404" in err_str:
                        context.log.error(
                            f"Calendar {calendar_id!r}: 404. Either the calendar "
                            f"doesn't exist or hasn't been shared with the SA. "
                            f"Open Google Calendar → the calendar's three-dot "
                            f"menu → Settings & sharing → Share with specific "
                            f"people or groups → paste {creds_dict.get('client_email','<sa-email>')!r} → "
                            f"'See all event details'."
                        )
                    elif "403" in err_str:
                        context.log.error(
                            f"Calendar {calendar_id!r}: 403. SA lacks access. "
                            f"Share the calendar with {creds_dict.get('client_email','<sa-email>')!r}."
                        )
                    raise
                events.extend(resp.get("items", []))
                page_token = resp.get("nextPageToken")
                if not page_token:
                    break

            events = events[:max_results]
            context.log.info(f"Calendar returned {len(events)} events")

            rows = [_flatten_event(e) for e in events]
            df = pd.DataFrame(rows)
            if df.empty:
                df = pd.DataFrame(columns=[
                    "id", "summary", "description", "status", "start", "end",
                    "all_day", "location", "organizer", "attendees", "attendee_count",
                    "html_link", "hangout_link", "created", "updated",
                ])

            _preview_rows = self.preview_rows
            preview_md = (
                (df.sample(min(_preview_rows, len(df))) if len(df) > _preview_rows * 10 else df.head(_preview_rows)).to_markdown(index=False)
                if self.include_preview_metadata and not df.empty else "(no events)"
            )
            md = {
                "calendar_id":   MetadataValue.text(calendar_id),
                "time_min":      MetadataValue.text(tmin),
                "time_max":      MetadataValue.text(tmax),
                "event_count":   MetadataValue.int(len(df)),
                "preview":       MetadataValue.md(preview_md or ""),
            }
            return Output(value=df, metadata=md)

        return Definitions(assets=[_asset])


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

# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper

"""Semantic Model Refresh Asset Component.

Triggers a Power BI / Fabric semantic model (dataset) refresh via the Power BI REST API, then
polls until it finishes, raising with Fabric's own error detail on failure. The missing piece on
the Fabric side of an ADF-style pipeline: ADF's `PBISemanticModelRefresh` activity has no
Dagster-component equivalent today, and `fabric_workspace` only lists `SemanticModel` items as
external/observable (no trigger-and-wait).

Verified against Microsoft's own REST API reference (learn.microsoft.com/rest/api/power-bi/
datasets/refresh-dataset-in-group and .../get-refresh-execution-details-in-group), not guessed:

    POST https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}/refreshes
    GET  https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}/refreshes/{refreshId}

An "enhanced refresh" (type/commitMode/objects/maxParallelism/retryCount/effectiveDate/timeout)
triggers only when a request payload OTHER than `notifyOption` is set -- Microsoft's own
documented rule, not an assumption. `notifyOption` and the enhanced-refresh fields are mutually
exclusive on the wire (the API requires notifyOption be EXCLUDED from an enhanced-refresh body).

The polled `status` field is "Unknown" while in progress; terminal values are "Completed",
"Failed", "Disabled" (a selective/table-scoped refresh Fabric declined to run) -- all three
confirmed from Microsoft's own response schema (DatasetRefreshDetailStatus), not inferred.

Auth: the OAuth2 scope for the Power BI REST API (`https://analysis.windows.net/powerbi/api/
.default`) is NOT documented on a single canonical Microsoft Learn page the way the endpoint
paths above are -- it is the scope Microsoft's own sample code and multiple independent
community sources consistently use for service-principal calls to api.powerbi.com, distinct
from the Fabric API's own scope (`https://api.fabric.microsoft.com/.default`) that
`fabric_workspace`/`fabric_pipeline_trigger_job` use. The service principal also needs to be
added as a member/admin of the target workspace, and a Power BI admin must enable "Allow service
principals to use Power BI APIs" -- tenant-level settings outside this component's control.
"""

import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from pydantic import Field, model_validator

_POWERBI_API_BASE = "https://api.powerbi.com/v1.0/myorg"
_POWERBI_SCOPE = "https://analysis.windows.net/powerbi/api/.default"

# DatasetRefreshDetailStatus (confirmed via the real API reference, not guessed).
_TERMINAL_STATUSES = {"Completed", "Failed", "Disabled"}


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


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
            for path in sorted(root.rglob("*.yaml")):
                if path.name not in ("defs.yaml", "component.yaml"):
                    continue
                text = path.read_text(encoding="utf-8")
                if "ResourceComponent" not in text:
                    continue
                for doc in yaml.safe_load_all(text):
                    if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                        continue
                    attributes = doc.get("attributes") or {}
                    name = attributes.get("resource_key")
                    if not name:  # left out: the connection goes by its component's default name
                        module, _, cls = doc["type"].rpartition(".")
                        try:
                            name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                        except (ImportError, AttributeError, KeyError, ValueError):
                            continue
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class SemanticModelRefreshAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Trigger a Power BI / Fabric semantic model refresh and wait for it to finish.

    ```yaml
    type: dagster_community_components.SemanticModelRefreshAssetComponent
    attributes:
      asset_key: fabric/sales_semantic_model
      workspace_id: "{{ env.FABRIC_WORKSPACE_ID }}"
      dataset_id: "{{ env.SALES_DATASET_ID }}"
      tenant_id_env_var: AZURE_TENANT_ID
      client_id_env_var: AZURE_CLIENT_ID
      client_secret_env_var: AZURE_CLIENT_SECRET
      refresh_type: Full
      commit_mode: transactional
    ```

    Basic (non-enhanced) refresh — only `notify_option`, no other refresh fields set:

    ```yaml
    type: dagster_community_components.SemanticModelRefreshAssetComponent
    attributes:
      asset_key: fabric/sales_semantic_model
      workspace_id: ...
      dataset_id: ...
      notify_option: MailOnFailure
    ```
    """

    asset_key: str = Field(description="Dagster asset key (e.g. 'fabric/sales_semantic_model').")
    workspace_id: Optional[str] = Field(
        default=None,
        description=(
            "Power BI / Fabric workspace ID (GUID) -- the 'groupId' path segment. Set this or "
            "`workspace_id_env_var`; a literal value wins when both are set."
        ),
    )
    dataset_id: Optional[str] = Field(
        default=None,
        description=(
            "Power BI / Fabric semantic model (dataset) ID (GUID). Set this or `dataset_id_env_var`; "
            "a literal value wins when both are set."
        ),
    )
    workspace_id_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var holding the workspace ID, read at RUN time (not when definitions load), so an "
            "unset variable fails only the run that needs it instead of `dg check defs`."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )
    dataset_id_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the semantic model (dataset) ID, read at run time (see workspace_id_env_var).",
        json_schema_extra={"ui:widget": "env_var"},
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Microsoft Entra app login in this project (a service_login_resource component). It fills in whichever of these are left empty: tenant_id_env_var, client_id_env_var, client_secret_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    tenant_id_env_var: Optional[str] = Field(default=None, description="Env var with the Azure AD tenant ID (service principal auth). Falls back to DefaultAzureCredential when unset.", json_schema_extra={"ui:widget": "env_var"})
    client_id_env_var: Optional[str] = Field(default=None, description="Env var with the Azure AD app (client) ID.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, description="Env var with the Azure AD app client secret.", json_schema_extra={"ui:widget": "env_var"})

    notify_option: Optional[Literal["NoNotification", "MailOnFailure", "MailOnCompletion"]] = Field(
        default=None,
        description=(
            "Mail notification option for a BASIC (non-enhanced) refresh. Mutually exclusive with "
            "every enhanced-refresh field below -- Power BI's own documented rule requires "
            "notifyOption be excluded from an enhanced-refresh request entirely. Not applicable to "
            "service-principal auth anyway (Power BI ignores it then); set it only for "
            "delegated/user auth."
        ),
    )
    refresh_type: Optional[Literal["Full", "ClearValues", "Calculate", "DataOnly", "Automatic", "Defragment"]] = Field(
        default=None, description="Enhanced refresh only. The type of processing to perform (Power BI's DatasetRefreshType).",
    )
    commit_mode: Optional[Literal["transactional", "partialBatch"]] = Field(
        default=None,
        description="Enhanced refresh only. 'transactional' commits the whole refresh as one transaction; 'partialBatch' commits in batches (no transaction -- a failure can leave a partial/empty table).",
    )
    max_parallelism: Optional[int] = Field(default=None, description="Enhanced refresh only. Max threads for parallel processing commands.")
    retry_count: Optional[int] = Field(default=None, description="Enhanced refresh only. Retries before failing (Power BI may still retry transient internal errors even at 0).")
    objects: Optional[List[Dict[str, str]]] = Field(
        default=None,
        description="Enhanced refresh only. Selective refresh targets: list of {table, partition?} dicts. Omit to refresh the whole model.",
    )
    apply_refresh_policy: Optional[bool] = Field(default=None, description="Enhanced refresh only. Whether an incremental refresh policy is applied.")
    effective_date: Optional[str] = Field(default=None, description="Enhanced refresh only. ISO date-time overriding 'today' for an incremental refresh policy's effectiveDate.")
    request_timeout: Optional[str] = Field(
        default=None,
        description="Enhanced refresh only. Per-attempt timeout as 'HH:MM:SS' (Power BI's own `timeout` field -- caps each refresh ATTEMPT, distinct from this component's own max_wait_seconds, which caps the whole Dagster-side wait across retries).",
    )

    wait_for_completion: bool = Field(default=True, description="If false, trigger the refresh and return without polling for completion.")
    poll_interval_seconds: float = Field(default=20.0, description="Seconds between status polls.")
    max_wait_seconds: int = Field(default=3600, description="Max seconds to wait for the refresh to finish before raising a timeout error (Dagster-side; distinct from request_timeout).")

    dry_run: bool = Field(
        default=False,
        description="Log what would be triggered and skip opening a connection entirely -- no token is acquired, no REST call is made.",
    )
    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '22:00-05:00 Europe/Berlin mon,tue,wed,thu,fri'). "
            "Outside this window, the asset SKIPS cleanly instead of triggering -- no refresh is "
            "started, and real downstream dependents skip too. A malformed spec fails open "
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
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool -- a cap on concurrent refreshes sharing the same pool name.")

    group_name: Optional[str] = Field(default="fabric", description="Dagster asset group name.")
    description: Optional[str] = Field(default=None, description="Asset description.")
    deps: Optional[List[str]] = Field(default=None, description="Upstream Dagster asset keys for lineage.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners -- team names ('team:analytics') or email addresses.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags applied to the asset in the Dagster catalog.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds for the catalog. Auto-includes 'powerbi' if empty.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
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
        return coerce_field_shapes(data, lists=("deps", "owners", "kinds"), tags=("asset_tags",))

    @model_validator(mode="after")
    def _validate_run_window_exclude_dates(self):
        _assert_valid_run_window_calendar(
            self.run_window_exclude_dates, self.run_window_only_on,
            self.run_window_holidays, self.run_window_holiday_calendar,
        )
        return self

    @model_validator(mode="after")
    def _validate_notify_option_vs_enhanced(self):
        enhanced_fields = (
            self.refresh_type, self.commit_mode, self.max_parallelism, self.retry_count,
            self.objects, self.apply_refresh_policy, self.effective_date, self.request_timeout,
        )
        if self.notify_option is not None and any(f is not None for f in enhanced_fields):
            raise ValueError(
                "SemanticModelRefreshAssetComponent: notify_option is mutually exclusive with "
                "every enhanced-refresh field (refresh_type/commit_mode/max_parallelism/"
                "retry_count/objects/apply_refresh_policy/effective_date/request_timeout) -- "
                "Power BI's own API requires notifyOption be excluded from an enhanced-refresh "
                "request body entirely."
            )
        return self

    def _is_enhanced_refresh(self) -> bool:
        return any(
            f is not None for f in (
                self.refresh_type, self.commit_mode, self.max_parallelism, self.retry_count,
                self.objects, self.apply_refresh_policy, self.effective_date, self.request_timeout,
            )
        )

    def _resolve_ids(self, *, required: bool = True):
        """(workspace_id, dataset_id): the literal value when set, else the named env var read now.
        With required=True a missing id raises dg.Failure naming the field / variable to set."""
        resolved = []
        for field_name in ("workspace_id", "dataset_id"):
            literal = getattr(self, field_name)
            env_name = getattr(self, f"{field_name}_env_var")
            value = literal or (os.environ.get(env_name) if env_name else None) or None
            if value is None and required:
                where = f"env var {env_name!r} is not set" if env_name else f"set `{field_name}` or `{field_name}_env_var`"
                raise dg.Failure(description=f"semantic_model_refresh_asset: no {field_name} ({where}).")
            resolved.append(value)
        return resolved[0], resolved[1]

    def _refresh_body(self) -> Optional[Dict[str, Any]]:
        if self._is_enhanced_refresh():
            body: Dict[str, Any] = {}
            if self.refresh_type is not None:
                body["type"] = self.refresh_type
            if self.commit_mode is not None:
                body["commitMode"] = self.commit_mode
            if self.max_parallelism is not None:
                body["maxParallelism"] = self.max_parallelism
            if self.retry_count is not None:
                body["retryCount"] = self.retry_count
            if self.objects is not None:
                body["objects"] = self.objects
            if self.apply_refresh_policy is not None:
                body["applyRefreshPolicy"] = self.apply_refresh_policy
            if self.effective_date is not None:
                body["effectiveDate"] = self.effective_date
            if self.request_timeout is not None:
                body["timeout"] = self.request_timeout
            return body
        if self.notify_option is not None:
            return {"notifyOption": self.notify_option}
        return None

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Semantic Model Refresh Asset", editable=True)

    def _get_credential(self):
        """Lazy-imported (azure-identity may not be installed everywhere this component.py is
        loaded) -- never invoked at all when dry_run=true."""
        from azure.identity import ClientSecretCredential, DefaultAzureCredential

        tenant = os.environ.get(self.tenant_id_env_var) if self.tenant_id_env_var else None
        client = os.environ.get(self.client_id_env_var) if self.client_id_env_var else None
        secret = os.environ.get(self.client_secret_env_var) if self.client_secret_env_var else None
        if tenant and client and secret:
            return ClientSecretCredential(tenant_id=tenant, client_id=client, client_secret=secret)
        return DefaultAzureCredential()

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        self = _use_connection(self, context, {"tenant_id_env_var": "tenant_id_env_var", "client_id_env_var": "client_id_env_var", "client_secret_env_var": "secret_env_var"}, service="Microsoft Entra app")
        component = self
        kinds = set(component.kinds) if component.kinds else {"powerbi"}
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

        @dg.asset(
            key=dg.AssetKey.from_user_string(component.asset_key),
            description=component.description or f"Refresh Power BI / Fabric semantic model {component.dataset_id or component.dataset_id_env_var}",
            group_name=component.group_name,
            kinds=kinds,
            deps=deps_keys,
            owners=component.owners or None,
            tags=component.asset_tags or None,
            retry_policy=_retry_policy,
            pool=component.pool,
        )
        def _semantic_model_refresh_asset(context: dg.AssetExecutionContext):
            if _run_window_closed(
                time.time(), component.run_window, exclude_dates=component.run_window_exclude_dates,
                only_on=component.run_window_only_on, holidays=component.run_window_holidays,
                holiday_calendar=component.run_window_holiday_calendar,
            ):
                context.log.info(
                    f"run_window={component.run_window!r} run_window_only_on={component.run_window_only_on!r}: outside the "
                    f"configured window -- skipping (not failing)."
                )
                return None

            body = component._refresh_body()
            workspace_id, dataset_id = component._resolve_ids(required=not component.dry_run)
            if component.dry_run:
                context.log.info(
                    f"[DRY RUN] would refresh dataset_id={dataset_id!r} in workspace "
                    f"{workspace_id!r} with body={body}"
                )
                return dg.MaterializeResult(metadata={
                    "powerbi/dataset_id": dataset_id,
                    "powerbi/enhanced_refresh": component._is_enhanced_refresh(),
                    "status": "dry_run — not executed",
                })

            import requests

            try:
                token = component._get_credential().get_token(_POWERBI_SCOPE).token
            except Exception as e:
                raise dg.Failure(description=f"Power BI authentication failed: {e}") from e

            headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
            refresh_url = f"{_POWERBI_API_BASE}/groups/{workspace_id}/datasets/{dataset_id}/refreshes"
            resp = requests.post(refresh_url, json=body, headers=headers, timeout=60)
            if resp.status_code >= 300:
                try:
                    detail = resp.json()
                except Exception:
                    detail = resp.text[:300]
                raise dg.Failure(
                    description=f"Power BI refresh trigger failed ({resp.status_code}): {detail}",
                    metadata={"powerbi_status_code": resp.status_code},
                )

            status_url = resp.headers.get("Location")
            request_id = resp.headers.get("x-ms-request-id")
            if not status_url and request_id:
                status_url = f"{refresh_url}/{request_id}"
            context.log.info(f"Power BI refresh triggered. request_id={request_id} status_url={status_url}")

            if not component.wait_for_completion or not status_url:
                return dg.MaterializeResult(metadata={
                    "powerbi/dataset_id": dataset_id,
                    "powerbi/request_id": request_id or "",
                    "powerbi/status": "not polled" if status_url else "no status URL available",
                })

            elapsed = 0.0
            last_detail: Dict[str, Any] = {}
            while elapsed < component.max_wait_seconds:
                state_resp = requests.get(status_url, headers=headers, timeout=60)
                state_resp.raise_for_status()
                last_detail = state_resp.json()
                status = last_detail.get("status", "Unknown")
                context.log.info(f"Power BI refresh status={status} elapsed={elapsed:.0f}s")

                if status in _TERMINAL_STATUSES:
                    if status != "Completed":
                        messages = last_detail.get("messages") or []
                        message_text = "; ".join(str(m.get("message", m)) for m in messages) or last_detail.get("serviceExceptionJson") or status
                        raise dg.Failure(
                            description=f"Power BI refresh of dataset {dataset_id} ended with status={status!r}: {message_text}",
                            metadata={
                                "powerbi/status": status,
                                "powerbi/request_id": request_id or "",
                            },
                        )
                    return dg.MaterializeResult(metadata={
                        "powerbi/dataset_id": dataset_id,
                        "powerbi/request_id": request_id or "",
                        "powerbi/status": status,
                        "powerbi/start_time": last_detail.get("startTime", ""),
                        "powerbi/end_time": last_detail.get("endTime", ""),
                        "powerbi/number_of_attempts": last_detail.get("numberOfAttempts", 0),
                    })

                time.sleep(component.poll_interval_seconds)
                elapsed += component.poll_interval_seconds

            raise dg.Failure(
                description=f"Power BI refresh of dataset {dataset_id} timed out after {component.max_wait_seconds}s (last status={last_detail.get('status', 'Unknown')!r}).",
                metadata={"powerbi/request_id": request_id or ""},
            )

        return dg.Definitions(assets=[_semantic_model_refresh_asset])

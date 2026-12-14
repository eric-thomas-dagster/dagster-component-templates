"""HttpExternalAssetComponent.

Generic Dagster Component that wraps an HTTP-driven external job runner as
one or more Dagster assets. Users configure trigger / status / log endpoints
in YAML; the component runs the trigger → poll → finalize loop, surfaces
structured metadata, and honors all standard Dagster per-asset attributes.

USE THIS WHEN there is no dedicated registry component for your tool —
typical fits are internal/in-house job APIs, less-common SaaS tools,
GitHub Actions / Jenkins / CircleCI / Argo / Kestra / Azure DevOps style
runners, or for prototyping before investing in a custom SDK wrapper.

DO NOT USE for Fivetran, Airbyte, dbt Cloud, Matillion, Rivery, Precisely,
Coalesce, Databricks, Dataiku, or any other vendor with a dedicated
*_assets / *_run_asset / *_run_job component already in the registry —
those use the vendor's real SDK + metadata model and are always
preferable.

Self-contained — no shared helper modules, per the registry's distribution
model. The condition language, templating engine, HTTP client, and execution
loop are all inlined in this file.
"""
import datetime as _dt
from datetime import datetime, timezone
import importlib
import json
import os
import re
import time
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import dagster as dg
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


# ───────────────────────────────────────────────────────────────────────────
# Condition language
# ───────────────────────────────────────────────────────────────────────────

# Operators that work on the value extracted by an extractor.
OP_FIELDS = ("equals", "in_", "matches", "exists", "truthy", "gt", "lt")
# YAML uses `in:` but Pydantic reserves it; we expose `in_` and accept `in`
# via field alias.

ConditionSource = Literal["status_response", "trigger_response", "logs", "headers"]


class _ConditionExtractor(dg.Model, dg.Resolvable):
    """A condition or pure value extractor.

    Mutually-exclusive shape: exactly one of {jsonpath, regex, header, literal,
    any_of, all_of, not_}. The leaf-extractor variants (jsonpath/regex/header/
    literal) may also carry an operator (equals/in/matches/exists/truthy/gt/lt).
    """

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    source: ConditionSource = Field(
        default="status_response",
        description="Where to pull the value from.",
    )

    # Leaf extractors — pick one
    jsonpath: Optional[str] = None
    regex: Optional[str] = None
    group: Optional[int] = Field(default=None, description="Capture group for regex extractor.")
    header: Optional[str] = None
    literal: Optional[Any] = None

    # Operators
    equals: Optional[Any] = None
    in_: Optional[List[Any]] = Field(default=None, alias="in")
    matches: Optional[str] = None
    exists: Optional[bool] = None
    truthy: Optional[bool] = None
    gt: Optional[float] = None
    lt: Optional[float] = None

    # Boolean composition.
    # NOTE: typed as Any in the annotation to avoid Dagster's resolver
    # recursing infinitely on the self-reference; Pydantic still validates
    # nested entries because we coerce them to _ConditionExtractor in a
    # validator below.
    any_of: Optional[List[Any]] = None
    all_of: Optional[List[Any]] = None
    not_: Optional[Any] = Field(default=None, alias="not")

    @model_validator(mode="before")
    @classmethod
    def _coerce_nested_conditions(cls, values: Any) -> Any:
        """Recursively coerce dict entries inside any_of/all_of/not into _ConditionExtractor."""
        if not isinstance(values, dict):
            return values
        for key in ("any_of", "all_of"):
            v = values.get(key)
            if isinstance(v, list):
                values[key] = [
                    cls(**item) if isinstance(item, dict) else item for item in v
                ]
        for key in ("not_", "not"):
            v = values.get(key)
            if isinstance(v, dict):
                values[key] = cls(**v)
        return values

    @model_validator(mode="after")
    def _validate_exclusive(self) -> "_ConditionExtractor":
        leaf = sum(
            1
            for v in (self.jsonpath, self.regex, self.header, self.literal)
            if v is not None
        )
        boolean = sum(
            1 for v in (self.any_of, self.all_of, self.not_) if v is not None
        )
        # exactly one of: leaf extractor, boolean composition
        if leaf > 1:
            raise ValueError(
                "condition must specify exactly one extractor: "
                "jsonpath, regex, header, or literal — found multiple"
            )
        if boolean > 1:
            raise ValueError(
                "condition must specify exactly one boolean: any_of, all_of, "
                "or not — found multiple"
            )
        if leaf and boolean:
            raise ValueError(
                "condition cannot combine a leaf extractor with a boolean "
                "(any_of/all_of/not) — wrap the leaf in any_of/all_of with one "
                "element instead"
            )
        if leaf == 0 and boolean == 0:
            raise ValueError(
                "condition must specify exactly one of: jsonpath, regex, "
                "header, literal, any_of, all_of, not"
            )
        return self


_ConditionExtractor.model_rebuild()


# ───────────────────────────────────────────────────────────────────────────
# Condition evaluator
# ───────────────────────────────────────────────────────────────────────────

class _SourceData(BaseModel):
    """The set of sources a condition can pull from at evaluation time."""
    model_config = ConfigDict(arbitrary_types_allowed=True)
    status_response: Optional[Any] = None
    trigger_response: Optional[Any] = None
    logs: Optional[str] = None
    status_headers: Optional[Dict[str, str]] = None


_SourceData.model_rebuild()


def _jsonpath_extract(payload: Any, expr: str) -> Any:
    """Extract a JSONPath. Returns scalar for `.field` paths, list for `[*]` patterns."""
    try:
        from jsonpath_ng.ext import parse  # type: ignore
    except ImportError:
        raise ImportError(
            "jsonpath-ng required for jsonpath conditions. "
            "Install: pip install jsonpath-ng"
        )
    if payload is None:
        return None
    matches = [m.value for m in parse(expr).find(payload)]
    if not matches:
        return None
    if len(matches) == 1 and not expr.endswith("[*]") and "[*]" not in expr:
        return matches[0]
    return matches


def _extract_value(cond: _ConditionExtractor, sources: _SourceData) -> Any:
    """Pull the raw value referenced by a condition's extractor (no operator)."""
    if cond.literal is not None:
        return cond.literal

    if cond.source == "headers":
        body: Any = sources.status_headers or {}
    elif cond.source == "trigger_response":
        body = sources.trigger_response
    elif cond.source == "logs":
        body = sources.logs
    else:
        body = sources.status_response

    if cond.jsonpath:
        return _jsonpath_extract(body, cond.jsonpath)
    if cond.regex:
        if not isinstance(body, str):
            body = "" if body is None else (
                json.dumps(body) if not isinstance(body, (bytes, bytearray)) else body.decode("utf-8", errors="replace")
            )
        m = re.search(cond.regex, body)
        if not m:
            return None
        if cond.group is None:
            return m.group(0)
        try:
            return m.group(cond.group)
        except IndexError:
            return None
    if cond.header:
        if not isinstance(body, dict):
            return None
        # Headers are case-insensitive; do a case-fold lookup.
        for k, v in body.items():
            if k.lower() == cond.header.lower():
                return v
        return None
    return None


def _apply_operator(cond: _ConditionExtractor, value: Any) -> bool:
    """Apply the leaf operator (equals/in/matches/exists/truthy/gt/lt)."""
    if cond.exists is not None:
        return (value is not None) == cond.exists
    if cond.truthy is not None:
        return bool(value) == cond.truthy
    if cond.equals is not None:
        # Note: Pydantic deserializes `null` → None. So `equals: null` → None.
        return value == cond.equals
    if cond.in_ is not None:
        return value in cond.in_
    if cond.matches is not None:
        if value is None:
            return False
        return re.search(cond.matches, str(value)) is not None
    if cond.gt is not None:
        try:
            return float(value) > cond.gt
        except (TypeError, ValueError):
            return False
    if cond.lt is not None:
        try:
            return float(value) < cond.lt
        except (TypeError, ValueError):
            return False
    # No operator: fall back to truthy-evaluation (useful for `exists`-like checks).
    return value is not None and value is not False and value != "" and value != []


def evaluate_condition(cond: _ConditionExtractor, sources: _SourceData) -> bool:
    """Evaluate a condition (with composition) against the source data."""
    if cond.any_of:
        return any(evaluate_condition(c, sources) for c in cond.any_of)
    if cond.all_of:
        return all(evaluate_condition(c, sources) for c in cond.all_of)
    if cond.not_:
        return not evaluate_condition(cond.not_, sources)
    value = _extract_value(cond, sources)
    return _apply_operator(cond, value)


def extract_value(cond: _ConditionExtractor, sources: _SourceData) -> Any:
    """Return just the extracted value (for `metadata` / `run_id` / log patterns)."""
    return _extract_value(cond, sources)


# ───────────────────────────────────────────────────────────────────────────
# Templating
# ───────────────────────────────────────────────────────────────────────────

class HttpTriggerContext(BaseModel):
    """Passed to `from_python:` escape-hatch functions."""
    model_config = ConfigDict(arbitrary_types_allowed=True, extra="allow")
    asset_key: str
    partition_key: Optional[str] = None
    run_id: str
    deps: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    resources: Any = None
    http_client: Any = None
    logger: Any = None


def _build_template_context(
    asset_key: str,
    partition_key: Optional[str],
    run_id: str,
    deps_meta: Dict[str, Dict[str, Any]],
    secrets: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    """Build the Jinja context dict."""
    return {
        "partition_key": partition_key,
        "run_id": run_id,
        "asset_key": asset_key,
        "now": lambda: _dt.datetime.now(_dt.timezone.utc).isoformat(),
        "env": dict(os.environ),
        "secrets": secrets or {},
        "deps": deps_meta,
    }


def _render_string(template_str: str, ctx: Dict[str, Any]) -> str:
    """Render a single string with Jinja."""
    try:
        from jinja2 import Environment, StrictUndefined
    except ImportError:
        raise ImportError("jinja2 required: pip install jinja2")
    env = Environment(undefined=StrictUndefined, autoescape=False)
    return env.from_string(template_str).render(**ctx)


def _render_value(value: Any, ctx: Dict[str, Any]) -> Any:
    """Recursively render Jinja in any string within a dict / list / scalar."""
    if isinstance(value, str):
        return _render_string(value, ctx)
    if isinstance(value, list):
        return [_render_value(v, ctx) for v in value]
    if isinstance(value, dict):
        # `from_python` escape hatch — resolve at call site, not here.
        if "from_python" in value and len(value) == 1:
            return value
        return {k: _render_value(v, ctx) for k, v in value.items()}
    return value


def _resolve_from_python(spec: Dict[str, Any], trigger_ctx: HttpTriggerContext) -> Any:
    """Resolve a `from_python: <module:function>` escape hatch."""
    path = spec["from_python"]
    if ":" not in path:
        raise ValueError(
            f"from_python must be 'module.path:function_name', got: {path!r}"
        )
    module_path, fn_name = path.rsplit(":", 1)
    try:
        mod = importlib.import_module(module_path)
    except ImportError as e:
        raise ImportError(f"could not import {module_path!r} for from_python: {e}")
    fn = getattr(mod, fn_name, None)
    if fn is None or not callable(fn):
        raise AttributeError(
            f"{module_path}.{fn_name} not found or not callable"
        )
    return fn(trigger_ctx)


def _render_body(
    body: Union[str, dict, list, None],
    ctx: Dict[str, Any],
    trigger_ctx: HttpTriggerContext,
) -> Tuple[Optional[bytes], Optional[Any], Optional[str]]:
    """
    Render the body field. Returns (body_bytes, body_json, content_type).

    - String → rendered as-is, sent verbatim, content-type left to caller.
    - dict / list → rendered (strings templated), then JSON-serialized.
    - None → no body.
    """
    if body is None:
        return None, None, None
    if isinstance(body, dict) and "from_python" in body and len(body) == 1:
        resolved = _resolve_from_python(body, trigger_ctx)
        if isinstance(resolved, str):
            return resolved.encode("utf-8"), None, None
        return None, resolved, "application/json"
    if isinstance(body, str):
        rendered = _render_string(body, ctx)
        # Try to detect JSON for content-type inference; otherwise let caller decide.
        s = rendered.strip()
        if (s.startswith("{") and s.endswith("}")) or (s.startswith("[") and s.endswith("]")):
            return rendered.encode("utf-8"), None, "application/json"
        return rendered.encode("utf-8"), None, None
    rendered = _render_value(body, ctx)
    return None, rendered, "application/json"


# ───────────────────────────────────────────────────────────────────────────
# Auth resources — protocol + 3 built-ins
# ───────────────────────────────────────────────────────────────────────────

class HttpAuthResource(dg.ConfigurableResource):
    """Base class for auth resources used by HttpExternalAssetComponent.

    Subclasses implement `apply_auth(headers: dict, params: dict) -> tuple` and
    return updated headers + params dictionaries. Use this base for custom
    auth (HMAC signing, OAuth refresh, etc.) without forking the component.
    """

    def apply_auth(self, headers: Dict[str, str], params: Dict[str, Any]) -> Tuple[Dict[str, str], Dict[str, Any]]:
        """Default no-op. Subclasses override."""
        return headers, params


class BearerTokenAuth(HttpAuthResource):
    """Authorization: Bearer <token>."""
    token: str = Field(description="Bearer token. Use Dagster EnvVar() for secrets.")

    def apply_auth(self, headers: Dict[str, str], params: Dict[str, Any]) -> Tuple[Dict[str, str], Dict[str, Any]]:
        return ({**headers, "Authorization": f"Bearer {self.token}"}, params)


class BasicAuth(HttpAuthResource):
    """HTTP Basic auth via Authorization header."""
    username: str = Field(description="Username.")
    password: str = Field(description="Password. Use Dagster EnvVar() for secrets.")

    def apply_auth(self, headers: Dict[str, str], params: Dict[str, Any]) -> Tuple[Dict[str, str], Dict[str, Any]]:
        import base64
        token = base64.b64encode(f"{self.username}:{self.password}".encode()).decode()
        return ({**headers, "Authorization": f"Basic {token}"}, params)


class HeaderAuth(HttpAuthResource):
    """Custom-header auth (e.g. `X-API-Key: ...`)."""
    header_name: str = Field(description="Header name, e.g. 'X-API-Key'.")
    header_value: str = Field(description="Header value. Use Dagster EnvVar() for secrets.")

    def apply_auth(self, headers: Dict[str, str], params: Dict[str, Any]) -> Tuple[Dict[str, str], Dict[str, Any]]:
        return ({**headers, self.header_name: self.header_value}, params)


# ───────────────────────────────────────────────────────────────────────────
# HTTP client wrapper
# ───────────────────────────────────────────────────────────────────────────

def _http_request(
    method: str,
    url: str,
    *,
    headers: Optional[Dict[str, str]] = None,
    params: Optional[Dict[str, Any]] = None,
    body_bytes: Optional[bytes] = None,
    body_json: Optional[Any] = None,
    body_content_type: Optional[str] = None,
    timeout_seconds: float = 30.0,
    max_attempts: int = 3,
    backoff_initial: float = 1.0,
    backoff_factor: float = 2.0,
    logger: Any = None,
) -> Any:
    """Execute one HTTP request with retry on 5xx + connection errors.

    Returns the httpx.Response. Caller handles parsing the body.
    """
    try:
        import httpx
    except ImportError:
        raise ImportError("httpx required: pip install httpx")

    headers = dict(headers or {})
    if body_content_type and "Content-Type" not in headers and "content-type" not in {k.lower() for k in headers}:
        headers["Content-Type"] = body_content_type

    request_kwargs: Dict[str, Any] = {
        "method": method,
        "url": url,
        "headers": headers,
        "params": params,
        "timeout": timeout_seconds,
    }
    if body_bytes is not None:
        request_kwargs["content"] = body_bytes
    elif body_json is not None:
        request_kwargs["json"] = body_json

    attempt = 0
    delay = backoff_initial
    while True:
        attempt += 1
        try:
            with httpx.Client() as client:
                resp = client.request(**request_kwargs)
            # Retry on 5xx, respect Retry-After
            if resp.status_code >= 500 and attempt < max_attempts:
                ra = resp.headers.get("Retry-After")
                wait = float(ra) if ra and ra.replace(".", "").isdigit() else delay
                if logger:
                    logger.warning(f"{method} {url} → {resp.status_code}, retrying in {wait}s (attempt {attempt}/{max_attempts})")
                time.sleep(wait)
                delay *= backoff_factor
                continue
            return resp
        except httpx.RequestError as e:
            if attempt < max_attempts:
                if logger:
                    logger.warning(f"{method} {url} connection error: {e}, retrying in {delay}s")
                time.sleep(delay)
                delay *= backoff_factor
                continue
            raise


# ───────────────────────────────────────────────────────────────────────────
# Pydantic config models
# ───────────────────────────────────────────────────────────────────────────

class _RetryPolicySpec(dg.Model, dg.Resolvable):
    model_config = ConfigDict(extra="forbid")
    max_retries: int = Field(default=0)
    delay: Optional[float] = Field(default=None, description="Delay seconds between retries.")
    backoff: Optional[Literal["fixed", "linear", "exponential"]] = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry, Airflow's own "
            "BashOperator default), 'linear', or 'exponential'. null/None is treated the same "
            "as 'fixed'."
        ),
    )
    jitter: Optional[Literal["full", "plus_minus"]] = Field(default=None)


class _LogPattern(dg.Model, dg.Resolvable):
    model_config = ConfigDict(extra="forbid")
    name: str
    regex: str
    group: Optional[int] = None
    cast: Optional[Literal["int", "float", "str", "bool"]] = None
    mode: Literal["first_match", "count", "exists"] = "first_match"


class _TriggerSpec(dg.Model, dg.Resolvable):
    model_config = ConfigDict(extra="forbid")
    method: Literal["GET", "POST", "PUT", "PATCH", "DELETE"] = "POST"
    path: str = Field(description="Path appended to base_url. Supports Jinja templating.")
    path_params: Dict[str, Any] = Field(default_factory=dict)
    query_params: Dict[str, Any] = Field(default_factory=dict)
    headers: Dict[str, Any] = Field(default_factory=dict)
    body: Union[str, Dict[str, Any], List[Any], None] = None
    run_id: Optional[_ConditionExtractor] = Field(
        default=None,
        description="Extractor that pulls the external run-id out of the trigger response.",
    )


class _StatusSpec(dg.Model, dg.Resolvable):
    model_config = ConfigDict(extra="forbid")
    method: Literal["GET", "POST"] = "GET"
    path: str = Field(description="Status URL path. Supports Jinja templating; {run_id} is auto-substituted.")
    path_params: Dict[str, Any] = Field(default_factory=dict)
    query_params: Dict[str, Any] = Field(default_factory=dict)
    headers: Dict[str, Any] = Field(default_factory=dict)
    poll_interval_seconds: float = 15.0
    timeout_seconds: float = 3600.0
    is_terminal: _ConditionExtractor
    is_success: Optional[_ConditionExtractor] = None
    metadata: Dict[str, _ConditionExtractor] = Field(default_factory=dict)


class _LogsSpec(dg.Model, dg.Resolvable):
    model_config = ConfigDict(extra="forbid")
    method: Literal["GET"] = "GET"
    path: str
    path_params: Dict[str, Any] = Field(default_factory=dict)
    query_params: Dict[str, Any] = Field(default_factory=dict)
    headers: Dict[str, Any] = Field(default_factory=dict)
    next_cursor: Optional[_ConditionExtractor] = None
    max_total_bytes: int = Field(default=10 * 1024 * 1024, description="Cap total log fetch size.")
    patterns: List[_LogPattern] = Field(default_factory=list)
    failure_patterns: List[str] = Field(default_factory=list)


class _AssetSpec(dg.Model, dg.Resolvable):
    """Per-asset config block (one entry under `assets:`).

    Standard Dagster per-asset attributes are exposed at the top level; the
    HTTP-specific sub-blocks live under trigger / status / logs.
    """

    model_config = ConfigDict(extra="forbid")

    # Standard per-asset attributes — match Dagster's AssetSpec API.
    key: str = Field(description="Dagster asset key (e.g. 'fivetran/orders_sync').")
    description: Optional[str] = None
    group_name: Optional[str] = None
    kinds: Optional[List[str]] = None
    tags: Optional[Dict[str, str]] = None
    metadata: Optional[Dict[str, Any]] = None
    owners: Optional[List[str]] = None
    deps: Optional[List[str]] = None
    automation_condition: Optional[str] = Field(
        default=None,
        description="Dagster automation_condition factory call, e.g. \"on_cron('0 2 * * *')\".",
    )
    retry_policy: Optional[_RetryPolicySpec] = None
    code_version: Optional[str] = None

    # Partitions — canonical shape used across the registry (see FIELD_CONVENTIONS).
    partition_type: Optional[str] = None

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
    partition_start: Optional[str] = None
    partition_values: Optional[str] = None
    dynamic_partition_name: Optional[str] = None
    partition_dimensions: Optional[List[Dict[str, Any]]] = None

    pool: Optional[str] = Field(
        default=None,
        description="Dagster concurrency pool for this asset; overrides the component-level pool.",
    )

    # Run window (per asset) -- same fields as shell_command_asset
    run_window: Optional[str] = Field(
        default=None,
        description=(
            "'HH:MM-HH:MM tz [day,day,...]' (e.g. '09:00-17:00 America/New_York "
            "mon,tue,wed,thu,fri'). Outside this window, the asset SKIPS cleanly instead of "
            "running or failing -- no request is sent, and real downstream dependents "
            "skip too (not fail; see on_window_closed). Checked once per materialization of this "
            "asset, before dry_run or the trigger call. A malformed spec fails open (never blocks). Unset (default): "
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

    # HTTP-specific
    trigger: _TriggerSpec
    status: Optional[_StatusSpec] = Field(
        default=None,
        description=(
            "Status-poll spec. Omit for a synchronous call: the trigger response IS the "
            "result (HTTP < 400 = success; trigger.run_id is then optional)."
        ),
    )
    logs: Optional[_LogsSpec] = None

    @model_validator(mode="after")
    def _validate_run_window(self) -> "_AssetSpec":
        _assert_valid_run_window_calendar(
            self.run_window_exclude_dates, self.run_window_only_on,
            self.run_window_holidays, self.run_window_holiday_calendar,
        )
        return self

    @model_validator(mode="after")
    def _logs_need_status(self) -> "_AssetSpec":
        if self.logs is not None and self.status is None:
            raise ValueError(
                f"asset {self.key!r}: logs needs a status block (logs are fetched for a polled "
                "external run); a synchronous call (no status) has no run to fetch logs for."
            )
        return self


# ───────────────────────────────────────────────────────────────────────────
# Partition helper (canonical shape, copied from external_*_asset)
# ───────────────────────────────────────────────────────────────────────────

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
            f"partition_type={partition_type!r} requires partition_start (ISO date)."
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
            raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values.")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start.")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")


# ───────────────────────────────────────────────────────────────────────────
# Helper: build retry policy from spec
# ───────────────────────────────────────────────────────────────────────────

def _build_retry_policy(spec: Optional[_RetryPolicySpec]):
    if spec is None or spec.max_retries <= 0:
        return None
    from dagster import Backoff, Jitter, RetryPolicy
    _backoff_name = (spec.backoff or "fixed").lower()
    # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
    # calculate_delay(): backoff=None returns the constant base_delay on every
    # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
    # Backoff[...] raised a real KeyError before this fix).
    backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
    jitter_map = {"full": Jitter.FULL, "plus_minus": Jitter.PLUS_MINUS}
    return RetryPolicy(
        max_retries=spec.max_retries,
        delay=spec.delay,
        backoff=backoff,
        jitter=jitter_map.get(spec.jitter) if spec.jitter else None,
    )


# ───────────────────────────────────────────────────────────────────────────
# Helper: load upstream materialization metadata for templating context
# ───────────────────────────────────────────────────────────────────────────

def _load_deps_metadata(context: dg.AssetExecutionContext, deps_keys: List[str]) -> Dict[str, Dict[str, Any]]:
    """For each dep, fetch the latest materialization metadata dict + run_id."""
    out: Dict[str, Dict[str, Any]] = {}
    for key in deps_keys:
        ak = dg.AssetKey.from_user_string(key)
        try:
            event = context.instance.get_latest_materialization_event(ak)
        except Exception:
            event = None
        if not event or not event.asset_materialization:
            out[key] = {"metadata": {}, "run_id": None}
            continue
        md = event.asset_materialization.metadata or {}
        # Unwrap MetadataValue objects to their underlying value where possible.
        unwrapped = {}
        for k, v in md.items():
            unwrapped[k] = getattr(v, "value", None) or getattr(v, "text", None) or v
        out[key] = {"metadata": unwrapped, "run_id": event.run_id}
    return out


# ───────────────────────────────────────────────────────────────────────────
# Trigger / poll / log execution loop
# ───────────────────────────────────────────────────────────────────────────

_RUN_TAG_PREFIX = "http_external/run_id"


def _execute_asset(
    asset_spec: _AssetSpec,
    base_url: str,
    auth: Optional[HttpAuthResource],
    context: dg.AssetExecutionContext,
    dry_run: bool = False,
) -> dg.MaterializeResult:
    """Run the trigger → poll → log loop for one asset materialization."""
    log = context.log
    asset_key_str = "/".join(context.asset_key.path)
    partition_key = context.partition_key if context.has_partition_key else None
    deps_meta = _load_deps_metadata(context, asset_spec.deps or [])
    template_ctx = _build_template_context(
        asset_key=asset_key_str,
        partition_key=partition_key,
        run_id=context.run_id or "",
        deps_meta=deps_meta,
    )
    trigger_ctx = HttpTriggerContext(
        asset_key=asset_key_str,
        partition_key=partition_key,
        run_id=context.run_id or "",
        deps=deps_meta,
        resources=getattr(context, "resources", None),
        logger=log,
    )

    # ── Idempotency: check for existing run-id stored as a Dagster run tag ──
    synchronous = asset_spec.status is None
    tag_key = f"{_RUN_TAG_PREFIX}/{asset_key_str}"
    prior_run_id: Optional[str] = None
    if not synchronous and not dry_run:
        try:
            run = context.instance.get_run_by_id(context.run_id) if context.run_id else None
            if run and run.tags:
                prior_run_id = run.tags.get(tag_key)
        except Exception:
            prior_run_id = None

    started_at = time.monotonic()
    poll_count = 0
    trigger_response_data: Any = None

    if prior_run_id:
        log.info(f"resuming poll for prior external run_id={prior_run_id} (idempotent retry)")
        external_run_id = prior_run_id
    else:
        # ── Trigger ──
        trigger_path = _render_string(asset_spec.trigger.path, template_ctx)
        trigger_path_params = _render_value(asset_spec.trigger.path_params, template_ctx)
        # Substitute path params into the path itself if it has placeholders.
        for k, v in (trigger_path_params or {}).items():
            trigger_path = trigger_path.replace("{" + k + "}", str(v))
        trigger_url = base_url.rstrip("/") + (
            trigger_path if trigger_path.startswith("/") else "/" + trigger_path
        )
        trigger_query = _render_value(asset_spec.trigger.query_params, template_ctx)
        trigger_headers = _render_value(asset_spec.trigger.headers, template_ctx)
        body_bytes, body_json, body_ct = _render_body(asset_spec.trigger.body, template_ctx, trigger_ctx)

        if dry_run:
            # Plan only: render the request, send nothing, touch no auth resource.
            log.info(f"dry_run: would {asset_spec.trigger.method} {trigger_url} (no HTTP call made)")
            dry_meta: Dict[str, Any] = {
                "dry_run": True,
                "trigger_method": asset_spec.trigger.method,
                "trigger_url": trigger_url,
                "synchronous": synchronous,
            }
            if trigger_query:
                dry_meta["trigger_query"] = dg.MetadataValue.json(trigger_query)
            if body_bytes is not None:
                dry_meta["trigger_body_preview"] = body_bytes[:2000].decode("utf-8", "replace")
            elif body_json is not None:
                dry_meta["trigger_body_preview"] = dg.MetadataValue.json(body_json)
            return dg.MaterializeResult(metadata=dry_meta)

        if auth:
            trigger_headers, trigger_query = auth.apply_auth(trigger_headers or {}, trigger_query or {})

        log.info(f"trigger {asset_spec.trigger.method} {trigger_url}")
        resp = _http_request(
            method=asset_spec.trigger.method,
            url=trigger_url,
            headers=trigger_headers,
            params=trigger_query,
            body_bytes=body_bytes,
            body_json=body_json,
            body_content_type=body_ct,
            logger=log,
        )
        if resp.status_code >= 400:
            raise RuntimeError(
                f"trigger returned HTTP {resp.status_code}: {resp.text[:500]}"
            )
        try:
            trigger_response_data = resp.json()
        except Exception:
            trigger_response_data = resp.text

        if synchronous:
            return _synchronous_result(asset_spec, resp, trigger_response_data, started_at)

        # ── Extract run-id ──
        if asset_spec.trigger.run_id is None:
            raise ValueError(
                f"asset {asset_key_str!r} trigger.run_id extractor is required — "
                "the component needs to know the external run identifier to poll."
            )
        # The trigger.run_id extractor always operates on the trigger response —
        # status/logs aren't available yet. Force the source to override any
        # default the user may have inherited from `source: status_response`.
        run_id_extractor = asset_spec.trigger.run_id.model_copy(
            update={"source": "trigger_response"}
        )
        external_run_id = extract_value(
            run_id_extractor,
            _SourceData(trigger_response=trigger_response_data),
        )
        if external_run_id is None:
            raise RuntimeError(
                f"trigger.run_id extractor returned None on response: {str(trigger_response_data)[:500]}"
            )
        external_run_id = str(external_run_id)

        # Tag the run for retry idempotency.
        try:
            context.instance.add_run_tags(context.run_id, {tag_key: external_run_id})
        except Exception:
            pass

        log.info(f"external run started: {external_run_id}")

    # ── Poll status ──
    status_template_ctx = {**template_ctx, "run_id": external_run_id}
    status_resp_body: Any = None
    status_headers_dict: Dict[str, str] = {}
    is_success_result: Optional[bool] = None
    while True:
        if time.monotonic() - started_at > asset_spec.status.timeout_seconds:
            raise TimeoutError(
                f"external run {external_run_id} did not reach a terminal status "
                f"within {asset_spec.status.timeout_seconds}s. "
                f"Last response: {str(status_resp_body)[:500]}"
            )

        status_path = _render_string(asset_spec.status.path, status_template_ctx)
        # Substitute {run_id} and any other path_params placeholders.
        status_path_params = _render_value(asset_spec.status.path_params, status_template_ctx)
        all_path_params = {"run_id": external_run_id, **(status_path_params or {})}
        for k, v in all_path_params.items():
            status_path = status_path.replace("{" + k + "}", str(v))

        status_url = base_url.rstrip("/") + (
            status_path if status_path.startswith("/") else "/" + status_path
        )
        status_query = _render_value(asset_spec.status.query_params, status_template_ctx)
        status_headers_in = _render_value(asset_spec.status.headers, status_template_ctx) or {}
        if auth:
            status_headers_in, status_query = auth.apply_auth(status_headers_in, status_query or {})

        try:
            resp = _http_request(
                method=asset_spec.status.method,
                url=status_url,
                headers=status_headers_in,
                params=status_query,
                logger=log,
            )
            poll_count += 1
            status_resp_body = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else resp.text
            status_headers_dict = dict(resp.headers)
        except Exception as e:
            log.warning(f"status poll error (non-terminal): {e}")
            time.sleep(asset_spec.status.poll_interval_seconds)
            continue

        sources = _SourceData(
            status_response=status_resp_body,
            trigger_response=trigger_response_data,
            status_headers=status_headers_dict,
        )

        if not evaluate_condition(asset_spec.status.is_terminal, sources):
            time.sleep(asset_spec.status.poll_interval_seconds)
            continue

        # Terminal — compute success.
        if asset_spec.status.is_success is not None:
            is_success_result = evaluate_condition(asset_spec.status.is_success, sources)
        else:
            # Default heuristic — terminal AND status is not in {failed, cancelled, error}.
            v = None
            try:
                if isinstance(status_resp_body, dict):
                    v = status_resp_body.get("status") or status_resp_body.get("state")
            except Exception:
                v = None
            is_success_result = (
                v is None or str(v).lower() not in {"failed", "cancelled", "error", "errored"}
            )
            log.warning(
                "no is_success condition configured — using fallback heuristic. "
                "Add an explicit is_success for clearer behavior."
            )
        break

    # ── Logs ──
    log_pattern_results: Dict[str, Any] = {}
    if asset_spec.logs:
        full_logs = _fetch_logs(
            asset_spec.logs,
            base_url,
            auth,
            external_run_id,
            template_ctx,
            log,
        )
        # Failure-pattern override
        for fp in asset_spec.logs.failure_patterns:
            if re.search(fp, full_logs):
                if is_success_result is True:
                    log.warning(
                        f"failure pattern {fp!r} matched in logs — overriding success → failure"
                    )
                is_success_result = False
                break
        # Pattern extraction
        for pat in asset_spec.logs.patterns:
            log_pattern_results[pat.name] = _evaluate_log_pattern(pat, full_logs)

    if not is_success_result:
        raise RuntimeError(
            f"external run {external_run_id} terminal-state was not success. "
            f"Last status response: {str(status_resp_body)[:500]}"
        )

    # ── Build MaterializeResult ──
    duration = time.monotonic() - started_at
    metadata: Dict[str, Any] = {
        "external_run_id": external_run_id,
        "duration_seconds": dg.MetadataValue.float(duration),
        "poll_count": dg.MetadataValue.int(poll_count),
    }
    sources_for_metadata = _SourceData(
        status_response=status_resp_body,
        trigger_response=trigger_response_data,
        status_headers=status_headers_dict,
    )
    for name, ext in asset_spec.status.metadata.items():
        v = extract_value(ext, sources_for_metadata)
        metadata[name] = _to_metadata_value(name, v)
    for name, v in log_pattern_results.items():
        metadata[name] = _to_metadata_value(name, v)
    if asset_spec.metadata:
        for k, v in asset_spec.metadata.items():
            metadata.setdefault(k, _to_metadata_value(k, v))

    return dg.MaterializeResult(metadata=metadata)


def _synchronous_result(
    asset_spec: _AssetSpec, resp: Any, trigger_response_data: Any, started_at: float,
) -> dg.MaterializeResult:
    """A trigger with no status block: the trigger's own response is the result (any
    status >= 400 has already raised)."""
    metadata: Dict[str, Any] = {
        "http_status_code": dg.MetadataValue.int(int(resp.status_code)),
        "duration_seconds": dg.MetadataValue.float(time.monotonic() - started_at),
    }
    if asset_spec.trigger.run_id is not None:
        run_id_extractor = asset_spec.trigger.run_id.model_copy(update={"source": "trigger_response"})
        rid = extract_value(run_id_extractor, _SourceData(trigger_response=trigger_response_data))
        if rid is not None:
            metadata["external_run_id"] = str(rid)
    if isinstance(trigger_response_data, (dict, list)):
        metadata["response_preview"] = dg.MetadataValue.json(trigger_response_data)
    elif trigger_response_data:
        metadata["response_preview"] = str(trigger_response_data)[:2000]
    if asset_spec.metadata:
        for k, v in asset_spec.metadata.items():
            metadata.setdefault(k, _to_metadata_value(k, v))
    return dg.MaterializeResult(metadata=metadata)


def _to_metadata_value(name: str, v: Any):
    """Best-effort coercion of an extracted value to a Dagster MetadataValue."""
    if v is None:
        return dg.MetadataValue.text("")
    if isinstance(v, bool):
        return dg.MetadataValue.bool(v)
    if isinstance(v, int):
        return dg.MetadataValue.int(v)
    if isinstance(v, float):
        return dg.MetadataValue.float(v)
    if isinstance(v, str):
        if v.startswith(("http://", "https://")) or "url" in name.lower():
            return dg.MetadataValue.url(v)
        return dg.MetadataValue.text(v)
    try:
        return dg.MetadataValue.json(v)
    except Exception:
        return dg.MetadataValue.text(str(v))


def _evaluate_log_pattern(pat: _LogPattern, full_logs: str) -> Any:
    """Apply a log pattern according to its mode + cast."""
    if pat.mode == "exists":
        return bool(re.search(pat.regex, full_logs))
    if pat.mode == "count":
        return len(re.findall(pat.regex, full_logs))
    # first_match
    m = re.search(pat.regex, full_logs)
    if not m:
        return None
    val = m.group(pat.group) if pat.group is not None else m.group(0)
    if pat.cast == "int":
        try:
            return int(val)
        except (TypeError, ValueError):
            return None
    if pat.cast == "float":
        try:
            return float(val)
        except (TypeError, ValueError):
            return None
    if pat.cast == "bool":
        return str(val).lower() in {"true", "1", "yes"}
    return val


def _fetch_logs(
    logs_spec: _LogsSpec,
    base_url: str,
    auth: Optional[HttpAuthResource],
    external_run_id: str,
    template_ctx: Dict[str, Any],
    logger: Any,
) -> str:
    """Fetch log body, handling pagination via next_cursor and the byte cap."""
    accumulated = []
    total_bytes = 0
    cursor: Optional[str] = None
    ctx = {**template_ctx, "run_id": external_run_id}
    for _ in range(100):  # hard cap on pagination iterations
        path = _render_string(logs_spec.path, ctx).replace("{run_id}", external_run_id)
        path_params = _render_value(logs_spec.path_params, ctx)
        for k, v in (path_params or {}).items():
            path = path.replace("{" + k + "}", str(v))
        url = base_url.rstrip("/") + (path if path.startswith("/") else "/" + path)
        params = _render_value(logs_spec.query_params, ctx) or {}
        if cursor:
            params["cursor"] = cursor
        headers = _render_value(logs_spec.headers, ctx) or {}
        if auth:
            headers, params = auth.apply_auth(headers, params)
        resp = _http_request(method="GET", url=url, headers=headers, params=params, logger=logger)
        body = resp.text or ""
        accumulated.append(body)
        total_bytes += len(body)
        if total_bytes >= logs_spec.max_total_bytes:
            logger.warning(f"log fetch hit {logs_spec.max_total_bytes} byte cap; truncating")
            break
        if logs_spec.next_cursor is None:
            break
        cursor = extract_value(
            logs_spec.next_cursor,
            _SourceData(status_headers=dict(resp.headers), status_response=body),
        )
        if not cursor:
            break
    return "\n".join(accumulated)[: logs_spec.max_total_bytes]


# ───────────────────────────────────────────────────────────────────────────
# Component class
# ───────────────────────────────────────────────────────────────────────────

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


class HttpExternalAssetComponent(dg.Component, dg.Model, dg.Resolvable):
    """Wrap any HTTP-driven external job runner as one or more Dagster assets.

    Same shape as community wrappers like fivetran_assets / airbyte_assets, but
    declarative — a single component config defines N assets, each with its own
    trigger / status / logs spec. Use this for ELT tools, internal job APIs,
    GitHub Actions, Jenkins, dbt Cloud, anything with a 'trigger / poll /
    fetch logs' shape.

    See README.md for the condition language, templating context, and design
    decisions.
    """

    base_url: str = Field(description="Base URL prepended to every endpoint path. Supports Jinja templating.")
    auth_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Resource key of an HttpAuthResource subclass (BearerTokenAuth, "
            "BasicAuth, HeaderAuth, or a custom subclass). Resource must be "
            "wired in your Definitions resources dict."
        ),
    )
    assets: List[_AssetSpec] = Field(
        description="One or more asset specs. Each emits a Dagster asset.",
    )
    pool: Optional[str] = Field(
        default=None,
        description=(
            "Dagster's native named concurrency pool applied to every asset (an asset's own "
            "pool wins). The slot count is configured at the deployment level (dagster.yaml "
            "concurrency: pools:, or the Dagster+ UI), not here."
        ),
    )
    dry_run: bool = Field(
        default=False,
        description=(
            "Plan only: render each trigger request (method, URL, query, body) into "
            "materialization metadata and send nothing -- no HTTP call, no auth resource used."
        ),
    )

    @field_validator("assets")
    @classmethod
    def _at_least_one(cls, v: List[_AssetSpec]) -> List[_AssetSpec]:
        if not v:
            raise ValueError("HttpExternalAssetComponent.assets must contain at least one asset")
        return v

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Http External Asset', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        assets_defs = []
        for spec in self.assets:
            assets_defs.append(self._build_one_asset(spec))
        return dg.Definitions(assets=assets_defs)

    def _build_one_asset(self, spec: _AssetSpec):
        partitions_def = _build_partitions_def(
            spec.partition_type,
            spec.partition_start,
            spec.partition_values,
            spec.dynamic_partition_name,
            spec.partition_dimensions,
        
    cron_schedule=spec.partition_cron_schedule,
    cron_fmt=spec.partition_cron_fmt or "%Y-%m-%d", end_offset=spec.partition_end_offset, timezone=spec.partition_timezone,
)
        retry_policy = _build_retry_policy(spec.retry_policy)
        deps_keys = [dg.AssetKey.from_user_string(k) for k in (spec.deps or [])]

        # automation_condition is a string like "on_cron('0 2 * * *')"; eval'd
        # at component-load time. Keep it small and side-effect-free.
        automation_condition = None
        if spec.automation_condition:
            from dagster import AutomationCondition  # noqa: F401  (used in eval)
            try:
                automation_condition = eval(  # noqa: S307 — config-driven by the project owner
                    spec.automation_condition,
                    {"__builtins__": {}},
                    {"AutomationCondition": AutomationCondition, **_automation_condition_helpers()},
                )
            except Exception as e:
                raise ValueError(
                    f"asset {spec.key!r} automation_condition failed to evaluate: "
                    f"{spec.automation_condition!r} → {e}"
                )

        kinds_set = set(spec.kinds or ["http"])

        base_url_local = self.base_url
        auth_resource_key_local = self.auth_resource_key
        spec_local = spec
        dry_run_local = self.dry_run
        _has_run_window = bool(spec.run_window or spec.run_window_only_on)

        @dg.asset(
            key=dg.AssetKey.from_user_string(spec.key),
            description=spec.description,
            group_name=spec.group_name,
            kinds=kinds_set,
            tags=spec.tags or None,
            metadata=spec.metadata or None,
            owners=spec.owners or None,
            deps=deps_keys or None,
            automation_condition=automation_condition,
            retry_policy=retry_policy,
            partitions_def=partitions_def,
            code_version=spec.code_version,
            required_resource_keys={auth_resource_key_local} if auth_resource_key_local else set(),
            pool=spec.pool or self.pool,
            # Only with a window configured: lets on_window_closed='skip_downstream' skip (no
            # materialization, downstream skips). Unset -> required output, as before.
            output_required=not _has_run_window,
        )
        def _http_asset(context):
            if _run_window_closed(
                time.time(), spec_local.run_window, exclude_dates=spec_local.run_window_exclude_dates,
                only_on=spec_local.run_window_only_on, holidays=spec_local.run_window_holidays,
                holiday_calendar=spec_local.run_window_holiday_calendar,
            ):
                context.log.info(
                    f"run_window={spec_local.run_window!r} run_window_only_on={spec_local.run_window_only_on!r}: outside the "
                    f"configured window -- skipping (not failing), no request is sent."
                )
                if spec_local.on_window_closed == "continue":
                    context.log.info("on_window_closed='continue': materializing with no request sent, so downstream assets run.")
                    yield dg.MaterializeResult(metadata=_window_closed_metadata(spec_local.run_window, spec_local.run_window_only_on))
                return  # skip_downstream: no output -> not materialized, downstream skips
            yield _call(context)

        def _call(context) -> dg.MaterializeResult:
            auth = (
                getattr(context.resources, auth_resource_key_local)
                if auth_resource_key_local
                else None
            )
            base_url_rendered = _render_string(
                base_url_local,
                _build_template_context(
                    asset_key="/".join(context.asset_key.path),
                    partition_key=context.partition_key if context.has_partition_key else None,
                    run_id=context.run_id or "",
                    deps_meta={},
                ),
            )
            return _execute_asset(spec_local, base_url_rendered, auth, context, dry_run=dry_run_local)

        return _http_asset


def _automation_condition_helpers() -> Dict[str, Any]:
    """Helpers exposed to the automation_condition eval context."""
    from dagster import AutomationCondition

    def on_cron(expr: str):
        return AutomationCondition.on_cron(expr)

    def eager():
        return AutomationCondition.eager()

    def any_downstream_conditions():
        return AutomationCondition.any_downstream_conditions()

    return {
        "on_cron": on_cron,
        "eager": eager,
        "any_downstream_conditions": any_downstream_conditions,
    }

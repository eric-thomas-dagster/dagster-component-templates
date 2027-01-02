"""PerRowHttpFetcher.

For each row in an input DataFrame, fetch the URL in `url_column` via HTTP
and append the response. (which
also does per-row HTTP).

Adds three output columns:
  - `<output_prefix>_body` (str)        — response text
  - `<output_prefix>_status` (int)      — HTTP status code (-1 on error)
  - `<output_prefix>_json` (dict | None) — parsed JSON when content-type looks like JSON, else None

When `response_json_path` is set, a fourth `<output_prefix>_value` column
holds the extracted value from that dotted path into the parsed JSON.

Concurrent fetches via `concurrent.futures.ThreadPoolExecutor` (good
default for I/O-bound work). For very large URL lists (10k+) prefer
async/httpx — out of scope for v1.

Request body (`body_template`), auth (`auth_type`), and configurable retry
status codes (`retry_on_status_codes`) mirror `DataframeToHttpComponent`'s
field names/shapes (assets/sinks/dataframe_to_http) for registry-wide
consistency — inlined fresh here per this repo's no-shared-helpers rule,
not imported from that module.
"""
import time
from typing import Any, Dict, List, Literal, Optional, Union

import pandas as pd
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Resolvable,
    asset,
)
from pydantic import Field


def _require_env(name: str) -> str:
    """Read an env var via dagster.EnvVar, with an actionable message when it is unset."""
    from dagster import EnvVar

    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


# Module-level (not instance/class-attribute) OAuth2 token cache, keyed by
# (token_url, client_id_env_var) -- same convention as dataframe_to_http's own
# cache (a component instance isn't a long-lived singleton across runs the
# way a resource is, so a plain module dict keyed on the config that actually
# identifies the token is the simplest correct cache here).
_OAUTH2_TOKEN_CACHE: Dict[str, Dict[str, Any]] = {}


def _fetch_oauth2_client_credentials_token(
    token_url: str,
    client_id: str,
    client_secret: str,
    scope: Optional[str],
    audience: Optional[str],
) -> Dict[str, Any]:
    """Isolates the one external token-request call so it can be monkeypatched
    wholesale in tests. Returns the raw token response dict ({'access_token',
    'expires_in', ...}); caller is responsible for caching."""
    import requests

    body: Dict[str, Any] = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
    }
    if scope:
        body["scope"] = scope
    if audience:
        body["audience"] = audience
    resp = requests.post(token_url, data=body, timeout=30)
    resp.raise_for_status()
    return resp.json()


def _get_oauth2_access_token(
    token_url: str,
    client_id_env_var: str,
    client_secret_env_var: str,
    scope: Optional[str],
    audience: Optional[str],
) -> str:
    cache_key = f"{token_url}:{client_id_env_var}"
    cached = _OAUTH2_TOKEN_CACHE.get(cache_key) or {}
    if cached.get("expires", 0) > time.time() + 60:
        return cached["access_token"]

    client_id = _require_env(client_id_env_var)
    client_secret = _require_env(client_secret_env_var)
    data = _fetch_oauth2_client_credentials_token(
        token_url=token_url,
        client_id=client_id,
        client_secret=client_secret,
        scope=scope,
        audience=audience,
    )
    _OAUTH2_TOKEN_CACHE[cache_key] = {
        "access_token": data["access_token"],
        # Refresh a little early rather than racing expiry.
        "expires": time.time() + data.get("expires_in", 3600) - 60,
    }
    return data["access_token"]


def _extract_json_path(data: Any, path: Optional[str]) -> Any:
    """Dotted-path extraction into a parsed JSON value, e.g. 'data.id' for {'data': {'id': 123}}."""
    if not path or data is None:
        return None
    cur = data
    for part in path.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return None
    return cur



# BEGIN upstream-asset-key normalization (inlined per component; keep copies identical — see tests/test_upstream_keys.py)
from typing import List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def normalize_upstream_keys(single, plural=None) -> List[str]:
    """Merge ``upstream_asset_key`` / ``upstream_asset_keys`` into one clean list.

    Each argument may be a str, a list/tuple of str, or None. Entries are
    stripped, empties dropped, and duplicates removed (order preserved).
    """
    out: List[str] = []
    for value in (single, plural):
        if value is None:
            continue
        items = [value] if isinstance(value, str) else value
        if not isinstance(items, (list, tuple)):
            raise ValueError(
                f"upstream asset key(s) must be a string or a list of strings, got {value!r}"
            )
        for item in items:
            if not isinstance(item, str):
                raise ValueError(f"upstream asset keys must be strings, got {item!r}")
            item = item.strip()
            if item and item not in out:
                out.append(item)
    return out


def coerce_upstream_input(data, *, component: str, mode: str, optional: bool = True):
    """Rewrite raw component input so both spellings/shapes land on the declared field(s).

    mode "single": declared field is ``upstream_asset_key`` (str); >1 key is an error.
    mode "multi":  declared field is ``upstream_asset_keys`` (list).
    mode "both":   both fields are declared; everything is merged into the plural one.
    """
    if not isinstance(data, dict):
        return data
    if "upstream_asset_key" not in data and "upstream_asset_keys" not in data:
        return data
    keys = normalize_upstream_keys(data.get("upstream_asset_key"), data.get("upstream_asset_keys"))
    out = {k: v for k, v in data.items() if k not in ("upstream_asset_key", "upstream_asset_keys")}
    if mode == "single":
        if len(keys) > 1:
            raise ValueError(f"{component} takes exactly one upstream asset, got {keys}")
        out["upstream_asset_key"] = keys[0] if keys else (None if optional else "")
    else:
        out["upstream_asset_keys"] = keys or (None if optional else [])
    return out
# END upstream-asset-key normalization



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


# BEGIN partition date rows (inlined per component; keep copies identical, see tests/test_partition_date_rows.py)
def _in_partition_dates(context, values, date_key):
    """True for each date that falls inside the partition `date_key`: a day, hour, week or month (or a cron period).

    A date without a time zone counts as the partitions' own time zone."""
    import pandas as pd

    dates = pd.to_datetime(values, errors="coerce")
    missed = dates.isna() & values.notna()
    if missed.any() or dates.dtype == object:  # dates written in different ways in one column
        dates = pd.to_datetime(values, errors="coerce", format="mixed", utc=dates.dtype == object)
    try:
        partitions = context.assets_def.partitions_def
        for dimension in getattr(partitions, "partitions_defs", None) or ():
            if dimension.name == "date":
                partitions = dimension.partitions_def
        window = partitions.time_window_for_partition_key(str(date_key))
    except Exception:  # not a time partition: the key may still be a day, otherwise dates say nothing about it
        if pd.isna(pd.to_datetime(str(date_key), errors="coerce")):
            return dates.isna() | dates.notna()
        return dates.dt.strftime("%Y-%m-%d") == str(date_key)
    start, end = pd.Timestamp(window.start), pd.Timestamp(window.end)
    if dates.dt.tz is None:
        start, end = start.tz_localize(None), end.tz_localize(None)
    return (dates >= start) & (dates < end)
# END partition date rows


class PerRowHttpFetcherComponent(Component, Model, Resolvable):
    """Per-row HTTP GET that appends response body + status to each row."""

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset key providing a DataFrame")
    url_column: Union[str, int] = Field(description="Column whose value is the URL to fetch for each row.")
    method: str = Field(default="GET", description="HTTP method: GET / POST / PUT / PATCH / DELETE / HEAD.")
    body_template: Optional[str] = Field(
        default=None,
        description=(
            "Request body template for POST/PUT/PATCH, built per-row from the record — "
            "`{column_name}` placeholders are substituted with that row's value before "
            "sending (same templating style as DataframeToHttpComponent's `url` field, "
            "via Python str.format — literal `{`/`}` in a JSON body must be escaped as "
            "`{{`/`}}`, e.g. `{{\"thing_id\": {id}}}`). Sent as the raw request body "
            "(`Content-Type: application/json` is set automatically when the rendered "
            "body starts with `{` or `[`). Ignored when unset."
        ),
    )
    headers: Optional[Dict[str, str]] = Field(
        default=None,
        description="Static headers sent with every request (e.g. {'Authorization': 'Bearer …'}).",
    )
    header_fields: Optional[Dict[str, Union[str, int]]] = Field(
        default=None,
        description=(
            "Per-row request headers taken from columns: {HeaderName: column}, e.g. {X-Api-Key: api_key, If-None-Match: "
            "etag}. A null value leaves that header out for the row. Added on top of the "
            "static `headers` (a per-row value wins)."
        ),
    )
    body_fields: Optional[List[Union[str, int]]] = Field(
        default=None,
        description=(
            "Build the POST/PUT/PATCH body from several columns: each listed column becomes one "
            "name=value pair (null values skipped). Encoding chosen by body_fields_format. "
            "Not combinable with body_template. Ignored for GET/HEAD."
        ),
    )
    body_fields_format: Literal["form", "json"] = Field(
        default="form",
        description=(
            "Encoding of the body built from body_fields: form (default; "
            "application/x-www-form-urlencoded) or json (a JSON object, "
            "Content-Type application/json)."
        ),
    )
    response_headers_column: Optional[str] = Field(
        default=None,
        description=(
            "Name of a column to receive each response's headers: "
            "the status line then one 'Name: value' line per header, CRLF-separated, e.g. "
            "'HTTP/1.1 200 OK\\r\\nContent-Type: text/csv\\r\\n'. Null when the request failed. "
            "Unset (default): no headers column."
        ),
    )
    output_file_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "Write each response body to a file instead of keeping it in the body columns"
            ": the column holds the target path per "
            "row. The raw bytes are written whatever the status (parent folders created); "
            "the body columns then hold the written path, and a failed request writes "
            "nothing (body 'ERROR: ...'). Rows with a null path keep the body in memory. "
            "Set this or output_file_template, not both."
        ),
    )
    output_file_template: Optional[str] = Field(
        default=None,
        description=(
            "Like output_file_column, but the path is a str.format template over the row, "
            "e.g. 'downloads/{id}.csv'."
        ),
    )
    auth_type: Literal["none", "basic", "bearer", "oauth2_client_credentials"] = Field(
        default="none",
        description="'none' | 'basic' | 'bearer' | 'oauth2_client_credentials'.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a HTTP connection in this project (a http_resource component). It fills in whichever of these are left empty: auth_username_env_var, auth_password_env_var, auth_token_env_var, oauth2_client_id_env_var, oauth2_client_secret_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    auth_username_env_var: Optional[str] = Field(default=None, description="Required for auth_type='basic'.", json_schema_extra={"ui:widget": "env_var"})
    auth_password_env_var: Optional[str] = Field(default=None, description="Required for auth_type='basic'.", json_schema_extra={"ui:widget": "env_var"})
    auth_token_env_var: Optional[str] = Field(default=None, description="Required for auth_type='bearer'.", json_schema_extra={"ui:widget": "env_var"})
    oauth2_token_url: Optional[str] = Field(
        default=None, description="Token endpoint. Required for auth_type='oauth2_client_credentials'."
    )
    oauth2_client_id_env_var: Optional[str] = Field(
        default=None, description="Env var holding the OAuth2 client ID. Required for auth_type='oauth2_client_credentials'.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    oauth2_client_secret_env_var: Optional[str] = Field(
        default=None, description="Env var holding the OAuth2 client secret. Required for auth_type='oauth2_client_credentials'.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    oauth2_scope: Optional[str] = Field(default=None, description="Optional OAuth2 scope to request.")
    oauth2_audience: Optional[str] = Field(default=None, description="Optional OAuth2 audience parameter.")
    timeout_seconds: int = Field(
        default=30, ge=1, le=600,
        description="Per-request timeout in seconds.",
    )
    max_workers: int = Field(
        default=10, ge=1, le=128,
        description="Max concurrent requests (ThreadPoolExecutor workers).",
    )
    retries: int = Field(
        default=0, ge=0, le=10,
        description="Retry count per request on a retryable status code / connection error (with exponential backoff).",
    )
    retry_on_status_codes: List[int] = Field(
        default_factory=lambda: [429, 500, 502, 503, 504],
        description="Response status codes that trigger a retry (in addition to connection/timeout errors, which always retry). Only takes effect when `retries` > 0.",
    )
    retry_backoff_seconds: float = Field(
        default=0.5,
        description="Base delay for exponential backoff between retries (delay = base * 2**attempt).",
    )
    output_prefix: str = Field(
        default="response",
        description="Prefix for the output columns: <prefix>_body, <prefix>_status, <prefix>_json, and (when response_json_path is set) <prefix>_value.",
    )
    parse_json: bool = Field(
        default=True,
        description="Parse the response body as JSON when content-type looks like JSON (saves a downstream step).",
    )
    response_json_path: Optional[str] = Field(
        default=None,
        description=(
            "Dotted path into the parsed JSON response to extract into `<output_prefix>_value` "
            "(e.g. 'data.id' for {'data': {'id': 123}}). Requires parse_json=True (the default). "
            "Leave unset to only get the raw body/status/full JSON columns."
        ),
    )

    group_name: Optional[str] = Field(default=None)

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned. A partitioned run sends only the rows in its partition.",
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
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (the row-filter "
            "logic below already handles a multi-partition range correctly). "
            "'multi_run' launches one run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's "
            "default (one run per partition, uncapped). Ignored when "
            "partition_type is not set. 'single_run' requires a partition-"
            "range-aware IO manager (e.g. a DB-table IO manager with "
            "partition_expr set) -- a generic filesystem/default IO manager "
            "cannot persist a single_run output spanning multiple partitions "
            "and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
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
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the rows upstream rows to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current static/dynamic partition key.",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.",
    )
    description: Optional[str] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(
            data, lists=('owners', 'kinds', 'deps', 'retry_on_status_codes'), csv=(), tags=('asset_tags',)
        )

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Per Row Http Fetcher', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"auth_username_env_var": "auth_username_env_var", "auth_password_env_var": "auth_password_env_var", "auth_token_env_var": "auth_token_env_var", "oauth2_client_id_env_var": "oauth2_client_id_env_var", "oauth2_client_secret_env_var": "oauth2_client_secret_env_var"})
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions
        ,
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

        asset_name = self.asset_name
        upstream_asset_key = self.upstream_asset_key
        url_column = self.url_column
        method = self.method.upper()
        body_template = self.body_template
        headers = dict(self.headers or {})
        header_fields = dict(self.header_fields or {})
        body_fields = list(self.body_fields or [])
        body_fields_format = self.body_fields_format
        response_headers_column = self.response_headers_column
        output_file_column = self.output_file_column
        output_file_template = self.output_file_template
        if body_fields and body_template:
            raise ValueError("per_row_http_fetcher: set body_template or body_fields, not both.")
        if output_file_column is not None and output_file_template:
            raise ValueError(
                "per_row_http_fetcher: set output_file_column or output_file_template, not both."
            )
        timeout = self.timeout_seconds
        max_workers = self.max_workers
        retries = self.retries
        retry_on_status_codes = set(int(c) for c in (self.retry_on_status_codes or []))
        retry_backoff_seconds = self.retry_backoff_seconds
        prefix = self.output_prefix
        parse_json = self.parse_json
        response_json_path = self.response_json_path
        auth_type = self.auth_type
        auth_username_env_var = self.auth_username_env_var
        auth_password_env_var = self.auth_password_env_var
        auth_token_env_var = self.auth_token_env_var
        oauth2_token_url = self.oauth2_token_url
        oauth2_client_id_env_var = self.oauth2_client_id_env_var
        oauth2_client_secret_env_var = self.oauth2_client_secret_env_var
        oauth2_scope = self.oauth2_scope
        oauth2_audience = self.oauth2_audience

        tags = dict(self.asset_tags or {})
        for k in (self.kinds or ["python", "http", "api"]):
            tags[f"dagster/kind/{k}"] = ""

        @asset(partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            key=AssetKey.from_user_string(asset_name),
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))},
            group_name=self.group_name,
            description=self.description or f"Per-row HTTP {method} against `{url_column}`.",
            tags=tags,
            owners=self.owners or [],
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _asset(context: AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            # Defensive Output/MaterializeResult unwrap — see summarize for the rationale.
            # Tolerates upstream authors who annotate `-> Output` or
            # return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
            # Filter to current partition if partitioned
            if context.has_partition_key or context.has_partition_key_range:
                # One filter pass per partition key: a normal tick gives exactly one,
                # a single_run backfill gives the whole range. Rows are selected by
                # position so keys that match overlapping rows never duplicate them.
                _pk_base = upstream
                _pk_pos = _pk_base.reset_index(drop=True) if hasattr(_pk_base, 'reset_index') else _pk_base
                _pk_keep = set()
                _pk_filtered = False
                for _pk_iter in context.partition_keys:
                    upstream = _pk_pos
                    _pk = _pk_iter
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        upstream = upstream[_in_dates]
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        upstream = upstream[upstream[partition_static_column].astype(str) == _static_key]
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        upstream = upstream[upstream[partition_static_column].astype(str) == str(_pk)]
                    if upstream is not _pk_pos:
                        _pk_filtered = True
                        _pk_keep.update(upstream.index)
                upstream = _pk_base.iloc[sorted(_pk_keep)] if _pk_filtered else _pk_base
            try:
                import requests
            except ImportError as e:
                raise ImportError("requests required: pip install requests") from e
            from concurrent.futures import ThreadPoolExecutor
            import json as _json
            import time as _time

            session = requests.Session()
            session.headers.update(headers)
            if auth_type == "basic":
                if not (auth_username_env_var and auth_password_env_var):
                    raise ValueError("auth_type='basic' requires auth_username_env_var + auth_password_env_var.")
                session.auth = (_require_env(auth_username_env_var), _require_env(auth_password_env_var))
            elif auth_type == "bearer":
                if not auth_token_env_var:
                    raise ValueError("auth_type='bearer' requires auth_token_env_var.")
                session.headers["Authorization"] = f"Bearer {_require_env(auth_token_env_var)}"
            elif auth_type == "oauth2_client_credentials":
                if not (oauth2_token_url and oauth2_client_id_env_var and oauth2_client_secret_env_var):
                    raise ValueError(
                        "auth_type='oauth2_client_credentials' requires oauth2_token_url, "
                        "oauth2_client_id_env_var, and oauth2_client_secret_env_var."
                    )
                token = _get_oauth2_access_token(
                    token_url=oauth2_token_url,
                    client_id_env_var=oauth2_client_id_env_var,
                    client_secret_env_var=oauth2_client_secret_env_var,
                    scope=oauth2_scope,
                    audience=oauth2_audience,
                )
                session.headers["Authorization"] = f"Bearer {token}"
            elif auth_type != "none":
                raise ValueError(f"unknown auth_type: {auth_type!r}")

            def _present(v):
                try:
                    return v is not None and not bool(pd.isna(v))
                except (TypeError, ValueError):
                    return True

            def _plain(v):
                return v.item() if hasattr(v, "item") else v

            def _headers_text(r):
                reason = getattr(r, "reason", None) or ""
                lines = [f"HTTP/1.1 {r.status_code} {reason}".rstrip()]
                for k, v in dict(r.headers or {}).items():
                    lines.append(f"{k}: {v}")
                return "\r\n".join(lines) + "\r\n"

            def _target_path(row):
                if output_file_column is not None:
                    v = row.get(output_file_column)
                    return str(v) if _present(v) and str(v) != "" else None
                if output_file_template:
                    return output_file_template.format(**row)
                return None

            def _one(url: str, row: Dict[str, Any]):
                request_kwargs: Dict[str, Any] = {}
                if body_template and method not in ("GET", "HEAD"):
                    rendered = body_template.format(**row)
                    request_kwargs["data"] = rendered.encode("utf-8")
                    if rendered.lstrip()[:1] in ("{", "["):
                        request_kwargs.setdefault("headers", {})["Content-Type"] = "application/json"
                if body_fields and method not in ("GET", "HEAD"):
                    pairs = {str(c): _plain(row.get(c)) for c in body_fields if _present(row.get(c))}
                    if body_fields_format == "json":
                        request_kwargs["data"] = _json.dumps(pairs, default=str).encode("utf-8")
                        request_kwargs.setdefault("headers", {})["Content-Type"] = "application/json"
                    else:
                        from urllib.parse import urlencode
                        request_kwargs["data"] = urlencode({k: str(v) for k, v in pairs.items()})
                        request_kwargs.setdefault("headers", {})["Content-Type"] = "application/x-www-form-urlencoded"
                for h, c in header_fields.items():
                    v = row.get(c)
                    if _present(v):
                        request_kwargs.setdefault("headers", {})[str(h)] = str(_plain(v))
                target = _target_path(row)
                last_exc = None
                for attempt in range(retries + 1):
                    try:
                        r = session.request(method, url, timeout=timeout, **request_kwargs)
                        if r.status_code in retry_on_status_codes and attempt < retries:
                            _time.sleep(retry_backoff_seconds * (2 ** attempt))
                            continue
                        status = r.status_code
                        hdr_text = _headers_text(r) if response_headers_column else None
                        if target:
                            import os as _os
                            content = getattr(r, "content", None)
                            if content is None:
                                content = (r.text or "").encode("utf-8")
                            _parent = _os.path.dirname(_os.path.abspath(target))
                            _os.makedirs(_parent, exist_ok=True)
                            with open(target, "wb") as _fh:
                                _fh.write(content)
                            return target, status, None, hdr_text
                        body = r.text
                        js = None
                        if parse_json and "json" in (r.headers.get("content-type", "") or "").lower():
                            try:
                                js = r.json()
                            except _json.JSONDecodeError:
                                js = None
                        return body, status, js, hdr_text
                    except requests.RequestException as e:
                        last_exc = e
                        if attempt < retries:
                            _time.sleep(retry_backoff_seconds * (2 ** attempt))
                            continue
                        break
                return f"ERROR: {last_exc}", -1, None, None

            if url_column not in upstream.columns:
                context.log.warning(
                    f"per_row_http_fetcher: url_column {url_column!r} not present in upstream "
                    f"(have {list(upstream.columns)[:10]}). Skipping HTTP requests; "
                    f"emitting empty {prefix} / {prefix}_body / {prefix}_status columns."
                )
                _df = upstream.copy()
                _df[prefix] = ""
                _df[f"{prefix}_body"] = ""
                _df[f"{prefix}_status"] = -1
                if parse_json:
                    _df[f"{prefix}_json"] = None
                    if response_json_path:
                        _df[f"{prefix}_value"] = None
                if response_headers_column:
                    _df[response_headers_column] = None
                return _df
            urls = upstream[url_column].astype(str).tolist()
            row_dicts = upstream.to_dict(orient="records")
            with ThreadPoolExecutor(max_workers=max_workers) as pool:
                results = list(pool.map(lambda args: _one(*args), zip(urls, row_dicts)))

            df = upstream.copy().reset_index(drop=True)
            _bodies = [r[0] for r in results]
            # Emit the body twice: once under the bare prefix (matches # Download tool's single `DownloadData` column so downstream
            # workflows that reference the prefix-only name still work), and
            # once with `_body` suffix (preserves the dagster naming
            # convention for multi-output side-channel cols).
            df[prefix] = _bodies
            df[f"{prefix}_body"] = _bodies
            df[f"{prefix}_status"] = [r[1] for r in results]
            if parse_json:
                df[f"{prefix}_json"] = [r[2] for r in results]
                if response_json_path:
                    df[f"{prefix}_value"] = [_extract_json_path(r[2], response_json_path) for r in results]
            if response_headers_column:
                df[response_headers_column] = [r[3] for r in results]

            ok = int(sum(1 for r in results if 200 <= r[1] < 300))
            context.add_output_metadata({
                "dagster/row_count": MetadataValue.int(len(df)),
                "requests_2xx": MetadataValue.int(ok),
                "requests_failed": MetadataValue.int(len(df) - ok),
                "url_column": MetadataValue.text(url_column),
            })
            return df

        return Definitions(assets=[_asset])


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

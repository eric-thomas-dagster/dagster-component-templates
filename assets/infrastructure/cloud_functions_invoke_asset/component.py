"""CloudFunctionsInvokeAssetComponent — invoke a deployed Cloud Function.

Sends a synchronous HTTP request to a Cloud Function (gen 1 or gen 2)
or a Cloud Run-deployed function via OIDC-authenticated requests, with
optional per-row payload (when paired with an upstream DataFrame) or
a single static call.

Two source modes:
  - Static call: just `payload:` in YAML, returns the function's response.
  - Per-row call: pair with `upstream_asset_key` + `payload_column` (or
    `payload_template`), returns one row per call with the response.
"""

import json
import os
import time
from typing import Any, Dict, List, Optional, Union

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
    Output,
    Resolvable,
    asset,
)
from pydantic import Field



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


# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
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

    # Both shapes set: ambiguous. Pick one.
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
# END partitions-def builder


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


# BEGIN google sign-in (inlined per component; keep copies identical, see tests/test_google_sign_in.py)
def _google_key(component):
    """The key's own settings when they are at hand, otherwise {}: a project opens without the key, and the run signs in."""
    import json
    import os

    if component.credentials:
        return dict(component.credentials)
    try:
        with open(component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS") or "", encoding="utf-8") as f:
            found = json.load(f)
    except (OSError, ValueError):
        return {}
    return found if isinstance(found, dict) else {}


def _google_credentials(component, key, scopes=None):
    """Sign in to Google when the step runs: with the key, or the way this computer is signed in (a service account
    attached to the machine or pod, workload identity, `gcloud auth application-default login`)."""
    import os

    asked = {"scopes": scopes} if scopes else {}
    path = component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not key and path:
        raise ValueError(f"The Google key file {path!r} isn't there, or isn't a key.")
    if key and key.get("type", "service_account") == "service_account":
        from google.oauth2 import service_account

        signed_in, project = service_account.Credentials.from_service_account_info(key, **asked), key.get("project_id")
    elif key:  # what gcloud and workload identity write
        import google.auth

        signed_in, project = google.auth.load_credentials_from_dict(key, **asked)
    else:
        import google.auth
        from google.auth.exceptions import DefaultCredentialsError

        try:
            signed_in, project = google.auth.default(**asked)
        except DefaultCredentialsError as e:
            raise ValueError(
                "Not signed in to Google: set credentials or credentials_path, pick a connection whose key variable is set, "
                "set GOOGLE_APPLICATION_CREDENTIALS, or run where Google already knows the computer."
            ) from e
    if "project_id" in type(component).model_fields and not component.project_id and not (key or {}).get("project_id"):
        raise ValueError(f"Set project_id{f' (this sign-in belongs to {project!r})' if project else ''}: the key doesn't say which Google Cloud project to use.")
    return signed_in
# END google sign-in


class CloudFunctionsInvokeAssetComponent(Component, Model, Resolvable):
    """Invoke a deployed Cloud Function (gen 1 / gen 2) with OIDC auth."""

    asset_name: str = Field(description="Output asset name.")

    credentials: Optional[Dict[str, Any]] = Field(default=None)
    credentials_path: Optional[str] = Field(default=None, description="Left empty: GOOGLE_APPLICATION_CREDENTIALS, then however this computer is signed in to Google.")

    function_url: str = Field(
        description=(
            "HTTPS URL of the function. For gen 2 / Cloud Run-deployed: "
            "`https://<region>-<project>.cloudfunctions.net/<name>` or the Cloud "
            "Run service URL. For private functions, OIDC-auth happens automatically."
        ),
    )
    method: str = Field(default="POST", description="HTTP method (POST / GET / PUT / PATCH / DELETE).")

    # Static call mode
    payload: Optional[Any] = Field(
        default=None,
        description="Static request body (dict → JSON, str → raw). Mutually exclusive with upstream_asset_key.",
    )

    # Per-row call mode
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream DataFrame asset. One function call per row.",
    )
    payload_column: Optional[Union[str, int]] = Field(
        default=None,
        description="When set, publish only this column's value as the body. dict → JSON, others → str.",
    )
    payload_template: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Static dict template. Each {column_name} string in any value is "
            "replaced with the row's value before serialization."
        ),
    )

    # Common HTTP options
    headers: Optional[Dict[str, str]] = Field(default=None)
    timeout_seconds: float = Field(default=60.0)
    max_retries: int = Field(default=3)
    rate_limit_delay: float = Field(default=0.0)

    description: Optional[str] = Field(default=None)
    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in payload and headers.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")
    group_name: Optional[str] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners'), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Cloud Functions Invoke Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        creds_dict = _google_key(self)

        if self.upstream_asset_key and self.payload is not None:
            raise ValueError("Set static `payload` OR `upstream_asset_key` (per-row), not both.")
        if not self.upstream_asset_key and self.payload is None and self.method.upper() in ("POST", "PUT", "PATCH"):
            # GET / DELETE OK without a body; mutating verbs need one.
            raise ValueError(f"method={self.method} requires either `payload` or `upstream_asset_key`.")

        asset_name = self.asset_name
        function_url = self.function_url
        method = self.method.upper()
        static_payload = self.payload
        upstream_asset_key = self.upstream_asset_key
        payload_column = self.payload_column
        payload_template = self.payload_template
        extra_headers = dict(self.headers or {})
        timeout_seconds = self.timeout_seconds
        max_retries = self.max_retries
        rate_limit_delay = self.rate_limit_delay

        ins_kwargs: Dict[str, Any] = {}
        if upstream_asset_key:
            ins_kwargs["ins"] = {"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))}

        @asset(
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Invoke Cloud Function {function_url}.",
            group_name=self.group_name,
            kinds={"google", "cloud-functions"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            **ins_kwargs,
        )
        def _asset(context: AssetExecutionContext, **kwargs):
            try:
                from google.auth.transport.requests import Request, AuthorizedSession
                from google.oauth2.id_token import fetch_id_token
                import google.auth.transport.requests
                from google.oauth2 import id_token as gid_token
            except ImportError:
                raise ImportError("pip install google-auth google-auth-oauthlib requests")
            try:
                import requests
            except ImportError:
                raise ImportError("pip install requests")

            # Mint an OIDC ID token with the function URL as the audience.
            from google.oauth2 import service_account as _sa
            if creds_dict:
                id_creds = _sa.IDTokenCredentials.from_service_account_info(creds_dict, target_audience=function_url)
            else:  # the service account attached to this machine or pod
                from google.oauth2 import id_token as _id_token

                id_creds = _id_token.fetch_id_token_credentials(function_url, Request())
            id_creds.refresh(Request())
            id_token = id_creds.token

            base_headers = {"Authorization": f"Bearer {id_token}", "Content-Type": "application/json"}
            tokens = _partition_vars(context)
            base_headers.update(_substitute_partition(extra_headers, tokens))

            def _build_payload_for_row(row: pd.Series) -> Any:
                if payload_column:
                    return row[payload_column]
                if payload_template:
                    rendered: Dict[str, Any] = {}
                    for k, v in payload_template.items():
                        if isinstance(v, str) and "{" in v:
                            try:
                                rendered[k] = v.format(**row.to_dict())
                            except KeyError:
                                rendered[k] = v
                        else:
                            rendered[k] = v
                    return rendered
                # Default: JSON-serialize the whole row
                return row.to_dict()

            def _do_one_call(body: Any) -> Dict[str, Any]:
                last_err: Optional[Exception] = None
                for attempt in range(max_retries + 1):
                    try:
                        if isinstance(body, (dict, list)) or body is None:
                            resp = requests.request(method, function_url, json=body, headers=base_headers, timeout=timeout_seconds)
                        elif isinstance(body, bytes):
                            resp = requests.request(method, function_url, data=body, headers=base_headers, timeout=timeout_seconds)
                        else:
                            resp = requests.request(method, function_url, data=str(body), headers=base_headers, timeout=timeout_seconds)
                        if 200 <= resp.status_code < 300:
                            try:
                                return {"status": resp.status_code, "body": resp.json()}
                            except Exception:
                                return {"status": resp.status_code, "body": resp.text}
                        if resp.status_code in (429, 500, 502, 503, 504) and attempt < max_retries:
                            time.sleep((2 ** attempt) * 0.5)
                            continue
                        return {"status": resp.status_code, "body": resp.text, "_error": f"HTTP {resp.status_code}"}
                    except Exception as e:
                        last_err = e
                        if attempt < max_retries:
                            time.sleep((2 ** attempt) * 0.5)
                            continue
                return {"_error": str(last_err)}

            if upstream_asset_key:
                df = kwargs["upstream"].copy().reset_index(drop=True)
                rows = []
                for _i, row in df.iterrows():
                    body = _build_payload_for_row(row)
                    res = _do_one_call(body)
                    rows.append({
                        "request": body if isinstance(body, (dict, list, str, int, float, bool, type(None))) else str(body),
                        **res,
                    })
                    if rate_limit_delay > 0:
                        time.sleep(rate_limit_delay)
                out_df = pd.concat([df.reset_index(drop=True), pd.DataFrame(rows)], axis=1)
                ok = sum(1 for r in rows if r.get("status", 0) and 200 <= r["status"] < 300)
                return Output(
                    value=out_df,
                    metadata={
                        "calls":     MetadataValue.int(len(rows)),
                        "ok":        MetadataValue.int(ok),
                        "function":  MetadataValue.url(function_url),
                        "preview":   MetadataValue.md(out_df.head(5).to_markdown(index=False) or ""),
                    },
                )

            # Static-call mode
            res = _do_one_call(_substitute_partition(static_payload, tokens))
            df = pd.DataFrame([res])
            return Output(
                value=df,
                metadata={
                    "function":  MetadataValue.url(function_url),
                    "status":    MetadataValue.int(int(res.get("status", 0) or 0)),
                    "preview":   MetadataValue.md(df.to_markdown(index=False) or ""),
                },
            )

        return Definitions(assets=[_asset])

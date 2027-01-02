import hashlib
import json
from dataclasses import field
from typing import Any, Dict, List, Optional, Union
from typing import Literal  # noqa: E402,F401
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


# BEGIN reasoning-output normalization (inlined per component; keep copies identical — see tests/test_reasoning_output.py)
import json as _json_r  # noqa: E402
import re as _re_r  # noqa: E402
from typing import List, Optional, Tuple  # noqa: E402,F401

_THINK_BLOCK_R = _re_r.compile(r"<think>(.*?)</think>", _re_r.S | _re_r.I)
_TOOL_CALL_BLOCK_R = _re_r.compile(r"<tool_call>\s*(\{.*?\})\s*</tool_call>", _re_r.S)


def split_reasoning(content: Optional[str]) -> Tuple[str, Optional[str]]:
    """Split `<think>…</think>` reasoning out of model text -> (answer, reasoning).

    Reasoning models (Qwen3, DeepSeek-R1, ...) often inline their chain of thought. Left in, it breaks JSON parsing,
    classification and routing downstream. Handles a closed block, an UNCLOSED block (output truncated by max_tokens
    mid-thought: everything after `<think>` is reasoning and there is no answer yet), and a bare closing tag (some chat
    templates put the opening tag in the prompt). Returns (content, None) untouched when there is no reasoning."""
    content = content or ""
    if "think>" not in content.lower():
        return content, None
    parts = [m.strip() for m in _THINK_BLOCK_R.findall(content) if m.strip()]
    rest = _THINK_BLOCK_R.sub("", content)
    m = _re_r.search(r"<think>(.*)$", rest, _re_r.S | _re_r.I)
    if m:
        if m.group(1).strip():
            parts.append(m.group(1).strip())
        rest = rest[: m.start()]
    elif _re_r.search(r"</think>", rest, _re_r.I) and not parts:
        before, after = _re_r.split(r"</think>", rest, maxsplit=1, flags=_re_r.I)
        if before.strip():
            parts.append(before.strip())
        rest = after
    return rest.strip(), ("\n\n".join(parts) if parts else None)


def parse_text_tool_calls(content: Optional[str]) -> Tuple[str, List[dict]]:
    """Recover `<tool_call>{"name":…,"arguments":{…}}</tool_call>` that Qwen/Hermes-style models emit as plain text when the
    server did not parse it into structured tool_calls -> (remaining text, [{name, arguments(json str)}])."""
    content = content or ""
    calls: List[dict] = []
    for raw in _TOOL_CALL_BLOCK_R.findall(content):
        try:
            obj = _json_r.loads(raw)
        except _json_r.JSONDecodeError:
            continue
        name = obj.get("name")
        if not name:
            continue
        args = obj.get("arguments", obj.get("parameters", {}))
        calls.append({"name": name, "arguments": args if isinstance(args, str) else _json_r.dumps(args)})
    return (_TOOL_CALL_BLOCK_R.sub("", content).strip() if calls else content), calls


def ollama_chat_model(model: str, has_tools: bool) -> str:
    """LiteLLM's `ollama/` route is /api/generate (no tool support); `ollama_chat/` is /api/chat, which has it."""
    if has_tools and model.lower().startswith("ollama/"):
        return "ollama_chat/" + model.split("/", 1)[1]
    return model
# END reasoning-output normalization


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


# BEGIN model login (inlined per component; keep copies identical, see tests/test_model_connections.py)
def _model_login(context, resource_key, api_key_env_var=None, api_base_env_var=None, sdk=False, required=False) -> dict:
    """How to sign in to the model: its api_key and api_base, as far as they are known.

    They come from the connection chosen in resource_key, or else from the environment variables. sdk=True names them the
    way the clients of OpenAI and Anthropic do (base_url); without it they are what LiteLLM takes."""
    import os

    if resource_key:
        connection = getattr(context.resources, resource_key)
        login = connection.login() if hasattr(connection, "login") else {
            "api_key": connection.api_key, "api_base": getattr(connection, "base_url", None)}
    else:
        login = {"api_key": os.environ.get(api_key_env_var or ""), "api_base": os.environ.get(api_base_env_var or "")}
        if required and not login["api_key"]:
            raise ValueError(f"Environment variable {api_key_env_var!r} is not set. Set it, or choose a connection.")
    if sdk:
        login = {"api_key": login.get("api_key"), "base_url": login.get("api_base")}
    return {name: value for name, value in login.items() if value}
# END model login


def _as_cell(value: Any) -> Any:
    """One value for a cell: a list or an object the model answered with becomes text, and the word null is empty."""
    if isinstance(value, dict):
        return "; ".join(f"{k}: {_as_cell(v)}" for k, v in value.items()) or None
    if isinstance(value, list):
        return "; ".join(str(_as_cell(v)) for v in value) or None
    return None if isinstance(value, str) and value.strip().lower() in ("null", "") else value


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


class DataEnricherComponent(Component, Model, Resolvable):
    """Enrich DataFrame rows with LLM-generated fields based on context columns."""

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset key providing a DataFrame")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', or None for unpartitioned",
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
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream DataFrame to the current date partition key.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )

    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides flat fields when set.",
    )

    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b,customer_c'.",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Dimension name for the static axis in multi-partitioning, e.g. 'customer' or 'region'.",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream DataFrame to the current static partition dimension (e.g. 'customer_id').",
    )
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' filters and processes an entire backfill range in ONE run (the upstream DataFrame is filtered to the union of every partition key in the range, then processed once -- the total rows sent to the model/API are identical to running one run per partition, so it does not multiply paid calls, but a single failure retries the whole range). 'multi_run' launches one run per partition (optionally capped via backfill_policy_max_partitions_per_run). Leave unset for Dagster's default (one run per partition, uncapped). Ignored when partition_type/partition_dimensions is not set. 'single_run' returns one DataFrame spanning multiple partitions, which requires a partition-range-aware IO manager (e.g. a DB-table IO manager with partition_expr set) -- the default filesystem IO manager cannot persist it and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )
    owners: Optional[List[str]] = Field(
        default=None,
        description="Asset owners — list of team names or email addresses, e.g. ['team:analytics', 'user@company.com']",
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'}",
    )
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the Dagster catalog, e.g. ['snowflake', 'python']. Auto-inferred from component name if not set.",
    )
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale. Defines a FreshnessPolicy.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays at 9am).",
    )
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage mapping: output column name → list of upstream column names it was derived from, e.g. {'revenue': ['price', 'quantity']}",
    )

    include_preview_metadata: bool = Field(
        default=False,
        description=(
            "Include a preview of the output data in metadata (first 5 rows "
            "as a markdown table). Used by builder UIs to render asset shape "
            "without warehouse access."
        ),
    )

    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows to include in the preview metadata when "
            "`include_preview_metadata` is True. For long DataFrames "
            "(>10x preview_rows), a random sample is used so the preview "
            "reflects the data distribution; otherwise head() is used."
        ),
    )
    context_columns: Optional[List[str]] = Field(default=None, description="Columns the model gets to see. Leave empty for all of them.")
    instructions: Optional[str] = Field(default=None, description="What the model should know or do for every row, in your own words, e.g. who you sell to or what tone to write in.")
    enrichment_fields: Dict[str, str] = Field(
        description="Mapping of new_column_name -> instruction e.g. {'sentiment': 'positive/negative/neutral'}"
    )
    keep_columns: Optional[List[str]] = Field(default=None, description="Columns the result has, in this order, new ones included. Leave empty to keep all of them, with the new ones last.")
    remember_answers_in: Optional[str] = Field(default=None, description="A JSON file to remember the answers in (a path, or an address like s3://bucket/answers.json). A row that was done before, with the same text, questions and model, gets its answer from there instead of asking the model again.")
    model: str = Field(default="gpt-5.4-mini", description="LLM model to use for enrichment. claude-code/claude-opus-5-6 uses the Claude Code on this machine with its own sign-in, without a key.")
    fallback_models: Optional[List[str]] = Field(default=None, description="Backup models, in this order, for when the model can't answer: no credits left, a refused key, its limit reached, or the provider can't be reached. Each signs in with its provider's usual environment variable, such as OPENAI_API_KEY. The asset's metadata says when one answered.")
    output_prefix: str = Field(default="", description="Prefix to add to all new enrichment column names")
    include_reasoning: bool = Field(default=False, description="Reasoning models (Qwen3, DeepSeek-R1, ...) inline <think>...</think>. The thinking is always stripped from the JSON before parsing; when true it is also written to an extra '<output_prefix>_reasoning' column.")
    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. remember_answers_in is in a bucket of that kind. Default: the machine's own sign-in.")
    max_workers: int = Field(default=4, description="Number of parallel threads for API calls")
    max_tokens: int = Field(default=2000, ge=1, description="The most the model may write for one row. A thinking model's reasoning counts too.")
    max_characters_per_column: int = Field(default=20000, ge=0, description="Cut long texts after this many characters before the model sees them. 0 keeps all of it.")
    on_error: Literal["leave_empty", "fail"] = Field(default="leave_empty", description="When a row can't be done: 'leave_empty' keeps the row with empty answers and says why in the log (it still fails when no row could be done). 'fail' stops the run.")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here.")
    api_key_env_var: Optional[str] = Field(
        default=None,
        description="Environment variable name containing the API key",
        json_schema_extra={"ui:widget": "env_var"},
    )

    retry_policy_max_retries: Optional[int] = Field(

        default=None,

        description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",

    )

    retry_policy_delay_seconds: Optional[int] = Field(

        default=None,

        description="Seconds between retries (default 1).",

    )

    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'."
        ),
    )



    description: Optional[str] = Field(
        default=None,
        description="Asset description shown in the Dagster catalog.",
    )

    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys (no data passed at runtime).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps', 'fallback_models'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Data Enricher', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        model_connection = self.resource_key
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        upstream_asset_key = self.upstream_asset_key
        group_name = self.group_name
        context_columns = self.context_columns
        instructions, max_tokens, longest, on_error = self.instructions, self.max_tokens, self.max_characters_per_column, self.on_error
        enrichment_fields = self.enrichment_fields
        model = self.model
        fallback_models = self.fallback_models
        output_prefix = self.output_prefix
        keep_columns = self.keep_columns
        remember_in = self.remember_answers_in
        max_workers = self.max_workers
        include_reasoning = self.include_reasoning
        api_key_env_var = self.api_key_env_var

        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        partition_type = self.partition_type
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim
        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        # Infer kinds from component name if not explicitly set
        _comp_name = "data_enricher"  # component directory name
        _kind_map = {
            "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
            "postgres": "postgres", "postgresql": "postgres", "mysql": "mysql",
            "s3": "s3", "adls": "azure", "azure": "azure", "gcs": "gcp",
            "google": "gcp", "databricks": "databricks", "dbt": "dbt",
            "kafka": "kafka", "mongodb": "mongodb", "redis": "redis",
            "neo4j": "neo4j", "elasticsearch": "elasticsearch", "pinecone": "pinecone",
            "chromadb": "chromadb", "pgvector": "postgres",
        }
        _inferred_kinds = self.kinds or []
        if not _inferred_kinds:
            _comp_lower = asset_name.lower()
            for keyword, kind in _kind_map.items():
                if keyword in _comp_lower:
                    _inferred_kinds.append(kind)
            if not _inferred_kinds:
                _inferred_kinds = ["python"]

        # Build combined tags: user tags + kind tags
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        # Build freshness policy
        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        owners = self.owners or []
        column_lineage = self.column_lineage if hasattr(self, 'column_lineage') else None


        # Build retry policy (auto-generated; opt-in via retry_policy_max_retries).


        _retry_policy = None


        if self.retry_policy_max_retries is not None:


            from dagster import Backoff, RetryPolicy


            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(


                max_retries=self.retry_policy_max_retries,


                delay=self.retry_policy_delay_seconds or 1,


                backoff=_backoff,


            )



        @asset(required_resource_keys={k for k in (model_connection, self.bucket_resource_key) if k} or None, description=self.description, retry_policy=_retry_policy, 
            key=AssetKey.from_user_string(asset_name),
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))},
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _asset(context: AssetExecutionContext, upstream: Any) -> pd.DataFrame:
            _sign_in_to_buckets(context, self.bucket_resource_key)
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
                # Union of row filters over every partition key this call covers: a
                # normal tick has exactly one key; a single_run backfill has the range.
                import numpy as _np
                _keep = _np.zeros(len(upstream), dtype=bool)
                for _pk in context.partition_keys:
                    if partitions_def is not None and not hasattr(_pk, "keys_by_dimension") and type(partitions_def).__name__ == "MultiPartitionsDefinition":
                        _pk = partitions_def.get_partition_key_from_str(str(_pk))
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    _m = _np.ones(len(upstream), dtype=bool)
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        _m &= _in_dates.to_numpy()
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        _m &= (upstream[partition_static_column].astype(str) == _static_key).to_numpy()
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        _m &= (upstream[partition_static_column].astype(str) == str(_pk)).to_numpy()
                    _keep |= _m
                upstream = upstream[_keep]
            try:
                import litellm
            except ImportError:
                raise ImportError("pip install litellm>=1.0.0")

            import os
            import json
            from concurrent.futures import ThreadPoolExecutor, as_completed

            shown_columns = context_columns or list(upstream.columns)
            for col in shown_columns:
                if col not in upstream.columns:
                    raise ValueError(f"Context column '{col}' not found in DataFrame.")

            login = _model_login(context, model_connection, api_key_env_var)
            fields_description = "\n".join(
                f'- "{k}": {v}' for k, v in enrichment_fields.items()
            )
            expected_keys = list(enrichment_fields.keys())

            system_prompt = (f"{instructions.strip()}\n\n" if instructions and instructions.strip() else "") + (
                "You are a data enrichment assistant. Given row context, return a JSON object "
                "with exactly these fields:\n"
                f"{fields_description}\n\n"
                "Return ONLY valid JSON with no explanation or markdown."
            )

            known, answered = _read_answers(remember_in, context.log), {}

            stepped_in: List[str] = []  # when a backup model answered

            def enrich_row(row_data: dict) -> dict:
                context_str = "\n".join(f"{k}: {str(v)[:longest] if longest else v}" for k, v in row_data.items())
                answer_key = hashlib.sha256(json.dumps([model, system_prompt, context_str]).encode("utf-8")).hexdigest()
                if answer_key in known:
                    answered[answer_key] = known[answer_key]
                    return dict(known[answer_key])
                try:
                    response = _ask_or_backup(lambda call: _ask_model(litellm.completion, **call), dict(
                        model=model,
                        messages=[
                            {"role": "system", "content": system_prompt},
                            {"role": "user", "content": context_str},
                        ],
                        max_tokens=max_tokens,
                        num_retries=2,
                        **login,
                    ), fallback_models, stepped_in)
                    content, _reasoning = split_reasoning(response.choices[0].message.content)
                    start, end = (content or "").find("{"), (content or "").rfind("}")
                    if start < 0 or end < start:  # the object, whatever is written around it
                        raise ValueError(f"the model didn't answer with the fields it was asked for: {str(content)[:200]!r}")
                    parsed = json.loads(content[start:end + 1])
                    _out = {k: _as_cell(parsed.get(k)) for k in expected_keys}
                    _out["__reasoning__"] = _reasoning
                    answered[answer_key] = _out
                    return _out
                except Exception as e:
                    if on_error == "fail":
                        raise
                    return {**{k: None for k in expected_keys}, "__error__": f"{type(e).__name__}: {e}"}

            df = upstream.copy()
            rows_data = [
                {col: row[col] for col in shown_columns}
                for _, row in df.iterrows()
            ]

            results = [None] * len(rows_data)
            try:
                with ThreadPoolExecutor(max_workers=max_workers) as executor:
                    future_to_idx = {executor.submit(enrich_row, rd): i for i, rd in enumerate(rows_data)}
                    for future in as_completed(future_to_idx):
                        idx = future_to_idx[future]
                        results[idx] = future.result()
            finally:  # what was answered is kept, also when a later row fails
                reused = sum(1 for k in answered if k in known)
                if remember_in and len(answered) > reused:
                    _write_answers(remember_in, {**known, **answered}, context.log)

            failed = {n: r["__error__"] for n, r in enumerate(results, 1) if r.get("__error__")}
            for n, why in list(failed.items())[:10]:
                context.log.warning(f"Row {n} was left empty: {why}")
            if failed and len(failed) == len(results):
                raise RuntimeError(f"No row could be done. {next(iter(failed.values()))}")

            for key in expected_keys:
                out_col = f"{output_prefix}{key}"
                df[out_col] = [r.get(key) if r else None for r in results]

            if include_reasoning:
                df[f"{output_prefix}_reasoning"] = [r.get("__reasoning__") if r else None for r in results]

            if keep_columns:
                gone = [c for c in keep_columns if c not in df.columns]
                if gone:
                    context.log.warning(f"There is no column {', '.join(gone)} to keep.")
                df = df[[c for c in keep_columns if c in df.columns] or list(df.columns)]

            successful = sum(1 for r in results if r and any(r.get(k) is not None for k in expected_keys))

            # Build column schema metadata
            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
            _col_schema = TableSchema(columns=[
                TableColumn(name=str(col), type=str(df.dtypes[col]))
                for col in df.columns
            ])
            _metadata = {
                "dagster/row_count": MetadataValue.int(len(df)),
                **(_backup_metadata(stepped_in) if fallback_models else {}),
                "rows_left_empty": MetadataValue.int(len(failed)),
                **({"answers_reused": MetadataValue.int(reused)} if remember_in else {}),
                "dagster/column_schema": MetadataValue.table_schema(_col_schema),
            }
            # Use explicit lineage, or auto-infer passthrough columns at runtime
            _effective_lineage = column_lineage
            if not _effective_lineage:
                try:
                    _upstream_cols = set(upstream.columns)
                    _effective_lineage = {
                        col.name: [col.name] for col in _col_schema.columns
                        if col.name in _upstream_cols
                    }
                except Exception:
                    pass
            if _effective_lineage:
                _upstream_key = AssetKey.from_user_string(upstream_asset_key) if upstream_asset_key else None
                if _upstream_key:
                    _lineage_deps = {}
                    for out_col, in_cols in _effective_lineage.items():
                        _lineage_deps[str(out_col)] = [
                            TableColumnDep(asset_key=_upstream_key, column_name=str(ic))
                            for ic in in_cols
                        ]
                    _metadata["dagster/column_lineage"] = MetadataValue.column_lineage(
                        TableColumnLineage(_lineage_deps)
                    )
            if include_preview and len(df) > 0:
                try:
                    _prev = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)
                    _metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
            context.add_output_metadata(_metadata)
            return df

        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[_asset])


        return Definitions(assets=[_asset], asset_checks=list(_schema_checks))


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


def _read_answers(path, log) -> dict:
    """The answers of earlier runs. A file that can't be read costs new answers, not the run."""
    if not path:
        return {}
    import fsspec
    try:
        fs, name = fsspec.core.url_to_fs(path, **(_bucket_options(path) if "://" in str(path) else {}))
        if not fs.exists(name):
            return {}
        with fs.open(name, "r", encoding="utf-8") as f:
            found = json.load(f)
        return found if isinstance(found, dict) else {}
    except Exception as e:  # noqa: BLE001
        log.warning(f"Couldn't read the earlier answers in {path}, so every row is done again: {e}")
        return {}


def _write_answers(path, answers, log) -> None:
    import fsspec
    try:
        fs, name = fsspec.core.url_to_fs(path, **(_bucket_options(path) if "://" in str(path) else {"auto_mkdir": True}))
        with fs.open(name, "w", encoding="utf-8") as f:
            json.dump(answers, f, ensure_ascii=False, default=str)
    except Exception as e:  # noqa: BLE001
        log.warning(f"Couldn't save the answers in {path}: {e}")


# BEGIN backup models (inlined per component; keep copies identical, see tests/test_backup_models.py)
_NOT_NOW: dict = {}  # (model, key) -> (until when it isn't asked again, why)


def _cant_answer(model, error):
    """Why this model can't answer anything at the moment. None when it is about this one request: another model would only hide that."""
    kind, said, code = type(error).__name__.lower(), str(error).lower(), getattr(error, "status_code", None)
    if str(model).startswith("claude-code/") and isinstance(error, RuntimeError):
        return f"can't answer ({str(error)[:200]})"
    if code == 402 or any(s in said for s in ("credit balance is too low", "credits are depleted", "insufficient_quota", "insufficient credits", "insufficient balance")):
        return "is out of credits"
    if code in (401, 403) or "authentication" in kind or "permissiondenied" in kind:
        return "doesn't accept the key"
    if code == 429 or "ratelimit" in kind:
        return "is at its limit"
    if (isinstance(code, int) and code >= 500) or any(s in kind for s in ("timeout", "connection", "serviceunavailable", "internalserver")):
        return "can't be reached"
    return None


def _ask_or_backup(ask, call, backups, stepped_in):
    """`ask(call)`. When its model can't answer, the first of the backup models that can does, and `stepped_in` gets a line that says so.

    A backup signs in with its provider's usual environment variable, or as the model does when it is of the same provider."""
    import time

    model, me = call.get("model"), (call.get("model"), call.get("api_key"))
    until, why = _NOT_NOW.get(me, (0, None))
    first = None
    if not backups or time.time() >= until:
        try:
            return ask(call)
        except Exception as e:  # noqa: BLE001 - which class it is differs per provider
            why, first = _cant_answer(model, e), e
            if not backups or not why:
                raise
            if why in ("is out of credits", "doesn't accept the key"):  # that takes a person: don't lose time on it for every row
                _NOT_NOW[me] = (time.time() + 600, why)

    def provider(name):
        try:
            import litellm
            return litellm.get_llm_provider(name)[1]
        except Exception:  # noqa: BLE001
            return str(name).split("/")[0]

    said = [f"{model} {why}"]
    for other in backups:
        other = f"gemini/{other}" if str(other).startswith("gemini-") else other  # without it LiteLLM asks Vertex AI
        if other == model:
            continue
        theirs = ("thinking", "thinking_budget", "reasoning_effort") + (() if provider(other) == provider(model) else ("api_key", "api_base", "api_version"))
        try:
            answer = ask({**{k: v for k, v in call.items() if k not in theirs}, "model": other, "drop_params": True})
        except Exception as e:  # noqa: BLE001
            said.append(f"{other} {_cant_answer(other, e) or f'failed: {type(e).__name__}: {str(e)[:300]}'}")
            continue
        stepped_in.append(f"{'; '.join(said)}; so {other} answered")
        return answer
    raise RuntimeError(f"No model could answer: {'; '.join(said)}.") from first


def _backup_metadata(stepped_in) -> dict:
    """How often a backup model answered, and why. For the check backup_not_needed of agent_health_checks."""
    from collections import Counter
    from dagster import MetadataValue

    times = Counter(stepped_in)
    return {"backup_model/answers": MetadataValue.int(sum(times.values())),
            **({"backup_model/why": MetadataValue.text("\n".join(f"{line} ({n}x)." for line, n in times.items()))} if times else {})}
# END backup models


# BEGIN claude code as a model (inlined per component; keep copies identical, see tests/test_claude_code_model.py)
def _by_claude_code(model) -> bool:
    """Whether the model is claude-code/<model>: the Claude Code installed on this machine answers, with its own sign-in and no key."""
    return str(model or "").lower().startswith("claude-code/")


def _ask_model(complete, **call):
    """LiteLLM's `complete(**call)`, unless the model is claude-code/<model>."""
    return _ask_claude_code(**call) if _by_claude_code(call.get("model")) else complete(**call)


def _ask_claude_code(model, messages, tools=None, tool_choice=None, reasoning_effort=None, timeout=None, **_not_for_it):
    """One answer from Claude Code, in the shape LiteLLM gives. It gets no tools, files, connectors or settings: it only answers.

    A key in the environment isn't used, so it runs on the plan this machine is signed in to. When a tool has to be called,
    the answer is that call."""
    import json
    import os
    import re
    import shutil
    import subprocess
    import tempfile
    from types import SimpleNamespace

    home = os.path.expanduser("~")
    places = [os.path.join(home, *f) for f in ((".local", "bin"), (".claude", "local"), (".npm-global", "bin"), (".bun", "bin"))]
    claude = shutil.which("claude") or next((found for found in (shutil.which("claude", path=p) for p in places) if found), None)
    if not claude:
        raise RuntimeError(f"{model}: Claude Code was not found on this machine. Install it (https://claude.com/claude-code) where this runs "
                           "and sign in with `claude auth login`, or choose a model with a key.")

    system, content = [], []
    for message in messages:
        parts = message["content"] if isinstance(message["content"], list) else [{"type": "text", "text": str(message["content"])}]
        if message["role"] == "system":
            system += [p["text"] for p in parts]
            continue
        if message["role"] == "assistant":
            content.append({"type": "text", "text": "Your answer to that was:"})
        for part in parts:
            if part.get("type") != "image_url":
                content.append({"type": "text", "text": part["text"]})
                continue
            url = part["image_url"]["url"] if isinstance(part["image_url"], dict) else part["image_url"]
            inline = re.match(r"data:([^;,]+);base64,(.*)$", url, re.S)
            content.append({"type": "image", "source": {"type": "base64", "media_type": inline[1].replace("image/jpg", "image/jpeg"), "data": inline[2]} if inline else {"type": "url", "url": url}})

    schema, functions = None, [t["function"] for t in tools or []]
    if functions and tool_choice in (None, "auto", "none"):
        raise ValueError(f"{model} only answers, so it can't use tools here. Use a claude_code step, or a model with a key.")
    if len(functions) == 1:
        schema = functions[0].get("parameters") or {"type": "object"}
    elif functions:
        schema = {"type": "object", "required": ["tool", "input"], "properties": {
            "tool": {"type": "string", "enum": [f["name"] for f in functions]}, "input": {"type": "object"}}}
        system.append("Choose exactly one of these tools. Give its name as `tool`, and what it takes as `input`:\n" + json.dumps(functions, ensure_ascii=False))
    # npm's claude.cmd on Windows garbles quotes, and a command line has a limit: then it is asked in words.
    given = json.dumps(schema) if schema else ""
    as_setting = bool(schema) and not claude.lower().endswith((".cmd", ".bat")) and len(given) < 8000
    if schema and not as_setting:
        system.append("Answer with only a JSON object that fits this JSON Schema, and nothing around it:\n" + given)

    env = {k: v for k, v in os.environ.items() if k.upper() not in (
        "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CODE_SSE_PORT", "CLAUDE_CODE_SESSION_ID", "CLAUDE_CODE_CHILD_SESSION")}
    seconds = float(timeout or 900)
    with tempfile.TemporaryDirectory(prefix="claude_code_", ignore_cleanup_errors=True) as folder:
        told = os.path.join(folder, "system.txt")
        with open(told, "w", encoding="utf-8") as f:
            f.write("\n\n".join(system) or "Do what the message asks. Answer with only that.")
        cmd = [claude, "-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--model", str(model).split("/", 1)[1],
               "--system-prompt-file", told, "--setting-sources", "", "--tools", "", "--strict-mcp-config", "--no-session-persistence"]
        if as_setting:
            cmd += ["--json-schema", given]
        if reasoning_effort in ("low", "medium", "high", "xhigh", "max"):
            cmd += ["--effort", reasoning_effort]
        try:
            ran = subprocess.run(cmd, input=json.dumps({"type": "user", "message": {"role": "user", "content": content}}) + "\n", cwd=folder, env=env, capture_output=True,
                                 encoding="utf-8", errors="replace", timeout=seconds, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"{model}: no answer from Claude Code after {seconds:g} seconds.") from None

    answer = {}
    for line in ran.stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and event.get("type") == "result":
            answer = event
    text = str(answer.get("result") or "")
    if not answer or answer.get("is_error") or answer.get("subtype") != "success":
        why = text or "; ".join(str(e) for e in answer.get("errors") or []) or answer.get("subtype") or f"it stopped with exit code {ran.returncode}. {ran.stderr.strip()[-600:]}"
        hint = " Sign in on this machine with `claude auth login`." if "login" in why.lower() else ""
        raise RuntimeError(f"{model}: {why}{hint}")

    calls = None
    if schema:
        said = answer.get("structured_output")
        if not isinstance(said, dict):
            try:
                said = json.loads(text[text.find("{"):text.rfind("}") + 1])
            except ValueError:
                said = None
        if isinstance(said, dict):
            name, given = (functions[0]["name"], said) if len(functions) == 1 else (said.get("tool"), said.get("input") or {})
            calls = [SimpleNamespace(id="call_1", type="function", function=SimpleNamespace(name=name, arguments=json.dumps(given, ensure_ascii=False)))]
    used = answer.get("usage") or {}
    tokens_in = sum(int(used.get(k) or 0) for k in ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"))
    tokens_out = int(used.get("output_tokens") or 0)
    return SimpleNamespace(
        model=model, usage={"prompt_tokens": tokens_in, "completion_tokens": tokens_out, "total_tokens": tokens_in + tokens_out},
        choices=[SimpleNamespace(finish_reason="tool_calls" if calls else "length" if answer.get("stop_reason") == "max_tokens" else "stop",
                                 message=SimpleNamespace(role="assistant", content="" if calls else text, tool_calls=calls))])
# END claude code as a model

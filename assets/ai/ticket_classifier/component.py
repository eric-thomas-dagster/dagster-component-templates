"""Ticket Classifier Component.

Classify support tickets by category, urgency, department, and sentiment using
LLM-based (GPT/Claude) or transformer-based (BERT, RoBERTa) methods.
"""

import os
import json
import time
from typing import Any, Dict, List, Optional, Union, Literal
import pandas as pd

from dagster import (
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    AssetExecutionContext,
    asset,
    Resolvable,
    Model,
    Output,
    MetadataValue,
)
from pydantic import Field


# BEGIN openai params (inlined per component; keep copies identical, see tests/test_openai_params.py)
_OPENAI_REFUSES: dict = {}  # model -> what it turned down, so that it is only asked once


def _openai_create(create, **kwargs):
    """Ask an OpenAI model, with only what that model takes.

    Newer models want `max_completion_tokens` for `max_tokens`, and some of them take no temperature or top_p. A company's own
    deployment can have any name, so this goes by the model's answer and not by its name."""
    refused = _OPENAI_REFUSES.setdefault(str(kwargs.get("model")), set())
    kwargs = {k: v for k, v in kwargs.items() if v is not None}
    while True:
        if "max_tokens" in refused and "max_tokens" in kwargs:
            kwargs["max_completion_tokens"] = kwargs.pop("max_tokens")
        for name in ("temperature", "top_p"):
            if name in refused:
                kwargs.pop(name, None)
        try:
            return create(**kwargs)
        except Exception as e:
            said = str(e)
            about_a_setting = getattr(e, "status_code", None) == 400 and any(w in said.lower() for w in ("unsupported", "not support", "omit"))
            new = {k for k in ("max_tokens", "temperature", "top_p") if about_a_setting and k in kwargs and f"'{k}'" in said}
            if not new:
                raise
            refused |= new
# END openai params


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


_CURRENT_CLAUDE = __import__("re").compile(r"claude-(fable|mythos|opus-5|sonnet-5|haiku-5|opus-4-[78])")


def _drop_unsupported_sampling(create_fn, kwargs: dict) -> dict:
    """Remove temperature/top_p/top_k where they would fail: Anthropic SDK 2.x (API version 2026-10-21) no longer
    accepts them, and current Claude models (Fable, Mythos, Opus 5.x / 4.7 / 4.8, Sonnet 5.x, Haiku 5.x) reject
    them with a 400. Older models on an older SDK still get them."""
    import inspect
    try:
        accepted = inspect.signature(create_fn).parameters
    except (TypeError, ValueError):
        accepted = {}
    current = bool(_CURRENT_CLAUDE.search(str(kwargs.get("model", ""))))
    for k in ("temperature", "top_p", "top_k"):
        if k in kwargs and (kwargs[k] is None or current or (accepted and k not in accepted)):
            kwargs.pop(k)
    return kwargs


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


class TicketClassifierComponent(Component, Model, Resolvable):
    """Component for classifying support tickets.

    This component performs multi-class classification of support tickets,
    assigning categories, urgency levels, departments, and sentiment.
    It supports both LLM-based (GPT/Claude) and transformer-based (BERT, RoBERTa) methods.

    Features:
    - Multi-class classification (category, urgency, department, sentiment)
    - LLM-based or transformer-based methods
    - Custom category definitions
    - Confidence scores for each prediction
    - Batch processing
    - Multi-language support
    - Integration with ticketing systems (Zendesk, Intercom, Freshdesk)
    - Cost tracking and estimation

    Use Cases:
    - Support ticket routing and prioritization
    - Automated triage for customer support
    - Ticket categorization for analytics
    - Department assignment
    - Urgency detection for SLA management
    - Multi-channel support ticket processing

    Example:
        ```yaml
        type: dagster_community_components.TicketClassifierComponent
        attributes:
          asset_name: classified_tickets
          method: llm
          llm_provider: openai
          llm_model: gpt-5.4-mini
          api_key: "${OPENAI_API_KEY}"
          input_column: ticket_text
          categories: "technical,billing,account,product,other"
          urgency_levels: "low,medium,high,critical"
          departments: "engineering,finance,customer_success,sales"
          include_confidence: true
        ```
    """

    asset_name: str = Field(
        description="Name of the asset that will hold classified ticket data"
    )

    method: str = Field(
        default="llm",
        description="Classification method: llm (GPT/Claude) or transformer (BERT, RoBERTa)"
    )

    llm_provider: Optional[str] = Field(
        default=None,
        description="LLM provider: openai or anthropic (for method=llm)"
    )

    llm_model: Optional[str] = Field(
        default=None,
        description="LLM model: gpt-5.4-mini, gpt-4, claude-3-haiku, claude-3-5-sonnet (for method=llm)"
    )

    transformer_model: Optional[str] = Field(
        default=None,
        description="Transformer model: bert-base-uncased, distilbert-base-uncased, roberta-base (for method=transformer)"
    )

    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here.")
    api_key: Optional[str] = Field(
        default=None,
        description="API key for LLM method. Use ${OPENAI_API_KEY} or ${ANTHROPIC_API_KEY}"
    )

    input_column: Union[str, int] = Field(
        default="ticket_text",
        description="Column name containing ticket text"
    )

    categories: str = Field(
        default="technical,billing,account,product,general,other",
        description="Comma-separated list of ticket categories"
    )

    urgency_levels: str = Field(
        default="low,medium,high,critical",
        description="Comma-separated list of urgency levels"
    )

    departments: Optional[str] = Field(
        default=None,
        description="Comma-separated list of departments for routing (optional)"
    )

    classify_sentiment: bool = Field(
        default=True,
        description="Include sentiment classification (positive, neutral, negative)"
    )

    include_confidence: bool = Field(
        default=True,
        description="Include confidence scores for classifications"
    )

    include_reasoning: bool = Field(
        default=False,
        description="Include reasoning/explanation for classifications (LLM only)"
    )

    multi_label: bool = Field(
        default=False,
        description="Allow multiple categories per ticket (e.g., technical+billing)"
    )

    confidence_threshold: Optional[float] = Field(
        default=None,
        description="Minimum confidence threshold (0.0-1.0). Below this = 'uncertain'"
    )

    batch_size: int = Field(
        default=50,
        description="Batch size for processing"
    )

    temperature: float = Field(
        default=0.0,
        description="Temperature for LLM (0.0 = deterministic). With Anthropic, ignored on current Claude models (Fable, Opus 5.x / 4.7 / 4.8, Sonnet 5.x, Haiku 5.x) and by Anthropic SDK 2.x, which reject sampling parameters."
    )

    max_tokens: Optional[int] = Field(
        default=200,
        description="Max tokens for LLM response"
    )

    rate_limit_delay: float = Field(
        default=0.1,
        description="Delay in seconds between API calls"
    )

    max_retries: int = Field(
        default=3,
        description="Maximum retries for failed API calls"
    )

    enable_caching: bool = Field(
        default=True,
        description="Cache API responses to avoid redundant calls"
    )

    track_costs: bool = Field(
        default=True,
        description="Track token usage and costs (LLM only)"
    )

    include_metadata_fields: Optional[str] = Field(
        default=None,
        description="Comma-separated list of metadata fields to include in classification (e.g., 'customer_tier,channel')"
    )

    description: Optional[str] = Field(
        default=None,
        description="Asset description"
    )

    group_name: Optional[str] = Field(
        default="ticket_classification",
        description="Asset group for organization"
    )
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
        default=True,
        description="Include sample data preview in metadata"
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

    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset key providing a DataFrame with ticket text to classify")

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' materializes an entire backfill "
            'range in ONE run: the component processes each partition key in the range in turn (filtering '
            'upstream rows by partition_date_column / partition_static_column per key) and concatenates the '
            "results into one DataFrame. 'multi_run' launches one run per partition (optionally capped via "
            "backfill_policy_max_partitions_per_run). Leave unset for Dagster's default (one run per partition, "
            'uncapped). Ignored when no partitioning is configured. COST: total paid-API/LLM calls are the same '
            'as running the partitions separately, but note that when no '
            'partition_date_column/partition_static_column matches, every partition key processes ALL upstream '
            "rows, so a range multiplies calls by the number of partitions. 'single_run' requires a "
            'partition-range-aware IO manager (e.g. a DB-table IO manager with partition_expr set); the default '
            'filesystem IO manager cannot persist one output spanning multiple partitions and will raise a clear '
            'error at materialization time. Per-partition output metadata is overwritten by the last partition in '
            'the range.'
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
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



    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys (no data passed at runtime).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Ticket Classifier', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        model_connection = self.resource_key
        asset_name = self.asset_name
        method = self.method
        llm_provider = self.llm_provider
        llm_model = self.llm_model
        transformer_model = self.transformer_model
        api_key = self.api_key
        input_column = self.input_column
        categories_str = self.categories
        urgency_levels_str = self.urgency_levels
        departments_str = self.departments
        classify_sentiment = self.classify_sentiment
        include_confidence = self.include_confidence
        include_reasoning = self.include_reasoning
        multi_label = self.multi_label
        confidence_threshold = self.confidence_threshold
        batch_size = self.batch_size
        temperature = self.temperature
        max_tokens = self.max_tokens
        rate_limit_delay = self.rate_limit_delay
        max_retries = self.max_retries
        enable_caching = self.enable_caching
        track_costs = self.track_costs
        include_metadata_fields_str = self.include_metadata_fields
        description = self.description or f"Ticket classification using {method}"
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        upstream_asset_key = self.upstream_asset_key

        # Cost per 1M tokens (approximate)
        COST_PER_1M_INPUT = {
            "gpt-4": 30.0,
            "gpt-4-turbo": 10.0,
            "gpt-4o": 5.0,
            "gpt-5.4-mini": 0.75,
            "gpt-4o-mini": 0.15,
            "gpt-3.5-turbo": 0.5,
            "claude-3-opus": 15.0,
            "claude-3-5-sonnet": 3.0,
            "claude-3-sonnet": 3.0,
            "claude-3-haiku": 0.25,
        }
        COST_PER_1M_OUTPUT = {
            "gpt-4": 60.0,
            "gpt-4-turbo": 30.0,
            "gpt-4o": 15.0,
            "gpt-5.4-mini": 4.5,
            "gpt-4o-mini": 0.6,
            "gpt-3.5-turbo": 1.5,
            "claude-3-opus": 75.0,
            "claude-3-5-sonnet": 15.0,
            "claude-3-sonnet": 15.0,
            "claude-3-haiku": 1.25,
        }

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

        # Infer kinds from component name if not explicitly set
        _comp_name = "ticket_classifier"  # component directory name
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



        from dagster import BackfillPolicy as _BackfillPolicy
        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == 'single_run':
            _backfill_policy_obj = _BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == 'multi_run':
            _backfill_policy_obj = _BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        _asset_deco = asset(required_resource_keys={model_connection} if model_connection else None, retry_policy=_retry_policy, 
            key=AssetKey.from_user_string(asset_name),
            description=description,
            partitions_def=partitions_def, backfill_policy=_backfill_policy_obj,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))},
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _ticket_classifier_asset_impl(context: AssetExecutionContext, upstream: pd.DataFrame, _pk=None) -> pd.DataFrame:
            # Filter to current partition if partitioned
            if _pk is not None:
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
            """Asset that classifies support tickets."""

            context.log.info(f"Starting ticket classification with method: {method}")

            input_df = upstream
            context.log.info(f"Received DataFrame: {len(input_df)} rows")

            # Validate input column
            if input_column not in input_df.columns:
                raise ValueError(f"Input column '{input_column}' not found. Available: {list(input_df.columns)}")

            # Parse configuration
            categories = [cat.strip() for cat in categories_str.split(',')]
            urgency_levels = [level.strip() for level in urgency_levels_str.split(',')]
            departments = [dept.strip() for dept in departments_str.split(',')] if departments_str else None
            include_metadata_fields = [field.strip() for field in include_metadata_fields_str.split(',')] if include_metadata_fields_str else []

            context.log.info(f"Categories: {categories}")
            context.log.info(f"Urgency levels: {urgency_levels}")
            if departments:
                context.log.info(f"Departments: {departments}")

            # Extract ticket texts
            tickets = input_df[input_column].astype(str).tolist()
            context.log.info(f"Classifying {len(tickets)} tickets")

            # Results storage
            category_results = []
            urgency_results = []
            department_results = [] if departments else None
            sentiment_results = [] if classify_sentiment else None
            category_confidence = [] if include_confidence else None
            urgency_confidence = [] if include_confidence else None
            department_confidence = [] if include_confidence and departments else None
            sentiment_confidence = [] if include_confidence and classify_sentiment else None
            reasoning_list = [] if include_reasoning else None

            # Token tracking
            total_input_tokens = 0
            total_output_tokens = 0

            if method == "llm":
                context.log.info(f"Using LLM: {llm_provider}/{llm_model}")

                # Validate LLM parameters
                if not llm_provider or not llm_model:
                    raise ValueError("llm_provider and llm_model required for method=llm")

                # Expand API key
                login = _model_login(context, model_connection, sdk=True)
                expanded_api_key = login.get("api_key")
                if api_key and not model_connection:
                    expanded_api_key = os.path.expandvars(api_key)
                    if expanded_api_key == api_key and api_key.startswith('${'):
                        var_name = api_key.strip('${}')
                        raise ValueError(f"Environment variable not set: {var_name}")

                # Build prompt template
                prompt_template = f"""Classify the following support ticket.

Ticket: {{ticket_text}}
"""

                if include_metadata_fields:
                    prompt_template += "\nAdditional Context:\n"
                    for field in include_metadata_fields:
                        prompt_template += f"- {field}: {{{field}}}\n"

                prompt_template += f"""
Classification Required:
1. Category (choose {"one or more" if multi_label else "one"}): {', '.join(categories)}
2. Urgency Level: {', '.join(urgency_levels)}
"""

                if departments:
                    prompt_template += f"3. Department: {', '.join(departments)}\n"

                if classify_sentiment:
                    prompt_template += "4. Sentiment: positive, neutral, negative\n"

                prompt_template += """
Return your classification as JSON:
{
  "category": """

                if multi_label:
                    prompt_template += '["category1", "category2"]'
                else:
                    prompt_template += '"category"'

                prompt_template += """,
  "urgency": "level","""

                if departments:
                    prompt_template += """
  "department": "dept","""

                if classify_sentiment:
                    prompt_template += """
  "sentiment": "sentiment","""

                if include_confidence:
                    prompt_template += """
  "confidence": {
    "category": 0.0-1.0,
    "urgency": 0.0-1.0"""
                    if departments:
                        prompt_template += """,
    "department": 0.0-1.0"""
                    if classify_sentiment:
                        prompt_template += """,
    "sentiment": 0.0-1.0"""
                    prompt_template += "\n  }"

                if include_reasoning:
                    prompt_template += """,
  "reasoning": "brief explanation of classification" """

                prompt_template += "\n}"

                # Initialize LLM client
                if llm_provider == "openai":
                    try:
                        import openai
                        client = openai.OpenAI(api_key=expanded_api_key, base_url=login.get("base_url"))
                    except ImportError:
                        raise ImportError("openai not installed. Install with: pip install openai")

                elif llm_provider == "anthropic":
                    try:
                        import anthropic
                        client = anthropic.Anthropic(api_key=expanded_api_key, base_url=login.get("base_url"))
                    except ImportError:
                        raise ImportError("anthropic not installed. Install with: pip install anthropic")
                else:
                    raise ValueError(f"Unsupported LLM provider: {llm_provider}")

                # Process each ticket
                for idx, row in input_df.iterrows():
                    ticket_text = str(row[input_column])

                    # Build context with metadata fields
                    context_vars = {"ticket_text": ticket_text}
                    for field in include_metadata_fields:
                        if field in row.index:
                            context_vars[field] = str(row[field])

                    prompt = prompt_template
                    for _k, _v in context_vars.items():
                        prompt = prompt.replace("{" + _k + "}", str(_v))

                    # Call LLM with retry logic
                    attempt = 0
                    success = False

                    while attempt < max_retries and not success:
                        try:
                            # Call LLM
                            if llm_provider == "openai":
                                response = _openai_create(client.chat.completions.create,
                                    model=llm_model,
                                    messages=[
                                        {"role": "system", "content": "You are a support ticket classification expert. Always return valid JSON."},
                                        {"role": "user", "content": prompt}
                                    ],
                                    temperature=temperature,
                                    max_tokens=max_tokens,
                                    response_format={"type": "json_object"}
                                )
                                result_text, _ = split_reasoning(response.choices[0].message.content)  # drop <think>...</think> before JSON parsing
                                total_input_tokens += response.usage.prompt_tokens
                                total_output_tokens += response.usage.completion_tokens

                            elif llm_provider == "anthropic":
                                response = client.messages.create(**_drop_unsupported_sampling(client.messages.create, dict(
                                    model=llm_model,
                                    max_tokens=max_tokens or 500,
                                    temperature=temperature,
                                    messages=[{"role": "user", "content": prompt}]
                                )))
                                result_text = response.content[0].text
                                total_input_tokens += response.usage.input_tokens
                                total_output_tokens += response.usage.output_tokens

                            # Parse JSON result
                            result = json.loads(result_text)

                            # Extract category
                            category = result.get('category', 'other')
                            if multi_label and isinstance(category, list):
                                category_results.append(','.join(category))
                            else:
                                if isinstance(category, list):
                                    category = category[0]
                                category_results.append(category)

                            # Extract urgency
                            urgency_results.append(result.get('urgency', 'medium'))

                            # Extract department
                            if departments:
                                department_results.append(result.get('department', departments[0]))

                            # Extract sentiment
                            if classify_sentiment:
                                sentiment_results.append(result.get('sentiment', 'neutral'))

                            # Extract confidence scores
                            if include_confidence:
                                confidence = result.get('confidence', {})
                                category_confidence.append(float(confidence.get('category', 1.0)))
                                urgency_confidence.append(float(confidence.get('urgency', 1.0)))
                                if departments:
                                    department_confidence.append(float(confidence.get('department', 1.0)))
                                if classify_sentiment:
                                    sentiment_confidence.append(float(confidence.get('sentiment', 1.0)))

                            # Extract reasoning
                            if include_reasoning:
                                reasoning_list.append(result.get('reasoning', ''))

                            success = True

                        except Exception as e:
                            attempt += 1
                            if attempt < max_retries:
                                wait_time = (2 ** attempt) * rate_limit_delay
                                context.log.warning(f"Error classifying ticket {idx}: {e}. Retrying in {wait_time}s...")
                                time.sleep(wait_time)
                            else:
                                context.log.error(f"Failed to classify ticket {idx} after {max_retries} attempts: {e}")
                                # Add default values
                                category_results.append('other')
                                urgency_results.append('medium')
                                if departments:
                                    department_results.append(departments[0])
                                if classify_sentiment:
                                    sentiment_results.append('neutral')
                                if include_confidence:
                                    category_confidence.append(0.0)
                                    urgency_confidence.append(0.0)
                                    if departments:
                                        department_confidence.append(0.0)
                                    if classify_sentiment:
                                        sentiment_confidence.append(0.0)
                                if include_reasoning:
                                    reasoning_list.append('')

                    if idx % 10 == 0 and idx > 0:
                        context.log.info(f"Processed {idx}/{len(tickets)}")

                    # Rate limiting
                    if rate_limit_delay > 0 and success:
                        time.sleep(rate_limit_delay)

            elif method == "transformer":
                context.log.info(f"Using transformer model: {transformer_model or 'default'}")

                try:
                    from transformers import pipeline
                    import torch

                    # Load classification pipeline
                    model_name = transformer_model or "bert-base-uncased"
                    context.log.info(f"Loading model: {model_name}")

                    # For this demo, we'll use zero-shot classification for categories and urgency
                    classifier = pipeline("zero-shot-classification", model="facebook/bart-large-mnli")

                    # Process in batches
                    for i in range(0, len(tickets), batch_size):
                        batch = tickets[i:i + batch_size]
                        context.log.info(f"Processing batch {i // batch_size + 1}/{(len(tickets) - 1) // batch_size + 1}")

                        for ticket_text in batch:
                            # Classify category
                            cat_result = classifier(ticket_text, categories, multi_label=multi_label)
                            if multi_label:
                                # Get top scoring categories
                                top_cats = [cat_result['labels'][i] for i in range(min(3, len(cat_result['labels']))) if cat_result['scores'][i] > 0.5]
                                category_results.append(','.join(top_cats) if top_cats else cat_result['labels'][0])
                            else:
                                category_results.append(cat_result['labels'][0])

                            if include_confidence:
                                category_confidence.append(float(cat_result['scores'][0]))

                            # Classify urgency
                            urgency_result = classifier(ticket_text, urgency_levels)
                            urgency_results.append(urgency_result['labels'][0])
                            if include_confidence:
                                urgency_confidence.append(float(urgency_result['scores'][0]))

                            # Classify department
                            if departments:
                                dept_result = classifier(ticket_text, departments)
                                department_results.append(dept_result['labels'][0])
                                if include_confidence:
                                    department_confidence.append(float(dept_result['scores'][0]))

                            # Classify sentiment
                            if classify_sentiment:
                                sentiment_pipeline = pipeline("sentiment-analysis")
                                sent_result = sentiment_pipeline(ticket_text)[0]
                                label = sent_result['label'].lower()
                                if 'positive' in label or label == 'label_1':
                                    sentiment_results.append('positive')
                                elif 'negative' in label or label == 'label_0':
                                    sentiment_results.append('negative')
                                else:
                                    sentiment_results.append('neutral')
                                if include_confidence:
                                    sentiment_confidence.append(float(sent_result['score']))

                except ImportError:
                    raise ImportError("transformers not installed. Install with: pip install transformers torch")

            else:
                raise ValueError(f"Unknown method: {method}")

            # Apply confidence threshold
            if confidence_threshold and include_confidence:
                for i in range(len(category_results)):
                    if category_confidence[i] < confidence_threshold:
                        category_results[i] = 'uncertain'
                    if urgency_confidence[i] < confidence_threshold:
                        urgency_results[i] = 'uncertain'

            # Create result DataFrame
            result_df = input_df.copy()
            result_df['ticket_category'] = category_results
            result_df['ticket_urgency'] = urgency_results

            if include_confidence:
                result_df['category_confidence'] = category_confidence
                result_df['urgency_confidence'] = urgency_confidence

            if departments:
                result_df['ticket_department'] = department_results
                if include_confidence:
                    result_df['department_confidence'] = department_confidence

            if classify_sentiment:
                result_df['ticket_sentiment'] = sentiment_results
                if include_confidence:
                    result_df['sentiment_confidence'] = sentiment_confidence

            if include_reasoning:
                result_df['classification_reasoning'] = reasoning_list

            context.log.info(f"Classification complete: {len(result_df)} tickets classified")

            # Calculate statistics
            category_counts = pd.Series(category_results).value_counts().to_dict()
            urgency_counts = pd.Series(urgency_results).value_counts().to_dict()

            # Calculate costs
            cost_input = 0.0
            cost_output = 0.0
            if track_costs and method == "llm" and total_input_tokens > 0:
                for key in COST_PER_1M_INPUT.keys():
                    if key in llm_model:
                        cost_input = (total_input_tokens / 1_000_000) * COST_PER_1M_INPUT[key]
                        cost_output = (total_output_tokens / 1_000_000) * COST_PER_1M_OUTPUT[key]
                        break

            total_cost = cost_input + cost_output

            # Metadata
            metadata = {
                "method": method,
                "model": llm_model or transformer_model or "default",
                "num_classified": len(result_df),
                "category_distribution": category_counts,
                "urgency_distribution": urgency_counts,
            }

            if method == "llm" and track_costs:
                metadata["total_input_tokens"] = total_input_tokens
                metadata["total_output_tokens"] = total_output_tokens
                metadata["estimated_cost_usd"] = f"${total_cost:.4f}"

            if include_confidence:
                metadata["avg_category_confidence"] = float(sum(category_confidence) / len(category_confidence))
                metadata["avg_urgency_confidence"] = float(sum(urgency_confidence) / len(urgency_confidence))

            if departments:
                dept_counts = pd.Series(department_results).value_counts().to_dict()
                metadata["department_distribution"] = dept_counts

            if classify_sentiment:
                sentiment_counts = pd.Series(sentiment_results).value_counts().to_dict()
                metadata["sentiment_distribution"] = sentiment_counts

            if include_preview and len(result_df) > 0:
                context.add_output_metadata({
                        **metadata,
                        "preview": MetadataValue.md(result_df.head(10).to_markdown())
                    })
                return result_df
            else:
                context.add_output_metadata(metadata)
            # Build column schema metadata
            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
            _col_schema = TableSchema(columns=[
                TableColumn(name=str(col), type=str(result_df.dtypes[col]))
                for col in result_df.columns
            ])
            _metadata = {
                "dagster/row_count": MetadataValue.int(len(result_df)),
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
            context.add_output_metadata(_metadata)
            return result_df

        @_asset_deco
        def ticket_classifier_asset(context: AssetExecutionContext, upstream: pd.DataFrame) -> pd.DataFrame:
            _keys = list(context.partition_keys) if (context.has_partition_key or context.has_partition_key_range) else [None]
            if len(_keys) == 1:
                return _ticket_classifier_asset_impl(context, upstream, _keys[0])
            context.log.info(f'Processing {len(_keys)} partition keys in one run (backfill range)')
            return pd.concat([_ticket_classifier_asset_impl(context, upstream, _k) for _k in _keys], ignore_index=True)

        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[ticket_classifier_asset])


        return Definitions(assets=[ticket_classifier_asset], asset_checks=list(_schema_checks))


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

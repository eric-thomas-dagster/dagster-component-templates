"""Priority Scorer Component.

Score ticket priority/urgency using LLM-based, ML-based (logistic regression, XGBoost),
or rule-based methods with SLA breach prediction and escalation triggers.
"""

import os
import json
import time
from typing import Any, Dict, List, Optional, Union
from datetime import datetime, timedelta
import pandas as pd
import numpy as np

from dagster import (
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


# --- backfill_policy support -------------------------------------------------
# A single_run backfill hands the asset a whole partition RANGE, on which
# `context.partition_key` raises. The compute below was written against one
# key at a time, so a range is run key-by-key through a thin context proxy and
# the per-partition frames are concatenated.
from typing import Literal  # noqa: E402,F401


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


class _SinglePartitionContext:
    """Presents ONE partition key of a range run to compute code that reads
    ``context.partition_key``; everything else delegates to the real context.
    ``add_output_metadata`` is captured (the real context only accepts one call
    per output) and merged by ``_run_per_partition``."""

    def __init__(self, context, partition_key):
        self._ctx = context
        self._key = partition_key
        self.captured_metadata = {}

    @property
    def has_partition_key(self):
        return self._key is not None

    @property
    def has_partition_key_range(self):
        return False

    @property
    def partition_key(self):
        if self._key is None:
            raise AttributeError("no partition key on this run")
        return self._key

    @property
    def partition_keys(self):
        return [] if self._key is None else [self._key]

    def add_output_metadata(self, metadata, output_name=None, mapping_key=None):
        self.captured_metadata.update(metadata or {})

    def __getattr__(self, name):
        return getattr(self._ctx, name)


def _run_per_partition(context, compute, partitions_def, loop, args, kwargs):
    """Run ``compute(context, *args, **kwargs)``; for a multi-partition range
    run it once per key (when ``loop``) and concatenate the DataFrames."""
    import pandas as pd
    from dagster import MetadataValue, Output

    if not (context.has_partition_key or context.has_partition_key_range):
        return compute(context, *args, **kwargs)
    keys = list(context.partition_keys)
    if len(keys) <= 1 and context.has_partition_key:
        return compute(context, *args, **kwargs)  # ordinary single-partition run

    if not loop:
        # Partition key does not change the computation: run once.
        proxy = _SinglePartitionContext(context, None)
        result = compute(proxy, *args, **kwargs)
        if isinstance(result, Output):
            proxy.captured_metadata.update(result.metadata or {})
            result = result.value
        if proxy.captured_metadata:
            context.add_output_metadata(proxy.captured_metadata)
        return result

    frames, merged = [], {}
    for key in keys:
        if hasattr(partitions_def, "partitions_defs") and not hasattr(key, "keys_by_dimension"):
            key = partitions_def.get_partition_key_from_str(key)
        proxy = _SinglePartitionContext(context, key)
        result = compute(proxy, *args, **kwargs)
        merged.update(proxy.captured_metadata)
        if isinstance(result, Output):
            merged.update(result.metadata or {})
            result = result.value
        if not isinstance(result, pd.DataFrame):
            raise TypeError(
                f"backfill_policy='single_run' needs a DataFrame result per partition; "
                f"got {type(result).__name__} for partition {key!r}"
            )
        result = result.copy()
        if "_partition_key" not in result.columns:
            result["_partition_key"] = str(key)
        frames.append(result)
    merged["partition_keys"] = MetadataValue.json([str(k) for k in keys])
    context.add_output_metadata(merged)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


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


class PriorityScorerComponent(Component, Model, Resolvable):
    """Component for scoring ticket priority and predicting SLA breaches.

    This component calculates priority scores (0-100 or P1/P2/P3/P4) using multiple
    methods: LLM-based, ML-based (logistic regression, XGBoost), or rule-based.
    It considers ticket text, customer tier, sentiment, entities, and SLA requirements.

    Features:
    - Multiple scoring methods: LLM, ML (logistic/XGBoost), or rules
    - Priority scores: numeric (0-100) or categorical (P1/P2/P3/P4)
    - SLA breach prediction
    - Customer tier weighting
    - Escalation triggers
    - Explainability: Show factors contributing to score
    - Multi-factor scoring (text, sentiment, customer tier, entities)

    Use Cases:
    - Support ticket prioritization
    - SLA compliance monitoring
    - Escalation queue management
    - Resource allocation optimization
    - Response time prediction
    - Customer success scoring
    - Issue severity assessment

    Example:
        ```yaml
        type: dagster_community_components.PriorityScorerComponent
        attributes:
          asset_name: prioritized_tickets
          method: rules
          input_columns: "ticket_text,customer_tier,sentiment_score"
          priority_levels: "P1,P2,P3,P4"
          sla_hours: '{"enterprise": 4, "pro": 24, "basic": 72}'
          escalation_threshold: 80
          include_explanation: true
        ```
    """

    asset_name: str = Field(
        description="Name of the asset that will hold prioritized ticket data"
    )

    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream DataFrame asset key providing the rows to score.",
    )

    method: str = Field(
        default="rules",
        description="Scoring method: llm, ml (logistic/XGBoost), or rules"
    )

    llm_provider: Optional[str] = Field(
        default=None,
        description="LLM provider: openai or anthropic (for method=llm)"
    )

    llm_model: Optional[str] = Field(
        default=None,
        description="LLM model name (for method=llm)"
    )

    ml_model: Optional[str] = Field(
        default=None,
        description="ML model: logistic_regression, xgboost, or random_forest (for method=ml)"
    )

    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here.")
    api_key: Optional[str] = Field(
        default=None,
        description="API key for LLM method"
    )

    input_columns: Union[str, int] = Field(
        default="ticket_text",
        description="Comma-separated list of columns to use for scoring"
    )

    priority_levels: str = Field(
        default="P1,P2,P3,P4",
        description="Comma-separated priority levels or 'numeric' for 0-100 scores"
    )

    sla_hours: Optional[str] = Field(
        default=None,
        description="JSON dict mapping customer tier to SLA hours: {\"enterprise\": 4, \"pro\": 24, \"basic\": 72}"
    )

    customer_tier_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column name for customer tier (e.g., 'customer_tier')"
    )

    sentiment_score_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column name for sentiment score (for weighting)"
    )

    urgency_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column name for urgency level (from classification)"
    )

    escalation_threshold: Optional[float] = Field(
        default=80.0,
        description="Priority score threshold for escalation (0-100)"
    )

    predict_sla_breach: bool = Field(
        default=True,
        description="Predict if ticket will breach SLA"
    )

    include_explanation: bool = Field(
        default=True,
        description="Include explanation of priority score factors"
    )

    tier_weights: Optional[str] = Field(
        default=None,
        description="JSON dict of tier weight multipliers: {\"enterprise\": 1.5, \"pro\": 1.2, \"basic\": 1.0}"
    )

    urgency_weights: Optional[str] = Field(
        default=None,
        description="JSON dict of urgency weight multipliers: {\"critical\": 2.0, \"high\": 1.5, \"medium\": 1.0, \"low\": 0.5}"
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
        default=300,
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

    track_costs: bool = Field(
        default=True,
        description="Track token usage and costs (LLM only)"
    )

    description: Optional[str] = Field(
        default=None,
        description="Asset description"
    )

    group_name: Optional[str] = Field(
        default="priority_scoring",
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

    deps: Optional[list[str]] = Field(default=None, description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])")

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' materializes an entire backfill range in one run: the analysis runs once per partition in the range, each on the upstream rows filtered to that partition (via partition_date_column / partition_static_column), and the per-partition outputs are concatenated with a '_partition_key' column added. 'multi_run' launches one run per partition (optionally capped via backfill_policy_max_partitions_per_run). Leave unset for Dagster's default (one run per partition, uncapped). Ignored when partition_type is not set. 'single_run' requires a partition-range-aware IO manager (e.g. a DB-table IO manager with partition_expr set) -- a generic filesystem/default IO manager cannot persist a single_run output spanning multiple partitions and will raise a clear error at materialization time. If neither partition_date_column nor partition_static_column is set the partition key does not change the computation, so a range runs the analysis once. Components that persist side effects (e.g. model files) write them once per partition, so the last partition in the range wins."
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
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Priority Scorer', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        model_connection = self.resource_key
        asset_name = self.asset_name
        upstream_asset_key = self.upstream_asset_key
        method = self.method
        llm_provider = self.llm_provider
        llm_model = self.llm_model
        ml_model = self.ml_model
        api_key = self.api_key
        input_columns_str = self.input_columns
        priority_levels_str = self.priority_levels
        sla_hours_str = self.sla_hours
        customer_tier_column = self.customer_tier_column
        sentiment_score_column = self.sentiment_score_column
        urgency_column = self.urgency_column
        escalation_threshold = self.escalation_threshold
        predict_sla_breach = self.predict_sla_breach
        include_explanation = self.include_explanation
        tier_weights_str = self.tier_weights
        urgency_weights_str = self.urgency_weights
        batch_size = self.batch_size
        temperature = self.temperature
        max_tokens = self.max_tokens
        rate_limit_delay = self.rate_limit_delay
        max_retries = self.max_retries
        track_costs = self.track_costs
        description = self.description or f"Priority scoring using {method}"
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows

        # Cost per 1M tokens
        COST_PER_1M_INPUT = {
            "gpt-4": 30.0, "gpt-4-turbo": 10.0, "gpt-4o": 5.0, "gpt-5.4-mini": 0.75, "gpt-4o-mini": 0.15, "gpt-3.5-turbo": 0.5,
            "claude-3-opus": 15.0, "claude-3-5-sonnet": 3.0, "claude-3-sonnet": 3.0, "claude-3-haiku": 0.25,
        }
        COST_PER_1M_OUTPUT = {
            "gpt-4": 60.0, "gpt-4-turbo": 30.0, "gpt-4o": 15.0, "gpt-5.4-mini": 4.5, "gpt-4o-mini": 0.6, "gpt-3.5-turbo": 1.5,
            "claude-3-opus": 75.0, "claude-3-5-sonnet": 15.0, "claude-3-sonnet": 15.0, "claude-3-haiku": 1.25,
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
        _comp_name = "priority_scorer"  # component directory name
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



        from dagster import AssetIn
        _ins = (
            {"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))}
            if upstream_asset_key
            else None
        )

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )
        _deco_priority_scorer_asset = asset(required_resource_keys={model_connection} if model_connection else None, retry_policy=_retry_policy,
            key=AssetKey.from_user_string(asset_name),
            description=description,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            ins=_ins,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def priority_scorer_asset_compute(context: AssetExecutionContext, **kwargs) -> pd.DataFrame:
            """Asset that scores ticket priority."""

            context.log.info(f"Starting priority scoring with method: {method}")

            # Get input DataFrame
            input_df = None
            for key, value in kwargs.items():
                if isinstance(value, pd.DataFrame):
                    input_df = value
                    context.log.info(f"Received DataFrame from '{key}': {len(value)} rows")
                    break

            if input_df is None:
                raise ValueError("Priority Scorer requires an upstream DataFrame")

            # Filter to current partition if partitioned
            if context.has_partition_key:
                _pk = context.partition_key
                _is_multi = hasattr(_pk, "keys_by_dimension")
                _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                if partition_date_column and partition_date_column in input_df.columns and _date_key:
                    _in_dates = _in_partition_dates(context, input_df[partition_date_column], _date_key)
                    input_df = input_df[_in_dates]
                if partition_static_column and partition_static_column in input_df.columns and _static_key:
                    input_df = input_df[input_df[partition_static_column].astype(str) == _static_key]
                elif partition_static_column and partition_static_column in input_df.columns and not _is_multi:
                    input_df = input_df[input_df[partition_static_column].astype(str) == str(_pk)]

            # Parse configuration
            input_columns = [col.strip() for col in input_columns_str.split(',')]
            priority_levels = None if priority_levels_str == "numeric" else [level.strip() for level in priority_levels_str.split(',')]

            sla_hours = {}
            if sla_hours_str:
                try:
                    sla_hours = json.loads(sla_hours_str)
                except json.JSONDecodeError:
                    context.log.warning(f"Failed to parse sla_hours: {sla_hours_str}")

            tier_weights = {"enterprise": 1.5, "pro": 1.2, "basic": 1.0}
            if tier_weights_str:
                try:
                    tier_weights = json.loads(tier_weights_str)
                except json.JSONDecodeError:
                    context.log.warning(f"Failed to parse tier_weights: {tier_weights_str}")

            urgency_weights = {"critical": 2.0, "high": 1.5, "medium": 1.0, "low": 0.5}
            if urgency_weights_str:
                try:
                    urgency_weights = json.loads(urgency_weights_str)
                except json.JSONDecodeError:
                    context.log.warning(f"Failed to parse urgency_weights: {urgency_weights_str}")

            context.log.info(f"Scoring {len(input_df)} tickets")

            # Validate input columns
            for col in input_columns:
                if col not in input_df.columns:
                    context.log.warning(f"Input column '{col}' not found in DataFrame")

            # Results storage
            priority_scores = []
            priority_labels = []
            sla_breach_predictions = []
            explanations = []
            total_input_tokens = 0
            total_output_tokens = 0

            if method == "llm":
                context.log.info(f"Using LLM: {llm_provider}/{llm_model}")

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
                prompt_template = """Analyze the following support ticket and assign a priority score.

Ticket Information:
"""
                for col in input_columns:
                    prompt_template += f"- {col}: {{{col}}}\n"

                if customer_tier_column:
                    prompt_template += f"- Customer Tier: {{{customer_tier_column}}}\n"
                if sentiment_score_column:
                    prompt_template += f"- Sentiment Score: {{{sentiment_score_column}}}\n"
                if urgency_column:
                    prompt_template += f"- Urgency: {{{urgency_column}}}\n"

                prompt_template += "\n"

                if sla_hours:
                    prompt_template += f"SLA Requirements: {json.dumps(sla_hours)} hours by tier\n"

                prompt_template += f"""
Priority Assignment:
"""
                if priority_levels:
                    prompt_template += f"Levels: {', '.join(priority_levels)}\n"
                else:
                    prompt_template += "Score: 0-100 (0=lowest, 100=highest)\n"

                prompt_template += """
Consider:
1. Issue severity and impact
2. Customer tier and SLA requirements
3. Urgency and time sensitivity
4. Sentiment (negative = higher priority)
5. Business impact

Return your analysis as JSON:
{
  "priority_score": 0-100,
"""
                if priority_levels:
                    prompt_template += f"""  "priority_level": "one of {', '.join(priority_levels)}",
"""
                if predict_sla_breach:
                    prompt_template += """  "sla_breach_likely": true/false,
"""
                if include_explanation:
                    prompt_template += """  "explanation": "brief explanation of score",
  "factors": ["factor1", "factor2", ...]
"""
                prompt_template += "}"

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

                # Process each row
                for idx, row in input_df.iterrows():
                    # Build context
                    context_vars = {}
                    for col in input_columns:
                        if col in row.index:
                            context_vars[col] = str(row[col])
                    if customer_tier_column and customer_tier_column in row.index:
                        context_vars[customer_tier_column] = str(row[customer_tier_column])
                    if sentiment_score_column and sentiment_score_column in row.index:
                        context_vars[sentiment_score_column] = str(row[sentiment_score_column])
                    if urgency_column and urgency_column in row.index:
                        context_vars[urgency_column] = str(row[urgency_column])

                    prompt = prompt_template.format(**context_vars)

                    attempt = 0
                    success = False

                    while attempt < max_retries and not success:
                        try:
                            # Call LLM
                            if llm_provider == "openai":
                                response = _openai_create(client.chat.completions.create,
                                    model=llm_model,
                                    messages=[
                                        {"role": "system", "content": "You are a support ticket prioritization expert. Always return valid JSON."},
                                        {"role": "user", "content": prompt}
                                    ],
                                    temperature=temperature,
                                    max_tokens=max_tokens,
                                    response_format={"type": "json_object"}
                                )
                                result_text = response.choices[0].message.content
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

                            priority_scores.append(float(result.get('priority_score', 50)))
                            priority_labels.append(result.get('priority_level', 'P3'))
                            sla_breach_predictions.append(result.get('sla_breach_likely', False))

                            if include_explanation:
                                explanation = result.get('explanation', '')
                                factors = result.get('factors', [])
                                explanations.append(f"{explanation} | Factors: {', '.join(factors)}")

                            success = True

                        except Exception as e:
                            attempt += 1
                            if attempt < max_retries:
                                wait_time = (2 ** attempt) * rate_limit_delay
                                context.log.warning(f"Error scoring ticket {idx}: {e}. Retrying in {wait_time}s...")
                                time.sleep(wait_time)
                            else:
                                context.log.error(f"Failed to score ticket {idx} after {max_retries} attempts: {e}")
                                priority_scores.append(50.0)
                                priority_labels.append('P3')
                                sla_breach_predictions.append(False)
                                if include_explanation:
                                    explanations.append('')

                    if idx % 10 == 0 and idx > 0:
                        context.log.info(f"Processed {idx}/{len(input_df)}")

                    if rate_limit_delay > 0 and success:
                        time.sleep(rate_limit_delay)

            elif method == "ml":
                context.log.info(f"Using ML model: {ml_model or 'logistic_regression'}")

                try:
                    from sklearn.preprocessing import StandardScaler
                    from sklearn.linear_model import LogisticRegression
                    from sklearn.ensemble import RandomForestClassifier

                    # For demo purposes, we'll create a simple scoring model
                    # In production, you'd load a pre-trained model
                    model_type = ml_model or "logistic_regression"

                    # Extract features
                    features = []
                    for _, row in input_df.iterrows():
                        feature_vec = []

                        # Text length feature
                        for col in input_columns:
                            if col in row.index:
                                text = str(row[col])
                                feature_vec.append(len(text))
                                feature_vec.append(len(text.split()))

                        # Customer tier feature
                        if customer_tier_column and customer_tier_column in row.index:
                            tier = str(row[customer_tier_column]).lower()
                            tier_weight = tier_weights.get(tier, 1.0)
                            feature_vec.append(tier_weight)
                        else:
                            feature_vec.append(1.0)

                        # Sentiment feature
                        if sentiment_score_column and sentiment_score_column in row.index:
                            feature_vec.append(float(row[sentiment_score_column]))
                        else:
                            feature_vec.append(0.5)

                        # Urgency feature
                        if urgency_column and urgency_column in row.index:
                            urgency = str(row[urgency_column]).lower()
                            urgency_weight = urgency_weights.get(urgency, 1.0)
                            feature_vec.append(urgency_weight)
                        else:
                            feature_vec.append(1.0)

                        features.append(feature_vec)

                    features_array = np.array(features)

                    # Simple heuristic scoring (replace with actual trained model)
                    # Normalize and weight features
                    if len(features_array) > 0:
                        for i in range(len(features_array)):
                            # Calculate priority score based on features
                            text_length = min(features_array[i][0] / 1000, 1.0)
                            tier_weight = features_array[i][2] if len(features_array[i]) > 2 else 1.0
                            sentiment = features_array[i][3] if len(features_array[i]) > 3 else 0.5
                            urgency_weight = features_array[i][4] if len(features_array[i]) > 4 else 1.0

                            # Score formula (can be replaced with ML model prediction)
                            base_score = 50
                            score = base_score
                            score += (1.0 - sentiment) * 20  # Negative sentiment increases priority
                            score += text_length * 10  # Longer tickets may be more complex
                            score *= tier_weight  # Tier multiplier
                            score *= urgency_weight  # Urgency multiplier

                            score = min(max(score, 0), 100)  # Clamp to 0-100
                            priority_scores.append(float(score))

                            # Map to priority level
                            if priority_levels:
                                if score >= 80:
                                    priority_labels.append(priority_levels[0])  # P1
                                elif score >= 60:
                                    priority_labels.append(priority_levels[1] if len(priority_levels) > 1 else priority_levels[0])  # P2
                                elif score >= 40:
                                    priority_labels.append(priority_levels[2] if len(priority_levels) > 2 else priority_levels[0])  # P3
                                else:
                                    priority_labels.append(priority_levels[3] if len(priority_levels) > 3 else priority_levels[-1])  # P4

                            # SLA breach prediction (simple heuristic)
                            if predict_sla_breach:
                                sla_breach_predictions.append(score >= 70)

                            if include_explanation:
                                factors = []
                                if sentiment < 0.4:
                                    factors.append("negative sentiment")
                                if urgency_weight > 1.2:
                                    factors.append("high urgency")
                                if tier_weight > 1.2:
                                    factors.append("premium customer")
                                explanations.append(f"Score: {score:.1f} | Factors: {', '.join(factors)}")

                except ImportError:
                    raise ImportError("scikit-learn not installed. Install with: pip install scikit-learn")

            elif method == "rules":
                context.log.info("Using rule-based scoring")

                # Rule-based scoring
                for _, row in input_df.iterrows():
                    base_score = 50.0

                    # Text analysis
                    text_content = ""
                    for col in input_columns:
                        if col in row.index:
                            text_content += str(row[col]) + " "

                    text_content = text_content.lower()

                    # Urgency keywords
                    urgent_keywords = ["urgent", "critical", "emergency", "asap", "immediately", "down", "broken", "not working"]
                    high_priority_keywords = ["important", "priority", "soon", "issue", "problem", "error"]

                    urgent_count = sum(1 for keyword in urgent_keywords if keyword in text_content)
                    high_priority_count = sum(1 for keyword in high_priority_keywords if keyword in text_content)

                    base_score += urgent_count * 15
                    base_score += high_priority_count * 5

                    # Customer tier
                    if customer_tier_column and customer_tier_column in row.index:
                        tier = str(row[customer_tier_column]).lower()
                        tier_weight = tier_weights.get(tier, 1.0)
                        base_score *= tier_weight

                    # Sentiment
                    if sentiment_score_column and sentiment_score_column in row.index:
                        sentiment = float(row[sentiment_score_column])
                        # Negative sentiment increases priority
                        base_score += (1.0 - sentiment) * 15

                    # Urgency
                    if urgency_column and urgency_column in row.index:
                        urgency = str(row[urgency_column]).lower()
                        urgency_weight = urgency_weights.get(urgency, 1.0)
                        base_score *= urgency_weight

                    # Clamp score
                    base_score = min(max(base_score, 0), 100)
                    priority_scores.append(float(base_score))

                    # Map to priority level
                    if priority_levels:
                        if base_score >= 80:
                            priority_labels.append(priority_levels[0])
                        elif base_score >= 60:
                            priority_labels.append(priority_levels[1] if len(priority_levels) > 1 else priority_levels[0])
                        elif base_score >= 40:
                            priority_labels.append(priority_levels[2] if len(priority_levels) > 2 else priority_levels[0])
                        else:
                            priority_labels.append(priority_levels[3] if len(priority_levels) > 3 else priority_levels[-1])

                    # SLA breach prediction
                    if predict_sla_breach:
                        sla_breach_predictions.append(base_score >= 70)

                    # Explanation
                    if include_explanation:
                        factors = []
                        if urgent_count > 0:
                            factors.append(f"{urgent_count} urgent keywords")
                        if high_priority_count > 0:
                            factors.append(f"{high_priority_count} priority keywords")
                        if customer_tier_column and customer_tier_column in row.index:
                            factors.append(f"{row[customer_tier_column]} tier")
                        if urgency_column and urgency_column in row.index:
                            factors.append(f"{row[urgency_column]} urgency")
                        explanations.append(f"Score: {base_score:.1f} | Factors: {', '.join(factors)}")

            else:
                raise ValueError(f"Unknown method: {method}")

            # Create result DataFrame
            result_df = input_df.copy()
            result_df['priority_score'] = priority_scores

            if priority_levels:
                result_df['priority_level'] = priority_labels

            if predict_sla_breach:
                result_df['sla_breach_likely'] = sla_breach_predictions

            if include_explanation:
                result_df['priority_explanation'] = explanations

            # Escalation flag
            if escalation_threshold is not None:
                result_df['requires_escalation'] = [score >= escalation_threshold for score in priority_scores]

            context.log.info(f"Priority scoring complete: {len(result_df)} tickets scored")

            # Calculate statistics
            avg_score = sum(priority_scores) / len(priority_scores) if priority_scores else 0
            high_priority_count = sum(1 for score in priority_scores if score >= 70)
            escalation_count = sum(1 for score in priority_scores if score >= escalation_threshold) if escalation_threshold else 0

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
                "model": llm_model or ml_model or "rules",
                "num_scored": len(result_df),
                "avg_priority_score": float(avg_score),
                "high_priority_count": high_priority_count,
                "escalation_count": escalation_count,
            }

            if method == "llm" and track_costs:
                metadata["total_input_tokens"] = total_input_tokens
                metadata["total_output_tokens"] = total_output_tokens
                metadata["estimated_cost_usd"] = f"${total_cost:.4f}"

            if priority_levels:
                level_counts = pd.Series(priority_labels).value_counts().to_dict()
                metadata["priority_level_distribution"] = level_counts

            if predict_sla_breach:
                breach_count = sum(sla_breach_predictions)
                metadata["predicted_sla_breaches"] = breach_count
                metadata["breach_rate"] = f"{breach_count / len(result_df) * 100:.1f}%"

            if include_preview and len(result_df) > 0:
                try:
                    _prev = result_df.sample(min(preview_rows, len(result_df))) if len(result_df) > preview_rows * 10 else result_df.head(preview_rows)
                    metadata['preview'] = MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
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
                    _upstream_cols = set(input_df.columns)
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
        @_deco_priority_scorer_asset
        def priority_scorer_asset(context: AssetExecutionContext, **kwargs) -> pd.DataFrame:
            return _run_per_partition(context, priority_scorer_asset_compute, partitions_def, bool(partition_date_column or partition_static_column), [], kwargs)


        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[priority_scorer_asset])


        return Definitions(assets=[priority_scorer_asset], asset_checks=list(_schema_checks))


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

"""GeminiLLMComponent — native (no-LiteLLM) Google Gemini text LLM.

Per-row text generation with Gemini models (gemini-3.8-flash, gemini-3.5-flash-lite,
gemini-4-carbon, etc.) via the `google-genai` SDK directly.

Sister of `openai_llm` / `anthropic_llm`. Drop-in field shape so you can
swap providers by changing the `type:` line and the api_key env var.

For multi-vendor / model-switching workflows, see `litellm_inference_asset`.
"""

import os
import re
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
    Resolvable,
    asset,
)
from pydantic import Field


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
    """Canonical partition factory shared across the registry."""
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
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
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


def _gemini_version(model: str) -> tuple:
    """(3, 8) for gemini-3.8-flash. A name without a number (gemini-flash-latest, gemini-helium) is one of the newest."""
    found = re.search(r"gemini-(\d+)(?:\.(\d+))?", model)
    return (int(found.group(1)), int(found.group(2) or 0)) if found else (99, 0)


def _takes_sampling(model: str) -> bool:
    """From 3.5 on, Gemini ignores temperature and top_p and refuses top_k; Google says to leave all three out."""
    return _gemini_version(model) < (3, 5)


def _thinking(model: str, budget: Optional[int]) -> Dict[str, Any]:
    """The ThinkingConfig fields for this model: a number of tokens before Gemini 3, a level from there on. Empty: the model decides."""
    if budget is None:
        return {}
    if _gemini_version(model) < (3, 0):
        return {"thinking_budget": int(budget)}
    if budget < 0:  # "decide for yourself" on 2.5
        return {}
    return {"thinking_level": "low" if budget <= 1024 else "medium" if budget <= 8192 else "high"}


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


class GeminiLLMComponent(Component, Model, Resolvable):
    """Per-row text generation with Google's Gemini text models, native SDK.

    Drop-in peer of `openai_llm` and `anthropic_llm`. Field shape matches
    so you can swap providers by changing the `type:` and api_key env var.

    For multi-vendor / model-switching workflows, see `litellm_inference_asset`.
    """

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(
        description="Upstream DataFrame asset key — one row produces one Gemini call."
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Google Gemini connection in this project (a gemini_resource component). It fills in whichever of these are left empty: api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: str = Field(
        default="GEMINI_API_KEY",
        description="Env var holding the Google AI Studio API key. Falls back to GOOGLE_API_KEY.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    text_model: str = Field(
        default="gemini-3.8-flash",
        description=(
            "Gemini text model. Common ids: gemini-3.8-flash (fast), "
            "gemini-4-carbon (most capable, no free tier), gemini-3.5-flash-lite (cheapest), "
            "gemini-flash-latest, gemini-pro-latest. "
            "Run client.models.list() against your key for the live set."
        ),
    )

    system_prompt: Optional[str] = Field(
        default=None,
        description="System instruction sent on every call (Gemini 'system_instruction').",
    )
    user_prompt_template: Optional[str] = Field(
        default=None,
        description="Static template with {column_name} placeholders. Mutually exclusive with input_column.",
    )
    input_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column whose value becomes the per-row prompt. Mutually exclusive with user_prompt_template.",
    )
    output_column: Union[str, int] = Field(
        default="gemini_response",
        description="Column for the model's text response.",
    )

    max_output_tokens: int = Field(default=8192, description="Max output tokens per response. The model's thinking counts too, so a low limit can cut the answer off.")
    temperature: float = Field(default=0.0, description="Temperature (0.0–2.0). 0 = deterministic. Only for models before Gemini 3.5: newer ones ignore it, so it isn't sent.")
    top_p: Optional[float] = Field(default=None, description="Optional nucleus sampling parameter. Only for models before Gemini 3.5.")
    top_k: Optional[int] = Field(default=None, description="Optional top-k sampling parameter. Only for models before Gemini 3.5: newer ones refuse it, so it isn't sent.")
    thinking_budget: Optional[int] = Field(
        default=None,
        description=(
            "How many tokens the model may think with before it answers; they count towards "
            "max_output_tokens. Gemini 2.5 takes the number, and 0 turns thinking off. Newer models "
            "take a level and always think a little: up to 1024 is sent as low, up to 8192 as medium, "
            "more as high. Use 0 for short answers such as labels. Leave unset to let the model decide."
        ),
    )

    rate_limit_delay: float = Field(default=0.2, description="Seconds to sleep between API calls.")
    max_retries: int = Field(default=3, description="Retries on transient errors (5xx, 429).")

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

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current static/dynamic partition key (e.g. 'customer_id').",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.",
    )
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
            "'exponential'."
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners'), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Gemini LLM', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"api_key_env_var": "api_key_env_var"})
        freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy

            freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy

            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            # 'fixed' -> no backoff= kwarg at all. Confirmed against dagster's own
            # calculate_delay(): backoff=None returns the constant base_delay on every
            # attempt (no LINEAR/EXPONENTIAL member maps to "fixed" -- passing "fixed" to
            # Backoff[...] raised a real KeyError before this fix).
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        if not self.input_column and not self.user_prompt_template:
            raise ValueError(
                "GeminiLLMComponent: set either input_column or user_prompt_template."
            )
        if self.input_column and self.user_prompt_template:
            raise ValueError(
                "GeminiLLMComponent: set input_column OR user_prompt_template, not both."
            )

        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            self.dynamic_partition_name,
            self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

        upstream_key = AssetKey.from_user_string(self.upstream_asset_key)
        deps_keys = [AssetKey.from_user_string(k) for k in (self.deps or [])]

        api_key_env_var_local = self.api_key_env_var
        text_model_local = self.text_model
        system_prompt_local = self.system_prompt
        user_prompt_template_local = self.user_prompt_template
        input_column_local = self.input_column
        output_column_local = self.output_column
        max_output_tokens_local = self.max_output_tokens
        temperature_local = self.temperature
        top_p_local = self.top_p
        top_k_local = self.top_k
        rate_limit_delay_local = self.rate_limit_delay
        max_retries_local = self.max_retries
        thinking_budget_local = self.thinking_budget

        @asset(
            key=AssetKey.from_user_string(self.asset_name),
            description=self.description or f"Gemini text generation per row from {self.upstream_asset_key}.",
            group_name=self.group_name,
            kinds={"gemini", "llm"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=deps_keys or None,
            partitions_def=partitions_def,
            ins={"upstream": AssetIn(key=upstream_key)},
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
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
                from google import genai
                from google.genai import types as genai_types
            except ImportError as e:
                raise ImportError("google-genai required: pip install google-genai>=1.51.0") from e

            api_key = os.environ.get(api_key_env_var_local) or os.environ.get("GOOGLE_API_KEY")
            if not api_key:
                raise ValueError(
                    f"{api_key_env_var_local} not set in environment "
                    "(also tried GOOGLE_API_KEY as fallback)."
                )

            client = genai.Client(api_key=api_key)

            df = upstream.copy().reset_index(drop=True)
            if df.empty:
                df[output_column_local] = []
                return df

            if input_column_local and input_column_local not in df.columns:
                raise ValueError(
                    f"input_column={input_column_local!r} not in upstream columns: {list(df.columns)}"
                )

            responses: List[Optional[str]] = []
            errors: List[Optional[str]] = []
            success_count = 0

            for idx, row in df.iterrows():
                if input_column_local:
                    prompt = str(row[input_column_local])
                else:
                    template = user_prompt_template_local or ""
                    try:
                        prompt = template.format(**row.to_dict())
                    except KeyError as e:
                        raise ValueError(
                            f"user_prompt_template references missing column {e}; "
                            f"row columns: {list(df.columns)}"
                        )

                config_kwargs: Dict[str, Any] = {"max_output_tokens": max_output_tokens_local}
                if _takes_sampling(text_model_local):
                    config_kwargs["temperature"] = temperature_local
                    if top_p_local is not None:
                        config_kwargs["top_p"] = top_p_local
                    if top_k_local is not None:
                        config_kwargs["top_k"] = top_k_local
                if system_prompt_local:
                    config_kwargs["system_instruction"] = system_prompt_local
                thinking = _thinking(text_model_local, thinking_budget_local)
                if thinking:
                    config_kwargs["thinking_config"] = genai_types.ThinkingConfig(**thinking)

                attempt = 0
                last_err: Optional[Exception] = None
                resp = None
                while attempt <= max_retries_local:
                    try:
                        resp = client.models.generate_content(
                            model=text_model_local,
                            contents=prompt,
                            config=genai_types.GenerateContentConfig(**config_kwargs),
                        )
                        last_err = None
                        break
                    except Exception as e:
                        err_str = str(e)
                        is_not_found = "404" in err_str or "NOT_FOUND" in err_str
                        last_err = e
                        attempt += 1
                        if is_not_found or attempt > max_retries_local:
                            break
                        wait = (2 ** attempt) * 0.5
                        context.log.warning(
                            f"row {idx}: gemini call failed ({e!r}), retrying in {wait}s "
                            f"(attempt {attempt}/{max_retries_local})"
                        )
                        time.sleep(wait)

                if last_err is not None or resp is None:
                    err_str = str(last_err) if last_err else "no response"
                    responses.append(None)
                    errors.append(err_str)
                    if "404" in err_str or "NOT_FOUND" in err_str:
                        context.log.error(
                            f"row {idx}: model {text_model_local!r} returned 404. "
                            f"Set `text_model:` to a current id (e.g. gemini-3.8-flash, "
                            f"gemini-3.5-flash-lite, gemini-4-carbon, gemini-flash-latest)."
                        )
                    elif "429" in err_str or "RESOURCE_EXHAUSTED" in err_str or "quota" in err_str.lower():
                        context.log.error(
                            f"row {idx}: quota exhausted. Check rate limits at "
                            f"https://ai.dev/rate-limit or enable billing at "
                            f"console.cloud.google.com."
                        )
                    else:
                        context.log.error(f"row {idx}: gemini call ultimately failed: {last_err}")
                    time.sleep(rate_limit_delay_local)
                    continue

                # Pull text out of the response. Most responses have .text directly.
                text_out = getattr(resp, "text", None)
                if text_out is None:
                    pieces = []
                    for cand in (resp.candidates or []):
                        for part in (getattr(cand.content, "parts", None) or []):
                            t = getattr(part, "text", None)
                            if t:
                                pieces.append(t)
                    text_out = "".join(pieces) if pieces else None

                if text_out is None:
                    responses.append(None)
                    cut_off = any("MAX_TOKENS" in str(getattr(c, "finish_reason", "")) for c in (resp.candidates or []))
                    why = ("used all of max_output_tokens before it answered; raise it or set thinking_budget: 0" if cut_off
                           else "no text in response (possibly safety-blocked)")
                    errors.append(why)
                    context.log.warning(f"row {idx}: {why}")
                    time.sleep(rate_limit_delay_local)
                    continue

                responses.append(text_out)
                errors.append(None)
                success_count += 1
                time.sleep(rate_limit_delay_local)

            df[output_column_local] = responses
            if any(errors):
                df[f"{output_column_local}_error"] = errors

            n_404 = sum(1 for e in errors if e and ("404" in e or "NOT_FOUND" in e))
            n_429 = sum(1 for e in errors if e and ("429" in e or "RESOURCE_EXHAUSTED" in e or "quota" in e.lower()))

            preview_md = df.head(5).to_markdown(index=False) or ""
            md_metadata: Dict[str, Any] = {
                "rows":           MetadataValue.int(len(df)),
                "responses":      MetadataValue.int(success_count),
                "model":          MetadataValue.text(text_model_local),
                "preview":        MetadataValue.md(preview_md),
            }
            if n_404:
                md_metadata["model_not_found_count"] = MetadataValue.int(n_404)
                md_metadata["hint"] = MetadataValue.text(
                    f"Model {text_model_local!r} returned 404. Set `text_model:` to a current id."
                )
            if n_429:
                md_metadata["quota_exhausted_count"] = MetadataValue.int(n_429)
                md_metadata["hint"] = MetadataValue.text(
                    "Quota exhausted — check https://ai.dev/rate-limit or enable billing."
                )
            context.add_output_metadata(md_metadata)
            return df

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

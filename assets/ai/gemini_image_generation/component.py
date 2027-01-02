"""GeminiImageGenerationComponent — native (no-LiteLLM) Gemini 2.5 Flash Image.

Generates or edits images per DataFrame row using Google's `google-genai`
SDK directly. The default model is `gemini-nano-banana-2.1`,
which the community calls "Nano Banana." Image-to-image edits are
supported by adding an `input_image_column`.

Sister of `litellm_image_generation`. Use this when your stack is
Google-only and you don't want a LiteLLM dependency.
"""

import base64
import os
import re
import time
from pathlib import Path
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


# Preview ids Google has switched off (ai.google.dev/gemini-api/docs/deprecations).
RETIRED_MODELS = {
    "gemini-2.5-flash-image-preview", "gemini-3-pro-image-preview", "gemini-3.1-flash-image-preview", "nano-banana-pro-preview",
}


def _image_type(data: bytes) -> str:
    """What kind of picture it is, from its first bytes: a file's name can say something else."""
    if data[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    if data[4:12] in (b"ftypheic", b"ftypheix", b"ftypmif1"):
        return "image/heic"
    return "image/png"


def _in_a_filename(value: Any) -> Any:
    """A text without what a file name can't have. Numbers stay numbers, for formats like {n:03d}."""
    if not isinstance(value, str):
        return value
    return re.sub(r'[<>:"/\\|?*\x00-\x1f]+', "_", value).strip(" .")[:80]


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


class GeminiImageGenerationComponent(Component, Model, Resolvable):
    """Generate or edit images per DataFrame row using Google's Gemini 2.5 Flash Image
    (a.k.a. "Nano Banana"), via the native `google-genai` SDK — no LiteLLM dependency.

    For multi-vendor / model-switching workflows, see `litellm_image_generation`.
    """

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(
        description="Upstream DataFrame asset key. Each row triggers one image generation."
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Google Gemini connection in this project (a gemini_resource component). It fills in whichever of these are left empty: api_key_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    api_key_env_var: str = Field(
        default="GEMINI_API_KEY",
        description="Env var holding the Google AI Studio API key. Defaults to GEMINI_API_KEY (also accepts GOOGLE_API_KEY).",
        json_schema_extra={"ui:widget": "env_var"},
    )
    image_model: str = Field(
        default="gemini-nano-banana-2.1",
        description=(
            "Gemini image model id, e.g. 'gemini-nano-banana-2.1', 'gemini-3.1-flash-lite-image' or "
            "'gemini-3-pro-image'. A preview id that Google has switched off is replaced by the default, with a warning."
        ),
    )

    prompt_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column with per-row prompt text. Mutually exclusive with prompt_template.",
    )
    prompt_template: Optional[str] = Field(
        default=None,
        description="Static prompt template; supports {column_name} placeholders. Mutually exclusive with prompt_column.",
    )

    input_image_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Optional column of source-image file paths for image-to-image edits.",
    )
    more_image_columns: Optional[List[str]] = Field(
        default=None,
        description="More columns with picture files that go along with the first one, e.g. a person and a jacket, or a room and a logo. Say in the prompt what each is for: they come in this order, after input_image_column.",
    )
    image_size: Optional[str] = Field(default=None, description="How big the pictures are: 1K, 2K or 4K. Unset: the model's own size, usually 1K. Bigger costs more.")
    aspect_ratio: Optional[str] = Field(
        default=None,
        description="Shape of the pictures: 1:1, 2:3, 3:2, 3:4, 4:3, 9:16, 16:9 or 21:9. Unset: the model decides, usually the shape of the source image.",
    )
    skip_existing: bool = Field(
        default=False,
        description="Keep a picture whose file is already in output_dir instead of paying for it again. Use a filename that names its row, not {idx}.",
    )

    output_dir: str = Field(
        default="/tmp/gemini_image_generation",
        description="Directory for generated PNGs. One file per successful row.",
    )
    output_path_column: Union[str, int] = Field(
        default="generated_image_path",
        description="Column added to the output DataFrame with the saved file path (None on failure).",
    )
    output_filename_template: str = Field(
        default="row_{idx}.png",
        description="Per-row filename. Supports {idx} (row index) and {column} placeholders.",
    )

    temperature: float = Field(default=1.0, description="Temperature (0.0–2.0).")
    rate_limit_delay: float = Field(default=0.5, description="Seconds between API calls.")
    max_retries: int = Field(default=3, description="Retries on transient errors.")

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
        return ComponentFormConfig(label='Gemini Image Generation', editable=True)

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

        if not self.prompt_column and not self.prompt_template:
            raise ValueError(
                "GeminiImageGenerationComponent: set either prompt_column or prompt_template."
            )
        if self.prompt_column and self.prompt_template:
            raise ValueError(
                "GeminiImageGenerationComponent: set prompt_column OR prompt_template, not both."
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
        image_model_local = "gemini-nano-banana-2.1" if self.image_model in RETIRED_MODELS else self.image_model
        asked_model = self.image_model
        image_columns_local = [c for c in (self.input_image_column, *(self.more_image_columns or [])) if c is not None]
        image_config_local = {k: v for k, v in (("aspect_ratio", self.aspect_ratio), ("image_size", self.image_size)) if v}
        skip_existing_local = self.skip_existing
        prompt_column_local = self.prompt_column
        prompt_template_local = self.prompt_template
        output_dir_local = self.output_dir
        output_path_column_local = self.output_path_column
        output_filename_template_local = self.output_filename_template
        temperature_local = self.temperature
        rate_limit_delay_local = self.rate_limit_delay
        max_retries_local = self.max_retries

        @asset(
            key=AssetKey.from_user_string(self.asset_name),
            description=self.description or f"Gemini image generation per row from {self.upstream_asset_key}.",
            group_name=self.group_name,
            kinds={"gemini", "image"},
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
                raise ImportError(
                    "google-genai required: pip install google-genai>=0.3.0"
                ) from e

            api_key = os.environ.get(api_key_env_var_local) or os.environ.get("GOOGLE_API_KEY")
            if not api_key:
                raise ValueError(
                    f"{api_key_env_var_local} not set in environment "
                    "(also tried GOOGLE_API_KEY as fallback)."
                )

            os.makedirs(output_dir_local, exist_ok=True)
            client = genai.Client(api_key=api_key)

            df = upstream.copy().reset_index(drop=True)
            if df.empty:
                df[output_path_column_local] = []
                return df

            paths: List[Optional[str]] = []
            errors: List[Optional[str]] = []
            success_count = 0
            kept_count = 0

            if asked_model != image_model_local:
                context.log.warning(f"Google has switched off {asked_model}; using {image_model_local} instead.")

            for idx, row in df.iterrows():
                fname = output_filename_template_local.format(
                    idx=idx, **{str(k): _in_a_filename(row.get(k, "")) for k in df.columns if str(k) != "idx"}
                )
                out_path = os.path.join(output_dir_local, fname)
                if skip_existing_local and os.path.isfile(out_path):
                    paths.append(out_path)
                    errors.append(None)
                    kept_count += 1
                    continue
                if prompt_column_local:
                    if prompt_column_local not in df.columns:
                        raise ValueError(
                            f"prompt_column={prompt_column_local!r} not in upstream columns: {list(df.columns)}"
                        )
                    prompt = str(row[prompt_column_local])
                else:
                    template = prompt_template_local or ""
                    try:
                        prompt = template.format(**row.to_dict())
                    except KeyError as e:
                        raise ValueError(
                            f"prompt_template references missing column {e}; row columns: {list(df.columns)}"
                        )

                contents: List[Any] = [prompt]

                gone = [row.get(c) for c in image_columns_local if not (isinstance(row.get(c), str) and os.path.isfile(row.get(c)))]
                if gone:
                    # Without its picture the model would make up a new one.
                    paths.append(None)
                    errors.append(f"source image not found: {gone[0]}")
                    context.log.warning(f"row {idx}: source image not found: {gone[0]}")
                    continue
                for image_column in image_columns_local:
                    with open(row[image_column], "rb") as fh:
                        img_bytes = fh.read()
                    contents.append(genai_types.Part.from_bytes(data=img_bytes, mime_type=_image_type(img_bytes)))

                attempt = 0
                last_err: Optional[Exception] = None
                resp = None
                while attempt <= max_retries_local:
                    try:
                        resp = client.models.generate_content(
                            model=image_model_local,
                            contents=contents,
                            config=genai_types.GenerateContentConfig(
                                temperature=temperature_local,
                                response_modalities=["IMAGE", "TEXT"],
                                **({"image_config": genai_types.ImageConfig(**image_config_local)} if image_config_local else {}),
                            ),
                        )
                        last_err = None
                        break
                    except Exception as e:
                        # Don't retry on 404 (model not found) — retrying won't help.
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
                    paths.append(None)
                    err_str = str(last_err) if last_err else "no response"
                    errors.append(err_str)
                    if "404" in err_str or "NOT_FOUND" in err_str:
                        context.log.error(
                            f"row {idx}: model {image_model_local!r} returned 404 NOT_FOUND. "
                            f"Set `image_model:` in your defs.yaml to a current model. "
                            f"Known-good ids (as of writing): gemini-nano-banana-2.1, "
                            f"gemini-3.1-flash-lite-image, gemini-3-pro-image. "
                            f"Run `client.models.list()` against your key to see what's available."
                        )
                    elif "429" in err_str or "RESOURCE_EXHAUSTED" in err_str or "quota" in err_str.lower():
                        context.log.error(
                            f"row {idx}: quota exhausted for {image_model_local!r}. "
                            f"Image generation often requires a billed account on Google AI Studio "
                            f"(free-tier quota is 0 for image models). "
                            f"Enable billing at console.cloud.google.com or check "
                            f"https://ai.dev/rate-limit."
                        )
                    else:
                        context.log.error(f"row {idx}: gemini call ultimately failed: {last_err}")
                    time.sleep(rate_limit_delay_local)
                    continue

                # Find the first inline image part in the response.
                img_bytes_out: Optional[bytes] = None
                for cand in (resp.candidates or []):
                    parts = getattr(cand.content, "parts", None) or []
                    for part in parts:
                        inline = getattr(part, "inline_data", None)
                        if inline and getattr(inline, "data", None):
                            data = inline.data
                            if isinstance(data, str):
                                data = base64.b64decode(data)
                            img_bytes_out = data
                            break
                    if img_bytes_out is not None:
                        break

                if img_bytes_out is None:
                    paths.append(None)
                    errors.append("no inline image returned")
                    context.log.warning(f"row {idx}: response had no inline image")
                    time.sleep(rate_limit_delay_local)
                    continue

                os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
                with open(out_path, "wb") as fh:
                    fh.write(img_bytes_out)
                paths.append(out_path)
                errors.append(None)
                success_count += 1
                time.sleep(rate_limit_delay_local)

            df[output_path_column_local] = paths
            if any(errors):
                df[f"{output_path_column_local}_error"] = errors

            n_404 = sum(1 for e in errors if e and ("404" in e or "NOT_FOUND" in e))
            n_429 = sum(1 for e in errors if e and ("429" in e or "RESOURCE_EXHAUSTED" in e or "quota" in e.lower()))

            preview_md = df.head(5).to_markdown(index=False) or ""
            md_metadata: Dict[str, Any] = {
                "rows":           MetadataValue.int(len(df)),
                "images_saved":   MetadataValue.int(success_count),
                "images_kept":    MetadataValue.int(kept_count),
                "output_dir":     MetadataValue.path(output_dir_local),
                "model":          MetadataValue.text(image_model_local),
                "preview":        MetadataValue.md(preview_md),
            }
            if n_404:
                md_metadata["model_not_found_count"] = MetadataValue.int(n_404)
                md_metadata["hint"] = MetadataValue.text(
                    f"Model {image_model_local!r} returned 404. Set `image_model:` "
                    f"to one of: gemini-nano-banana-2.1, gemini-3.1-flash-lite-image, gemini-3-pro-image."
                )
            if n_429:
                md_metadata["quota_exhausted_count"] = MetadataValue.int(n_429)
                md_metadata["hint"] = MetadataValue.text(
                    "Quota exhausted — image gen typically requires a billed Google AI account. "
                    "Enable billing at console.cloud.google.com."
                )
            context.add_output_metadata(md_metadata)
            if errors and all(errors):
                raise RuntimeError(f"No picture could be made: {errors[0]}")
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

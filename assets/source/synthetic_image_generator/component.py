"""SyntheticImageGeneratorComponent — generate sample PNGs for Vision / OCR demos.

PNG sibling of `synthetic_pdf_generator`. Built-in shapes-and-colors set is
designed to exercise Cloud Vision label detection cleanly (a red apple, a
blue car, a green plant — all reliably labeled by VISION).

Emits a DataFrame with one row per image:
  - `sku`        — caller-provided identifier
  - `name`       — short caption
  - `file_path`  — absolute path to the written PNG

Used as the upstream of:
  - `vision_api_asset` (label + object + face detection)
  - `gemini_image_generation` (when you want a real image as a control)
  - any custom image-processing pipeline
"""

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


_DEFAULT_IMAGES: List[Dict[str, Any]] = [
    {"sku": "FRUIT-1", "name": "apple",       "kind": "fruit"},
    {"sku": "VEH-1",   "name": "blue car",    "kind": "vehicle"},
    {"sku": "PLANT-1", "name": "green plant", "kind": "plant"},
]


def _render_default(draw, name: str):
    """Render one of the built-in shapes onto a draw context."""
    if name == "apple":
        # Red circle + small brown stem
        draw.ellipse([60, 60, 260, 260], fill=(220, 30, 30))
        draw.rectangle([155, 30, 165, 70], fill=(80, 50, 30))
    elif name == "blue car":
        # Blue body + two black wheels
        draw.rectangle([30, 80, 290, 150], fill=(40, 80, 200))
        draw.ellipse([60, 130, 110, 180], fill=(30, 30, 30))
        draw.ellipse([210, 130, 260, 180], fill=(30, 30, 30))
    elif name == "green plant":
        # Green leaves + brown stem
        draw.rectangle([150, 220, 170, 300], fill=(80, 50, 30))
        draw.ellipse([100, 60, 220, 240], fill=(40, 160, 60))
    else:
        # Solid mid-gray placeholder so callers see something
        draw.rectangle([60, 60, 260, 260], fill=(180, 180, 180))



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


class SyntheticImageGeneratorComponent(Component, Model, Resolvable):
    """Generate sample PNG images and emit a DataFrame describing them."""

    asset_name: str = Field(description="Output asset name.")
    output_dir: str = Field(
        default="/tmp/synthetic_images",
        description="Filesystem directory to write PNGs into (created if missing). On a partitioned run {partition_key}, {partition_date}, {partition_start} and {partition_end} (and {partition_<dimension>} for multi-partitions) are substituted.",
    )

    samples: str = Field(
        default="default",
        description="`default` to use the built-in 3-image set, or `custom` to use `images` instead.",
    )

    images: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "When samples='custom', list of {sku, name, kind} dicts. The built-in "
            "renderer recognizes the names 'apple', 'blue car', 'green plant'; other "
            "names render a solid gray placeholder. Use samples='default' for the "
            "Vision-friendly set."
        ),
    )

    width:  int = Field(default=320)
    height: int = Field(default=320)

    inject_exif: bool = Field(
        default=False,
        description=(
            "If True, write a synthetic JPEG (not PNG) per image with realistic EXIF "
            "(Make, Model, DateTimeOriginal, ISO, GPS) — for demos of `image_exif_extractor`. "
            "Output extension flips to `.jpg` when this is on."
        ),
    )
    exif_make:  str = Field(default="DagsterCam")
    exif_model: str = Field(default="DG-1")
    exif_gps_lat: float = Field(default=37.7749, description="Decimal degrees; used as the demo GPS lat.")
    exif_gps_lon: float = Field(default=-122.4194, description="Decimal degrees; used as the demo GPS lon.")

    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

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

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'static' / 'dynamic' / None for unpartitioned.",
    )
    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static partitioning, e.g. 'us,eu,asia'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners'), csv=('partition_values',), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Synthetic Image Generator', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        partitions_def = None
        if self.partition_type:
            from dagster import (
                DailyPartitionsDefinition, WeeklyPartitionsDefinition,
                MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
                StaticPartitionsDefinition, DynamicPartitionsDefinition,
            )
            _pt = self.partition_type
            _values = [v.strip() for v in (self.partition_values or "").split(",") if v.strip()]
            if _pt in ("daily", "weekly", "monthly", "hourly") and not self.partition_start:
                raise ValueError(f"partition_type={_pt!r} requires partition_start (ISO date).")
            if _pt == "daily":
                partitions_def = DailyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "weekly":
                partitions_def = WeeklyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "monthly":
                partitions_def = MonthlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "hourly":
                partitions_def = HourlyPartitionsDefinition(start_date=self.partition_start)
            elif _pt == "static":
                if not _values:
                    raise ValueError("partition_type='static' requires partition_values.")
                partitions_def = StaticPartitionsDefinition(_values)
            elif _pt == "dynamic":
                if not self.dynamic_partition_name:
                    raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
                partitions_def = DynamicPartitionsDefinition(name=self.dynamic_partition_name)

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

        asset_name = self.asset_name
        output_dir = self.output_dir
        if self.samples == "custom":
            if not self.images:
                raise ValueError("samples='custom' requires `images` to be set.")
            images = self.images
        else:
            images = _DEFAULT_IMAGES
        w, h = self.width, self.height
        inject_exif = self.inject_exif
        exif_make, exif_model = self.exif_make, self.exif_model
        exif_lat, exif_lon = self.exif_gps_lat, self.exif_gps_lon

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Synthetic PNGs ({len(images)}) for Vision / image demos.",
            group_name=self.group_name,
            kinds={"pillow"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: AssetExecutionContext):
            try:
                from PIL import Image, ImageDraw
            except ImportError:
                raise ImportError("pip install pillow")
            if inject_exif:
                try:
                    import piexif  # type: ignore
                except ImportError:
                    raise ImportError("inject_exif=True requires `pip install piexif`")

            os.makedirs(_substitute_partition(output_dir, _partition_vars(context)), exist_ok=True)
            rows: List[Dict[str, Any]] = []
            for i, d in enumerate(images):
                sku  = str(d["sku"])
                name = str(d.get("name", sku))
                kind = str(d.get("kind", "image"))
                ext = "jpg" if inject_exif else "png"
                path = os.path.join(_substitute_partition(output_dir, _partition_vars(context)), f"{sku}.{ext}")
                img = Image.new("RGB", (w, h), color=(255, 255, 255))
                draw = ImageDraw.Draw(img)
                _render_default(draw, name)

                if inject_exif:
                    # Build EXIF: Make/Model/DateTime + GPS shifted slightly per image so each is distinct
                    def _deg_to_rational(d: float):
                        d = abs(d)
                        deg = int(d)
                        m = (d - deg) * 60
                        mins = int(m)
                        s = (m - mins) * 60
                        # rationals as (num, denom) tuples; seconds at 1/100 resolution
                        return [(deg, 1), (mins, 1), (int(s * 100), 100)]
                    lat = exif_lat + 0.001 * i
                    lon = exif_lon + 0.001 * i
                    exif_dict = {
                        "0th": {
                            piexif.ImageIFD.Make: exif_make,
                            piexif.ImageIFD.Model: exif_model,
                            piexif.ImageIFD.Software: "dagster-synthetic-image-generator",
                        },
                        "Exif": {
                            piexif.ExifIFD.DateTimeOriginal: "2025:01:15 12:00:00",
                            piexif.ExifIFD.ISOSpeedRatings: 200,
                            piexif.ExifIFD.FNumber: (28, 10),
                            piexif.ExifIFD.ExposureTime: (1, 60),
                            piexif.ExifIFD.FocalLength: (35, 1),
                        },
                        "GPS": {
                            piexif.GPSIFD.GPSLatitudeRef:  "N" if lat >= 0 else "S",
                            piexif.GPSIFD.GPSLatitude:     _deg_to_rational(lat),
                            piexif.GPSIFD.GPSLongitudeRef: "E" if lon >= 0 else "W",
                            piexif.GPSIFD.GPSLongitude:    _deg_to_rational(lon),
                        },
                        "1st": {},
                        "thumbnail": None,
                    }
                    exif_bytes = piexif.dump(exif_dict)
                    img.save(path, "JPEG", exif=exif_bytes, quality=90)
                else:
                    img.save(path, "PNG")
                rows.append({"sku": sku, "name": name, "kind": kind, "file_path": path})

            df = pd.DataFrame(rows)
            return Output(
                value=df,
                metadata={
                    "output_dir":  MetadataValue.path(_substitute_partition(output_dir, _partition_vars(context))),
                    "image_count": MetadataValue.int(len(df)),
                    "size":        MetadataValue.text(f"{w}x{h}"),
                    "preview":     MetadataValue.md(df.to_markdown(index=False) or ""),
                },
            )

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

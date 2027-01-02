"""VideoSceneSummarizerComponent — a "table of contents" for video.

Nothing in the catalog today combines scene detection with vision-LLM
understanding: `video_frame_extract_asset` pulls frames on a fixed
schedule (every N seconds/frames, or a fixed count) with no idea which
frames are actually interesting; `audio_transcriber`/`speech_to_text_asset`
only handle the audio track. This component detects scene CHANGES via
ffmpeg (real content-aware boundaries, not a fixed cadence), extracts one
representative frame per scene, and summarizes each with a vision-capable
LLM via litellm — emitting one row per scene: timestamp, frame path, and
a short description of what's happening.

Requires `ffmpeg` in PATH and a vision-capable model (gpt-5.4-mini,
claude-3-5-sonnet, gemini-3.8-flash, etc.).
"""

import base64
import json
import os
import re
import shutil
import subprocess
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
from pydantic import ConfigDict, Field


def _build_partitions_def(
    partition_type, partition_start, partition_values, dynamic_partition_name,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.
    Canonical implementation — copied as-is per FIELD_CONVENTIONS.md."""
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, DynamicPartitionsDefinition,
    )
    if not partition_type:
        return None
    _values = [v.strip() for v in (partition_values or "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date).")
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
    raise ValueError(f"unknown partition_type: {partition_type!r}")


# ffmpeg's showinfo filter prints one line per emitted frame to stderr,
# e.g. "... pts_time:12.34 ...". This is the standard way to recover
# WHICH timestamp each select='gt(scene,...)' frame actually landed on --
# there's no other way to correlate an output JPEG back to a source time.
_PTS_TIME_RE = re.compile(r"pts_time:([\d.]+)")


def _detect_scenes(
    ffmpeg_binary: str, video_path: str, output_pattern: str,
    scene_threshold: float, max_scenes: int, image_quality: int,
) -> List[float]:
    """Run ffmpeg's scene-change filter, extracting one frame per detected
    scene boundary into `output_pattern` (a printf-style path). Returns
    the timestamp (seconds) of each emitted frame, in order, parsed from
    showinfo's stderr output -- ffmpeg gives no other way to know which
    source timestamp a given output frame came from."""
    qscale = max(2, min(31, int(31 - (image_quality / 100.0) * 29)))
    cmd = [
        ffmpeg_binary, "-y", "-i", video_path,
        "-vf", f"select='gt(scene,{scene_threshold})',showinfo",
        "-fps_mode", "vfr", "-qscale:v", str(qscale),
        "-frames:v", str(max_scenes),
        output_pattern,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=300, encoding="utf-8")
    if result.returncode != 0:
        stderr = result.stderr or ""
        # Checked live: when `select` matches ZERO frames (a genuinely
        # static/no-cuts clip), ffmpeg exits NONZERO here -- the image
        # encoder never gets opened (no frame to infer dimensions from),
        # not because anything is actually wrong. That's "no scenes
        # detected", which the caller already has a real fallback for
        # (extract the first frame instead); only treat this as a real
        # failure when the INPUT itself couldn't be read at all.
        if "Nothing was written into output file" in stderr or "streams received no packets" in stderr:
            return []
        raise RuntimeError(stderr.splitlines()[-1] if stderr else "ffmpeg failed")
    return [float(m) for m in _PTS_TIME_RE.findall(result.stderr or "")]


def _extract_first_frame(ffmpeg_binary: str, video_path: str, output_path: str, image_quality: int) -> None:
    """Fallback when scene detection finds nothing (a short/static clip,
    e.g. synthetic_video_generator's test pattern) -- always emit AT LEAST
    the first frame so a real video never produces zero rows silently."""
    qscale = max(2, min(31, int(31 - (image_quality / 100.0) * 29)))
    cmd = [ffmpeg_binary, "-y", "-i", video_path, "-frames:v", "1", "-qscale:v", str(qscale), output_path]
    subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=120, encoding="utf-8")


def _summarize_frame(frame_path: str, model: str, login: dict, prompt: str, max_retries: int) -> str:
    """One vision-LLM call per scene frame -- same base64 content-block
    pattern as image_llm_extractor/structured_document_extractor."""
    try:
        from litellm import completion
    except ImportError:
        raise ImportError("litellm required: pip install litellm")

    with open(frame_path, "rb") as f:
        img_data = base64.b64encode(f.read()).decode("utf-8")
    resp = completion(
        model=model,
        messages=[{
            "role": "user",
            "content": [
                {"type": "text", "text": prompt},
                {"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{img_data}"}},
            ],
        }],
        **login,
        num_retries=max_retries,
    )
    return (resp.choices[0].message.content or "").strip()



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


class VideoSceneSummarizerComponent(Component, Model, Resolvable):
    """Detect scene changes in a video and summarize each one with a
    vision-LLM call -- a "table of contents" for video, one row per scene
    (timestamp, frame, summary), instead of a fixed-cadence frame dump.
    """

    model_config = ConfigDict(populate_by_name=True)

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset key providing video file paths.")

    video_path_column: Union[str, int] = Field(default="file_path", description="Column of video file paths.")
    video_id_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Optional column to carry forward as `video_id` on each scene row. Default: row index.",
    )

    scene_threshold: float = Field(
        default=0.4, ge=0.0, le=1.0,
        description="ffmpeg scene-change sensitivity (0-1). Lower catches more/subtler cuts; higher only catches hard cuts.",
    )
    max_scenes_per_video: int = Field(default=10, description="Safety cap on scenes extracted (and summarized) per video.")
    output_dir: str = Field(default="/tmp/video_scenes", description="Filesystem directory for extracted scene frames.")
    image_quality: int = Field(default=85, ge=1, le=100, description="JPEG quality 1-100 for extracted frames.")

    model_id: str = Field(alias="model", default="gpt-5.4-mini", description="Vision-capable LLM model name (litellm format).")
    resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here.")
    api_key_env_var: str = Field(default="OPENAI_API_KEY", description="Environment variable holding the API key.", json_schema_extra={"ui:widget": "env_var"})
    summary_prompt: str = Field(
        default="Describe what's happening in this video frame in one or two sentences. Be specific about action, setting, and any visible text.",
        description="Instruction sent to the vision LLM alongside each scene frame.",
    )
    llm_max_retries: int = Field(default=2, description="Retry a scene's LLM call this many times on transient errors before giving up on it.")

    ffmpeg_binary: str = Field(default="ffmpeg")

    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    include_preview_metadata: bool = Field(default=False, description="Include a preview of the output data in metadata.")
    preview_rows: int = Field(default=25, ge=1, le=500)

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'."
        ),
    )

    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="Maximum acceptable lag in minutes before the asset is considered stale.")
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy.")

    partition_type: Optional[str] = Field(default=None, description="Partition type: 'daily'/'weekly'/'monthly'/'hourly'/'static'/'dynamic'/None.")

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
    partition_start: Optional[str] = Field(default=None, description="Partition start date (ISO), required for time-based types.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static partitioning.")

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
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners',), csv=('partition_values',), tags=('tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Video Scene Summarizer', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        model_connection = self.resource_key
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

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
        upstream_key = AssetKey.from_user_string(self.upstream_asset_key)
        video_path_column = self.video_path_column
        video_id_column = self.video_id_column
        scene_threshold = self.scene_threshold
        max_scenes = self.max_scenes_per_video
        output_dir = self.output_dir
        image_quality = self.image_quality
        model = self.model_id
        api_key_env_var = self.api_key_env_var
        summary_prompt = self.summary_prompt
        llm_max_retries = self.llm_max_retries
        ffmpeg_binary = self.ffmpeg_binary
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows

        @asset(
            required_resource_keys={model_connection} if model_connection else None,
            key=AssetKey.from_user_string(asset_name),
            description=self.description or "Per-scene video summary: timestamp, frame, and a vision-LLM description of each detected scene.",
            group_name=self.group_name,
            kinds={"ffmpeg", "video", "llm"},
            tags=self.tags or None,
            owners=self.owners or None,
            ins={"upstream": AssetIn(key=upstream_key)},
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: AssetExecutionContext, upstream: Any):
            # Defensive Output/MaterializeResult unwrap -- same rationale
            # as video_frame_extract_asset: tolerates upstream authors who
            # annotate `-> Output` or return Output(value=df, ...).
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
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
            ffmpeg = _ffmpeg_path(ffmpeg_binary)
            if video_path_column not in upstream.columns:
                raise ValueError(f"video_path_column={video_path_column!r} not in upstream: {list(upstream.columns)}")

            os.makedirs(output_dir, exist_ok=True)
            df = upstream.copy().reset_index(drop=True)
            scene_rows: List[Dict[str, Any]] = []
            video_errors = 0
            llm_failures = 0

            for i, row in df.iterrows():
                src = row[video_path_column]
                if not isinstance(src, str) or not os.path.isfile(src):
                    video_errors += 1
                    continue
                video_basename = os.path.splitext(os.path.basename(src))[0]
                video_id = str(row[video_id_column]) if video_id_column and video_id_column in df.columns else f"v{i}"
                # `_{i}_` disambiguates videos that share a basename (e.g.
                # 'clip.mp4' from two different source directories in the
                # same batch) -- without it, the second video's frames
                # silently overwrite the first's on disk (both write to
                # output_dir/clip_sceneNNN.jpg), corrupting the first
                # video's already-recorded frame_path rows with no error.
                # Confirmed live: two same-named videos in one batch
                # produced a row whose frame_path pointed to a file that
                # had since been overwritten by the other video's frame.
                file_prefix = f"{video_basename}_{i}_scene"
                pattern = os.path.join(output_dir, f"{file_prefix}%03d.jpg")

                try:
                    timestamps = _detect_scenes(ffmpeg, src, pattern, scene_threshold, max_scenes, image_quality)
                except Exception as e:
                    context.log.warning(f"Scene detection failed for {src!r}: {e}")
                    video_errors += 1
                    continue

                frame_paths = sorted(
                    p for p in [os.path.join(output_dir, f) for f in os.listdir(output_dir)]
                    if os.path.basename(p).startswith(file_prefix) and p.endswith(".jpg")
                )
                if not frame_paths:
                    # No scene changes detected (common for short/static
                    # clips) -- still emit ONE row from the first frame
                    # rather than silently producing nothing for this video.
                    fallback_path = os.path.join(output_dir, f"{file_prefix}000.jpg")
                    try:
                        _extract_first_frame(ffmpeg, src, fallback_path, image_quality)
                        frame_paths = [fallback_path]
                        timestamps = [0.0]
                    except Exception as e:
                        context.log.warning(f"Fallback first-frame extraction failed for {src!r}: {e}")
                        video_errors += 1
                        continue

                # ffmpeg's showinfo emits one pts_time per ACTUAL selected
                # frame; if that count doesn't match the files on disk
                # (extremely rare, but silently zipping mismatched lists
                # would mislabel every subsequent scene's timestamp), pad
                # with None rather than guess.
                if len(timestamps) < len(frame_paths):
                    timestamps = timestamps + [None] * (len(frame_paths) - len(timestamps))

                for scene_index, (fpath, ts) in enumerate(zip(frame_paths, timestamps)):
                    try:
                        summary = _summarize_frame(fpath, model, _model_login(context, model_connection, api_key_env_var), summary_prompt, llm_max_retries)
                    except Exception as e:
                        context.log.warning(f"Summarization failed for {fpath!r}: {e}")
                        summary = None
                        llm_failures += 1
                    scene_rows.append({
                        "video_id":         video_id,
                        "source_video":     src,
                        "scene_index":      scene_index,
                        "timestamp_seconds": ts,
                        "frame_path":       fpath,
                        "summary":          summary,
                    })

            scenes_df = pd.DataFrame(scene_rows)
            metadata: Dict[str, Any] = {
                "videos":        MetadataValue.int(len(df)),
                "scenes":        MetadataValue.int(len(scenes_df)),
                "video_errors":  MetadataValue.int(video_errors),
                "llm_failures":  MetadataValue.int(llm_failures),
                "output_dir":    MetadataValue.path(output_dir),
            }
            if include_preview and len(scenes_df) > 0:
                try:
                    _prev = scenes_df.sample(min(preview_rows, len(scenes_df))) if len(scenes_df) > preview_rows * 10 else scenes_df.head(preview_rows)
                    metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as e:
                    context.log.warning(f"preview emission failed: {e}")
            return Output(value=scenes_df, metadata=metadata)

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


# BEGIN bundled ffmpeg (inlined per component; keep copies identical, see tests/test_bundled_ffmpeg_drift.py)
def _ffmpeg_path(binary=None):
    """The ffmpeg to run: `binary` if this machine has it, else the one that comes with the imageio-ffmpeg package.

    That one has the platform in its file name, so it is copied once to a folder of its own as plain "ffmpeg" and the folder
    is put on PATH: libraries like Whisper start "ffmpeg" by that name themselves.
    """
    import os
    import shutil
    import tempfile

    binary = binary or "ffmpeg"
    found = shutil.which(binary)
    if found:
        return found
    if binary != "ffmpeg":
        raise RuntimeError(f"There is no ffmpeg at {binary!r}. Clear that setting to use the one that comes with this step.")
    try:
        import imageio_ffmpeg
    except ImportError as e:
        raise RuntimeError("This step needs ffmpeg. Run `pip install imageio-ffmpeg`, or install ffmpeg on this computer.") from e
    bundled = imageio_ffmpeg.get_ffmpeg_exe()
    folder = os.path.join(tempfile.gettempdir(), "dagster_ffmpeg", os.path.splitext(os.path.basename(bundled))[0])
    target = os.path.join(folder, "ffmpeg.exe" if os.name == "nt" else "ffmpeg")
    if not os.path.exists(target) or os.path.getsize(target) != os.path.getsize(bundled):
        os.makedirs(folder, exist_ok=True)
        part = f"{target}.{os.getpid()}"
        shutil.copy2(bundled, part)
        try:
            os.replace(part, target)
        except OSError:  # another run got there first and is using it
            os.remove(part)
    if folder not in os.environ.get("PATH", "").split(os.pathsep):
        os.environ["PATH"] = folder + os.pathsep + os.environ.get("PATH", "")
    return target
# END bundled ffmpeg

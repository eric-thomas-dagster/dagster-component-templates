"""VideoMetadataExtractorComponent — pull video / audio stream metadata via ffprobe.

Reads a column of video file paths, runs `ffprobe -show_format -show_streams`
per file, and augments the DataFrame with codec / resolution / fps /
duration / bitrate columns plus an `streams_raw` JSON column with the
full per-stream detail.

Common columns added:
  - Container: `video_format_name`, `video_duration_seconds`, `video_size_bytes`, `video_bit_rate`
  - Primary video stream: `video_codec`, `video_width`, `video_height`,
    `video_fps`, `video_pix_fmt`
  - Primary audio stream: `audio_codec`, `audio_sample_rate`,
    `audio_channels`, `audio_bit_rate`
  - `streams_raw`: list of per-stream dicts (codec, type, full metadata)

Use cases:
  - Validate ingest: require resolution >= 1080p, duration <= 10min
  - Sort / route: 4K → high-quality bucket, 720p → standard
  - Audit content library: codec distribution, deprecated formats
"""

import json
import os
import re
import shutil
import subprocess
from typing import Any, Dict, List, Literal, Optional, Union

import pandas as pd

from dagster import (
    BackfillPolicy,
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


def _parse_fps(rate_str: Optional[str]) -> Optional[float]:
    """`avg_frame_rate` comes as `24/1`, `30000/1001`, etc. Convert to float."""
    if not rate_str or "/" not in rate_str:
        return None
    try:
        num, den = rate_str.split("/")
        den_f = float(den)
        if den_f == 0:
            return None
        return float(num) / den_f
    except (ValueError, ZeroDivisionError):
        return None


def _probe(path: str, ffprobe_binary: str) -> Dict[str, Any]:
    cmd = [
        ffprobe_binary, "-v", "error",
        "-show_format", "-show_streams",
        "-of", "json",
        path,
    ]
    result = subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=60, encoding="utf-8")
    data = json.loads(result.stdout)
    fmt = data.get("format") or {}
    streams = data.get("streams") or []

    out: Dict[str, Any] = {
        "video_format_name":     fmt.get("format_name"),
        "video_duration_seconds": float(fmt["duration"]) if fmt.get("duration") else None,
        "video_size_bytes":      int(fmt["size"]) if fmt.get("size") else None,
        "video_bit_rate":        int(fmt["bit_rate"]) if fmt.get("bit_rate") else None,
        "video_codec":           None,
        "video_width":           None,
        "video_height":          None,
        "video_fps":             None,
        "video_pix_fmt":         None,
        "audio_codec":           None,
        "audio_sample_rate":     None,
        "audio_channels":        None,
        "audio_bit_rate":        None,
        "streams_raw":           streams,
    }
    for s in streams:
        if s.get("codec_type") == "video" and out["video_codec"] is None:
            out["video_codec"]  = s.get("codec_name")
            out["video_width"]  = s.get("width")
            out["video_height"] = s.get("height")
            out["video_fps"]    = _parse_fps(s.get("avg_frame_rate"))
            out["video_pix_fmt"] = s.get("pix_fmt")
        elif s.get("codec_type") == "audio" and out["audio_codec"] is None:
            out["audio_codec"]       = s.get("codec_name")
            out["audio_sample_rate"] = int(s["sample_rate"]) if s.get("sample_rate") else None
            out["audio_channels"]    = s.get("channels")
            out["audio_bit_rate"]    = int(s["bit_rate"]) if s.get("bit_rate") else None
    return out


def _probe_with_ffmpeg(path: str, ffmpeg: str) -> Dict[str, Any]:
    """The same columns as _probe, read from what `ffmpeg -i` prints. streams_raw holds its stream lines as text."""
    said = subprocess.run([ffmpeg, "-hide_banner", "-i", path], capture_output=True, text=True, timeout=60, encoding="utf-8", errors="replace").stderr
    # Only the file's own part: stop where ffmpeg complains that it was given nothing to write.
    streams = [line.strip() for line in said.splitlines() if re.match(r"\s*Stream #0:\d+", line)]
    container = re.search(r"Input #0, (.+?), from ", said)
    if not container:
        raise ValueError((said.strip().splitlines() or ["ffmpeg can't read this file"])[-1])

    def first(pattern: str, text: str) -> Optional[str]:
        m = re.search(pattern, text)
        return m.group(1) if m else None

    def number(value: Optional[str], kind: Any = int) -> Any:
        return kind(value) if value else None

    video = next((x for x in streams if ": Video: " in x), "")
    audio = next((x for x in streams if ": Audio: " in x), "")
    length = re.search(r"Duration: (\d+):(\d+):([\d.]+)", said)
    size = re.search(r", (\d{2,5})x(\d{2,5})", video)
    total = number(first(r"Duration: .*bitrate: (\d+) kb/s", said))
    channels = first(r"\d+ Hz, ([^,]+)", audio)
    sound = number(first(r", (\d+) kb/s", audio))
    return {
        "video_format_name":     container.group(1),
        "video_duration_seconds": int(length[1]) * 3600 + int(length[2]) * 60 + float(length[3]) if length else None,
        "video_size_bytes":      os.path.getsize(path),
        "video_bit_rate":        total * 1000 if total else None,
        "video_codec":           first(r"Video: (\w+)", video),
        "video_width":           int(size[1]) if size else None,
        "video_height":          int(size[2]) if size else None,
        "video_fps":             number(first(r"([\d.]+) fps", video), float),
        "video_pix_fmt":         first(r"Video: \w+(?: \([^)]*\))*, (\w+)", video),
        "audio_codec":           first(r"Audio: (\w+)", audio),
        "audio_sample_rate":     number(first(r"(\d+) Hz", audio)),
        "audio_channels":        {"mono": 1, "stereo": 2, "5.1": 6, "5.1(side)": 6, "7.1": 8}.get(channels or "") or number(first(r"^(\d+) channels", channels or "")),
        "audio_bit_rate":        sound * 1000 if sound else None,
        "streams_raw":           streams,
    }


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


class VideoMetadataExtractorComponent(Component, Model, Resolvable):
    """Extract container + stream metadata from video files via ffprobe."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset key.")

    video_path_column: Union[str, int] = Field(
        default="file_path",
        description="Column containing local video file paths.",
    )
    ffprobe_binary: str = Field(default="ffprobe")

    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default=None)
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
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.",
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
        return ComponentFormConfig(label='Video Metadata Extractor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        partitions_def = None
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim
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

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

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
        ffprobe_binary = self.ffprobe_binary

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or "Extract container + stream metadata via ffprobe.",
            group_name=self.group_name,
            kinds={"ffmpeg", "video"},
            tags=self.tags or None,
            owners=self.owners or None,
            ins={"upstream": AssetIn(key=upstream_key)},
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
            backfill_policy=backfill_policy,
        )
        def _asset(context: AssetExecutionContext, upstream: Any):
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
            # ffprobe says more, but only comes with a full ffmpeg install; ffmpeg's own summary has the columns people use.
            if shutil.which(ffprobe_binary):
                read = lambda src: _probe(src, ffprobe_binary)  # noqa: E731
            elif ffprobe_binary != "ffprobe":
                raise RuntimeError(f"There is no ffprobe at {ffprobe_binary!r}. Clear that setting to use the ffmpeg that comes with this step.")
            else:
                ffmpeg = _ffmpeg_path()
                read = lambda src: _probe_with_ffmpeg(src, ffmpeg)  # noqa: E731
            if video_path_column not in upstream.columns:
                raise ValueError(
                    f"video_path_column={video_path_column!r} not in upstream: {list(upstream.columns)}"
                )

            df = upstream.copy().reset_index(drop=True)
            extracted: List[Dict[str, Any]] = []
            errors: List[Optional[str]] = []
            for _, row in df.iterrows():
                src = row[video_path_column]
                if not isinstance(src, str) or not os.path.isfile(src):
                    extracted.append({}); errors.append(f"missing: {src!r}")
                    continue
                try:
                    extracted.append(read(src)); errors.append(None)
                except subprocess.CalledProcessError as e:
                    extracted.append({})
                    errors.append((e.stderr or "").splitlines()[-1] if e.stderr else str(e))
                except Exception as e:
                    extracted.append({}); errors.append(str(e))

            meta_df = pd.DataFrame(extracted)
            out = pd.concat([df.reset_index(drop=True), meta_df.reset_index(drop=True)], axis=1)
            out["video_meta_error"] = errors

            ok = int(out["video_codec"].notna().sum()) if "video_codec" in out.columns else 0
            return Output(
                value=out,
                metadata={
                    "rows":            MetadataValue.int(len(out)),
                    "with_video":      MetadataValue.int(ok),
                    "with_audio":      MetadataValue.int(int(out["audio_codec"].notna().sum()) if "audio_codec" in out.columns else 0),
                    "preview":         MetadataValue.md(out.head(5).to_markdown(index=False) or ""),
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

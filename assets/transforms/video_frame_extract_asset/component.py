"""VideoFrameExtractAssetComponent — pull N frames per video as image files.

For each row of an upstream DataFrame holding a video file path, runs
ffmpeg to extract one of three frame patterns:

  - `every_seconds`: one frame every N seconds (e.g. 1 frame/s → many)
  - `every_n_frames`: one frame every N frames in the source
  - `fixed_count`: spread N frames evenly over the duration

Emits a NEW DataFrame with one row per extracted frame — perfect for
feeding `vision_api_asset`, `image_exif_extractor`, `gemini_llm`
(multimodal) downstream.

Requires `ffmpeg` in PATH.
"""

import os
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


class VideoFrameExtractAssetComponent(Component, Model, Resolvable):
    """Extract N frames per video as image files; emit a per-frame DataFrame."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset key (video paths).")

    video_path_column: Union[str, int] = Field(default="file_path", description="Column of video file paths.")
    video_id_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Optional column to carry forward as `video_id` on each frame row. Default: row index.",
    )

    output_dir: str = Field(default="/tmp/extracted_frames")
    output_filename_template: str = Field(
        default="{video_basename}_{video_row_index}_f{frame_index:04d}.jpg",
        description=(
            "Filename template. Supports `{video_basename}`, `{video_row_index}` (the "
            "row's position in the upstream batch -- always unique within one "
            "materialize, unlike video_basename, which two videos can share if they "
            "come from different source directories), `{frame_index}`, and any source "
            "column. Dropping `{video_row_index}` from a custom template re-introduces "
            "a real risk: two videos sharing a basename in the same batch would "
            "silently overwrite each other's frame files."
        ),
    )
    image_format: Literal["jpg", "png"] = Field(default="jpg")
    image_quality: int = Field(default=85, ge=1, le=100, description="JPEG quality 1–100 (PNG ignores).")

    mode: Literal["every_seconds", "every_n_frames", "fixed_count"] = Field(
        default="every_seconds",
        description="How to choose frames.",
    )
    every_seconds: float = Field(default=1.0, description="`every_seconds`: 1 frame per N seconds.")
    every_n_frames: int = Field(default=30, description="`every_n_frames`: 1 frame per N source frames.")
    fixed_count: int = Field(default=10, description="`fixed_count`: total frames spread evenly.")

    ffmpeg_binary: str = Field(default="ffmpeg")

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
        return ComponentFormConfig(label='Video Frame Extract Asset', editable=True)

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
        video_id_column = self.video_id_column
        output_dir = self.output_dir
        filename_tpl = self.output_filename_template
        image_format = self.image_format
        image_quality = self.image_quality
        mode = self.mode
        every_seconds = self.every_seconds
        every_n_frames = self.every_n_frames
        fixed_count = self.fixed_count
        ffmpeg_binary = self.ffmpeg_binary

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Extract frames via ffmpeg ({mode}).",
            group_name=self.group_name,
            kinds={"ffmpeg", "video", "image"},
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
            ffmpeg = _ffmpeg_path(ffmpeg_binary)
            if video_path_column not in upstream.columns:
                raise ValueError(
                    f"video_path_column={video_path_column!r} not in upstream: {list(upstream.columns)}"
                )

            os.makedirs(output_dir, exist_ok=True)
            df = upstream.copy().reset_index(drop=True)
            frames_rows: List[Dict[str, Any]] = []
            errors_total = 0

            for i, row in df.iterrows():
                src = row[video_path_column]
                if not isinstance(src, str) or not os.path.isfile(src):
                    errors_total += 1
                    continue
                video_basename = os.path.splitext(os.path.basename(src))[0]
                video_id = (
                    str(row[video_id_column]) if video_id_column and video_id_column in df.columns
                    else f"v{i}"
                )

                # Build ffmpeg select filter for the chosen mode
                if mode == "every_seconds":
                    # 1 frame per `every_seconds` — use fps filter at 1/every_seconds
                    vf = f"fps=1/{every_seconds}"
                elif mode == "every_n_frames":
                    vf = f"select=not(mod(n\\,{every_n_frames}))"
                else:  # fixed_count — sample N frames evenly across duration
                    # Use thumbnail filter then trim to fixed_count via separate -vframes
                    vf = "thumbnail"

                # `_{i}_` disambiguates videos that share a basename (e.g.
                # 'clip.mp4' from two different source directories in the
                # same batch) -- without it, the second video's frames
                # silently overwrite the first's on disk, corrupting the
                # first video's already-recorded file_path rows with no
                # error. Confirmed live against video_scene_summarizer's
                # identical pattern before this fix.
                file_prefix = f"{video_basename}_{i}_f"
                pattern = os.path.join(output_dir, f"{file_prefix}%04d.{image_format}")
                cmd: List[str] = [
                    ffmpeg, "-y", "-i", src,
                    "-vf", vf,
                ]
                if mode == "every_n_frames":
                    # -vsync was removed in ffmpeg 9.x (hard "Unrecognized
                    # option" error, not just a deprecation warning) --
                    # -fps_mode is its replacement, available since ffmpeg 5.1.
                    cmd.extend(["-fps_mode", "vfr"])
                if mode == "fixed_count":
                    cmd.extend(["-vframes", str(fixed_count)])
                if image_format == "jpg":
                    # qscale:v on a 1–31 scale (lower is better). Map 100→2, 1→31 linearly.
                    qscale = max(2, min(31, int(31 - (image_quality / 100.0) * 29)))
                    cmd.extend(["-qscale:v", str(qscale)])
                cmd.append(pattern)

                try:
                    subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=300, encoding="utf-8")
                except subprocess.CalledProcessError:
                    errors_total += 1
                    continue

                # Collect emitted frames
                for fname in sorted(os.listdir(output_dir)):
                    if not fname.startswith(file_prefix):
                        continue
                    if not fname.endswith(f".{image_format}"):
                        continue
                    fpath = os.path.join(output_dir, fname)
                    # frame index from filename
                    try:
                        frame_index = int(fname.replace(file_prefix, "").split(".")[0])
                    except ValueError:
                        frame_index = -1
                    # Optionally rename to honor template
                    row_dict = {c: row[c] for c in df.columns}
                    row_dict["video_basename"] = video_basename
                    row_dict["video_row_index"] = i
                    row_dict["frame_index"] = frame_index
                    try:
                        target = filename_tpl.format(**row_dict)
                    except (KeyError, IndexError, ValueError):
                        target = fname
                    if target != fname:
                        new_path = os.path.join(output_dir, target)
                        if new_path != fpath:
                            os.replace(fpath, new_path)  # also over the one of an earlier run
                            fpath = new_path
                    frames_rows.append({
                        "video_id":      video_id,
                        "source_video":  src,
                        "frame_index":   frame_index,
                        "file_path":     fpath,
                    })

            frames_df = pd.DataFrame(frames_rows)
            return Output(
                value=frames_df,
                metadata={
                    "videos":     MetadataValue.int(len(df)),
                    "frames":     MetadataValue.int(len(frames_df)),
                    "errors":     MetadataValue.int(errors_total),
                    "mode":       MetadataValue.text(mode),
                    "output_dir": MetadataValue.path(output_dir),
                    "preview":    MetadataValue.md(frames_df.head(10).to_markdown(index=False) or ""),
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

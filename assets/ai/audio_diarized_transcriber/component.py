"""AudioDiarizedTranscriberComponent -- transcribe audio AND label who's
speaking when.

Every existing transcription component in this catalog (audio_transcriber,
litellm_audio_transcription, speech_to_text_asset) returns one transcript
string per file -- fine for single-speaker audio, useless for a call,
meeting, or podcast where you need to know WHO said WHAT WHEN. This
component fills that gap: per audio file, it returns a list of
`{speaker, start_seconds, end_seconds, text}` segments (speaker_1,
speaker_2, ...) instead of one flat string.

Two backends, since there's no one right answer for "local library vs.
cloud API" here:

- `google_cloud_speech` (default): Cloud Speech-to-Text v2's native
  SpeakerDiarizationConfig -- one API call per file does both ASR and
  diarization together. No heavy local install, per-request cost, needs
  a GCP service account. This backend is exercised end-to-end in this
  repo's test suite (real generated audio, mocked network call).
- `pyannote`: local pyannote.audio for diarization (who spoke when) +
  local Whisper for transcription (what they said), run as two separate
  passes since pyannote does NOT transcribe -- it only segments speakers.
  Free after setup, but pyannote's actual pretrained pipeline
  (pyannote/speaker-diarization-3.1) is a GATED HuggingFace model: you
  need your own HF token and a one-time terms acceptance on
  huggingface.co before it will download. This backend is implemented
  and internally consistent but has NOT been run end-to-end against a
  real model download in this repo's environment -- see README.

Uses ffmpeg for the pyannote backend (used to cut each
detected speaker turn into its own audio slice before transcribing it).
"""

import os
import tempfile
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


class AudioDiarizedTranscriberComponent(Component, Model, Resolvable):
    """Transcribe audio files AND label who's speaking when.

    Each row in the upstream DataFrame is treated as one audio file.
    Output is a list of speaker-attributed segments per row, not a flat
    string -- pair with a downstream `array_exploder`-style step if you
    want one row per segment instead of one row per file.
    """

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(
        description=(
            "Upstream asset key providing a DataFrame of audio file paths -- "
            "e.g. video_audio_extract_asset's output, or synthetic_audio_generator "
            "for a quick test fixture."
        )
    )
    audio_path_column: Union[str, int] = Field(
        default="audio_path",
        description="Column containing local audio file paths. Defaults to 'audio_path' to pair directly with video_audio_extract_asset's output_path_column.",
    )
    output_column: str = Field(
        default="segments",
        description=(
            "Column to write speaker-attributed segments into: a list of "
            "{speaker, start_seconds, end_seconds, text} dicts per row, one per "
            "contiguous speaker turn, ordered by start_seconds. Speaker labels are "
            "'speaker_1', 'speaker_2', ... (relative numbering per file, not a "
            "stable identity across files)."
        ),
    )
    transcript_column: Optional[str] = Field(
        default=None,
        description=(
            "Column to write the full plain-text transcript into (all segments' "
            "text joined in order, speaker labels omitted) -- for callers who just "
            "want the words, not who said them. Defaults to '<output_column>_transcript'."
        ),
    )

    diarization_backend: str = Field(
        default="google_cloud_speech",
        description=(
            "'google_cloud_speech' (default): Cloud Speech-to-Text v2's native "
            "diarization, one cloud API call per file, no heavy local install. "
            "'pyannote': local pyannote.audio (diarization) + local Whisper "
            "(transcription) -- free after setup, but pyannote's pretrained "
            "pipeline needs your own HuggingFace token (gated model). See README "
            "before choosing this backend."
        ),
    )

    # --- google_cloud_speech backend -------------------------------------
    credentials: Optional[Dict[str, Any]] = Field(
        default=None,
        description="google_cloud_speech backend: service account JSON as a dict. Falls back to credentials_path, then GOOGLE_APPLICATION_CREDENTIALS.",
    )
    credentials_path: Optional[str] = Field(
        default=None,
        description="google_cloud_speech backend: path to a service-account JSON file.",
    )
    project_id: Optional[str] = Field(
        default=None,
        description="google_cloud_speech backend: GCP project ID. Defaults to the one embedded in the credentials.",
    )
    location: str = Field(
        default="global",
        description="google_cloud_speech backend: recognizer region -- 'global' or a specific region (e.g. 'us-central1').",
    )
    language_codes: List[str] = Field(
        default_factory=lambda: ["en-US"],
        description="google_cloud_speech backend: one or more BCP-47 language codes.",
    )
    recognizer_model: str = Field(
        default="latest_long",
        description="google_cloud_speech backend: Speech v2 model -- 'latest_short' / 'latest_long' / 'chirp' / 'chirp_2' / 'phone_call' / 'medical_conversation'.",
    )
    min_speaker_count: int = Field(default=2, description="google_cloud_speech backend: minimum expected speakers.")
    max_speaker_count: int = Field(default=6, description="google_cloud_speech backend: maximum expected speakers.")
    max_retries: int = Field(default=3, description="google_cloud_speech backend: retries per file on transient API errors.")
    rate_limit_delay: float = Field(default=0.0, description="google_cloud_speech backend: seconds to sleep between files.")

    # --- pyannote backend --------------------------------------------------
    pyannote_pipeline: str = Field(
        default="pyannote/speaker-diarization-3.1",
        description="pyannote backend: HuggingFace pipeline id. This is a gated model -- accept its terms on huggingface.co with the account that owns hf_token_env_var before first use.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of a Hugging Face login in this project (a service_login_resource component). It fills in whichever of these are left empty: hf_token_env_var.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    hf_token_env_var: str = Field(
        default="HF_TOKEN",
        description="pyannote backend: env var holding a HuggingFace access token with access to pyannote_pipeline.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    whisper_model_size: str = Field(
        default="base",
        description="pyannote backend: local Whisper model size used to transcribe each detected speaker turn -- tiny/base/small/medium/large.",
    )
    whisper_language: Optional[str] = Field(
        default=None,
        description="pyannote backend: hint language for Whisper (ISO 639-1, e.g. 'en') to skip auto-detection per segment.",
    )
    min_speakers: Optional[int] = Field(default=None, description="pyannote backend: minimum expected speakers (omit to let pyannote infer).")
    max_speakers: Optional[int] = Field(default=None, description="pyannote backend: maximum expected speakers (omit to let pyannote infer).")
    max_segments_per_file: int = Field(
        default=200,
        ge=1,
        description="pyannote backend: safety cap on speaker turns transcribed per file -- guards against a noisy/misdetected file producing thousands of tiny turns and burning huge Whisper runtime.",
    )
    min_segment_seconds: float = Field(
        default=0.3,
        description="pyannote backend: speaker turns shorter than this are dropped before transcription -- pyannote frequently emits sub-100ms micro-turns at speaker-change boundaries that are too short for Whisper to transcribe meaningfully.",
    )
    ffmpeg_binary: str = Field(default="ffmpeg", description="pyannote backend: ffmpeg binary used to cut each speaker turn into its own audio slice.")

    description: Optional[str] = Field(default=None, description="Asset description shown in the Dagster catalog.")
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys (no data passed at runtime).")
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags to apply to the asset.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners — list of team names or email addresses.")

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
    freshness_cron: Optional[str] = Field(default=None, description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.")

    include_preview_metadata: bool = Field(default=False, description="Include a preview of the output data in metadata.")
    preview_rows: int = Field(default=25, ge=1, le=500, description="Rows to include in the preview metadata when include_preview_metadata is True.")

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily' / 'weekly' / 'monthly' / 'hourly' / 'static' / 'dynamic' / None for unpartitioned.",
    )
    partition_start: Optional[str] = Field(default=None, description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Comma-separated values for static partitioning, e.g. 'us,eu,asia'.")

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
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name for DynamicPartitionsDefinition when partition_type='dynamic'.")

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
        return ComponentFormConfig(label='Audio Diarized Transcriber', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        self = _use_connection(self, context, {"hf_token_env_var": "secret_env_var"}, service="Hugging Face")
        backend = self.diarization_backend
        if backend not in ("google_cloud_speech", "pyannote"):
            raise ValueError(
                f"AudioDiarizedTranscriberComponent: diarization_backend must be "
                f"'google_cloud_speech' or 'pyannote', got {backend!r}."
            )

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
        audio_path_column = self.audio_path_column
        output_column = self.output_column
        transcript_column = self.transcript_column or f"{output_column}_transcript"
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows

        # google_cloud_speech backend config
        creds_dict = self.credentials
        project_id_field = self.project_id
        location = self.location
        language_codes = list(self.language_codes)
        recognizer_model = self.recognizer_model
        min_speaker_count = self.min_speaker_count
        max_speaker_count = self.max_speaker_count
        max_retries = self.max_retries
        rate_limit_delay = self.rate_limit_delay
        credentials_path = self.credentials_path

        # pyannote backend config
        pyannote_pipeline_id = self.pyannote_pipeline
        hf_token_env_var = self.hf_token_env_var
        whisper_model_size = self.whisper_model_size
        whisper_language = self.whisper_language
        min_speakers = self.min_speakers
        max_speakers = self.max_speakers
        max_segments_per_file = self.max_segments_per_file
        min_segment_seconds = self.min_segment_seconds
        ffmpeg_binary = self.ffmpeg_binary

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Speaker-diarized transcription ({backend}).",
            group_name=self.group_name,
            kinds={"google" if backend == "google_cloud_speech" else "pyannote", "speech-to-text", "ai"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            ins={"upstream": AssetIn(key=upstream_key)},
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
        )
        def _asset(context: AssetExecutionContext, upstream: Any):
            # Defensive Output/MaterializeResult unwrap -- tolerates upstream
            # authors who annotate `-> Output` or return `Output(value=df, ...)`.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            # partition bridge dict-concat: when an unpartitioned asset
            # consumes a partitioned upstream, Dagster's IO manager loads
            # ALL partitions as a dict; concat before any DataFrame ops.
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

            if audio_path_column not in upstream.columns:
                raise ValueError(
                    f"audio_path_column={audio_path_column!r} not in upstream: {list(upstream.columns)}"
                )

            df = upstream.copy().reset_index(drop=True)
            segments_rows: List[Optional[List[Dict[str, Any]]]] = [None] * len(df)
            errors: List[Optional[str]] = [None] * len(df)
            total_segments = 0
            diarized_rows = 0

            if backend == "google_cloud_speech":
                _run_google_cloud_speech_backend(
                    context, df, audio_path_column, segments_rows, errors,
                    creds_dict=creds_dict, credentials_path=credentials_path,
                    project_id_field=project_id_field, location=location,
                    language_codes=language_codes, recognizer_model=recognizer_model,
                    min_speaker_count=min_speaker_count, max_speaker_count=max_speaker_count,
                    max_retries=max_retries, rate_limit_delay=rate_limit_delay,
                )
            else:
                _run_pyannote_backend(
                    context, df, audio_path_column, segments_rows, errors,
                    pyannote_pipeline_id=pyannote_pipeline_id, hf_token_env_var=hf_token_env_var,
                    whisper_model_size=whisper_model_size, whisper_language=whisper_language,
                    min_speakers=min_speakers, max_speakers=max_speakers,
                    max_segments_per_file=max_segments_per_file,
                    min_segment_seconds=min_segment_seconds, ffmpeg_binary=ffmpeg_binary,
                )

            transcripts: List[Optional[str]] = []
            for segs in segments_rows:
                if segs:
                    total_segments += len(segs)
                    diarized_rows += 1
                    transcripts.append(" ".join(s["text"] for s in segs if s.get("text")).strip() or None)
                else:
                    transcripts.append(None)

            df[output_column] = segments_rows
            df[transcript_column] = transcripts
            if any(errors):
                df[f"{output_column}_error"] = errors

            metadata = {
                "rows": MetadataValue.int(len(df)),
                "diarized_rows": MetadataValue.int(diarized_rows),
                "total_segments": MetadataValue.int(total_segments),
                "backend": MetadataValue.text(backend),
            }
            if include_preview and len(df) > 0:
                try:
                    _prev_cols = [c for c in df.columns if c != audio_path_column]
                    _prev = df[_prev_cols]
                    _prev = _prev.sample(min(preview_rows, len(_prev))) if len(_prev) > preview_rows * 10 else _prev.head(preview_rows)
                    metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False) or "")
                except Exception as e:
                    context.log.warning(f"preview emission failed: {e}")
            return Output(value=df, metadata=metadata)

        return Definitions(assets=[_asset])


def _run_google_cloud_speech_backend(
    context, df, audio_path_column, segments_rows, errors,
    *, creds_dict, credentials_path, project_id_field, location,
    language_codes, recognizer_model, min_speaker_count, max_speaker_count,
    max_retries, rate_limit_delay,
):
    """Cloud Speech-to-Text v2 with native SpeakerDiarizationConfig -- one
    request per file does ASR + diarization together. Same word-grouping
    approach as speech_to_text_asset's diarization fix (duplicated, not
    imported, per this repo's standalone-component convention)."""
    try:
        from google.cloud import speech_v2
        from google.cloud.speech_v2.types import cloud_speech as cs
        from google.oauth2 import service_account
    except ImportError:
        raise ImportError("pip install google-cloud-speech google-auth")

    resolved_creds = creds_dict
    if resolved_creds is None:
        cred_path = credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
        if cred_path:
            import json
            with open(cred_path, "r", encoding="utf-8") as fh:
                resolved_creds = json.load(fh)
    if resolved_creds is None:
        raise ValueError("Provide credentials, credentials_path, or set GOOGLE_APPLICATION_CREDENTIALS.")

    project_id = project_id_field or resolved_creds.get("project_id")
    sa_creds = service_account.Credentials.from_service_account_info(resolved_creds)
    client = speech_v2.SpeechClient(credentials=sa_creds)
    recognizer_path = f"projects/{project_id}/locations/{location}/recognizers/_"

    features = cs.RecognitionFeatures(
        enable_automatic_punctuation=True,
        enable_word_time_offsets=True,
    )
    features.diarization_config = cs.SpeakerDiarizationConfig(
        min_speaker_count=min_speaker_count,
        max_speaker_count=max_speaker_count,
    )
    config = cs.RecognitionConfig(
        auto_decoding_config=cs.AutoDetectDecodingConfig(),
        language_codes=language_codes,
        model=recognizer_model,
        features=features,
    )

    for i, row in df.iterrows():
        ref_str = str(row[audio_path_column])
        attempt = 0
        last_err = None
        resp = None
        while attempt <= max_retries:
            try:
                if ref_str.startswith("gs://"):
                    req = cs.RecognizeRequest(recognizer=recognizer_path, config=config, uri=ref_str)
                else:
                    with open(ref_str, "rb") as fh:
                        content = fh.read()
                    req = cs.RecognizeRequest(recognizer=recognizer_path, config=config, content=content)
                resp = client.recognize(request=req)
                last_err = None
                break
            except Exception as e:
                last_err = e
                attempt += 1
                if attempt > max_retries:
                    break
                time.sleep((2 ** attempt) * 0.5)

        if last_err is not None or resp is None:
            errors[i] = str(last_err) if last_err else "no response"
            continue

        all_words: List[Any] = []
        for r in resp.results:
            if r.alternatives:
                all_words.extend(r.alternatives[0].words)

        if not all_words:
            continue

        segs: List[Dict[str, Any]] = []
        current_speaker = None
        current_words: List[str] = []
        current_start = None
        current_end = None
        for w in all_words:
            label = w.speaker_label or "1"
            if label != current_speaker:
                if current_speaker is not None:
                    segs.append({
                        "speaker": f"speaker_{current_speaker}",
                        "start_seconds": current_start,
                        "end_seconds": current_end,
                        "text": " ".join(current_words).strip(),
                    })
                current_speaker = label
                current_words = []
                current_start = w.start_offset.total_seconds()
            current_words.append(w.word)
            current_end = w.end_offset.total_seconds()
        if current_speaker is not None:
            segs.append({
                "speaker": f"speaker_{current_speaker}",
                "start_seconds": current_start,
                "end_seconds": current_end,
                "text": " ".join(current_words).strip(),
            })
        segments_rows[i] = segs or None
        if rate_limit_delay > 0:
            time.sleep(rate_limit_delay)


def _run_pyannote_backend(
    context, df, audio_path_column, segments_rows, errors,
    *, pyannote_pipeline_id, hf_token_env_var, whisper_model_size, whisper_language,
    min_speakers, max_speakers, max_segments_per_file, min_segment_seconds, ffmpeg_binary,
):
    """Local pyannote.audio (diarization: who spoke when) + local Whisper
    (transcription: what they said) -- pyannote alone only produces speaker
    turns, not text, so this always needs a second ASR pass per turn."""
    import shutil
    import subprocess

    try:
        from pyannote.audio import Pipeline
    except ImportError:
        raise ImportError("pip install pyannote.audio (also requires torch)")
    try:
        import whisper
    except ImportError:
        raise ImportError("pip install openai-whisper")

    ffmpeg = _ffmpeg_path(ffmpeg_binary)

    hf_token = os.environ.get(hf_token_env_var)
    if not hf_token:
        raise ValueError(
            f"pyannote backend requires env var {hf_token_env_var!r} to hold a HuggingFace "
            f"access token with access to {pyannote_pipeline_id!r} (a gated model -- accept "
            f"its terms on huggingface.co with that token's account first)."
        )

    context.log.info(f"Loading pyannote pipeline: {pyannote_pipeline_id}")
    diarization_pipeline = Pipeline.from_pretrained(pyannote_pipeline_id, use_auth_token=hf_token)
    context.log.info(f"Loading Whisper model: {whisper_model_size}")
    whisper_model = whisper.load_model(whisper_model_size)

    diar_kwargs: Dict[str, Any] = {}
    if min_speakers is not None:
        diar_kwargs["min_speakers"] = min_speakers
    if max_speakers is not None:
        diar_kwargs["max_speakers"] = max_speakers

    for i, row in df.iterrows():
        audio_path = str(row[audio_path_column])
        if not os.path.isfile(audio_path):
            errors[i] = f"file not found: {audio_path!r}"
            continue
        try:
            diarization = diarization_pipeline(audio_path, **diar_kwargs)
        except Exception as e:
            errors[i] = f"diarization failed: {e}"
            continue

        # pyannote's own labels look like 'SPEAKER_00', 'SPEAKER_01', ... --
        # remap to this component's speaker_1/speaker_2/... convention (same
        # scheme as the google_cloud_speech backend) in first-seen order,
        # rather than exposing pyannote's raw internal label spelling.
        _label_map: Dict[str, str] = {}

        def _speaker_label(raw: str) -> str:
            if raw not in _label_map:
                _label_map[raw] = f"speaker_{len(_label_map) + 1}"
            return _label_map[raw]

        turns = [
            (turn.start, turn.end, _speaker_label(speaker))
            for turn, _, speaker in diarization.itertracks(yield_label=True)
            if (turn.end - turn.start) >= min_segment_seconds
        ]
        if len(turns) > max_segments_per_file:
            context.log.warning(
                f"{audio_path}: {len(turns)} speaker turns exceeds max_segments_per_file="
                f"{max_segments_per_file}, truncating (increase the cap if this file "
                f"genuinely has that many turns)."
            )
            turns = turns[:max_segments_per_file]

        segs: List[Dict[str, Any]] = []
        with tempfile.TemporaryDirectory() as tmp_dir:
            for turn_idx, (start, end, speaker) in enumerate(turns):
                seg_path = os.path.join(tmp_dir, f"turn_{turn_idx}.wav")
                cmd = [
                    ffmpeg, "-y", "-i", audio_path,
                    "-ss", str(start), "-to", str(end),
                    "-ar", "16000", "-ac", "1",
                    seg_path,
                ]
                try:
                    subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=60, encoding="utf-8", errors="replace")
                except subprocess.CalledProcessError as e:
                    context.log.warning(f"{audio_path} turn {turn_idx}: ffmpeg cut failed: {e}")
                    continue

                try:
                    kwargs: Dict[str, Any] = {}
                    if whisper_language:
                        kwargs["language"] = whisper_language
                    result = whisper_model.transcribe(seg_path, **kwargs)
                    text = (result.get("text") or "").strip()
                except Exception as e:
                    context.log.warning(f"{audio_path} turn {turn_idx}: transcription failed: {e}")
                    text = ""

                if text:
                    segs.append({
                        "speaker": speaker,
                        "start_seconds": start,
                        "end_seconds": end,
                        "text": text,
                    })

        segments_rows[i] = segs or None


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

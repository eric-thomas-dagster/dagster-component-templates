"""SpeechToTextAssetComponent — transcribe audio files via Cloud Speech-to-Text v2.

Pass a column of audio references (local paths or `gs://` URIs) and
get back transcripts in a new column. Supports per-language config,
multi-channel audio, automatic punctuation, word time offsets.

Long-running async (`batch_recognize`) is used for files > 60s (Cloud
Speech v2 API requirement); shorter clips use synchronous `recognize`.
"""

import json
import os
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


# BEGIN google sign-in (inlined per component; keep copies identical, see tests/test_google_sign_in.py)
def _google_key(component):
    """The key's own settings when they are at hand, otherwise {}: a project opens without the key, and the run signs in."""
    import json
    import os

    if component.credentials:
        return dict(component.credentials)
    try:
        with open(component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS") or "", encoding="utf-8") as f:
            found = json.load(f)
    except (OSError, ValueError):
        return {}
    return found if isinstance(found, dict) else {}


def _google_credentials(component, key, scopes=None):
    """Sign in to Google when the step runs: with the key, or the way this computer is signed in (a service account
    attached to the machine or pod, workload identity, `gcloud auth application-default login`)."""
    import os

    asked = {"scopes": scopes} if scopes else {}
    path = component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not key and path:
        raise ValueError(f"The Google key file {path!r} isn't there, or isn't a key.")
    if key and key.get("type", "service_account") == "service_account":
        from google.oauth2 import service_account

        signed_in, project = service_account.Credentials.from_service_account_info(key, **asked), key.get("project_id")
    elif key:  # what gcloud and workload identity write
        import google.auth

        signed_in, project = google.auth.load_credentials_from_dict(key, **asked)
    else:
        import google.auth
        from google.auth.exceptions import DefaultCredentialsError

        try:
            signed_in, project = google.auth.default(**asked)
        except DefaultCredentialsError as e:
            raise ValueError(
                "Not signed in to Google: set credentials or credentials_path, pick a connection whose key variable is set, "
                "set GOOGLE_APPLICATION_CREDENTIALS, or run where Google already knows the computer."
            ) from e
    if "project_id" in type(component).model_fields and not component.project_id and not (key or {}).get("project_id"):
        raise ValueError(f"Set project_id{f' (this sign-in belongs to {project!r})' if project else ''}: the key doesn't say which Google Cloud project to use.")
    return signed_in
# END google sign-in


class SpeechToTextAssetComponent(Component, Model, Resolvable):
    """Transcribe audio files via Cloud Speech-to-Text v2."""

    asset_name: str = Field(description="Output asset name.")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream DataFrame asset key.")

    credentials: Optional[Dict[str, Any]] = Field(default=None)
    credentials_path: Optional[str] = Field(default=None, description="Left empty: GOOGLE_APPLICATION_CREDENTIALS, then however this computer is signed in to Google.")

    project_id: Optional[str] = Field(default=None)
    location: str = Field(default="global", description="Recognizer region — 'global' or a specific region (e.g. 'us-central1').")

    audio_column: Union[str, int] = Field(description="Column with audio file paths or `gs://` URIs.")
    output_column: Union[str, int] = Field(default="transcript", description="Column to write the transcript into.")

    language_codes: List[str] = Field(
        default_factory=lambda: ["en-US"],
        description="One or more BCP-47 language codes. Multiple → multilingual recognition.",
    )
    recognizer_model: str = Field(
        default="latest_long",
        description="Speech v2 model: 'latest_short' / 'latest_long' / 'chirp' / 'chirp_2' / 'phone_call' / 'medical_conversation'. (Field is named recognizer_model rather than model to avoid a Pydantic name collision.)",
    )

    # Recognition features
    enable_automatic_punctuation: bool = Field(default=True)
    enable_word_time_offsets: bool = Field(default=False)
    enable_speaker_diarization: bool = Field(default=False)
    diarization_speaker_count: Optional[int] = Field(default=None)

    word_offsets_output_column: Optional[str] = Field(
        default=None,
        description=(
            "Column to write per-word timing into when enable_word_time_offsets=True: "
            "a list of {word, start_seconds, end_seconds} dicts per row. Defaults to "
            "'<output_column>_words'. Has no effect unless enable_word_time_offsets is set."
        ),
    )
    diarization_output_column: Optional[str] = Field(
        default=None,
        description=(
            "Column to write speaker-attributed segments into when "
            "enable_speaker_diarization=True: a list of {speaker, start_seconds, "
            "end_seconds, text} dicts per row, one per contiguous run of words from "
            "the same speaker (speaker labels are Speech v2's own numbering, e.g. "
            "'1', '2', ...). Defaults to '<output_column>_speakers'. Has no effect "
            "unless enable_speaker_diarization is set."
        ),
    )

    rate_limit_delay: float = Field(default=0.0)
    max_retries: int = Field(default=3)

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
        return ComponentFormConfig(label='Speech To Text Asset', editable=True)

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

        creds_dict = _google_key(self)

        asset_name = self.asset_name
        upstream_key = AssetKey.from_user_string(self.upstream_asset_key)
        project_id = self.project_id or creds_dict.get("project_id")
        location = self.location
        audio_column = self.audio_column
        output_column = self.output_column
        language_codes = list(self.language_codes)
        model_name = self.recognizer_model
        enable_auto_punct = self.enable_automatic_punctuation
        enable_word_offsets = self.enable_word_time_offsets
        enable_diarization = self.enable_speaker_diarization
        diarization_count = self.diarization_speaker_count
        word_offsets_col = self.word_offsets_output_column or f"{output_column}_words"
        diarization_col = self.diarization_output_column or f"{output_column}_speakers"
        rate_limit_delay = self.rate_limit_delay
        max_retries = self.max_retries

        @asset(
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Speech-to-Text transcription on {audio_column}.",
            group_name=self.group_name,
            kinds={"google", "speech-to-text", "ai"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
            ins={"upstream": AssetIn(key=upstream_key)},
            retry_policy=retry_policy,
            freshness_policy=freshness_policy,
            partitions_def=partitions_def,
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
            try:
                from google.cloud import speech_v2
                from google.cloud.speech_v2.types import cloud_speech as cs
            except ImportError:
                raise ImportError("pip install google-cloud-speech google-auth")

            if audio_column not in upstream.columns:
                raise ValueError(f"audio_column={audio_column!r} not in upstream: {list(upstream.columns)}")

            sa_creds = _google_credentials(self, creds_dict)
            client = speech_v2.SpeechClient(credentials=sa_creds)
            recognizer_path = f"projects/{project_id}/locations/{location}/recognizers/_"

            features = cs.RecognitionFeatures(
                enable_automatic_punctuation=enable_auto_punct,
                # Diarization's per-word speaker_label only comes back when
                # word-level output is requested -- force it on even if the
                # user only set enable_speaker_diarization, otherwise `words`
                # comes back empty and diarization silently produces nothing.
                enable_word_time_offsets=enable_word_offsets or enable_diarization,
            )
            if enable_diarization:
                features.diarization_config = cs.SpeakerDiarizationConfig(
                    min_speaker_count=2,
                    max_speaker_count=diarization_count or 6,
                )
            config = cs.RecognitionConfig(
                auto_decoding_config=cs.AutoDetectDecodingConfig(),
                language_codes=language_codes,
                model=model_name,
                features=features,
            )

            df = upstream.copy().reset_index(drop=True)
            transcripts: List[Optional[str]] = [None] * len(df)
            errors: List[Optional[str]] = [None] * len(df)
            word_offsets_rows: List[Optional[List[Dict[str, Any]]]] = [None] * len(df)
            diarization_rows: List[Optional[List[Dict[str, Any]]]] = [None] * len(df)
            diarized_row_count = 0

            for i, row in df.iterrows():
                ref = row[audio_column]
                ref_str = str(ref)

                attempt = 0
                last_err = None
                resp = None
                while attempt <= max_retries:
                    try:
                        if ref_str.startswith("gs://"):
                            req = cs.RecognizeRequest(
                                recognizer=recognizer_path,
                                config=config,
                                uri=ref_str,
                            )
                        else:
                            with open(ref_str, "rb") as fh:
                                content = fh.read()
                            req = cs.RecognizeRequest(
                                recognizer=recognizer_path,
                                config=config,
                                content=content,
                            )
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
                    err_str = str(last_err) if last_err else "no response"
                    errors[i] = err_str
                    if "PERMISSION_DENIED" in err_str:
                        context.log.error("Speech-to-Text 403: SA needs roles/speech.client + Speech API enabled.")
                    elif "FAILED_PRECONDITION" in err_str and "long" in err_str.lower():
                        context.log.error(
                            f"Audio at row {i} too long for sync recognize (>60s). "
                            f"Use batch_recognize via gs:// URI instead."
                        )
                    continue

                # Concatenate all alternatives' top transcripts.
                pieces = []
                all_words: List[Any] = []
                for r in resp.results:
                    if r.alternatives:
                        pieces.append(r.alternatives[0].transcript)
                        all_words.extend(r.alternatives[0].words)
                transcripts[i] = " ".join(p.strip() for p in pieces if p).strip() or None

                # enable_word_time_offsets / enable_speaker_diarization both
                # populate per-word WordInfo entries (start_offset/end_offset/
                # speaker_label) on the response -- previously requested via
                # `features` above but never read back here, so both were
                # silently no-ops. start_offset/end_offset come back as
                # datetime.timedelta (proto-plus auto-conversion).
                if enable_word_offsets and all_words:
                    word_offsets_rows[i] = [
                        {
                            "word": w.word,
                            "start_seconds": w.start_offset.total_seconds(),
                            "end_seconds": w.end_offset.total_seconds(),
                        }
                        for w in all_words
                    ]
                if enable_diarization and all_words:
                    segments: List[Dict[str, Any]] = []
                    current_speaker = None
                    current_words: List[str] = []
                    current_start = None
                    current_end = None
                    for w in all_words:
                        label = w.speaker_label or "1"
                        if label != current_speaker:
                            if current_speaker is not None:
                                segments.append({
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
                        segments.append({
                            "speaker": f"speaker_{current_speaker}",
                            "start_seconds": current_start,
                            "end_seconds": current_end,
                            "text": " ".join(current_words).strip(),
                        })
                    if segments:
                        diarization_rows[i] = segments
                        diarized_row_count += 1
                if rate_limit_delay > 0:
                    time.sleep(rate_limit_delay)

            df[output_column] = transcripts
            if any(errors):
                df[f"{output_column}_error"] = errors
            if enable_word_offsets:
                df[word_offsets_col] = word_offsets_rows
            if enable_diarization:
                df[diarization_col] = diarization_rows

            ok = sum(1 for t in transcripts if t)
            preview_md = df[[c for c in df.columns if c != audio_column]].head(5).to_markdown(index=False) or ""
            _metadata = {
                "rows":         MetadataValue.int(len(df)),
                "transcribed":  MetadataValue.int(ok),
                "model":        MetadataValue.text(model_name),
                "languages":    MetadataValue.json(language_codes),
                "preview":      MetadataValue.md(preview_md),
            }
            if enable_diarization:
                _metadata["diarized_rows"] = MetadataValue.int(diarized_row_count)
            return Output(
                value=df,
                metadata=_metadata,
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

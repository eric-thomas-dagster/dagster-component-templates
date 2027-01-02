"""DocumentCorpusComponent — the corpus AS state.

A `document_corpus` asset represents "the set of documents at time T." Each
materialization is a versioned snapshot of the corpus: doc count, content
hashes, total bytes. Downstream vector-index snapshots pin to a specific
corpus materialization, so a corpus change is a lineage event, not silent
drift under a stable name.

This is the entry point for the "RAG as state, not as a pipeline" story.
"""

import hashlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import dagster as dg
import pandas as pd
from pydantic import Field


def _extract_text_from_bytes(data: bytes, suffix: str, encoding: str) -> str:
    """Dispatches by file extension. .pdf/.docx get real text extraction (same libraries as
    structured_document_extractor/pdf_text_extractor: pdfplumber, python-docx); .html strips
    tags via BeautifulSoup; everything else (.md/.txt/...) is read as plain text. Raises on a
    real extraction failure (a corrupt/unsupported file) rather than silently skipping it --
    the caller decides whether to skip or fail the run. Takes raw bytes (not a path) so the
    same dispatch works for both local files and fsspec-backed remote reads."""
    import io

    suffix = suffix.lower()
    if suffix == ".pdf":
        import pdfplumber
        with pdfplumber.open(io.BytesIO(data)) as pdf:
            return "\n\n".join(page.extract_text() or "" for page in pdf.pages)
    if suffix == ".docx":
        import docx
        d = docx.Document(io.BytesIO(data))
        return "\n".join(p.text for p in d.paragraphs)
    if suffix in (".html", ".htm"):
        from bs4 import BeautifulSoup
        soup = BeautifulSoup(data.decode(encoding), "html.parser")
        return soup.get_text(separator="\n")
    if suffix in (".pptx", ".xlsx", ".xls", ".epub", ".mp3", ".wav", ".m4a"):
        return _extract_with_markitdown(data, suffix)
    return data.decode(encoding)


def _extract_with_markitdown(data: bytes, suffix: str) -> str:
    """Formats pdfplumber/python-docx/BeautifulSoup don't cover here: PowerPoint, Excel,
    EPub and audio (transcription). Uses Microsoft's `markitdown` library (verified real API:
    `MarkItDown(enable_plugins=False).convert_stream(stream, file_extension=...).markdown`) --
    no LLM required for any of these formats (image/PPTX-picture captioning, the only part of
    markitdown that needs one, is opt-in via a separate `llm_client` kwarg this component never
    passes)."""
    import io
    try:
        from markitdown import MarkItDown
    except ImportError:
        raise ImportError(
            f"document_corpus: extracting {suffix!r} files requires: pip install "
            f"'markitdown[pptx,xlsx,docx,pdf]' (or markitdown[all])."
        )
    result = MarkItDown(enable_plugins=False).convert_stream(io.BytesIO(data), file_extension=suffix)
    return result.markdown


def _extract_text(path: Path, encoding: str) -> str:
    """Local-file convenience wrapper around `_extract_text_from_bytes`."""
    return _extract_text_from_bytes(path.read_bytes(), path.suffix.lower(), encoding)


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
    """Canonical `_build_partitions_def` shared across the registry."""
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
        if t == "daily": return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly": return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly": return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly": return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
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
        return MultiPartitionsDefinition({d["name"]: _build_axis(d) for d in partition_dimensions})

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(f"partition_type={partition_type!r} requires partition_start (ISO date).")
    if partition_type == "daily": return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly": return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly": return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly": return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError("partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only.")
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values: raise ValueError("partition_type='static' requires partition_values.")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError("partition_type='dynamic' requires dynamic_partition_name.")
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values or not partition_start:
            raise ValueError("partition_type='multi' requires partition_values + partition_start.")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")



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


class DocumentCorpusComponent(dg.Component, dg.Model, dg.Resolvable):
    """Materialize a directory of documents as a versioned corpus asset."""

    asset_name: str = Field(description="Dagster asset name")
    source_dir: str = Field(
        description=(
            "Absolute path to the directory of docs, or an fsspec URI for a remote source "
            "(s3://, gs://, az://, abfs://, sftp://, ...). Remote sources route through "
            "fsspec, so install the matching backend (s3fs / gcsfs / adlfs / paramiko)."
        )
    )
    file_glob: str = Field(default="**/*.md", description="Glob relative to source_dir (default '**/*.md')")
    storage_options_env_vars: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Only used when source_dir is a remote fsspec URI. Maps an fsspec storage_option "
            "key to the env var name holding its value, e.g. {'key': 'AWS_ACCESS_KEY_ID', "
            "'secret': 'AWS_SECRET_ACCESS_KEY'} for s3://, {'account_name': 'AZURE_STORAGE_ACCOUNT', "
            "'account_key': 'AZURE_STORAGE_KEY'} for az:///abfs://, {'username': 'SFTP_USER', "
            "'password': 'SFTP_PASSWORD'} for sftp://. Resolved via dg.EnvVar at materialization "
            "time only -- never baked into the code location at load time. Omit to use fsspec's "
            "ambient auth (e.g. the cloud SDK's own default credential chain)."
        ),
    )
    encoding: str = Field(default="utf-8", description="Text file encoding for plain-text files (.md/.txt/.html -- ignored for .pdf/.docx, which are always read as binary and text-extracted)")
    min_doc_count: int = Field(
        default=1,
        description="Asset check fails if fewer docs than this — guards against empty corpus regressions.",
    )

    # Catalog / governance
    group_name: Optional[str] = Field(default=None, description="Asset group")
    description: Optional[str] = Field(default=None, description="Asset description")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Additional key-value tags")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds (defaults to ['rag', 'documents'] -- the second tag is how a knowledge-base UI finds every document-source asset in a project, regardless of vendor)")
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None, description="Freshness policy: max lag before stale."
    )
    freshness_cron: Optional[str] = Field(
        default=None, description="Cron schedule string for the freshness policy."
    )
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None, description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved."
    )

    # Preview metadata
    include_preview_metadata: bool = Field(
        default=True, description="Include a `preview` metadata key (markdown table of first rows)."
    )
    preview_rows: int = Field(
        default=25, ge=1, le=500, description="Rows in the preview when include_preview_metadata=True."
    )

    # Partitioning
    partition_type: Optional[str] = Field(
        default=None,
        description="'daily' | 'weekly' | 'monthly' | 'hourly' | 'static' | 'dynamic' | 'multi' | None",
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
    partition_start: Optional[str] = Field(default=None, description="ISO date for time-based partition types.")
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None, description="Comma-separated values for static/multi partitioning."
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None, description="Name for DynamicPartitionsDefinition when partition_type='dynamic'."
    )
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None, description="Column to filter to the current date partition."
    )
    partition_static_dim: Optional[str] = Field(
        default=None, description="Dimension name for static axis in multi-partitioning."
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None, description="Column to filter to the current static partition."
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name}.",
    )

    # Retry policy
    retry_policy_max_retries: Optional[int] = Field(
        default=None, description="Max retries on asset failure (opt-in)."
    )
    retry_policy_delay_seconds: Optional[int] = Field(
        default=None, description="Seconds between retries (default 1)."
    )
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'), csv=('partition_values',), tags=('asset_tags', 'storage_options_env_vars'))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Document Corpus', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _column_lineage_md = _column_lineage_metadata(self)
        asset_name = self.asset_name
        source_dir = self.source_dir
        file_glob = self.file_glob
        encoding = self.encoding
        min_doc_count = self.min_doc_count
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows

        if not source_dir or not source_dir.strip():
            raise ValueError("DocumentCorpusComponent: source_dir must be a non-empty path or fsspec URI.")

        if not file_glob or not file_glob.strip():
            raise ValueError("DocumentCorpusComponent: file_glob must be a non-empty glob pattern.")

        kinds = self.kinds or ["rag", "documents"]
        tags = dict(self.asset_tags or {})
        for k in kinds:
            tags[f"dagster/kind/{k}"] = ""

        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values,
            self.dynamic_partition_name, self.partition_dimensions,
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        freshness = None
        if self.freshness_max_lag_minutes is not None:
            from datetime import timedelta
            if self.freshness_cron:
                freshness = dg.FreshnessPolicy.cron(
                    deadline_cron=self.freshness_cron,
                    lower_bound_delta=timedelta(minutes=self.freshness_max_lag_minutes),
                )
            else:
                freshness = dg.FreshnessPolicy.time_window(
                    fail_window=timedelta(minutes=self.freshness_max_lag_minutes),
                )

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

        @dg.asset(
            key=dg.AssetKey.from_user_string(asset_name),
            description=self.description or f"Document corpus from {source_dir}",
            group_name=self.group_name,
            owners=self.owners or [],
            tags=tags,
            partitions_def=partitions_def,
            freshness_policy=freshness,
            retry_policy=retry_policy,
        )
        def _corpus_asset(context: dg.AssetExecutionContext) -> pd.DataFrame:
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            _tokens = _partition_vars(context)
            root_str = _substitute_partition(source_dir, _tokens)
            glob_pattern = _substitute_partition(file_glob, _tokens)
            is_remote = "://" in root_str

            # file_entries: (doc_id, url, source_type, raw_bytes, updated_at_iso)
            file_entries: List[tuple] = []

            if is_remote:
                try:
                    import fsspec
                except ImportError:
                    raise ImportError(
                        "document_corpus: a remote source_dir (s3://, gs://, az://, abfs://, "
                        "sftp://, ...) requires fsspec + the matching backend "
                        "(pip install 's3fs' / 'gcsfs' / 'adlfs' / 'paramiko')."
                    )
                storage_options = {}
                for key, env_var in (self.storage_options_env_vars or {}).items():
                    val = dg.EnvVar(env_var).get_value()
                    if val is None:
                        raise ValueError(
                            f"document_corpus: storage_options_env_vars[{key!r}] names env var "
                            f"{env_var!r}, which is not set."
                        )
                    storage_options[key] = val
                fs, fs_root = fsspec.core.url_to_fs(root_str, **storage_options)
                if not fs.exists(fs_root):
                    raise dg.Failure(description=f"source_dir does not exist or is not reachable: {root_str}")
                proto = fs.protocol if isinstance(fs.protocol, str) else fs.protocol[0]
                matches = sorted(fs.glob(f"{fs_root.rstrip('/')}/{glob_pattern}"))
                context.log.info(f"Scanning {root_str} with glob {file_glob!r} — found {len(matches)} files")
                for m in matches:
                    if not fs.isfile(m):
                        continue
                    doc_id = m[len(fs_root.rstrip("/")) + 1:]
                    # fsspec backends disagree on the mtime field name (s3fs: LastModified,
                    # gcsfs: updated, adlfs: last_modified) -- best-effort across the common
                    # ones, falling back to ingestion time rather than guessing a wrong field.
                    info = fs.info(m)
                    mtime = info.get("LastModified") or info.get("last_modified") or info.get("updated") or info.get("mtime")
                    if hasattr(mtime, "isoformat"):
                        updated_at = mtime.isoformat()
                    elif mtime:
                        updated_at = str(mtime)
                    else:
                        updated_at = datetime.now(timezone.utc).isoformat()
                    with fs.open(m, "rb") as f:
                        raw_bytes = f.read()
                    file_entries.append((doc_id, f"{proto}://{m}", proto, raw_bytes, updated_at))
            else:
                root = Path(root_str).expanduser().resolve()
                if not root.is_dir():
                    raise dg.Failure(description=f"source_dir does not exist or is not a directory: {root}")
                paths = sorted(root.glob(glob_pattern))
                context.log.info(f"Scanning {root} with glob {file_glob!r} — found {len(paths)} files")
                for p in paths:
                    if not p.is_file():
                        continue
                    updated_at = datetime.fromtimestamp(p.stat().st_mtime, tz=timezone.utc).isoformat()
                    file_entries.append((str(p.relative_to(root)), p.as_uri(), "local_file", p.read_bytes(), updated_at))

            rows = []
            now_iso = datetime.now(timezone.utc).isoformat()
            for doc_id, url, source_type, raw_bytes, updated_at in file_entries:
                suffix = Path(doc_id).suffix.lower()
                try:
                    content = _extract_text_from_bytes(raw_bytes, suffix, encoding)
                except UnicodeDecodeError:
                    context.log.warning(f"Skipping (encoding): {doc_id}")
                    continue
                content_hash = hashlib.sha256(content.encode("utf-8")).hexdigest()
                rows.append({
                    "doc_id": doc_id,
                    "content": content,
                    "title": Path(doc_id).stem,
                    "url": url,
                    "source_type": source_type,
                    "updated_at": updated_at,
                    "source_path": url,
                    "content_hash": content_hash,
                    "byte_size": len(content.encode("utf-8")),
                    "ingested_at": now_iso,
                })

            df = pd.DataFrame(
                rows,
                columns=[
                    "doc_id", "content", "title", "url", "source_type", "updated_at",
                    "source_path", "content_hash", "byte_size", "ingested_at",
                ],
            )
            corpus_hash = hashlib.sha256(
                "\n".join(sorted(df["content_hash"].astype(str).tolist())).encode("utf-8")
            ).hexdigest() if len(df) else "empty"

            context.log.info(f"Corpus: {len(df)} docs, {int(df['byte_size'].sum()) if len(df) else 0} bytes, corpus_hash={corpus_hash[:12]}…")

            metadata: Dict[str, Any] = {
                "doc_count": dg.MetadataValue.int(len(df)),
                "total_bytes": dg.MetadataValue.int(int(df["byte_size"].sum()) if len(df) else 0),
                "corpus_hash": dg.MetadataValue.text(corpus_hash),
                "source_dir": dg.MetadataValue.text(root_str) if is_remote else dg.MetadataValue.path(str(root)),
                "file_glob": dg.MetadataValue.text(file_glob),
                "dagster/column_schema": dg.MetadataValue.table_schema(
                    dg.TableSchema(columns=[
                        dg.TableColumn(name=str(col), type=str(df.dtypes[col]))
                        for col in df.columns
                    ])
                ),
            }
            if include_preview and len(df) > 0:
                try:
                    _prev = df[["doc_id", "title", "source_type", "byte_size", "content_hash", "updated_at"]]
                    _prev = _prev.sample(min(preview_rows, len(_prev))) if len(_prev) > preview_rows * 10 else _prev.head(preview_rows)
                    metadata["preview"] = dg.MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as e:  # noqa: BLE001
                    context.log.warning(f"preview emission failed: {e}")
            context.add_output_metadata(metadata)
            return df

        @dg.asset_check(asset=_corpus_asset, name=f"{asset_name}_min_doc_count")
        def _min_doc_check(context: dg.AssetCheckExecutionContext, df: pd.DataFrame) -> dg.AssetCheckResult:
            n = int(len(df))
            passed = n >= min_doc_count
            return dg.AssetCheckResult(
                passed=passed,
                metadata={
                    "doc_count": dg.MetadataValue.int(n),
                    "min_required": dg.MetadataValue.int(min_doc_count),
                },
                description=(
                    f"Corpus has {n} doc(s); requires >= {min_doc_count}."
                    if passed
                    else f"Corpus regressed to {n} docs (< {min_doc_count})."
                ),
            )

        return dg.Definitions(assets=[_corpus_asset], asset_checks=[_min_doc_check])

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

# BEGIN column-lineage helper (inlined per component; keep copies identical, see tests/test_column_lineage.py)
def _column_lineage_metadata(component):
    """`dagster/column_lineage` metadata from the component's `column_lineage` mapping ({output column: [upstream columns]}).

    The upstream asset is `upstream_asset_key`, or the only entry of `deps`. With several upstream assets, name each
    column as "<asset_key>:<column>". Returns {} when the mapping is unset, or (with a warning) when no upstream asset
    can be resolved, since lineage needs an upstream asset to point at."""
    import warnings

    import dagster as _dg

    mapping = getattr(component, "column_lineage", None)
    if not mapping:
        return {}
    ups = getattr(component, "upstream_asset_key", None) or getattr(component, "deps", None) or []
    ups = [ups] if isinstance(ups, (str, _dg.AssetKey)) else list(ups)
    ups = [u.to_user_string() if isinstance(u, _dg.AssetKey) else str(u) for u in ups]
    deps = {}
    for out_col, in_cols in mapping.items():
        refs = []
        for ic in [in_cols] if isinstance(in_cols, str) else in_cols:
            key, _, col = str(ic).rpartition(":")
            if key in ups and col:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(key), column_name=col))
            elif len(ups) == 1:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(ups[0]), column_name=str(ic)))
            else:
                warnings.warn(
                    f"column_lineage ignored: cannot tell which upstream asset {ic!r} belongs to "
                    f"(upstream assets: {ups or 'none'}; use '<asset_key>:<column>' with several upstream assets)"
                )
                return {}
        deps[str(out_col)] = refs
    return {"dagster/column_lineage": _dg.MetadataValue.column_lineage(_dg.TableColumnLineage(deps))}
# END column-lineage helper

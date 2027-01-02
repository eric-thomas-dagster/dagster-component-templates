"""Text Chunker Asset Component.

Split text into chunks for embedding generation, LLM processing, or other downstream tasks.
Supports multiple chunking strategies including character-based, token-based, and semantic chunking.
"""

import hashlib
import json
import re
from typing import Any, Dict, List, Optional, Union
import pandas as pd

from dagster import (
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    AssetExecutionContext,
    asset,
    Resolvable,
    Model,
    MetadataValue,
)
from pydantic import Field


# BEGIN vector-metadata contract (inlined per component; keep copies identical across
# document_chunker/text_chunker -- see tests/test_chunk_contract.py in each). Same field names and
# content_hash approach as context_engineering_pipeline's stamp_provenance (see that component's
# README, "Receipt-ready context"), adapted here for a plain chunker with no pipeline-step/recipe
# concept of its own.
def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


_SECTION_HEADER_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*$", re.MULTILINE)


def _last_markdown_header(text: str) -> Optional[str]:
    """The text of the last markdown-style header line (``# Heading`` .. ``###### Heading``) found
    anywhere in ``text``, or None when it contains none. Derives `section` for every chunking
    strategy (not just a dedicated 'markdown' one, which this component doesn't have) from whatever
    real structure the source text happens to carry -- never a fabricated section label."""
    matches = _SECTION_HEADER_RE.findall(text)
    return matches[-1][1] if matches else None


def _extractor_version_fingerprint(cfg: Dict[str, Any]) -> str:
    """Deterministic short hash of the chunking configuration that actually affects chunk
    boundaries/content -- the same idea as context_engineering_pipeline's own code_version default
    (a fingerprint of 'the recipe'), scoped to this component's own knobs. Two differently
    configured builds get different values with nothing to set by hand."""
    blob = json.dumps(cfg, sort_keys=True, default=str)
    return f"cfg-{_sha256(blob)[:12]}"
# END vector-metadata contract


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


class TextChunkerComponent(Component, Model, Resolvable):
    """Component for chunking text into smaller pieces.

    This asset splits text into chunks using various strategies. Useful for preparing
    text for embedding generation, LLM context windows, or batch processing.

    Example:
        ```yaml
        type: dagster_community_components.TextChunkerComponent
        attributes:
          asset_name: text_chunks
          chunking_strategy: fixed_tokens
          chunk_size: 512
          chunk_overlap: 50
        ```
    """

    asset_name: str = Field(
        description="Name of the asset"
    )

    upstream_asset_key: Union[str, List[str]] = Field(
        description="Upstream asset key providing a DataFrame with text to chunk"
    )

    source_column: Union[str, int] = Field(
        default="text",
        description="Column name containing text to chunk"
    )

    chunking_strategy: str = Field(
        default="fixed_chars",
        description="Strategy: 'fixed_chars', 'fixed_tokens', 'sentence', 'paragraph', 'semantic', 'recursive'"
    )

    chunk_size: int = Field(
        default=1000,
        description="Target size of each chunk (characters or tokens depending on strategy)"
    )

    chunk_overlap: int = Field(
        default=200,
        description="Overlap between consecutive chunks"
    )

    separator: Optional[str] = Field(
        default=None,
        description="Custom separator for splitting (for recursive strategy)"
    )

    preserve_sentences: bool = Field(
        default=True,
        description="Try to avoid breaking sentences in the middle"
    )

    add_metadata: bool = Field(
        default=True,
        description="Add metadata to each chunk (index, character positions)"
    )

    stamp_chunk_contract: bool = Field(
        default=True,
        description=(
            "Stamp the shared vector-metadata contract onto every chunk: document_id, source_uri, "
            "page_start/page_end, section, chunk_index, chunk_id, content_hash and extractor_version. "
            "Same contract and field names as context_engineering_pipeline's stamp_provenance (see "
            "that component's README) -- adapted here for a plain chunker with no pipeline-step/"
            "recipe concept of its own. embedding_model is deliberately NOT stamped here: this "
            "component runs before embedding, so nothing downstream of it knows a model name yet -- "
            "see vector_store_writer's own embedding_model field, which stamps it once embeddings "
            "exist."
        ),
    )
    document_id_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "Column holding a stable per-document identifier, stamped as document_id on every chunk "
            "from that row (e.g. doc_id, url, file path). Falls back to the input DataFrame's row "
            "index (as a string) when unset or the column is missing -- stable only within a single "
            "run, not across runs whose row order changes."
        ),
    )
    source_uri_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "Column holding each document's source URI (e.g. 's3://bucket/key', 'https://...', "
            "'file:///path'), stamped as source_uri on every chunk. Null when unset or the column is "
            "missing -- never fabricated from the asset key (a Dagster asset key names the pipeline "
            "step, not where the document actually lives)."
        ),
    )
    page_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "Column already holding a page number for each row (e.g. carried forward from an "
            "upstream PDF extractor that preserved page boundaries), stamped as page_start AND "
            "page_end on every chunk from that row. This component splits plain text with no "
            "inherent sub-page concept of its own, so both are null when unset or the column is "
            "missing, rather than a fabricated number."
        ),
    )
    extractor_version: Optional[str] = Field(
        default=None,
        description=(
            "Version string stamped as extractor_version on every chunk (e.g. a git SHA or a build "
            "tag), so a vector store can tell which version of this chunking configuration produced "
            "a given chunk -- the same role context_engineering_pipeline's source_code_version plays "
            "for its own stamped chunks. Defaults to a fingerprint of this component's own chunking "
            "config (chunking_strategy/chunk_size/chunk_overlap/etc) when unset, so two "
            "differently-configured builds naturally get different values without setting anything."
        ),
    )

    output_format: str = Field(
        default="list",
        description="Output format: 'list' (list of strings), 'dataframe', 'json'"
    )

    save_to_file: bool = Field(
        default=False,
        description="Save chunks to a file"
    )

    output_path: Optional[str] = Field(
        default=None,
        description="Path to save chunks"
    )

    description: Optional[str] = Field(
        default=None,
        description="Asset description"
    )

    group_name: Optional[str] = Field(
        default=None,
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
        default=False,
        description=(
            "Include a preview of the output data in metadata (first 25 "
            "rows or a sample) for builder UIs."
        ),
    )

    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows to include in the preview metadata. For long DataFrames "
            "(>10x preview_rows), a random sample is used; otherwise head()."
        ),
    )

    retry_policy_max_retries: Optional[int] = Field(

        default=None,

        description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",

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



    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys (no data passed at runtime).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Text Chunker', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        upstream_asset_key = self.upstream_asset_key
        source_column = self.source_column
        chunking_strategy = self.chunking_strategy
        chunk_size = self.chunk_size
        chunk_overlap = self.chunk_overlap
        separator = self.separator
        preserve_sentences = self.preserve_sentences
        add_metadata = self.add_metadata
        stamp_chunk_contract = self.stamp_chunk_contract
        document_id_column = self.document_id_column
        source_uri_column = self.source_uri_column
        page_column = self.page_column
        extractor_version = self.extractor_version or _extractor_version_fingerprint({
            "chunking_strategy": chunking_strategy, "chunk_size": chunk_size, "chunk_overlap": chunk_overlap,
            "separator": separator, "preserve_sentences": preserve_sentences,
        })
        output_format = self.output_format
        save_to_file = self.save_to_file
        output_path = self.output_path
        description = self.description or f"Chunk text using {chunking_strategy} strategy"
        group_name = self.group_name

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
        _comp_name = "text_chunker"  # component directory name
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



        @asset(retry_policy=_retry_policy, 
            key=AssetKey.from_user_string(asset_name),
            description=description,
            partitions_def=partitions_def,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))},
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def text_chunker_asset(context: AssetExecutionContext, upstream: pd.DataFrame) -> pd.DataFrame:
            """Asset that chunks text from upstream DataFrame into smaller pieces."""

            # Filter to current partition if partitioned
            if hasattr(upstream, "columns") and (context.has_partition_key or context.has_partition_key_range):
                # `pandas as pd` is already imported at module scope -- a second, nested `import
                # pandas as pd` used to live here. Harmless-looking, but Python's scoping rules
                # make ANY name assigned/imported anywhere in a function local to that whole
                # function, so it silently shadowed the module-level `pd` for every call of this
                # asset, not just partitioned ones. That made `pd.DataFrame(all_chunk_records)`
                # below raise UnboundLocalError on every UNPARTITIONED run (the nested import's
                # own if-branch never executes then, so the name is never actually bound) --
                # confirmed live; this asset crashed on 100% of its own unpartitioned usages.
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
            input_df = upstream

            if source_column not in input_df.columns:
                raise ValueError(f"Source column '{source_column}' not found. Available: {list(input_df.columns)}")

            context.log.info(f"Chunking {len(input_df)} rows using {chunking_strategy} strategy")
            context.log.info(f"Chunk size: {chunk_size}, overlap: {chunk_overlap}")

            all_chunk_records = []
            total_chunks = 0

            for doc_idx, row in input_df.iterrows():
                text = str(row[source_column])

                if not text.strip():
                    context.log.warning(f"Skipping empty text at row {doc_idx}")
                    continue

                chunks = []

                if chunking_strategy == "fixed_chars":
                    chunks = self._chunk_fixed_chars(text, chunk_size, chunk_overlap, preserve_sentences)

                elif chunking_strategy == "fixed_tokens":
                    chunks = self._chunk_fixed_tokens(text, chunk_size, chunk_overlap, preserve_sentences)

                elif chunking_strategy == "sentence":
                    chunks = self._chunk_sentences(text, chunk_size)

                elif chunking_strategy == "paragraph":
                    chunks = self._chunk_paragraphs(text, chunk_size)

                elif chunking_strategy == "recursive":
                    separators = [separator] if separator else ["\n\n", "\n", ". ", " ", ""]
                    chunks = self._chunk_recursive(text, chunk_size, chunk_overlap, separators)

                elif chunking_strategy == "semantic":
                    chunks = self._chunk_semantic_simple(text, chunk_size, chunk_overlap)

                else:
                    raise ValueError(f"Unknown chunking strategy: {chunking_strategy}")

                total_chunks += len(chunks)

                if stamp_chunk_contract:
                    _doc_id = str(row[document_id_column]) if document_id_column and document_id_column in input_df.columns else str(doc_idx)
                    _source_uri = (
                        str(row[source_uri_column])
                        if source_uri_column and source_uri_column in input_df.columns and pd.notna(row[source_uri_column])
                        else None
                    )
                    _page_val = row[page_column] if page_column and page_column in input_df.columns else None
                    if _page_val is not None and (isinstance(_page_val, float) and pd.isna(_page_val)):
                        _page_val = None
                    _running_section = None

                def _stamp_contract(record: dict, i: int, chunk: str) -> None:
                    nonlocal _running_section
                    _running_section = _last_markdown_header(chunk) or _running_section
                    record['document_id'] = _doc_id
                    record['source_uri'] = _source_uri
                    record['page_start'] = _page_val
                    record['page_end'] = _page_val
                    record['section'] = _running_section
                    record['chunk_index'] = i
                    record['content_hash'] = _sha256(chunk)
                    record['chunk_id'] = f"{_doc_id}_{i}"
                    record['extractor_version'] = extractor_version

                # Build chunk records
                if add_metadata:
                    current_pos = 0
                    for i, chunk in enumerate(chunks):
                        start_pos = text.find(chunk, current_pos)
                        end_pos = start_pos + len(chunk)
                        record = {
                            "source_row_index": doc_idx,
                            "chunk_index": i,
                            "total_chunks": len(chunks),
                            "text": chunk,
                            "char_start": start_pos,
                            "char_end": end_pos,
                            "char_length": len(chunk),
                            "word_count": len(chunk.split()),
                        }
                        current_pos = start_pos
                        if stamp_chunk_contract:
                            _stamp_contract(record, i, chunk)
                        all_chunk_records.append(record)
                else:
                    for i, chunk in enumerate(chunks):
                        record = {
                            "source_row_index": doc_idx,
                            "chunk_index": i,
                            "text": chunk,
                        }
                        if stamp_chunk_contract:
                            _stamp_contract(record, i, chunk)
                        all_chunk_records.append(record)

            result_df = pd.DataFrame(all_chunk_records)

            # Save to file
            if save_to_file and output_path:
                import json as _json
                import os as _os
                context.log.info(f"Saving chunks to {output_path}")
                _os.makedirs(_os.path.dirname(output_path), exist_ok=True)
                result_df.to_parquet(output_path, index=False)

            context.log.info(f"Created {total_chunks} total chunks from {len(input_df)} documents")


            # Build column schema metadata
            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
            _col_schema = TableSchema(columns=[
                TableColumn(name=str(col), type=str(result_df.dtypes[col]))
                for col in result_df.columns
            ])
            _metadata = {
                "dagster/row_count": MetadataValue.int(len(result_df)),
                "dagster/column_schema": MetadataValue.table_schema(_col_schema),
                "stamp_chunk_contract": MetadataValue.bool(stamp_chunk_contract),
                "extractor_version": MetadataValue.text(extractor_version),
            }
            # Add column lineage if defined
            if column_lineage:
                _upstream_key = AssetKey.from_user_string(upstream_asset_key) if 'upstream_asset_key' in dir() else None
                if _upstream_key:
                    _lineage_deps = {}
                    for out_col, in_cols in column_lineage.items():
                        _lineage_deps[str(out_col)] = [
                            TableColumnDep(asset_key=_upstream_key, column_name=str(ic))
                            for ic in in_cols
                        ]
                    _metadata["dagster/column_lineage"] = MetadataValue.column_lineage(
                        TableColumnLineage(_lineage_deps)
                    )
            if include_preview and len(result_df) > 0:
                try:
                    _prev = result_df.sample(min(preview_rows, len(result_df))) if len(result_df) > preview_rows * 10 else result_df.head(preview_rows)
                    _metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
            context.add_output_metadata(_metadata)

            return result_df

        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[text_chunker_asset])


        return Definitions(assets=[text_chunker_asset], asset_checks=list(_schema_checks))

    def _chunk_fixed_chars(self, text: str, size: int, overlap: int, preserve_sentences: bool) -> List[str]:
        """Chunk by fixed character count."""
        chunks = []
        start = 0

        while start < len(text):
            end = start + size

            # Try to end at sentence boundary if preserve_sentences
            if preserve_sentences and end < len(text):
                # Look for sentence endings
                sentence_endings = ['. ', '! ', '? ', '.\n', '!\n', '?\n']
                best_end = end
                for i in range(end, max(start + size // 2, start), -1):
                    for ending in sentence_endings:
                        if text[i:i+len(ending)] == ending:
                            best_end = i + len(ending)
                            break
                    if best_end != end:
                        break
                end = best_end

            chunk = text[start:end].strip()
            if chunk:
                chunks.append(chunk)

            start = end - overlap if overlap < end - start else end

        return chunks

    def _chunk_fixed_tokens(self, text: str, token_size: int, overlap: int, preserve_sentences: bool) -> List[str]:
        """Chunk by fixed token count (approximate using whitespace)."""
        # Simplified token counting (words)
        words = text.split()
        chunks = []
        start = 0

        while start < len(words):
            end = min(start + token_size, len(words))
            chunk_words = words[start:end]
            chunk = ' '.join(chunk_words)

            if preserve_sentences and end < len(words):
                # Try to end at sentence boundary
                for i in range(len(chunk) - 1, max(len(chunk) // 2, 0), -1):
                    if chunk[i] in '.!?':
                        chunk = chunk[:i + 1]
                        break

            chunks.append(chunk.strip())
            start = end - overlap if overlap < end - start else end

        return chunks

    def _chunk_sentences(self, text: str, max_chars: int) -> List[str]:
        """Chunk by sentences, combining until size limit."""
        # Simple sentence splitting
        sentences = re.split(r'([.!?]+[\s\n]+)', text)
        sentences = [''.join(sentences[i:i+2]).strip() for i in range(0, len(sentences), 2)]

        chunks = []
        current_chunk = ""

        for sentence in sentences:
            if len(current_chunk) + len(sentence) <= max_chars:
                current_chunk += " " + sentence if current_chunk else sentence
            else:
                if current_chunk:
                    chunks.append(current_chunk.strip())
                current_chunk = sentence

        if current_chunk:
            chunks.append(current_chunk.strip())

        return chunks

    def _chunk_paragraphs(self, text: str, max_chars: int) -> List[str]:
        """Chunk by paragraphs, combining until size limit."""
        paragraphs = [p.strip() for p in text.split('\n\n') if p.strip()]

        chunks = []
        current_chunk = ""

        for para in paragraphs:
            if len(current_chunk) + len(para) <= max_chars:
                current_chunk += "\n\n" + para if current_chunk else para
            else:
                if current_chunk:
                    chunks.append(current_chunk.strip())
                current_chunk = para

        if current_chunk:
            chunks.append(current_chunk.strip())

        return chunks

    def _chunk_recursive(self, text: str, size: int, overlap: int, separators: List[str]) -> List[str]:
        """Recursively chunk using hierarchical separators."""
        if not separators:
            return [text]

        separator = separators[0]
        remaining_separators = separators[1:]

        parts = text.split(separator)
        chunks = []
        current_chunk = ""

        for part in parts:
            if len(current_chunk) + len(part) <= size:
                current_chunk += separator + part if current_chunk else part
            else:
                if current_chunk:
                    chunks.append(current_chunk.strip())
                # If part is too large, recursively split
                if len(part) > size and remaining_separators:
                    sub_chunks = self._chunk_recursive(part, size, overlap, remaining_separators)
                    chunks.extend(sub_chunks)
                    current_chunk = ""
                else:
                    current_chunk = part

        if current_chunk:
            chunks.append(current_chunk.strip())

        return chunks

    def _chunk_semantic_simple(self, text: str, size: int, overlap: int) -> List[str]:
        """Simplified semantic chunking based on paragraph and sentence structure."""
        # This is a simplified version - true semantic chunking would use embeddings
        paragraphs = text.split('\n\n')
        chunks = []

        for para in paragraphs:
            if len(para) <= size:
                chunks.append(para.strip())
            else:
                # Split long paragraphs by sentences
                sentences = re.split(r'([.!?]+\s+)', para)
                current_chunk = ""
                for i in range(0, len(sentences), 2):
                    sentence = ''.join(sentences[i:i+2])
                    if len(current_chunk) + len(sentence) <= size:
                        current_chunk += sentence
                    else:
                        if current_chunk:
                            chunks.append(current_chunk.strip())
                        current_chunk = sentence

                if current_chunk:
                    chunks.append(current_chunk.strip())

        return [c for c in chunks if c]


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

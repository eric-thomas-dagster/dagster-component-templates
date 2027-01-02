"""Vector Store Writer Asset Component.

Write embeddings to vector databases (Pinecone, Weaviate, Chroma, FAISS, Qdrant).
Supports batch writing and metadata attachment.
"""

import contextlib
import os
from typing import Any, Dict, List, Optional, Union
import pandas as pd
import numpy as np

from dagster import (
    AssetIn,
    AssetKey,
    Component,
    ComponentLoadContext,
    Config,
    Definitions,
    AssetExecutionContext,
    asset,
    Resolvable,
    Model,
    MetadataValue,
)
from pydantic import Field


# BEGIN shared chromadb import
def _ready_chromadb() -> None:
    """Call before `import chromadb`. Dagster+ puts its own older opentelemetry packages first on the path, and the part of
    opentelemetry that sends chromadb's own traces can't be imported with those. chromadb only uses that part when it's told
    where to send traces, so here it gets a stand-in for it, and Dagster+'s packages stay as they are."""
    import sys
    import types
    try:
        import chromadb  # noqa: F401
        return
    except (ImportError, TypeError) as exc:  # TypeError: the same message formats, loaded twice
        if "opentelemetry" not in str(exc) or not any("otel-auto-instrumentation" in p for p in sys.path):
            raise
    for name in [n for n in sys.modules if n.split(".")[0] == "chromadb"]:
        del sys.modules[name]
    part = "opentelemetry.exporter.otlp.proto.grpc"
    stand_in = types.ModuleType(part + ".trace_exporter")
    stand_in.OTLPSpanExporter = type("OTLPSpanExporter", (), {})
    package = types.ModuleType(part)
    package.__path__ = []
    package.trace_exporter = stand_in
    before = {n: sys.modules.get(n) for n in (part, part + ".trace_exporter")}
    sys.modules.update({part: package, part + ".trace_exporter": stand_in})
    try:
        import chromadb  # noqa: F401
    finally:
        for name, module in before.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module
# END shared chromadb import


class VectorStoreWriterRunConfig(Config):
    """Launchpad/API-settable overrides for a single run -- distinct from the component's
    own declarative (YAML/definition-time) config above. All fields default to a no-op so an
    unconfigured run behaves exactly as before."""

    override_enabled: Optional[bool] = Field(
        default=None,
        description=(
            "Force every row's 'enabled' metadata to this value for this run only, regardless "
            "of enabled_column. Set to false from the launchpad or the API to freeze the whole "
            "index (e.g. ahead of an incident) without touching source data or component config; "
            "set to true to lift a freeze. Leave unset to use enabled_column (or no 'enabled' "
            "metadata at all, if enabled_column isn't configured)."
        ),
    )


def _ingest_warehouse_query(source_config: dict, context) -> "pd.DataFrame":
    """Execute SQL via a Dagster resource that exposes .get_engine() (SQLAlchemy)
    OR .get_connection() (DB-API) -- works out of the box with duckdb_resource,
    postgres_resource, snowflake_resource, bigquery_resource, and any custom
    resource implementing the same duck-typed interface. Falls back to a bare
    SQLAlchemy engine via `database_url_env_var` when no Dagster resource is
    registered -- same dual pattern already used by this repo's reverse_etl
    components (e.g. greenhouse_candidate_update)."""
    sql = source_config["sql"]
    resource_key = source_config.get("resource_key")
    if resource_key:
        resource = getattr(context.resources, resource_key)
        if hasattr(resource, "get_engine"):
            return pd.read_sql(sql, resource.get_engine())
        if hasattr(resource, "get_connection"):
            # get_connection() is a @contextmanager (confirmed live against
            # dagster_duckdb.DuckDBResource) -- calling it without `with` hands
            # back a _GeneratorContextManager, not a connection, and pd.read_sql
            # fails with AttributeError. Must be entered via `with`.
            with resource.get_connection() as conn:
                return pd.read_sql(sql, conn)
        if hasattr(resource, "get_client"):
            # "get_client" means something different per vendor -- there's no
            # universal calling convention, so dispatch on the CLIENT's own
            # shape rather than assume one. Verified against the real APIs,
            # not guessed:
            client = resource.get_client()
            if hasattr(client, "query"):
                # BigQuery (google.cloud.bigquery.Client): .query(sql) returns
                # a QueryJob; .to_dataframe() blocks until done and returns a
                # pandas DataFrame directly -- no .result() call needed first.
                job = client.query(sql)
                if hasattr(job, "to_dataframe"):
                    return job.to_dataframe()
            if hasattr(client, "execute_query"):
                # Redshift Data API (dagster_aws RedshiftClient):
                # execute_query(sql, fetch_results=True) returns bare
                # List[Tuple] with NO column names attached -- a
                # RealDictCursor factory is required to get dict rows a
                # DataFrame can use with correct column names.
                try:
                    from psycopg2.extras import RealDictCursor
                    rows = client.execute_query(sql, fetch_results=True, cursor_factory=RealDictCursor)
                except ImportError:
                    rows = client.execute_query(sql, fetch_results=True)
                return pd.DataFrame([dict(r) for r in (rows or [])])
            raise ValueError(
                f"resource {resource_key!r}'s get_client() returned {type(client).__name__}, "
                "which this helper doesn't know how to query (no .query()/.to_dataframe() "
                "or .execute_query() method found). Add a dispatch branch for it."
            )
        raise ValueError(
            f"resource {resource_key!r} must expose .get_engine() (SQLAlchemy), "
            f".get_connection() (DBAPI), or .get_client() (vendor client); got {type(resource).__name__}"
        )
    env_var = source_config.get("database_url_env_var")
    if env_var:
        import os
        from sqlalchemy import create_engine
        url = os.environ.get(env_var, "")
        if not url:
            raise ValueError(f"database_url_env_var {env_var!r} is unset")
        return pd.read_sql(sql, create_engine(url))
    raise ValueError("source requires 'resource_key' OR 'database_url_env_var'")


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


def _build_s3vectors_client(region_name: str) -> Any:
    """Isolated client construction -- tests monkeypatch
    `vector_store_writer_component._build_s3vectors_client` to return a fake
    client instead of calling the real (paid, AWS-account-specific) API."""
    import boto3

    return boto3.client("s3vectors", region_name=region_name)


# The vector-metadata contract document_chunker/text_chunker's stamp_chunk_contract (and
# context_engineering_pipeline's stamp_provenance) stamp onto every chunk upstream. Auto-carried
# into this vector's own metadata (same mechanism as the existing `enabled` auto-include below) so
# the contract survives end-to-end without requiring every caller to repeat these names in
# metadata_columns -- the exact last-mile gap a vector-metadata-contract audit found.
_CONTRACT_METADATA_COLUMNS = (
    "document_id", "source_uri", "page_start", "page_end", "section",
    "chunk_index", "chunk_id", "content_hash", "extractor_version", "embedding_model",
)


def _drop_null_metadata(d: Dict[str, Any]) -> Dict[str, Any]:
    """Strip None/NaN values from a per-vector metadata dict before writing. Several contract
    fields are null by design when their source column is unset (page_start/page_end/source_uri/
    section) -- metadata values outside str/int/float/bool are outside every vector store's
    documented contract (chromadb 1.5.9 happens to silently drop a None value rather than reject
    it, confirmed live, but that's an implementation detail, not a guarantee), so this omits the
    key entirely instead, the same choice context_engineering_pipeline's own stamp already makes."""
    return {k: v for k, v in d.items() if v is not None and not (isinstance(v, float) and v != v)}


def _qdrant_point_id(value: Any):
    """Qdrant point ids must be an unsigned integer or a UUID -- an arbitrary id_column string (a
    document id, a hash) is neither, so it is mapped to a deterministic UUID5 (same input -> same
    id every run, so upserts stay idempotent and prune_missing_sources can recognize its own ids)."""
    import uuid

    s = str(value)
    try:
        return int(s)
    except ValueError:
        pass
    try:
        return str(uuid.UUID(s))
    except ValueError:
        return str(uuid.uuid5(uuid.NAMESPACE_URL, s))


class _DemoS3VectorsClient:
    """Deterministic, zero-cost stand-in for `boto3.client("s3vectors")`.
    Persists to a local JSON file so a demo writer run and a later demo query
    run (a separate component/process) round-trip against the same data --
    matching the existing faiss branch's own local-file persistence
    convention (`connection_string or f"./{collection_name}.faiss"`)."""

    def __init__(self, path: str):
        self._path = path

    def _load(self) -> Dict[str, Any]:
        if os.path.exists(self._path):
            import json
            with open(self._path, encoding="utf-8") as f:
                return json.load(f)
        return {"indexes": {}}

    def _save(self, data: Dict[str, Any]) -> None:
        import json
        with open(self._path, "w", encoding="utf-8") as f:
            json.dump(data, f)

    def create_vector_bucket(self, vectorBucketName: str, **_kw) -> None:
        pass  # a bucket is just a namespace in the local JSON file -- nothing to pre-create

    def create_index(self, vectorBucketName: str, indexName: str, dataType: str, dimension: int, distanceMetric: str, **_kw) -> None:
        data = self._load()
        data["indexes"].setdefault(indexName, {"dimension": dimension, "distanceMetric": distanceMetric, "vectors": {}})
        self._save(data)

    def put_vectors(self, vectorBucketName: str, indexName: str, vectors: List[Dict[str, Any]], **_kw) -> None:
        data = self._load()
        index = data["indexes"].setdefault(indexName, {"dimension": len(vectors[0]["data"]["float32"]) if vectors else 0, "distanceMetric": "cosine", "vectors": {}})
        for v in vectors:
            index["vectors"][v["key"]] = {"data": v["data"], "metadata": v.get("metadata", {})}
        self._save(data)


def _create_s3vectors_resource_if_missing(create_fn, **kwargs) -> None:
    """Calls an S3 Vectors create_vector_bucket/create_index method, treating a
    ConflictException ('already exists') as success rather than an error -- AWS
    raises it on either call when the bucket/index was created by hand or by an
    earlier run of this component (confirmed against botocore's own
    `s3vectors.Client.exceptions.ConflictException` reference). Checking the
    exception's class name rather than `client.exceptions.ConflictException`
    keeps this working against the local `_DemoS3VectorsClient` fake too, which
    has no `.exceptions` attribute (and never raises in the first place)."""
    try:
        create_fn(**kwargs)
    except Exception as e:
        if type(e).__name__ != "ConflictException":
            raise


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


class VectorStoreWriterComponent(Component, Model, Resolvable):
    """Component for writing embeddings to vector stores.

    Accepts embeddings from upstream assets via IO manager.

    Example:
        ```yaml
        type: dagster_community_components.VectorStoreWriterComponent
        attributes:
          asset_name: vector_store_index
          provider: chromadb
          collection_name: documents
          api_key: ${PINECONE_API_KEY}
        ```
    """

    asset_name: str = Field(description="Name of the asset")
    provider: str = Field(description="Provider: 'pinecone', 'chromadb', 'faiss', 'qdrant', 's3vectors', 'lancedb'")
    collection_name: str = Field(description="Collection/index name")
    embedding_column: Union[str, int] = Field(default="embedding", description="Column with embeddings")
    text_column: Union[str, int] = Field(default="text", description="Column with text")
    metadata_columns: Optional[List[str]] = Field(default=None, description="Additional metadata columns")
    enabled_column: Optional[str] = Field(
        default=None,
        description=(
            "Column (bool-like) marking each row enabled/disabled. Written into every vector's "
            "own metadata as 'enabled' -- re-running the writer with a changed value updates it "
            "in place (upsert), no delete needed. A missing/NaN value is treated as enabled=True. "
            "Pairs with vector_store_query's exclude_disabled to filter disabled docs out of "
            "search results without removing them from the index."
        ),
    )
    connection_string: Optional[str] = Field(default=None, description="Connection string or path")
    api_key: Optional[str] = Field(default=None, description="API key (use ${VAR_NAME} for environment variable)")
    pinecone_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the Pinecone connection to use, set up once in this project. Used when provider is 'pinecone', instead of api_key.")
    chroma_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered ChromaResourceComponent (resources/chroma_resource). Only "
            "used when provider='chromadb'. When set, the client comes from that resource's "
            "get_client() instead of building a fresh chromadb.PersistentClient from "
            "connection_string -- lets one Chroma connection serve this writer and other components "
            "without configuring it twice. Leave unset to use connection_string (existing behavior, "
            "unchanged)."
        ),
    )
    qdrant_resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional key of a registered QdrantResourceComponent (resources/qdrant_resource). Only "
            "used when provider='qdrant'. When set, the client comes from that resource's "
            "get_client() instead of building a fresh QdrantClient from connection_string/api_key. "
            "Leave unset to use connection_string/api_key (existing behavior, unchanged)."
        ),
    )
    id_column: Optional[str] = Field(
        default=None,
        description=(
            "Column with a stable per-row source id (e.g. a document or chunk id). When set, vector ids "
            "are derived from this column's value instead of the row's position in the DataFrame, so "
            "upserts are idempotent across runs (today's default, positional 'doc_{i}' ids silently "
            "collide with whatever content happened to land at that position in an earlier run, if row "
            "order ever changes). Required when prune_missing_sources is true."
        ),
    )
    embedding_model: Optional[str] = Field(
        default=None,
        description=(
            "Model name stamped as `embedding_model` metadata on every vector (e.g. "
            "'text-embedding-3-small', 'all-MiniLM-L6-v2'), and promoted to this asset's own run "
            "metadata -- completing the vector-metadata contract that document_chunker/"
            "text_chunker start (their stamp_chunk_contract) and context_engineering_pipeline's own "
            "stamp_provenance also stamps. Those two chunker components run BEFORE embedding and "
            "have no model name to stamp themselves; this is the first point in the pipeline where "
            "one exists, so it belongs here. Also the key vector_store_query's knowledge_asset_key "
            "reads back via `_infer_embed_model_from_asset` -- previously a real gap: this component "
            "never actually wrote that key despite vector_store_query's own docs describing it as "
            "already promoted. When embedding_model_column is also set, a per-row column value wins "
            "over this static default for per-vector metadata (this field still becomes the "
            "run-level 'embedding_model' metadata)."
        ),
    )
    embedding_model_column: Optional[str] = Field(
        default=None,
        description=(
            "Column already holding a per-row embedding model name (e.g. when different rows were "
            "embedded by different models/providers), stamped as `embedding_model` metadata per "
            "vector instead of the static `embedding_model` field. Falls back to `embedding_model` "
            "for any row where this column is missing/null."
        ),
    )
    prune_missing_sources: bool = Field(
        default=False,
        description=(
            "After writing, delete every vector in the collection whose id_column value is not present "
            "in this run's data -- treats this run as the FULL current source catalog, not an "
            "incremental batch (the same contract as knowledge_graph_builder's own prune_missing_sources). "
            "Requires id_column. Supported on chromadb, pinecone and qdrant (each can list/delete by id); "
            "not supported on faiss (no delete API -- would need a full index rebuild) or s3vectors "
            "(not yet implemented here)."
        ),
    )
    batch_size: int = Field(default=100, description="Batch size")
    upsert: bool = Field(default=True, description="Upsert if exists")
    description: Optional[str] = Field(default=None, description="Asset description")
    group_name: Optional[str] = Field(default=None, description="Asset group")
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
        default=True,
        description="Include a sample of written rows (text/metadata columns, not the raw embedding vectors) in run metadata.",
    )
    preview_rows: int = Field(
        default=20,
        ge=1,
        le=500,
        description=(
            "Rows to include in the sample preview when `include_preview_metadata` is True. For "
            "long DataFrames (>10x preview_rows), a random sample is used so the preview reflects "
            "the data distribution; otherwise head() is used."
        ),
    )
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream asset key providing a DataFrame with embeddings to write. Mutually exclusive with `source` -- set exactly one.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pull rows directly via SQL instead of from an upstream asset -- e.g. embeddings "
            "already computed and stored in a warehouse table: "
            "{kind: warehouse_query, resource_key: <registered resource>, sql: <query>}. "
            "resource_key must point at a resource exposing .get_engine() (SQLAlchemy) or "
            ".get_connection() (DB-API); alternatively set `database_url_env_var` to a bare "
            "SQLAlchemy connection string from an environment variable when no Dagster "
            "resource is registered. Mutually exclusive with `upstream_asset_key` -- set "
            "exactly one."
        ),
    )

    vector_bucket_name: Optional[str] = Field(
        default=None,
        description="S3 Vectors bucket name. Required when provider='s3vectors'. Ignored by every other provider.",
    )
    aws_region: Optional[str] = Field(
        default=None,
        description="AWS region for the s3vectors client. Required when provider='s3vectors'. Ignored by every other provider.",
    )
    demo_mode: bool = Field(
        default=True,
        description=(
            "Only affects provider='s3vectors' -- writes to a local JSON-file-backed fake instead "
            "of a real AWS account (no effect on chromadb/pinecone/qdrant/faiss, which have no demo "
            "concept and always hit the real/local service they're configured for). Set false for "
            "a real S3 Vectors bucket."
        ),
    )
    lancedb_storage_options: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Only affects provider='lancedb'. Passed through unmodified to `lancedb.connect(connection_string, "
            "storage_options=...)` -- confirmed live against the installed lancedb 0.41.0 `connect()` signature, "
            "which genuinely accepts a `storage_options: Optional[Dict[str, str]]` kwarg. `connection_string` "
            "itself already supports an `s3://bucket/prefix` URI for a real, zero-extra-infrastructure knowledge "
            "base on Dagster+ Hybrid (local-path LanceDB data doesn't survive separate pods there), but without "
            "this field an S3 connection relies entirely on ambient AWS credentials in the process environment. "
            "Keys confirmed from lancedb's own installed source (its `connect()` docstring's own worked S3 "
            "example, plus a region-aliasing check in lancedb/__init__.py): 'aws_access_key_id', "
            "'aws_secret_access_key', 'aws_region' (equivalently 'region'). Also documented at "
            "https://docs.lancedb.com/storage/ (the page `connect()`'s own docstring points to): 'endpoint' for "
            "a custom/non-AWS S3-compatible endpoint (e.g. MinIO), 'allow_http' ('true' to permit a non-HTTPS "
            "custom endpoint), 'aws_server_side_encryption' plus 'aws_sse_kms_key_id'. All values must be "
            "strings (e.g. quote booleans as 'true'/'false'). Leave unset (default) for a local path "
            "connection_string, or when relying on ambient credentials/environment for S3 -- no behavior change "
            "from before this field existed."
        ),
    )
    manage_bucket_and_index: bool = Field(
        default=True,
        description=(
            "Only affects provider='s3vectors'. When true (default), creates the vector bucket "
            "and index on first write if they don't already exist -- idempotently, so a conflict "
            "from a bucket/index that already exists (created by hand, or by an earlier run) is "
            "treated as success rather than an error. Set false to skip both create calls "
            "entirely and write straight to a bucket and index you created yourself -- the only "
            "way to use a least-privilege IAM policy that grants just "
            "s3vectors:PutVectors/QueryVectors/GetVectors/ListVectors on an existing bucket, with "
            "no CreateVectorBucket/CreateIndex permission at all."
        ),
    )
    nonfilterable_metadata_keys: Optional[List[str]] = Field(
        default=None,
        description=(
            "Only affects provider='s3vectors', and only takes effect the first time an index "
            "is created (manage_bucket_and_index=true) -- AWS's CreateIndex does not allow "
            "changing an index's non-filterable metadata keys afterward. Filterable metadata is "
            "capped at 2 KB per vector (40 KB total per vector), and chunk text commonly exceeds "
            "that, so `text_column` is excluded from filterable metadata by default (this field "
            "left as None). Set to `[]` to keep text_column filterable instead (only safe if "
            "your chunks are reliably short), or list your own keys (1-10 max, AWS's own "
            "CreateIndex limit)."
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
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @model_validator(mode="after")
    def _validate_s3vectors_config(self):
        if self.provider == "s3vectors" and not (self.vector_bucket_name and self.aws_region):
            raise ValueError(
                "VectorStoreWriterComponent: provider='s3vectors' requires both `vector_bucket_name` and `aws_region`."
            )
        return self

    @model_validator(mode="after")
    def _validate_prune_missing_sources(self):
        if self.prune_missing_sources:
            if not self.id_column:
                raise ValueError("VectorStoreWriterComponent: prune_missing_sources requires `id_column`.")
            if self.provider in ("faiss", "s3vectors"):
                raise ValueError(
                    f"VectorStoreWriterComponent: prune_missing_sources is not supported for provider={self.provider!r} "
                    f"({'faiss has no delete API -- would need a full index rebuild' if self.provider == 'faiss' else 'not yet implemented for s3vectors'}). "
                    "Supported providers: chromadb, pinecone, qdrant, lancedb."
                )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Vector Store Writer', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        provider = self.provider
        collection_name = self.collection_name
        embedding_column = self.embedding_column
        text_column = self.text_column
        metadata_columns = self.metadata_columns or []
        enabled_column = self.enabled_column
        connection_string = self.connection_string
        api_key = self.api_key
        pinecone_resource_key = self.pinecone_resource_key
        chroma_resource_key = self.chroma_resource_key
        qdrant_resource_key = self.qdrant_resource_key
        batch_size = self.batch_size
        upsert = self.upsert
        id_column = self.id_column
        embedding_model = self.embedding_model
        embedding_model_column = self.embedding_model_column
        prune_missing_sources = self.prune_missing_sources
        vector_bucket_name = self.vector_bucket_name
        aws_region = self.aws_region
        demo_mode = self.demo_mode
        manage_bucket_and_index = self.manage_bucket_and_index
        nonfilterable_metadata_keys = self.nonfilterable_metadata_keys
        lancedb_storage_options = self.lancedb_storage_options
        description = self.description or f"Write embeddings to {provider}/{collection_name}"
        group_name = self.group_name
        upstream_asset_key = self.upstream_asset_key
        source_cfg = self.source

        if bool(upstream_asset_key) == bool(source_cfg):
            raise ValueError(
                "VectorStoreWriterComponent: set exactly one of `upstream_asset_key` or `source`."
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
        partition_type = self.partition_type
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

        # Infer kinds from component name if not explicitly set
        _comp_name = "vector_store_writer"  # component directory name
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
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows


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



        _asset_kwargs: Dict[str, Any] = dict(
            retry_policy=_retry_policy,
            key=AssetKey.from_user_string(asset_name),
            description=description,
            partitions_def=partitions_def,
            owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            group_name=group_name,
        )
        if upstream_asset_key:
            _asset_kwargs["ins"] = {"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))}
        _required_resource_keys = set()
        if source_cfg and source_cfg.get("resource_key"):
            _required_resource_keys.add(source_cfg["resource_key"])
        if chroma_resource_key:
            _required_resource_keys.add(chroma_resource_key)
        if pinecone_resource_key:
            _required_resource_keys.add(pinecone_resource_key)
        if qdrant_resource_key:
            _required_resource_keys.add(qdrant_resource_key)
        if _required_resource_keys:
            _asset_kwargs["required_resource_keys"] = _required_resource_keys

        @asset(**_asset_kwargs)
        def vector_store_writer_asset(
            context: AssetExecutionContext, config: VectorStoreWriterRunConfig, **kwargs
        ) -> Dict[str, Any]:
            upstream = kwargs.get("upstream")
            if upstream is None:
                upstream = _ingest_warehouse_query(source_cfg, context)
            # Filter to current partition if partitioned
            if context.has_partition_key:
                _pk = context.partition_key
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
            """Write embeddings to vector store from upstream DataFrame."""

            df = upstream

            if embedding_column not in df.columns:
                raise ValueError(
                    f"Embedding column '{embedding_column}' not found in upstream DataFrame. "
                    f"Available: {list(df.columns)}"
                )

            context.log.info(f"Received DataFrame with {len(df)} rows")

            _effective_metadata_columns = metadata_columns
            if enabled_column:
                if enabled_column not in df.columns:
                    raise ValueError(f"enabled_column '{enabled_column}' not found in upstream DataFrame. Available: {list(df.columns)}")
                # NaN/missing -> enabled=True (opt-in disabling, not a default-everything-off state).
                df = df.copy()
                df["enabled"] = df[enabled_column].fillna(True).astype(bool)

            if config.override_enabled is not None:
                if "enabled" not in df.columns:
                    df = df.copy()
                context.log.warning(
                    f"Run-config override_enabled={config.override_enabled} applied to all "
                    f"{len(df)} rows this run, overriding {'enabled_column' if enabled_column else 'the (unset) default'}."
                )
                df["enabled"] = config.override_enabled

            if "enabled" in df.columns and "enabled" not in _effective_metadata_columns:
                _effective_metadata_columns = _effective_metadata_columns + ["enabled"]

            # embedding_model: stamp it onto the DataFrame itself (from the static field and/or a
            # per-row column) so it flows through the same metadata-column mechanism as every other
            # contract field below, instead of a third, separately-maintained code path.
            if embedding_model or embedding_model_column:
                df = df.copy()
                if embedding_model_column and embedding_model_column in df.columns:
                    df["embedding_model"] = df[embedding_model_column]
                    if embedding_model is not None:
                        df["embedding_model"] = df["embedding_model"].fillna(embedding_model)
                else:
                    df["embedding_model"] = embedding_model

            # Vector-metadata contract: auto-carry any contract fields a chunker upstream already
            # stamped (document_chunker/text_chunker's stamp_chunk_contract, or
            # context_engineering_pipeline's stamp_provenance) into this vector's own metadata --
            # the same auto-include pattern as 'enabled' above. Without this, a caller who forgets
            # to list these columns in metadata_columns silently loses the contract at the exact
            # last mile where it matters most.
            for _col in _CONTRACT_METADATA_COLUMNS:
                if _col in df.columns and _col not in _effective_metadata_columns:
                    _effective_metadata_columns = _effective_metadata_columns + [_col]

            # id_column unset: fall back to 'chunk_id' when the upstream already stamped one (the
            # usual case once stamp_chunk_contract/stamp_provenance is on) for idempotent vector ids
            # with nothing to configure. Does NOT satisfy prune_missing_sources's own, stricter,
            # build-time requirement that id_column be set explicitly (that check runs before this
            # DataFrame -- and this fallback -- exist).
            _effective_id_column = id_column or ("chunk_id" if "chunk_id" in df.columns else None)

            # Expand environment variables in API key (supports ${VAR_NAME} pattern)
            expanded_api_key = None
            if api_key:
                expanded_api_key = os.path.expandvars(api_key)
                if expanded_api_key == api_key and api_key.startswith('${'):
                    var_name = api_key.strip('${}')
                    context.log.warning(f"Environment variable not set: {var_name}")
                    # Don't fail - some providers don't need API keys

            context.log.info(f"Writing {len(df)} embeddings to {provider}")

            if provider == "chromadb":
                _ready_chromadb()
                import chromadb
                if chroma_resource_key:
                    _chroma_cm = getattr(context.resources, chroma_resource_key).get_client()
                else:
                    _chroma_cm = contextlib.nullcontext(chromadb.PersistentClient(path=connection_string or "./chroma_db"))
                with _chroma_cm as client:
                    collection = client.get_or_create_collection(name=collection_name)

                    embeddings = df[embedding_column].tolist()
                    texts = df[text_column].tolist() if text_column in df.columns else None
                    ids = df[_effective_id_column].astype(str).tolist() if _effective_id_column else [f"doc_{i}" for i in range(len(df))]
                    metadatas = (
                        [_drop_null_metadata(rec) for rec in df[_effective_metadata_columns].to_dict('records')]
                        if _effective_metadata_columns else None
                    )

                    for i in range(0, len(df), batch_size):
                        batch_end = min(i + batch_size, len(df))
                        collection.upsert(
                            embeddings=embeddings[i:batch_end],
                            documents=texts[i:batch_end] if texts else None,
                            ids=ids[i:batch_end],
                            metadatas=metadatas[i:batch_end] if metadatas else None
                        )

                    if prune_missing_sources:
                        existing_ids = collection.get(include=[])["ids"]
                        stale_ids = [i for i in existing_ids if i not in set(ids)]
                        if stale_ids:
                            collection.delete(ids=stale_ids)
                            context.log.info(f"prune_missing_sources: deleted {len(stale_ids)} vector(s) no longer in the source")

            elif provider == "pinecone":
                from pinecone import Pinecone
                pc = getattr(context.resources, pinecone_resource_key).get_client() if pinecone_resource_key else Pinecone(api_key=expanded_api_key)
                index = pc.Index(collection_name)

                vectors = []
                for idx, row in df.iterrows():
                    metadata = {text_column: row[text_column]} if text_column in df.columns else {}
                    for col in _effective_metadata_columns:
                        if col in df.columns:
                            metadata[col] = row[col]
                    vectors.append({
                        "id": str(row[_effective_id_column]) if _effective_id_column else f"doc_{idx}",
                        "values": row[embedding_column],
                        "metadata": _drop_null_metadata(metadata)
                    })

                for i in range(0, len(vectors), batch_size):
                    index.upsert(vectors=vectors[i:i + batch_size])

                if prune_missing_sources:
                    this_run_ids = {v["id"] for v in vectors}
                    existing_ids = [item.id for page in index.list() for item in page.vectors]
                    stale_ids = [vid for vid in existing_ids if vid not in this_run_ids]
                    if stale_ids:
                        index.delete(ids=stale_ids)
                        context.log.info(f"prune_missing_sources: deleted {len(stale_ids)} vector(s) no longer in the source")

            elif provider == "qdrant":
                from qdrant_client import QdrantClient
                from qdrant_client.models import Distance, VectorParams, PointStruct

                if qdrant_resource_key:
                    _qdrant_cm = getattr(context.resources, qdrant_resource_key).get_client()
                else:
                    _qdrant_cm = contextlib.nullcontext(QdrantClient(url=connection_string or "localhost", api_key=expanded_api_key))
                with _qdrant_cm as client:
                    try:
                        client.get_collection(collection_name)
                    except Exception:
                        embedding_dim = len(df[embedding_column].iloc[0])
                        client.create_collection(
                            collection_name=collection_name,
                            vectors_config=VectorParams(size=embedding_dim, distance=Distance.COSINE)
                        )

                    points = []
                    this_run_point_ids = set()
                    for idx, row in df.iterrows():
                        payload = {text_column: row[text_column]} if text_column in df.columns else {}
                        for col in _effective_metadata_columns:
                            if col in df.columns:
                                payload[col] = row[col]
                        point_id = _qdrant_point_id(row[_effective_id_column]) if _effective_id_column else idx
                        this_run_point_ids.add(point_id)
                        points.append(PointStruct(id=point_id, vector=row[embedding_column], payload=_drop_null_metadata(payload)))

                    for i in range(0, len(points), batch_size):
                        client.upsert(collection_name=collection_name, points=points[i:i + batch_size])

                    if prune_missing_sources:
                        stale_ids = []
                        offset = None
                        while True:
                            records, offset = client.scroll(collection_name=collection_name, with_payload=False, with_vectors=False, offset=offset, limit=256)
                            stale_ids.extend(r.id for r in records if r.id not in this_run_point_ids)
                            if offset is None:
                                break
                        if stale_ids:
                            from qdrant_client.models import PointIdsList
                            client.delete(collection_name=collection_name, points_selector=PointIdsList(points=stale_ids))
                            context.log.info(f"prune_missing_sources: deleted {len(stale_ids)} vector(s) no longer in the source")

            elif provider == "faiss":
                import faiss
                import pickle

                embeddings = np.array(df[embedding_column].tolist()).astype('float32')
                dimension = embeddings.shape[1]

                # Create or load index
                index_path = connection_string or f"./{collection_name}.faiss"
                metadata_path = index_path.replace(".faiss", "_metadata.pkl")

                if os.path.exists(index_path) and not upsert:
                    index = faiss.read_index(index_path)
                else:
                    index = faiss.IndexFlatL2(dimension)

                index.add(embeddings)

                # Save metadata
                metadata = df[[text_column] + _effective_metadata_columns].to_dict('records') if text_column in df.columns else []
                with open(metadata_path, 'wb') as f:
                    pickle.dump(metadata, f)

                faiss.write_index(index, index_path)

            elif provider == "s3vectors":
                if demo_mode:
                    demo_path = connection_string or f"./{vector_bucket_name}_{collection_name}_s3vectors_demo.json"
                    client = _DemoS3VectorsClient(demo_path)
                else:
                    client = _build_s3vectors_client(aws_region)

                if manage_bucket_and_index:
                    _create_s3vectors_resource_if_missing(
                        client.create_vector_bucket, vectorBucketName=vector_bucket_name,
                    )
                    embedding_dim = len(df[embedding_column].iloc[0])
                    nonfilterable_keys = nonfilterable_metadata_keys
                    if nonfilterable_keys is None:
                        nonfilterable_keys = [text_column] if text_column in df.columns else []
                    index_kwargs = dict(
                        vectorBucketName=vector_bucket_name, indexName=collection_name,
                        dataType="float32", dimension=embedding_dim, distanceMetric="cosine",
                    )
                    if nonfilterable_keys:
                        index_kwargs["metadataConfiguration"] = {"nonFilterableMetadataKeys": nonfilterable_keys}
                    _create_s3vectors_resource_if_missing(client.create_index, **index_kwargs)

                vectors = []
                for idx, row in df.iterrows():
                    metadata = {text_column: row[text_column]} if text_column in df.columns else {}
                    for col in _effective_metadata_columns:
                        if col in df.columns:
                            metadata[col] = row[col]
                    vectors.append({
                        "key": str(row[_effective_id_column]) if _effective_id_column else f"doc_{idx}",
                        "data": {"float32": [float(x) for x in row[embedding_column]]},
                        "metadata": _drop_null_metadata(metadata),
                    })

                # PutVectors is capped at 500 vectors per call -- a real, confirmed AWS limit.
                for i in range(0, len(vectors), min(batch_size, 500)):
                    client.put_vectors(
                        vectorBucketName=vector_bucket_name, indexName=collection_name,
                        vectors=vectors[i:i + min(batch_size, 500)],
                    )

            elif provider == "lancedb":
                # vector_store_query's own lancedb read side already expects an existing
                # table it can db.open_table(collection_name) and reads the id back from a
                # column literally named "chunk_id" -- this write side creates that same
                # shape so the two components actually interoperate, closing the gap where
                # vector_store_query could query lancedb but nothing in this repo could ever
                # populate one. Confirmed live against the installed lancedb 0.41.0: a plain
                # list[dict] schema (uniform keys across rows, required for pyarrow's
                # from_pylist) with a "vector" column (lancedb's own convention), and
                # merge_insert(key_col).when_matched_update_all().when_not_matched_insert_all()
                # as the real upsert API.
                import lancedb

                db = lancedb.connect(connection_string or "./lancedb_data", storage_options=lancedb_storage_options)

                ids = df[_effective_id_column].astype(str).tolist() if _effective_id_column else [f"doc_{i}" for i in range(len(df))]
                records = []
                for i, (_, row) in enumerate(df.iterrows()):
                    record: Dict[str, Any] = {"chunk_id": ids[i], "vector": [float(x) for x in row[embedding_column]]}
                    if text_column in df.columns:
                        record[text_column] = row[text_column]
                    for col in _effective_metadata_columns:
                        if col in df.columns:
                            record[col] = row[col]
                    records.append(record)

                try:
                    tbl = db.open_table(collection_name)
                    (
                        tbl.merge_insert("chunk_id")
                        .when_matched_update_all()
                        .when_not_matched_insert_all()
                        .execute(records)
                    )
                except ValueError:
                    tbl = db.create_table(collection_name, data=records, mode="create", exist_ok=True)

                if prune_missing_sources:
                    this_run_ids = set(ids)
                    existing_ids = set(tbl.to_pandas()["chunk_id"].astype(str))
                    stale_ids = existing_ids - this_run_ids
                    if stale_ids:
                        quoted = ", ".join("'{}'".format(str(s).replace("'", "''")) for s in stale_ids)
                        tbl.delete(f"chunk_id IN ({quoted})")
                        context.log.info(f"prune_missing_sources: deleted {len(stale_ids)} vector(s) no longer in the source")

            else:
                raise ValueError(f"Unsupported provider: {provider}")

            context.log.info(f"Successfully wrote {len(df)} vectors")

            # Build column schema metadata
            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
            _col_schema = TableSchema(columns=[
                TableColumn(name=str(col), type=str(df.dtypes[col]))
                for col in df.columns
            ])
            _metadata = {
                "dagster/row_count": MetadataValue.int(len(df)),
                "dagster/column_schema": MetadataValue.table_schema(_col_schema),
                "chunk_count": MetadataValue.int(len(df)),
                "store_type": MetadataValue.text(provider),
            }
            if len(df) > 0 and embedding_column in df.columns:
                _first_emb = df[embedding_column].iloc[0]
                if hasattr(_first_emb, "__len__"):
                    _metadata["embedding_dimension"] = MetadataValue.int(len(_first_emb))
            # Promote embedding_model to top-level run metadata -- the key vector_store_query's
            # knowledge_asset_key reads back via `_infer_embed_model_from_asset` (its own field
            # description already claimed this component writes it; it didn't, until now). Only
            # the static field is promoted -- a per-row embedding_model_column can vary across the
            # DataFrame, and there's no single "the" model name to report for the whole asset then.
            if embedding_model is not None:
                _metadata["embedding_model"] = MetadataValue.text(embedding_model)
            if include_preview and len(df) > 0:
                try:
                    _prev_cols = [c for c in df.columns if c != embedding_column]
                    _prev = df[_prev_cols]
                    _prev = _prev.sample(min(preview_rows, len(_prev))) if len(_prev) > preview_rows * 10 else _prev.head(preview_rows)
                    _metadata["sample_chunks"] = MetadataValue.md(_prev.to_markdown(index=False) or "")
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
            # Use explicit lineage, or auto-infer passthrough columns at runtime
            _effective_lineage = column_lineage
            if not _effective_lineage:
                try:
                    _upstream_cols = set(upstream.columns)
                    _effective_lineage = {
                        col.name: [col.name] for col in _col_schema.columns
                        if col.name in _upstream_cols
                    }
                except Exception:
                    pass
            if _effective_lineage:
                _upstream_key = AssetKey.from_user_string(upstream_asset_key) if upstream_asset_key else None
                if _upstream_key:
                    _lineage_deps = {}
                    for out_col, in_cols in _effective_lineage.items():
                        _lineage_deps[str(out_col)] = [
                            TableColumnDep(asset_key=_upstream_key, column_name=str(ic))
                            for ic in in_cols
                        ]
                    _metadata["dagster/column_lineage"] = MetadataValue.column_lineage(
                        TableColumnLineage(_lineage_deps)
                    )
            context.add_output_metadata(_metadata)

            return {"status": "success", "num_vectors": len(df)}

        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[vector_store_writer_asset])


        return Definitions(assets=[vector_store_writer_asset], asset_checks=list(_schema_checks))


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

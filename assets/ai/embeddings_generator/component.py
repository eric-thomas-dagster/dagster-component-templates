"""Embeddings Generator Component.

Generate embeddings for text using multiple providers: OpenAI, Cohere, Sentence Transformers.
Supports batch processing, dimension reduction, and cosine similarity computation.
"""

import os
from typing import Any, Dict, List, Optional, Union
from typing import Literal  # noqa: E402,F401
import pandas as pd
import numpy as np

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
    Output,
    MetadataValue,
)
from pydantic import ConfigDict, Field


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


class EmbeddingsGeneratorComponent(Component, Model, Resolvable):
    """Component for generating text embeddings for RAG and semantic search.

    This component generates vector embeddings for text using various providers.
    Embeddings can be used for semantic search, clustering, and RAG systems.

    Features:
    - Multiple providers: OpenAI, Cohere, Sentence Transformers
    - Batch processing for efficiency
    - Dimension reduction (PCA, UMAP)
    - Cosine similarity computation
    - Cost tracking (for API providers)
    - Normalization
    - Local model support (no API required)

    Use Cases:
    - RAG pipelines (embed document chunks)
    - Semantic search
    - Clustering and classification
    - Duplicate detection
    - Recommendation systems

    Example:
        ```yaml
        type: dagster_community_components.EmbeddingsGeneratorComponent
        attributes:
          asset_name: document_embeddings
          provider: openai
          model: text-embedding-3-small
          api_key: "${OPENAI_API_KEY}"
          input_column: chunk
          output_column: embedding
          batch_size: 100
        ```
    """

    model_config = ConfigDict(populate_by_name=True)
    asset_name: str = Field(
        description="Name of the asset that will hold the embeddings"
    )

    provider: str = Field(
        description="Embedding provider: openai, cohere, sentence_transformers, huggingface, litellm"
    )

    model_id: str = Field(
        alias="model",
        description="Model name (e.g., 'text-embedding-3-small', 'embed-english-v3.0', 'all-MiniLM-L6-v2')"
    )

    llm_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the model connection to use, set up once in this project. Its key and address are used instead of the settings here.")
    api_key: Optional[str] = Field(
        default=None,
        description="API key for OpenAI/Cohere. Use ${API_KEY_NAME} for env vars."
    )

    input_column: Union[str, int] = Field(
        default="text",
        description="Column name containing text to embed"
    )

    output_column: Union[str, int] = Field(
        default="embedding",
        description="Column name for embeddings (list of floats)"
    )

    batch_size: int = Field(
        default=100,
        description="Batch size for API calls (larger = faster but more memory)"
    )

    normalize_embeddings: bool = Field(
        default=True,
        description="Normalize embeddings to unit length (recommended for cosine similarity)"
    )

    dimension_reduction: Optional[str] = Field(
        default=None,
        description="Reduce dimensions: 'pca', 'umap', or None"
    )

    target_dimensions: Optional[int] = Field(
        default=None,
        description="Target dimensions after reduction (e.g., 256)"
    )

    compute_similarity: bool = Field(
        default=False,
        description="Compute pairwise cosine similarity matrix"
    )

    similarity_threshold: Optional[float] = Field(
        default=None,
        description="If set, only store similarities above this threshold"
    )

    cache_embeddings: bool = Field(
        default=False,
        description="Cache embeddings to file for reuse"
    )

    cache_path: Optional[str] = Field(
        default=None,
        description="Path to cache embeddings (parquet format)"
    )

    rate_limit_delay: float = Field(
        default=0.0,
        description="Delay between batches in seconds (for API rate limits)"
    )

    track_costs: bool = Field(
        default=True,
        description="Track API costs (OpenAI, Cohere)"
    )

    description: Optional[str] = Field(
        default=None,
        description="Asset description"
    )

    group_name: Optional[str] = Field(
        default="embeddings",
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
    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' filters and processes an entire backfill range in ONE run (the upstream DataFrame is filtered to the union of every partition key in the range, then processed once -- the total rows sent to the model/API are identical to running one run per partition, so it does not multiply paid calls, but a single failure retries the whole range). 'multi_run' launches one run per partition (optionally capped via backfill_policy_max_partitions_per_run). Leave unset for Dagster's default (one run per partition, uncapped). Ignored when partition_type/partition_dimensions is not set. 'single_run' returns one DataFrame spanning multiple partitions, which requires a partition-range-aware IO manager (e.g. a DB-table IO manager with partition_expr set) -- the default filesystem IO manager cannot persist it and will raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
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
        description="Include sample data preview in metadata"
    )

    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows to include in the preview metadata when "
            "`include_preview_metadata` is True. For long DataFrames "
            "(>10x preview_rows), a random sample is used so the preview "
            "reflects the data distribution; otherwise head() is used."
        ),
    )

    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream asset key providing a DataFrame with text to embed. Mutually exclusive with `source` -- set exactly one.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pull rows directly via SQL instead of from an upstream asset: "
            "{kind: warehouse_query, resource_key: <registered resource>, sql: <query>}. "
            "resource_key must point at a resource exposing .get_engine() (SQLAlchemy) or "
            ".get_connection() (DB-API); alternatively set `database_url_env_var` to a bare "
            "SQLAlchemy connection string from an environment variable when no Dagster "
            "resource is registered. Mutually exclusive with `upstream_asset_key` -- set "
            "exactly one."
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

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Embeddings Generator', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        model_connection = self.llm_resource_key
        asset_name = self.asset_name
        provider = self.provider
        model = self.model_id
        api_key = self.api_key
        input_column = self.input_column
        output_column = self.output_column
        batch_size = self.batch_size
        normalize_embeddings = self.normalize_embeddings
        dimension_reduction = self.dimension_reduction
        target_dimensions = self.target_dimensions
        compute_similarity = self.compute_similarity
        similarity_threshold = self.similarity_threshold
        cache_embeddings = self.cache_embeddings
        cache_path = self.cache_path
        rate_limit_delay = self.rate_limit_delay
        track_costs = self.track_costs
        description = self.description or f"Embeddings using {provider}/{model}"
        group_name = self.group_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        upstream_asset_key = self.upstream_asset_key
        source_cfg = self.source

        if bool(upstream_asset_key) == bool(source_cfg):
            raise ValueError(
                "EmbeddingsGeneratorComponent: set exactly one of `upstream_asset_key` or `source`."
            )

        # Approximate costs per 1M tokens (as of 2024)
        COST_PER_1M_TOKENS = {
            "text-embedding-3-small": 0.02,
            "text-embedding-3-large": 0.13,
            "text-embedding-ada-002": 0.10,
            "embed-english-v3.0": 0.10,
            "embed-multilingual-v3.0": 0.10,
        }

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
        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        # Infer kinds from component name if not explicitly set
        _comp_name = "embeddings_generator"  # component directory name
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



        _asset_kwargs: Dict[str, Any] = dict(
            retry_policy=_retry_policy,
            key=AssetKey.from_user_string(asset_name),
            description=description,
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
            owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            group_name=group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        if upstream_asset_key:
            _asset_kwargs["ins"] = {"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))}
        if source_cfg and source_cfg.get("resource_key"):
            _asset_kwargs["required_resource_keys"] = {source_cfg["resource_key"]}

        if model_connection:
            _asset_kwargs["required_resource_keys"] = {*_asset_kwargs.get("required_resource_keys", ()), model_connection}
        @asset(**_asset_kwargs)
        def embeddings_generator_asset(context: AssetExecutionContext, **kwargs) -> pd.DataFrame:
            upstream = kwargs.get("upstream")
            if upstream is None:
                upstream = _ingest_warehouse_query(source_cfg, context)
            # Filter to current partition if partitioned
            if context.has_partition_key or context.has_partition_key_range:
                # Union of row filters over every partition key this call covers: a
                # normal tick has exactly one key; a single_run backfill has the range.
                import numpy as _np
                _keep = _np.zeros(len(upstream), dtype=bool)
                for _pk in context.partition_keys:
                    if partitions_def is not None and not hasattr(_pk, "keys_by_dimension") and type(partitions_def).__name__ == "MultiPartitionsDefinition":
                        _pk = partitions_def.get_partition_key_from_str(str(_pk))
                    _is_multi = hasattr(_pk, "keys_by_dimension")
                    _date_key = _pk.keys_by_dimension.get("date", "") if _is_multi else str(_pk)
                    _static_key = next((_pk.keys_by_dimension[_d] for _d in (partition_static_dim, "static_dim", "segment") if _d and _d in _pk.keys_by_dimension), "") if _is_multi else None
                    _m = _np.ones(len(upstream), dtype=bool)
                    if partition_date_column and partition_date_column in upstream.columns and _date_key:
                        _in_dates = _in_partition_dates(context, upstream[partition_date_column], _date_key)
                        _m &= _in_dates.to_numpy()
                    if partition_static_column and partition_static_column in upstream.columns and _static_key:
                        _m &= (upstream[partition_static_column].astype(str) == _static_key).to_numpy()
                    elif partition_static_column and partition_static_column in upstream.columns and not _is_multi:
                        _m &= (upstream[partition_static_column].astype(str) == str(_pk)).to_numpy()
                    _keep |= _m
                upstream = upstream[_keep]
            """Asset that generates embeddings for text."""

            context.log.info(f"Starting embeddings generation with {provider}/{model}")

            input_df = upstream
            context.log.info(f"Received DataFrame: {len(input_df)} rows")

            # Validate input column
            if input_column not in input_df.columns:
                raise ValueError(f"Input column '{input_column}' not found. Available: {list(input_df.columns)}")

            # Check cache first
            if cache_embeddings and cache_path and os.path.exists(cache_path):
                context.log.info(f"Loading cached embeddings from {cache_path}")
                try:
                    cached_df = pd.read_parquet(cache_path)
                    if len(cached_df) == len(input_df) and input_column in cached_df.columns:
                        # Verify text matches
                        if (cached_df[input_column] == input_df[input_column]).all():
                            context.log.info("Cache hit! Using cached embeddings")
                            result_df = input_df.copy()
                            result_df[output_column] = cached_df[output_column]

                            # Build column schema metadata
                            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
                            _col_schema = TableSchema(columns=[
                                TableColumn(name=str(col), type=str(result_df.dtypes[col]))
                                for col in result_df.columns
                            ])
                            _metadata = {
                                "dagster/row_count": MetadataValue.int(len(result_df)),
                                "dagster/column_schema": MetadataValue.table_schema(_col_schema),
                            }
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
                            return result_df
                except Exception as e:
                    context.log.warning(f"Failed to load cache: {e}, generating fresh")

            # Expand API key
            login = _model_login(context, model_connection, sdk=True)
            expanded_api_key = login.get("api_key")
            if api_key and not model_connection:
                expanded_api_key = os.path.expandvars(api_key)
                if expanded_api_key == api_key and api_key.startswith('${'):
                    var_name = api_key.strip('${}')
                    raise ValueError(f"Environment variable not set: {var_name}")

            # Extract texts
            texts = input_df[input_column].astype(str).tolist()
            context.log.info(f"Generating embeddings for {len(texts)} texts")

            # Token tracking
            total_tokens = 0

            # Generate embeddings based on provider
            embeddings = []

            if provider == "openai":
                try:
                    import openai
                    client = _make_openai_client(expanded_api_key, login.get("base_url"))

                    # Process in batches
                    for i in range(0, len(texts), batch_size):
                        batch = texts[i:i + batch_size]
                        context.log.info(f"Processing batch {i // batch_size + 1}/{(len(texts) - 1) // batch_size + 1}")

                        response = client.embeddings.create(
                            model=model,
                            input=batch
                        )

                        batch_embeddings = [data.embedding for data in response.data]
                        embeddings.extend(batch_embeddings)

                        # Track tokens
                        total_tokens += response.usage.total_tokens

                        # Rate limiting
                        if rate_limit_delay > 0:
                            import time
                            time.sleep(rate_limit_delay)

                except ImportError:
                    raise ImportError("OpenAI package not installed. Install with: pip install openai")

            elif provider == "cohere":
                try:
                    import cohere
                    client = cohere.Client(api_key=expanded_api_key)

                    # Process in batches
                    for i in range(0, len(texts), batch_size):
                        batch = texts[i:i + batch_size]
                        context.log.info(f"Processing batch {i // batch_size + 1}/{(len(texts) - 1) // batch_size + 1}")

                        response = client.embed(
                            texts=batch,
                            model=model,
                            input_type="search_document"
                        )

                        embeddings.extend(response.embeddings)

                        # Estimate tokens (rough approximation)
                        total_tokens += sum(len(t.split()) * 1.3 for t in batch)

                        # Rate limiting
                        if rate_limit_delay > 0:
                            import time
                            time.sleep(rate_limit_delay)

                except ImportError:
                    raise ImportError("Cohere package not installed. Install with: pip install cohere")

            elif provider == "sentence_transformers":
                try:
                    from sentence_transformers import SentenceTransformer
                    model_obj = SentenceTransformer(model)

                    # Process in batches
                    for i in range(0, len(texts), batch_size):
                        batch = texts[i:i + batch_size]
                        context.log.info(f"Processing batch {i // batch_size + 1}/{(len(texts) - 1) // batch_size + 1}")

                        batch_embeddings = model_obj.encode(
                            batch,
                            normalize_embeddings=normalize_embeddings,
                            show_progress_bar=False,
                            batch_size=batch_size
                        )
                        embeddings.extend(batch_embeddings.tolist())

                except ImportError:
                    raise ImportError("sentence-transformers not installed. Install with: pip install sentence-transformers")

            elif provider == "huggingface":
                try:
                    from huggingface_hub import InferenceClient
                    client = InferenceClient(token=expanded_api_key)

                    for i, text in enumerate(texts):
                        if i % 10 == 0:
                            context.log.info(f"Processing text {i + 1}/{len(texts)}")

                        embedding = client.feature_extraction(text, model=model)
                        embeddings.append(embedding)

                        # Rate limiting
                        if rate_limit_delay > 0:
                            import time
                            time.sleep(rate_limit_delay)

                except ImportError:
                    raise ImportError("Hugging Face package not installed. Install with: pip install huggingface-hub")

            elif provider == "litellm":
                # Universal gateway -- one interface across OpenAI, Azure, Bedrock,
                # Vertex, Ollama (local), VoyageAI, Mistral, and everything else
                # litellm supports, instead of a separate SDK integration per
                # provider. `model` is litellm's own "<provider>/<model>" format,
                # e.g. "azure/my-embed-deployment", "ollama/nomic-embed-text",
                # "bedrock/amazon.titan-embed-text-v2:0".
                try:
                    import litellm
                except ImportError:
                    raise ImportError("litellm not installed. Install with: pip install litellm")

                for i in range(0, len(texts), batch_size):
                    batch = texts[i:i + batch_size]
                    context.log.info(f"Processing batch {i // batch_size + 1}/{(len(texts) - 1) // batch_size + 1}")

                    response = litellm.embedding(model=model, input=batch, api_key=expanded_api_key, api_base=login.get("base_url"))
                    embeddings.extend([d["embedding"] for d in response.data])

                    if hasattr(response, "usage") and response.usage:
                        total_tokens += getattr(response.usage, "total_tokens", 0) or 0

                    if rate_limit_delay > 0:
                        import time
                        time.sleep(rate_limit_delay)

            else:
                raise ValueError(f"Unsupported provider: {provider}")

            context.log.info(f"Generated {len(embeddings)} embeddings")

            # Convert to numpy array
            embeddings_array = np.array(embeddings)

            # Normalize if requested and not done by provider
            if normalize_embeddings and provider != "sentence_transformers":
                context.log.info("Normalizing embeddings to unit length")
                norms = np.linalg.norm(embeddings_array, axis=1, keepdims=True)
                embeddings_array = embeddings_array / norms

            # Dimension reduction if requested
            if dimension_reduction and target_dimensions:
                context.log.info(f"Reducing dimensions from {embeddings_array.shape[1]} to {target_dimensions}")

                if dimension_reduction == "pca":
                    try:
                        from sklearn.decomposition import PCA
                        pca = PCA(n_components=target_dimensions)
                        embeddings_array = pca.fit_transform(embeddings_array)
                        context.log.info(f"PCA explained variance: {pca.explained_variance_ratio_.sum():.2%}")
                    except ImportError:
                        raise ImportError("scikit-learn not installed. Install with: pip install scikit-learn")

                elif dimension_reduction == "umap":
                    try:
                        import umap
                        reducer = umap.UMAP(n_components=target_dimensions)
                        embeddings_array = reducer.fit_transform(embeddings_array)
                    except ImportError:
                        raise ImportError("umap-learn not installed. Install with: pip install umap-learn")

            # Convert back to list for DataFrame storage
            embeddings_list = embeddings_array.tolist()

            # Create result DataFrame
            result_df = input_df.copy()
            result_df[output_column] = embeddings_list

            context.log.info(f"Embeddings shape: {embeddings_array.shape}")

            # Compute similarity matrix if requested
            similarity_matrix = None
            if compute_similarity:
                context.log.info("Computing cosine similarity matrix")
                similarity_matrix = np.dot(embeddings_array, embeddings_array.T)

                # Apply threshold if set
                if similarity_threshold:
                    similarity_matrix[similarity_matrix < similarity_threshold] = 0

                # Add to result (as sparse representation or top-k for large datasets)
                if len(result_df) <= 1000:
                    # Store full matrix for small datasets
                    result_df['similarity_scores'] = [similarity_matrix[i].tolist() for i in range(len(result_df))]
                else:
                    # Store only top-k similar items for large datasets
                    context.log.info("Large dataset - storing top 10 similar items per row")
                    for i in range(len(result_df)):
                        scores = similarity_matrix[i]
                        top_k_indices = np.argsort(scores)[-11:-1][::-1]  # Top 10 excluding self
                        top_k_scores = scores[top_k_indices]
                        result_df.loc[i, 'top_similar_indices'] = [top_k_indices.tolist()]
                        result_df.loc[i, 'top_similar_scores'] = [top_k_scores.tolist()]

            # Cache embeddings if requested
            if cache_embeddings and cache_path:
                context.log.info(f"Caching embeddings to {cache_path}")
                os.makedirs(os.path.dirname(cache_path) if os.path.dirname(cache_path) else '.', exist_ok=True)
                cache_df = result_df[[input_column, output_column]].copy()
                cache_df.to_parquet(cache_path, index=False)

            # Calculate costs
            estimated_cost = 0.0
            if track_costs and total_tokens > 0:
                if model in COST_PER_1M_TOKENS:
                    estimated_cost = (total_tokens / 1_000_000) * COST_PER_1M_TOKENS[model]

            # Metadata
            embedding_dim = len(embeddings_list[0]) if embeddings_list else 0
            metadata = {
                "provider": provider,
                "model": model,
                "num_embeddings": len(embeddings_list),
                "embedding_dimension": embedding_dim,
                "normalized": normalize_embeddings,
            }

            if total_tokens > 0:
                metadata["total_tokens"] = int(total_tokens)
            if estimated_cost > 0:
                metadata["estimated_cost_usd"] = f"${estimated_cost:.4f}"
            if dimension_reduction:
                metadata["dimension_reduction"] = dimension_reduction
                metadata["original_dimension"] = embeddings_array.shape[1]
            if compute_similarity:
                metadata["similarity_computed"] = True

            if include_preview and len(result_df) > 0:
                # Show sample without full embedding arrays (too large)
                sample_df = result_df.head(10).copy()
                sample_df[output_column] = sample_df[output_column].apply(lambda x: f"[{len(x)} dims]")

                context.add_output_metadata({
                        **metadata,
                        "preview": MetadataValue.md(sample_df.to_markdown())
                    })
                return result_df
            else:
                context.add_output_metadata(metadata)
            return result_df

        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[embeddings_generator_asset])


        return Definitions(assets=[embeddings_generator_asset], asset_checks=list(_schema_checks))



def _make_openai_client(api_key, base_url=None):
    """Build an OpenAI or AzureOpenAI client based on env vars.

    Set OPENAI_AZURE_ENDPOINT to route through Azure OpenAI Service. Optional:
    OPENAI_AZURE_API_VERSION (default 2024-10-21). For Entra OAuth, set
    OPENAI_AZURE_USE_ENTRA=1 and the standard AZURE_TENANT_ID/CLIENT_ID/
    CLIENT_SECRET env vars (or rely on managed identity in Azure compute).
    """
    import openai as _openai
    azure_endpoint = os.environ.get("OPENAI_AZURE_ENDPOINT")
    if base_url or not azure_endpoint:
        return _openai.OpenAI(api_key=api_key, base_url=base_url)
    api_version = os.environ.get("OPENAI_AZURE_API_VERSION", "2024-10-21")
    if os.environ.get("OPENAI_AZURE_USE_ENTRA") == "1":
        from azure.identity import DefaultAzureCredential, get_bearer_token_provider
        token_provider = get_bearer_token_provider(
            DefaultAzureCredential(),
            "https://cognitiveservices.azure.com/.default",
        )
        return _openai.AzureOpenAI(
            azure_ad_token_provider=token_provider,
            azure_endpoint=azure_endpoint,
            api_version=api_version,
        )
    return _openai.AzureOpenAI(
        api_key=api_key,
        azure_endpoint=azure_endpoint,
        api_version=api_version,
    )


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

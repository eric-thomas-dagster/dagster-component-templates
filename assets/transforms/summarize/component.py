"""Summarize Component.

Group and aggregate a DataFrame by one or more columns. Equivalent to SQL GROUP BY
or the Summarize tool.
"""
from typing import Annotated, Any, Dict, List, Literal, Optional, Union

import pandas as pd
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    BackfillPolicy,
    Component,
    ComponentLoadContext,
    Definitions,
    Model,
    Resolvable,
    asset,
    MetadataValue,
)
from pydantic import BeforeValidator, Field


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


def _spatial_agg(series, mode: str):
    """Spatial aggregations: collect geometries in a group, then
    return convex_hull / unary_union / centroid / envelope. Accepts shapely
    objects or WKT/GeoJSON strings."""
    try:
        from shapely import wkt as _wkt
        from shapely.geometry import shape as _shape
        from shapely.geometry.base import BaseGeometry
        from shapely.ops import unary_union
        import json as _json
    except ImportError:
        # Without shapely we can't compute; return the first non-null val.
        for _v in series:
            if _v is not None:
                return _v
        return None

    def _to_geom(v):
        if v is None:
            return None
        if isinstance(v, BaseGeometry):
            return v
        if isinstance(v, dict):
            return _shape(v)
        s = str(v).strip()
        if not s or s.lower() == "nan":
            return None
        try:
            if s.startswith("{"):
                return _shape(_json.loads(s))
            return _wkt.loads(s)
        except Exception:
            return None

    # Output in the input's representation: WKT text in -> WKT text out, GeoJSON text in ->
    # GeoJSON text out, a GeoJSON dict -> a dict; shapely objects stay shapely objects.
    _fmt = "geometry"
    for _v in series:
        if _v is None or (isinstance(_v, float) and _v != _v):
            continue
        if isinstance(_v, BaseGeometry):
            _fmt = "geometry"
        elif isinstance(_v, dict):
            _fmt = "dict"
        else:
            _fmt = "geojson" if str(_v).strip().startswith("{") else "wkt"
        break
    geoms = [g for g in (_to_geom(v) for v in series) if g is not None]
    if not geoms:
        return None
    return _geom_out(_spatial_reduce(geoms, mode), _fmt)


def _geom_out(g, fmt: str):
    if fmt == "wkt":
        return g.wkt
    if fmt in ("dict", "geojson"):
        import json as _json
        from shapely.geometry import mapping as _mapping
        m = _json.loads(_json.dumps(_mapping(g)))
        return m if fmt == "dict" else _json.dumps(m)
    return g


def _spatial_reduce(geoms, mode: str):
    from shapely.ops import unary_union
    if mode == "intersect":
        # Pairwise intersection across the whole group. Result is the geometry
        # common to every input shape; empty geometry if any pair is disjoint.
        from functools import reduce
        return reduce(lambda a, b: a.intersection(b), geoms)
    combined = unary_union(geoms)
    if mode == "combine":
        return combined
    if mode == "convex_hull":
        return combined.convex_hull
    if mode == "center":
        return combined.centroid
    if mode == "envelope":
        return combined.envelope
    return combined



def _ingest_warehouse_query(source_config: dict, context) -> "pd.DataFrame":
    """Execute SQL via a Dagster resource that exposes .get_engine()
    (SQLAlchemy), .get_connection() (DBAPI), or .get_client() (vendor
    client -- dispatched by the client's own shape since "get_client" means
    something different per vendor: BigQuery's .query(sql).to_dataframe(),
    Redshift's .execute_query(sql, fetch_results=True, cursor_factory=
    RealDictCursor)), or a bare SQLAlchemy engine built from
    `database_url_env_var` when no Dagster resource is registered. Same
    helper, same contract, as every other dual-ingestion component in this
    repo (e.g. automl_asset, logistic_regression_model, churn_prediction)."""
    sql = source_config["sql"]
    resource_key = source_config.get("resource_key")
    if resource_key:
        resource = getattr(context.resources, resource_key)
        if hasattr(resource, "get_engine"):
            return pd.read_sql(sql, resource.get_engine())
        if hasattr(resource, "get_connection"):
            with resource.get_connection() as conn:
                return pd.read_sql(sql, conn)
        if hasattr(resource, "get_client"):
            client = resource.get_client()
            if hasattr(client, "query"):
                job = client.query(sql)
                if hasattr(job, "to_dataframe"):
                    return job.to_dataframe()
            if hasattr(client, "execute_query"):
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

def _str_list_item(v):
    """A column/group name can be a numeric-looking YAML scalar (e.g. a column
    literally named 2024). Dagster's Resolver builds its own validation model
    straight from the field's type annotation and checks the raw YAML/templated
    value against THAT first -- a plain List[str] annotation would reject a bare
    int right there, before this class's own model_validator ever runs (same
    root cause documented on soda_check's `variables` field). Attaching the
    str-ification to the annotation itself (BeforeValidator), instead of a
    class-level model_validator, makes it run as part of that first pass too.
    """
    if isinstance(v, list):
        return [str(x) if isinstance(x, (int, float)) and not isinstance(x, bool) else x for x in v]
    return v


_StrList = Annotated[List[str], BeforeValidator(_str_list_item)]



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


class SummarizeComponent(Component, Model, Resolvable):
    """Group and aggregate a DataFrame by one or more columns."""

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Upstream asset key providing a DataFrame. Mutually exclusive with `source` -- set exactly one.",
    )
    source: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Pull rows directly via SQL instead of from an upstream asset: "
            "{kind: warehouse_query, resource_key: <registered resource> OR database_url_env_var: <env var>, sql: <query>}. "
            "Mutually exclusive with `upstream_asset_key` -- set exactly one."
        ),
    )
    backend: str = Field(
        default="pandas",
        description=(
            "Execution backend: 'pandas' (default) or 'polars'. Polars gives "
            "substantially better performance + lower memory on large frames "
            "and supports the same aggregations API. Either way the component "
            "accepts pandas OR polars input; when backend='polars' the output "
            "is a polars DataFrame, otherwise pandas."
        ),
    )
    group_by: _StrList = Field(description="Columns to group by")
    group_by_rename: Optional[Dict[str, str]] = Field(
        default=None,
        description=(
            "Post-aggregation rename map applied to group_by columns. "
            "Useful when the source column name should be presented under a "
            "different label in the output (e.g. group_by=['Value'], "
            "group_by_rename={'Value': 'Team'}). Missing keys ignored."
        ),
    )
    aggregations: Dict = Field(
        description=(
            "Mapping of output column name to aggregation. Two forms:\n"
            "  - Simple: `revenue: sum` — aggregate that column with that func.\n"
            "  - Named:  `avg_rating: {col: rating, agg: mean}` — output a "
            "named column from a chosen source column. Use this when you "
            "need two aggregations on the same source column "
            "(e.g. avg_rating=(rating, mean) AND num_ratings=(rating, count))."
        )
    )
    dropna_groups: bool = Field(
        default=True,
        description=(
            "true (default): rows whose group_by value is null are dropped, as pandas does. "
            "false: null group keys form their own group (Alteryx Summarize keeps a Null group)."
        ),
    )
    concat_separator: str = Field(
        default=", ",
        description=(
            "Separator for the concat / concat_unique aggregations (default ', '). "
            "Alteryx Concatenate's default is ','."
        ),
    )
    sum_all_null: Literal["zero", "null"] = Field(
        default="zero",
        description=(
            "Result of a sum over a group whose values are all Null. zero (default): 0, as "
            "pandas gives. null: Null."
        ),
    )
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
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
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "materializes an entire backfill range in one run (the upstream "
            "DataFrame is filtered once per partition key in the range and the "
            "matching rows are combined). 'multi_run' launches one run per "
            "partition (optionally capped via backfill_policy_max_partitions_per_run). "
            "Leave unset for Dagster's default (one run per partition, uncapped). "
            "Ignored when partition_type/partition_dimensions is not set. "
            "'single_run' requires a partition-range-aware IO manager -- a "
            "generic filesystem/default IO manager cannot persist a single_run "
            "output spanning multiple partitions and will raise a clear error at "
            "materialization time."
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
        default=False,
        description=(
            "Include a preview of the output data in metadata (first 5 rows "
            "as a markdown table). Used by builder UIs to render asset shape "
            "without warehouse access."
        ),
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


    description: Optional[str] = Field(
        default=None,
        description="Asset description shown in the Dagster catalog.",
    )

    deps: Optional[List[str]] = Field(
        default=None,
        description="Lineage-only upstream asset keys (no data passed at runtime).",
    )

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on failure. Defines a RetryPolicy when set.",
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

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=('partition_values',), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=True)

    @classmethod
    def get_description(cls) -> str:
        return "Group and aggregate a DataFrame by one or more columns."

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Summarize', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        if bool(self.upstream_asset_key) == bool(self.source):
            raise ValueError("SummarizeComponent: set exactly one of `upstream_asset_key` or `source`.")
        # Standard catalog fields — phase 2 wiring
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
        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
        _all_tags = dict(self.asset_tags or {})
        for _k in (self.kinds or []):
            _all_tags[f"dagster/kind/{_k}"] = ""
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        upstream_asset_key = self.upstream_asset_key
        group_by = self.group_by
        aggregations = self.aggregations
        dropna_groups = self.dropna_groups
        concat_separator = self.concat_separator
        sum_all_null = self.sum_all_null
        group_name = self.group_name
        backend = (self.backend or "pandas").lower()
        if backend not in ("pandas", "polars"):
            raise ValueError(f"backend must be 'pandas' or 'polars', got {self.backend!r}")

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
        _comp_name = "summarize"  # component directory name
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


        # Build-time column lineage inference from group_by + aggregations config
        if not column_lineage:
            _build_time_lineage = {}
            for col in (self.group_by or []):
                _build_time_lineage[col] = [col]
            for out_col in (self.aggregations or {}).keys():
                _build_time_lineage[out_col] = [out_col]
            column_lineage = _build_time_lineage or None

        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @asset(
            key=AssetKey.from_user_string(asset_name),
            ins=({"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))} if upstream_asset_key else None),
            required_resource_keys=({self.source["resource_key"]} if (self.source and self.source.get("resource_key")) else None),
            partitions_def=partitions_def, backfill_policy=_backfill_policy_obj,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            description=self.description or (SummarizeComponent.get_description()),
            retry_policy=_retry_policy,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _asset(context: AssetExecutionContext, **kwargs) -> Any:
            upstream = kwargs.get("upstream")
            if upstream is None:
                upstream = _ingest_warehouse_query(self.source, context)
            # Defensive Output/MaterializeResult unwrap. Some upstream
            # components in the community catalog annotate `-> Output`
            # (rather than the value type), which can leave the wrapper
            # in place instead of unwrapping to the DataFrame value.
            # Rather than fail with a cryptic "Asset returned Output,
            # expected DataFrame", tolerate wrappers and extract .value.
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value

            # Detect input frame type. Component accepts pandas OR polars at
            # runtime regardless of the configured `backend` — backend chooses
            # the EXECUTION + OUTPUT type, not the input type.
            _is_polars_in = False
            try:
                import polars as pl
                _is_polars_in = isinstance(upstream, pl.DataFrame)
            except Exception:
                pl = None  # type: ignore

            # Filter to current partition if partitioned (pandas path only —
            # we convert to pandas first to keep the partition filter code
            # one-shape, then hand off to the configured backend).
            if _is_polars_in:
                upstream = upstream.to_pandas()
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
            # Split aggregations into the two supported forms:
            #   simple: {out_col: func} → that column with that func, same name out
            #   named:  {out_col: {col: c, agg: f}} → produce named out_col from (c, f)
            # Named form lets you produce multiple aggregations from the same
            # source column (avg_rating + num_ratings both off `rating`).
            # Some ETL tools use slightly different aggregate
            # names than pandas. Translate at config-resolve time so the
            # rest of the asset's agg pipeline doesn't care which dialect
            # the user / importer wrote. Identity entries (sum / mean /
            # min / max / count / median / first / last / std / var) pass
            # through unchanged.
            _ALTERYX_TO_PANDAS_AGG = {
                "avg": "mean",
                "average": "mean",
                "countdistinct": "nunique",
                "count_distinct": "nunique",
                "distinct_count": "nunique",
                "nuniq": "nunique",
                "stddev": "std",
                "variance": "var",
                "concat": "concat",          # handled by registry resolver, leave as-is
                "concat_unique": "concat_unique",
                "groupconcat": "concat",
                "list": "list",
                "mode": "mode",
                # Reporting aggregations: stack values vertically /
                # horizontally into a report cell. Pandas equivalent is
                # newline-joined string for vertical, comma-joined for horizontal.
                "rptvertical": lambda s: "\n".join(map(str, s)),
                "rpthorizontal": lambda s: ", ".join(map(str, s)),
                "rpttext": lambda s: "\n".join(map(str, s)),
                # String aggregations: shortest / longest value in group.
                "shortest": lambda s: min((str(v) for v in s if v is not None), key=len, default=None),
                "longest": lambda s: max((str(v) for v in s if v is not None), key=len, default=None),
                # Spatial aggregations: combine all geometries in
                # the group then derive a shape. Returns shapely geometry.
                "spatialobjconvexhull": lambda s: _spatial_agg(s, "convex_hull"),
                "spatialobjcombine": lambda s: _spatial_agg(s, "combine"),
                "spatialobjcenter": lambda s: _spatial_agg(s, "center"),
                # `centroid` is Alteryx's name for the spatial centroid.
                "spatialobjcentroid": lambda s: _spatial_agg(s, "center"),
                "spatialobjenvelope": lambda s: _spatial_agg(s, "envelope"),
                # Alteryx's Bounding Rectangle, plus plain-word aliases. The geometry column
                # may hold WKT or GeoJSON text (or shapely objects); output keeps that form.
                "spatialobjboundingrect": lambda s: _spatial_agg(s, "envelope"),
                "spatialobjboundingrectangle": lambda s: _spatial_agg(s, "envelope"),
                "bounding_rectangle": lambda s: _spatial_agg(s, "envelope"),
                "bounding_rect": lambda s: _spatial_agg(s, "envelope"),
                "convex_hull": lambda s: _spatial_agg(s, "convex_hull"),
                "spatial_combine": lambda s: _spatial_agg(s, "combine"),
                "spatial_obj_combine": lambda s: _spatial_agg(s, "combine"),
                "spatial_union": lambda s: _spatial_agg(s, "combine"),
                "spatialobjintersect": lambda s: _spatial_agg(s, "intersect"),
                # GroupBy / Sort markers — non-aggregating, drop.
                "groupby": None,
                "sort": None,
            }
            def _translate_agg(f: Any) -> Any:
                if not isinstance(f, str):
                    return f
                key = f.strip().lower()
                if key in _ALTERYX_TO_PANDAS_AGG:
                    return _ALTERYX_TO_PANDAS_AGG[key] or f  # None falls back to original
                return f

            _named: Dict[str, Any] = {}
            _simple: Dict[str, Any] = {}
            for _out, _spec in aggregations.items():
                if isinstance(_spec, dict) and "col" in _spec and "agg" in _spec:
                    _named[_out] = (_spec["col"], _translate_agg(_spec["agg"]))
                else:
                    _simple[_out] = _translate_agg(_spec)

            # No tolerance for missing group_by / agg columns: a Summarize that
            # silently drops columns produces wrong output. If the workflow
            # references a column that doesn't exist, the user needs to see
            # the failure to fix the configuration. Pandas's KeyError on the
            # groupby/agg call surfaces a clear message at the right step.

            if backend == "polars":
                if pl is None:
                    raise ImportError("polars backend requested but `polars` is not installed. Add it to the project.")
                def _pl_agg(src_col: str, out_col: str, func: str):
                    """Map pandas agg-func name → polars expression."""
                    col = pl.col(src_col)
                    f = func.lower()
                    if f == "sum" and sum_all_null == "null":
                        expr = pl.when(col.count() > 0).then(col.sum()).otherwise(None)
                    elif f == "sum":    expr = col.sum()
                    elif f == "mean":   expr = col.mean()
                    elif f in ("min",): expr = col.min()
                    elif f in ("max",): expr = col.max()
                    elif f == "count":  expr = col.count()
                    elif f == "median": expr = col.median()
                    elif f == "std":    expr = col.std()
                    elif f == "var":    expr = col.var()
                    elif f == "first":  expr = col.first()
                    elif f == "last":   expr = col.last()
                    elif f in ("nunique", "n_unique"): expr = col.n_unique()
                    else:
                        raise ValueError(f"polars backend doesn't support agg func {func!r}. Use sum/mean/min/max/count/median/std/var/first/last/nunique.")
                    return expr.alias(out_col)
                pl_df = pl.from_pandas(upstream)
                _aggs = []
                for _out, _func in _simple.items():
                    _aggs.append(_pl_agg(_out, _out, _func))   # simple form: source col == out col
                for _out, (_src, _func) in _named.items():
                    _aggs.append(_pl_agg(_src, _out, _func))
                result = pl_df.group_by(group_by).agg(_aggs).sort(group_by)
                _result_for_metadata = result.to_pandas()
            else:
                # Empty aggregations + non-empty group_by = "deduplicate by
                # these columns" semantically (matches the typical Summarize with
                # only GroupBy actions). pandas groupby().agg({}) raises
                # "No objects to concatenate" — short-circuit to drop_duplicates.
                if not _named and not _simple and group_by:
                    result = upstream[group_by].drop_duplicates().reset_index(drop=True)
                    _result_for_metadata = result
                    context.log.info(
                        f"Summarize on tool returned {len(result)} unique "
                        f"groups of {group_by} (no aggregations configured)."
                    )
                    return result
                # Empty aggregations + empty group_by = degenerate config.
                # fallback: emit a single row with the total record count.
                if not _named and not _simple and not group_by:
                    import pandas as _pd
                    result = _pd.DataFrame([{"row_count": len(upstream)}])
                    _result_for_metadata = result
                    context.log.warning(
                        "Summarize with no group_by AND no aggregations — "
                        "returning a single-row {row_count: N} DataFrame."
                    )
                    return result
                # Some vendor-specific aggs aren't native pandas — convert to
                # callables here so `groupby().agg()` accepts them. Keeps the
                # exposed names ('concat', 'concat_unique', 'mode', 'list')
                # working in both _simple and _named forms.
                def _to_callable(f: Any) -> Any:
                    if not isinstance(f, str):
                        return f
                    key = f.lower()
                    if key == "concat":
                        return lambda s: concat_separator.join(str(v) for v in s.dropna())
                    if key == "concat_unique":
                        return lambda s: concat_separator.join(sorted({str(v) for v in s.dropna()}))
                    if key == "mode":
                        return lambda s: (s.mode().iloc[0] if not s.mode().empty else None)
                    if key == "list":
                        return lambda s: list(s.dropna())
                    if key in ("countnull", "count_null", "null_count", "countnulls"):
                        return lambda s: int(s.isna().sum())
                    if key in ("countnonnull", "count_non_null", "non_null_count"):
                        return lambda s: int(s.notna().sum())
                    if key in ("countdistinct", "count_distinct", "nunique"):
                        return "nunique"
                    if key == "sum" and sum_all_null == "null":
                        def sum(s):  # noqa: A001 -- the name keeps the numeric coercion below
                            return s.sum(min_count=1)
                        return sum
                    if key in ("first",):
                        return "first"
                    if key in ("last",):
                        return "last"
                    return f
                _simple = {k: _to_callable(v) for k, v in _simple.items()}
                _named = {k: (src, _to_callable(fn)) for k, (src, fn) in _named.items()}

                # Coerce object-dtype source columns to numeric for arithmetic
                # aggregations (sum/mean/avg/min/max/std/var/median). Otherwise
                # pandas raises "agg function failed [how->mean,dtype->object]"
                # whenever the upstream column came in as strings (CSV reads,
                # passthrough from a tool that didn't infer dtype, etc.).
                # Text columns are object dtype on pandas 2 and the str dtype on pandas 3
                # (where a sum over numeric-looking strings would concatenate them).
                # min/max are only coerced when every value is numeric-looking, so a
                # min/max over real text (names) keeps working alphabetically.
                _NUMERIC_AGG_NAMES = {
                    "sum", "mean", "avg", "average", "min", "max",
                    "std", "stddev", "var", "variance", "median",
                }
                def _needs_numeric(fn) -> bool:
                    if isinstance(fn, str):
                        return fn.lower() in _NUMERIC_AGG_NAMES
                    return getattr(fn, "__name__", "").lower() in _NUMERIC_AGG_NAMES
                def _is_text(col) -> bool:
                    import pandas as _pd
                    s = upstream[col]
                    return _pd.api.types.is_object_dtype(s) or _pd.api.types.is_string_dtype(s)
                def _coercible(col, fn) -> bool:
                    import pandas as _pd
                    name = fn.lower() if isinstance(fn, str) else getattr(fn, "__name__", "").lower()
                    if name not in ("min", "max"):
                        return True
                    s = upstream[col]
                    return bool(_pd.to_numeric(s, errors="coerce").notna().sum() == s.notna().sum())
                _to_coerce: set = set()
                for _out, _spec in _simple.items():
                    if _needs_numeric(_spec) and _out in upstream.columns and _is_text(_out) and _coercible(_out, _spec):
                        _to_coerce.add(_out)
                for _out, (_src, _func) in _named.items():
                    if _needs_numeric(_func) and _src in upstream.columns and _is_text(_src) and _coercible(_src, _func):
                        _to_coerce.add(_src)
                if _to_coerce:
                    import pandas as _pd
                    upstream = upstream.copy()
                    for _c in _to_coerce:
                        upstream[_c] = _pd.to_numeric(upstream[_c], errors="coerce")
                    context.log.warning(
                        f"Summarize: coerced text source columns to "
                        f"numeric for arithmetic aggregations: {sorted(_to_coerce)}"
                    )

                # Empty group_by → aggregate the whole frame as a single
                # row. `df.groupby([])` raises 'No group keys passed', so
                # take the df.agg() path instead which returns a Series
                # per simple aggregation or a DataFrame per named.
                if not group_by:
                    import pandas as _pd
                    # Series.agg("first"/"last") raises (Series.first wants a date offset):
                    # whole-frame first/last take the first/last non-null value, as groupby does.
                    def _whole(f: Any) -> Any:
                        if isinstance(f, str) and f in ("first", "last"):
                            _pick = 0 if f == "first" else -1
                            return lambda s: (s.dropna().iloc[_pick] if s.notna().any() else None)
                        return f
                    _simple = {k: _whole(v) for k, v in _simple.items()}
                    _named = {k: (src, _whole(fn)) for k, (src, fn) in _named.items()}
                    rows: Dict[str, Any] = {}
                    for _out, _spec in _simple.items():
                        # `size` is row-count of the whole frame, not a column op.
                        if isinstance(_spec, str) and _spec == "size":
                            rows[_out] = len(upstream)
                            continue
                        # Whole-frame agg: apply func to the matching source column.
                        # `_simple` keys are the output column name AND source.
                        rows[_out] = upstream[_out].agg(_spec)
                    for _out, (_src, _func) in _named.items():
                        if isinstance(_func, str) and _func == "size":
                            rows[_out] = len(upstream)
                            continue
                        rows[_out] = upstream[_src].agg(_func)
                    result = _pd.DataFrame([rows])
                    _result_for_metadata = result
                    context.log.info(
                        f"Summarized {len(upstream)} rows into 1 row "
                        f"(no group_by, whole-frame aggregation)."
                    )
                else:
                    _grouped = upstream.groupby(group_by, dropna=dropna_groups)
                    # `size` is a row-count-per-group transform — pandas
                    # treats it specially (`groupby.size()` returns a Series
                    # without per-column dispatch). Pop any `size` entries
                    # from `_simple` / `_named` and compute them once outside
                    # the agg-dict path.
                    _size_outputs: list = []
                    _new_simple: Dict[str, Any] = {}
                    for _k, _v in _simple.items():
                        if isinstance(_v, str) and _v == "size":
                            _size_outputs.append(_k)
                        else:
                            _new_simple[_k] = _v
                    _simple = _new_simple
                    _named_size: list = []
                    _new_named: Dict[str, Any] = {}
                    for _k, _v in _named.items():
                        if isinstance(_v, tuple) and len(_v) == 2 and _v[1] == "size":
                            _named_size.append(_k)
                        else:
                            _new_named[_k] = _v
                    _named = _new_named
                    if _named and _simple:
                        _simple_df = _grouped.agg(_simple).reset_index()
                        _named_df = _grouped.agg(**_named).reset_index()
                        result = _simple_df.merge(_named_df, on=group_by)
                    elif _named:
                        result = _grouped.agg(**_named).reset_index()
                    elif _simple:
                        result = _grouped.agg(_simple).reset_index()
                    else:
                        # Only size aggregations — start from the group_by
                        # frame with one row per group.
                        result = upstream[group_by].drop_duplicates().reset_index(drop=True)
                    # Layer the row-count columns on top.
                    if _size_outputs or _named_size:
                        _sizes = _grouped.size().rename("__size__").reset_index()
                        result = result.merge(_sizes, on=group_by, how="left")
                        for _out in _size_outputs + _named_size:
                            result[_out] = result["__size__"]
                        result = result.drop(columns=["__size__"])
                # Apply group_by_rename if provided — renames the group-by
                # output columns post-aggregation so downstream tools can
                # reference the friendly name.
                _gbr = self.group_by_rename
                if _gbr:
                    _map = {k: v for k, v in _gbr.items() if k in (
                        result.columns if hasattr(result, "columns") else list(result.columns)
                    )}
                    if _map:
                        result = result.rename(columns=_map)
                _row_count = len(result)
                _result_for_metadata = result
            context.log.info(
                f"Summarized {len(upstream)} rows into {len(result)} groups "
                f"on columns: {group_by}"
            )
            # Build column schema metadata — use pandas view of result so
            # the dtypes lookup works identically for both backends.
            from dagster import TableSchema, TableColumn, TableColumnLineage, TableColumnDep
            _meta_df = _result_for_metadata
            _col_schema = TableSchema(columns=[
                TableColumn(name=str(col), type=str(_meta_df.dtypes[col]))
                for col in _meta_df.columns
            ])
            _metadata = {
                "dagster/row_count": MetadataValue.int(len(_meta_df)),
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
            if include_preview and len(_meta_df) > 0:
                try:
                    _prev = _meta_df.sample(min(preview_rows, len(_meta_df))) if len(_meta_df) > preview_rows * 10 else _meta_df.head(preview_rows)
                    _metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
            context.add_output_metadata(_metadata)
            return result

        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[_asset])


        return Definitions(assets=[_asset], asset_checks=list(_schema_checks))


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

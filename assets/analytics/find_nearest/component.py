"""FindNearestComponent.

For each row of a targets DataFrame, find the N nearest objects of a universe DataFrame (Alteryx Find
Nearest). Both sides give their location as lat/lng columns or as a geometry column (shapely objects or
WKT / GeoJSON text, lon/lat). Distances are geodesic (WGS84 ellipsoid, pyproj.Geod); each output row
carries the rank, the distance in the chosen unit and the direction from the target to the match.
"""
from typing import Any, Dict, List, Literal, Optional, Union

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


# BEGIN spatial geometry helpers (inlined per component; shapely + pyproj only, imported lazily)
def _geom_from_value(value, fmt="auto"):
    """A shapely geometry from a shapely object, WKT or GeoJSON text, a GeoJSON dict or WKB bytes.

    None / NaN / blank / "NULL" give None. ``fmt`` is "auto" (GeoJSON when the text starts with "{",
    otherwise WKT), "wkt" or "geojson"."""
    import json as _json

    from shapely import wkb as _wkb
    from shapely import wkt as _wkt
    from shapely.geometry import shape as _shape
    from shapely.geometry.base import BaseGeometry

    if value is None:
        return None
    if isinstance(value, BaseGeometry):
        return value
    if isinstance(value, float) and value != value:
        return None
    if isinstance(value, (bytes, bytearray, memoryview)):
        return _wkb.loads(bytes(value))
    if isinstance(value, dict):
        if value.get("type") == "Feature":
            value = value.get("geometry")
        return _shape(value) if value else None
    text = str(value).strip()
    if not text or text.upper() in ("NONE", "NAN", "NULL"):
        return None
    if fmt == "geojson" or (fmt != "wkt" and text.startswith("{")):
        data = _json.loads(text)
        if data.get("type") == "Feature":
            data = data.get("geometry")
        return _shape(data) if data else None
    return _wkt.loads(text)


def _detect_geom_format(values):
    """'wkt', 'geojson' or 'shapely' from the first non-null value of a column (default 'shapely')."""
    from shapely.geometry.base import BaseGeometry

    for value in values:
        if value is None or (isinstance(value, float) and value != value):
            continue
        if isinstance(value, BaseGeometry):
            return "shapely"
        if isinstance(value, dict):
            return "geojson"
        text = str(value).strip()
        if not text or text.upper() in ("NONE", "NAN", "NULL"):
            continue
        return "geojson" if text.startswith("{") else "wkt"
    return "shapely"


def _geom_to_value(geom, fmt):
    """Write a shapely geometry as 'wkt' text, 'geojson' text, or leave it as a shapely object."""
    import json as _json

    from shapely.geometry import mapping as _mapping

    if geom is None:
        return None
    if fmt == "wkt":
        return geom.wkt
    if fmt == "geojson":
        return _json.dumps(_mapping(geom))
    return geom


def _geod():
    from pyproj import Geod

    return Geod(ellps="WGS84")


def _geodesic_area_m2(geom, geod=None):
    """Area on the WGS84 ellipsoid in square metres (0 for points and lines, NaN for None)."""
    if geom is None:
        return float("nan")
    if geom.is_empty:
        return 0.0
    return abs((geod or _geod()).geometry_area_perimeter(geom)[0])


def _geodesic_length_m(geom, geod=None):
    """Length on the WGS84 ellipsoid in metres (the perimeter for polygons, NaN for None)."""
    if geom is None:
        return float("nan")
    if geom.is_empty:
        return 0.0
    return (geod or _geod()).geometry_length(geom)


def _geodesic_buffer(geom, meters, resolution=16):
    """Buffer a lon/lat geometry by a true ground distance in metres.

    The buffer is built in an azimuthal-equidistant projection centred on the geometry, where distances
    from the centre are exact, and projected back to lon/lat."""
    from pyproj import CRS, Transformer

    if geom is None or geom.is_empty:
        return geom
    centre = geom.centroid
    local = CRS.from_proj4(
        f"+proj=aeqd +lat_0={centre.y} +lon_0={centre.x} +datum=WGS84 +units=m +no_defs"
    )
    fwd = Transformer.from_crs("EPSG:4326", local, always_xy=True)
    inv = Transformer.from_crs(local, "EPSG:4326", always_xy=True)
    return _reproject(_reproject(geom, fwd).buffer(meters, quad_segs=resolution), inv)


def _reproject(geom, transformer):
    """Apply a pyproj Transformer (always_xy) to a shapely geometry; None passes through."""
    import numpy as np
    import shapely

    if geom is None or geom.is_empty:
        return geom
    return shapely.transform(geom, lambda c: np.column_stack(transformer.transform(c[:, 0], c[:, 1])))
# END spatial geometry helpers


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


class FindNearestComponent(Component, Model, Resolvable):
    """For each target row, the N nearest universe objects with rank, geodesic distance and direction."""

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="Targets asset key: the rows to find neighbours for.")
    universe_asset_key: str = Field(description="Universe asset key: the objects to search among.")
    target_geometry_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "Target geometry column (shapely objects or WKT / GeoJSON text, lon/lat). When unset the "
            "target location comes from target_lat_column / target_lng_column."
        ),
    )
    target_lat_column: Union[str, int] = Field(default="latitude", description="Target latitude column (when target_geometry_column is unset).")
    target_lng_column: Union[str, int] = Field(default="longitude", description="Target longitude column (when target_geometry_column is unset).")
    universe_geometry_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "Universe geometry column (shapely objects or WKT / GeoJSON text, lon/lat). When unset the "
            "universe location comes from universe_lat_column / universe_lng_column."
        ),
    )
    universe_lat_column: Union[str, int] = Field(default="latitude", description="Universe latitude column (when universe_geometry_column is unset).")
    universe_lng_column: Union[str, int] = Field(default="longitude", description="Universe longitude column (when universe_geometry_column is unset).")
    num_nearest: int = Field(default=1, ge=1, description="How many nearest universe objects to return per target.")
    max_distance: Optional[float] = Field(
        default=None,
        description="Only match universe objects within this distance (in distance_units). Unset: no limit.",
    )
    distance_units: Literal["miles", "km", "m", "feet"] = Field(
        default="miles",
        description="Unit of the distance column and of max_distance: miles (default), km, m or feet.",
    )
    direction_format: Literal["compass", "degrees", "none"] = Field(
        default="compass",
        description=(
            "Direction from the target to the match: 'compass' (default; N, NE, E, SE, S, SW, W, NW), "
            "'degrees' (bearing 0-360, clockwise from north) or 'none' (no direction column)."
        ),
    )
    ignore_zero_distance: bool = Field(
        default=False,
        description="Skip universe objects at distance 0 (useful when targets and universe are the same data).",
    )
    keep_unmatched: bool = Field(
        default=False,
        description="Keep targets with no universe object in range, with null universe columns, rank, distance and direction.",
    )
    universe_prefix: str = Field(
        default="universe_",
        description="Prefix for universe columns whose name clashes with a target column (e.g. 'Universe_' to match Alteryx).",
    )
    rank_column: str = Field(default="rank", description="Output column with the 1-based rank of each match (1 = nearest).")
    distance_column: str = Field(default="distance", description="Output column with the geodesic distance in distance_units.")
    direction_column: str = Field(default="direction", description="Output column with the direction (see direction_format).")

    include_preview_metadata: bool = Field(
        default=False,
        description="Include a preview of the output DataFrame in metadata (for builder UIs).",
    )
    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description="Rows in the preview when include_preview_metadata=True.",
    )
    group_name: Optional[str] = Field(default=None, description="Dagster asset group name")
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Asset tags.")
    kinds: Optional[List[str]] = Field(default=None, description="Asset kinds.")
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys.")


    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale. Builds a FreshnessPolicy when set.",
    )

    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5' (weekdays 9am).",
    )

    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', or None for unpartitioned.",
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

    partition_start: Optional[str] = Field(
        default=None,
        description="Partition start date in ISO format (e.g. '2024-01-01'). Required for time-based partition types.",
    )

    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the upstream DataFrame to the current date partition key.",
    )

    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'acme,globex,initech'.",
    )

    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Dimension name for the static axis in multi-partitioning, e.g. 'customer'.",
    )

    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the upstream DataFrame to the current static partition value.",
    )

    retry_policy_max_retries: Optional[int] = Field(
        default=None,
        description="Max retries on failure. Defines a RetryPolicy when set.",
    )

    retry_policy_delay_seconds: Optional[int] = Field(
        default=None,
        description="Seconds between retries (default 1).",
    )

    retry_policy_backoff: Optional[str] = Field(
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
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Find Nearest', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        # Standard catalog fields — phase 2 wiring
        _column_lineage_md = _column_lineage_metadata(self)
        partitions_def = _build_partitions_def(
            self.partition_type,
            self.partition_start,
            self.partition_values,
            None,  # dynamic_partition_name: not a field of this component
            None,  # partition_dimensions: not a field of this component
        
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )
        partition_date_column = self.partition_date_column
        partition_static_column = self.partition_static_column
        partition_static_dim = self.partition_static_dim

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
        upstream_asset_key = self.upstream_asset_key
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        group_name = self.group_name
        _self = self

        ins = {
            "upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key)),
            "universe": AssetIn(key=AssetKey.from_user_string(self.universe_asset_key)),
        }
        tags_dict = dict(self.asset_tags or {})
        for k in (self.kinds or ["python"]):
            tags_dict[f"dagster/kind/{k}"] = ""

        @asset(partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            key=AssetKey.from_user_string(asset_name),
            ins=ins,
            group_name=group_name,
            description=self.description or "For each target row, the N nearest universe objects (rank, geodesic distance, direction).",
            tags=tags_dict,
            owners=self.owners or [],
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
            retry_policy=_retry_policy,
            freshness_policy=_freshness_policy,
        )
        def _asset(context: AssetExecutionContext, upstream: Any, universe: Any) -> pd.DataFrame:
            # Defensive Output/MaterializeResult unwrap — see summarize for the rationale.
            # Tolerates upstream authors who annotate `-> Output` or
            # return `Output(value=df, ...)` / `MaterializeResult(value=df)`.
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            if hasattr(upstream, "value") and hasattr(upstream, "metadata"):
                upstream = upstream.value
            if hasattr(universe, "value") and hasattr(universe, "metadata"):
                universe = universe.value
            if isinstance(universe, dict):
                _uframes = [v for v in universe.values() if isinstance(v, pd.DataFrame)]
                universe = pd.concat(_uframes, ignore_index=True) if _uframes else pd.DataFrame()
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
            targets = upstream
            t_geoms = _locations(targets, _self.target_geometry_column, _self.target_lat_column, _self.target_lng_column, "target")
            u_geoms = _locations(universe, _self.universe_geometry_column, _self.universe_lat_column, _self.universe_lng_column, "universe")
            out_df = _find_nearest(
                targets, t_geoms, universe, u_geoms,
                n=_self.num_nearest,
                max_distance=_self.max_distance,
                unit_m=_UNIT_METERS[_self.distance_units],
                direction_format=_self.direction_format,
                ignore_zero=_self.ignore_zero_distance,
                keep_unmatched=_self.keep_unmatched,
                prefix=_self.universe_prefix,
                rank_col=_self.rank_column,
                dist_col=_self.distance_column,
                dir_col=_self.direction_column,
            )
            context.add_output_metadata({
                "dagster/row_count": MetadataValue.int(len(out_df)),
                "targets": MetadataValue.int(len(targets)),
                "universe": MetadataValue.int(len(universe)),
            })

            if include_preview and len(out_df) > 0:
                try:
                    _prev = out_df.sample(min(preview_rows, len(out_df))) if len(out_df) > preview_rows * 10 else out_df.head(preview_rows)
                    context.add_output_metadata({"preview": MetadataValue.md(_prev.to_markdown(index=False))})
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
            return out_df

        return Definitions(assets=[_asset])


_UNIT_METERS = {"miles": 1609.344, "km": 1000.0, "m": 1.0, "feet": 0.3048}
_COMPASS = ("N", "NE", "E", "SE", "S", "SW", "W", "NW")


def _locations(df, geometry_column, lat_column, lng_column, side):
    """One shapely geometry (or None) per row, from a geometry column or from lat/lng columns."""
    from shapely.geometry import Point

    if geometry_column is not None:
        if geometry_column not in df.columns:
            raise ValueError(f"find_nearest: {side} geometry column {geometry_column!r} not in {list(df.columns)[:10]}")
        return [_geom_from_value(v) for v in df[geometry_column]]
    missing = [c for c in (lat_column, lng_column) if c not in df.columns]
    if missing:
        raise ValueError(
            f"find_nearest: {side} columns {missing} not found (have {list(df.columns)[:10]}); "
            f"set {side}_lat_column / {side}_lng_column or {side}_geometry_column."
        )
    lat = pd.to_numeric(df[lat_column], errors="coerce")
    lng = pd.to_numeric(df[lng_column], errors="coerce")
    return [None if pd.isna(y) or pd.isna(x) else Point(float(x), float(y)) for y, x in zip(lat, lng)]


def _find_nearest(targets, t_geoms, universe, u_geoms, *, n, max_distance, unit_m, direction_format,
                  ignore_zero, keep_unmatched, prefix, rank_col, dist_col, dir_col):
    """Rank universe objects by geodesic distance from each target.

    Point to point uses pyproj.Geod.inv directly. When either side is not a point, the closest pair of
    points between the two geometries is found with shapely.ops.nearest_points (in lon/lat) and the
    geodesic distance and bearing are measured between them."""
    import numpy as np
    from shapely.ops import nearest_points

    geod = _geod()
    valid = [j for j, g in enumerate(u_geoms) if g is not None and not g.is_empty]
    all_points = all(u_geoms[j].geom_type == "Point" for j in valid)
    ux = np.array([u_geoms[j].x for j in valid]) if all_points else None
    uy = np.array([u_geoms[j].y for j in valid]) if all_points else None
    max_m = None if max_distance is None else float(max_distance) * unit_m

    t_pos, u_pos, dists, bearings = [], [], [], []
    for i, tg in enumerate(t_geoms):
        picked = []
        if tg is not None and not tg.is_empty and valid:
            if all_points and tg.geom_type == "Point":
                az, _, d = geod.inv(np.full(len(valid), tg.x), np.full(len(valid), tg.y), ux, uy)
                az, d = np.atleast_1d(az), np.atleast_1d(d)
            else:
                az, d = np.empty(len(valid)), np.empty(len(valid))
                for k, j in enumerate(valid):
                    a, b = nearest_points(tg, u_geoms[j])
                    az[k], _, d[k] = geod.inv(a.x, a.y, b.x, b.y)
            keep = np.ones(len(valid), dtype=bool)
            if max_m is not None:
                keep &= d <= max_m
            if ignore_zero:
                keep &= d > 1e-9
            cand = np.nonzero(keep)[0]
            order = cand[np.argsort(d[cand], kind="stable")][:n]
            picked = [(valid[k], float(d[k]), float(az[k])) for k in order]
        if not picked and keep_unmatched:
            picked = [(-1, None, None)]
        for j, d_m, az_deg in picked:
            t_pos.append(i)
            u_pos.append(j)
            dists.append(d_m)
            bearings.append(az_deg)

    out = targets.iloc[t_pos].reset_index(drop=True)
    up = np.asarray(u_pos, dtype=int)
    matched = up >= 0
    for col in universe.columns:
        name = f"{prefix}{col}" if col in targets.columns else col
        vals = universe[col].reset_index(drop=True).reindex(np.where(matched, up, 0)).to_numpy(dtype=object)
        vals[~matched] = None
        out[name] = vals
    ranks = []
    last, r = None, 0
    for i in t_pos:
        r = r + 1 if i == last else 1
        last = i
        ranks.append(r)
    out[rank_col] = pd.array([rk if m else None for rk, m in zip(ranks, matched)], dtype="Int64")
    out[dist_col] = [None if d is None else d / unit_m for d in dists]
    out[dist_col] = out[dist_col].astype(float)
    if direction_format != "none":
        def _dir(az):
            if az is None:
                return None
            deg = (az + 360.0) % 360.0
            if direction_format == "degrees":
                return deg
            return _COMPASS[int(((deg + 22.5) % 360.0) // 45.0)]
        out[dir_col] = [_dir(a) for a in bearings]
    return out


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


# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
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
# END partitions-def builder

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

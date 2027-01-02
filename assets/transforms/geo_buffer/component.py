"""GeoBuffer.

Expand each geometry by a distance, producing a polygon "buffer." Useful
for trade-area / radius-coverage analysis.

Important: meaningful buffers in real-world units (meters / miles) require
projecting from a geographic CRS (EPSG:4326, lat/lon in degrees) to a
projected CRS (a UTM zone or Web Mercator). By default this component
projects to EPSG:3857 (Web Mercator) before buffering and projects back —
accurate enough for most analytics use; for survey-grade accuracy specify
the right UTM zone via `projected_crs`.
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


_METER_FACTORS = {
    "meters": 1.0, "m": 1.0,
    "kilometers": 1000.0, "km": 1000.0,
    "miles": 1609.344, "mi": 1609.344,
    "feet": 0.3048, "ft": 0.3048,
    "yards": 0.9144, "yd": 0.9144,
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


class GeoBufferComponent(Component, Model, Resolvable):
    """Expand each geometry by `distance` units, producing a polygon buffer."""

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="Upstream asset key providing a (Geo)DataFrame with a geometry column")
    distance: Optional[float] = Field(
        default=None,
        description="Buffer distance, in `units`. Required unless `distances` is set.",
    )
    distances: Optional[List[float]] = Field(
        default=None,
        description=(
            "Several buffer radii, in `units` (Alteryx Trade Area with multiple radii). Each input row "
            "becomes one row per radius, smallest first, with the radius in distance_column. Overrides "
            "`distance`."
        ),
    )
    rings: bool = Field(
        default=False,
        description=(
            "With `distances`: make each row a ring, buffer(r_i) minus buffer(r_i-1), instead of a full "
            "disc (Alteryx's 'eliminate overlap'). The smallest radius stays a full buffer."
        ),
    )
    distance_column: str = Field(
        default="buffer_distance",
        description="Output column holding each row's radius (in `units`) when `distances` is set.",
    )
    measurement: Literal["projected", "geodesic"] = Field(
        default="projected",
        description=(
            "'projected' (default): buffer in projected_crs and project back. 'geodesic': a true ground "
            "distance, built in an azimuthal-equidistant projection centred on each geometry (what Alteryx "
            "Trade Area does); Web Mercator buffers shrink on the ground away from the equator, about 0.77x "
            "at 40 degrees latitude. projected_crs is ignored with 'geodesic'."
        ),
    )
    geometry_format: Literal["auto", "wkt", "geojson"] = Field(
        default="auto",
        description=(
            "How text in geometry_column is parsed: 'auto' (default; GeoJSON when it starts with '{', "
            "otherwise WKT), 'wkt' or 'geojson'. Text input is written back as text in the same format; "
            "shapely input stays shapely."
        ),
    )
    units: str = Field(
        default="meters",
        description="Unit for `distance`: meters / km / miles / feet / yards.",
    )
    geometry_column: Union[str, int] = Field(default="geometry", description="Input + output geometry column name.")
    projected_crs: str = Field(
        default="EPSG:3857",
        description=(
            "Projected CRS used for the buffer math. Default is Web Mercator "
            "(EPSG:3857) — accurate enough for analytics use. For survey-grade "
            "results, pick the appropriate UTM zone (e.g. EPSG:32610 for "
            "California / Oregon)."
        ),
    )
    resolution: int = Field(
        default=16,
        description="Number of segments per quarter-circle in the resulting buffer polygon.",
    )

    group_name: Optional[str] = Field(default=None)

    partition_type: Optional[str] = Field(
        default=None,
        description="Partition type: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', or None for unpartitioned. A partitioned run sends only the rows in its partition.",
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
        description="Partition start date in ISO format, e.g. '2024-01-01'. Required for time-based partition types.",
    )
    partition_values: Optional[Union[str, List[str]]] = Field(
        default=None,
        description="Comma-separated values for static or multi partitioning, e.g. 'customer_a,customer_b'.",
    )
    dynamic_partition_name: Optional[str] = Field(
        default=None,
        description="Name for DynamicPartitionsDefinition (when partition_type='dynamic'), e.g. 'tenants'.",
    )
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description="Multi-axis partition spec: list of {name, type, start, values, dynamic_partition_name} dicts. Overrides the flat partition fields.",
    )
    partition_date_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter the rows upstream rows to the current date partition (time partitions).",
    )
    partition_static_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Column used to filter upstream rows to the current static/dynamic partition key.",
    )
    partition_static_dim: Optional[str] = Field(
        default=None,
        description="Name of the static axis in a multi-partition, e.g. 'customer' or 'region'.",
    )
    description: Optional[str] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('asset_tags',))

    @model_validator(mode="before")
    @classmethod
    def _coerce_upstream_asset_keys(cls, data):
        return coerce_upstream_input(data, component=cls.__name__, mode="single", optional=False)

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Geo Buffer', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions
        ,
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

        asset_name = self.asset_name
        upstream_asset_key = self.upstream_asset_key
        distance = self.distance
        units = self.units.lower()
        if units not in _METER_FACTORS:
            raise ValueError(
                f"Unknown unit {units!r}. Valid: {sorted(_METER_FACTORS)}."
            )
        if distance is None and not self.distances:
            raise ValueError("geo_buffer: set `distance` or `distances`.")
        if self.rings and not self.distances:
            raise ValueError("geo_buffer: `rings` needs `distances` (several radii).")
        distances = sorted(float(d) for d in self.distances) if self.distances else None
        distance_m = (distances[0] if distances else distance) * _METER_FACTORS[units]
        measurement = self.measurement
        geometry_format = self.geometry_format
        rings = self.rings
        distance_column = self.distance_column
        if distance is None:
            distance = ", ".join(f"{d:g}" for d in distances)
        geometry_column = self.geometry_column
        projected_crs = self.projected_crs
        resolution = self.resolution

        tags = dict(self.asset_tags or {})
        for k in (self.kinds or ["python", "spatial"]):
            tags[f"dagster/kind/{k}"] = ""

        @asset(partitions_def=partitions_def,
            backfill_policy=backfill_policy,
            key=AssetKey.from_user_string(asset_name),
            ins={"upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key))},
            group_name=self.group_name,
            description=self.description or f"Buffer each geometry by {distance} {units}.",
            tags=tags,
            owners=self.owners or [],
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _asset(context: AssetExecutionContext, upstream: Any) -> pd.DataFrame:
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
                import geopandas as gpd
            except ImportError:
                gpd = None
            _is_gdf = gpd is not None and isinstance(upstream, gpd.GeoDataFrame)
            _text_input = (
                geometry_column in getattr(upstream, "columns", [])
                and _detect_geom_format(upstream[geometry_column]) != "shapely"
                and not _is_gdf
            )
            if gpd is None or _text_input or distances or measurement == "geodesic":
                return _buffer_frame(
                    context, upstream, geometry_column=geometry_column, geometry_format=geometry_format,
                    radii=distances or [float(distance)], factor=_METER_FACTORS[units],
                    multi=bool(distances), rings=rings, distance_column=distance_column,
                    measurement=measurement, projected_crs=projected_crs, resolution=resolution,
                )

            if not isinstance(upstream, gpd.GeoDataFrame):
                if geometry_column not in upstream.columns:
                    raise ValueError(
                        f"Input has no {geometry_column!r} column. Run "
                        "`points_from_latlon` (or equivalent) first."
                    )
                gdf = gpd.GeoDataFrame(
                    upstream, geometry=geometry_column, crs="EPSG:4326"
                )
            else:
                gdf = upstream.copy()
                if gdf.crs is None:
                    gdf = gdf.set_crs("EPSG:4326")

            original_crs = gdf.crs
            # Project → buffer → project back. Buffer in degrees is meaningless
            # for real-world distance units.
            projected = gdf.to_crs(projected_crs)
            projected["geometry"] = projected.geometry.buffer(
                distance_m, resolution=resolution
            )
            out = projected.to_crs(original_crs)
            context.add_output_metadata({
                "dagster/row_count": MetadataValue.int(len(out)),
                "buffer_distance_meters": MetadataValue.float(float(distance_m)),
                "projected_crs": MetadataValue.text(projected_crs),
            })
            return out

        return Definitions(assets=[_asset])


def _buffer_frame(context, upstream, *, geometry_column, geometry_format, radii, factor, multi, rings,
                  distance_column, measurement, projected_crs, resolution):
    """Buffer with shapely + pyproj only: text (WKT / GeoJSON) or shapely input, several radii, rings,
    projected or geodesic distances. Returns a plain DataFrame."""
    from pyproj import Transformer

    if getattr(upstream, "crs", None) is not None and hasattr(upstream, "to_crs"):
        upstream = upstream.to_crs("EPSG:4326")
    df = pd.DataFrame(upstream).copy()
    if geometry_column not in df.columns:
        raise ValueError(
            f"Input has no {geometry_column!r} column. Run "
            "`points_from_latlon` (or equivalent) first."
        )
    out_fmt = _detect_geom_format(df[geometry_column]) if geometry_format == "auto" else geometry_format
    geoms = [_geom_from_value(v, geometry_format) for v in df[geometry_column]]
    if measurement == "geodesic":
        def _buffers(g):
            return [_geodesic_buffer(g, r * factor, resolution) for r in radii]
    else:
        fwd = Transformer.from_crs("EPSG:4326", projected_crs, always_xy=True)
        inv = Transformer.from_crs(projected_crs, "EPSG:4326", always_xy=True)

        def _buffers(g):
            if g is None or g.is_empty:
                return [g for _ in radii]
            pg = _reproject(g, fwd)
            return [_reproject(pg.buffer(r * factor, quad_segs=resolution), inv) for r in radii]

    per_radius = [[] for _ in radii]
    for g in geoms:
        bufs = _buffers(g)
        if rings:
            bufs = [b if i == 0 or b is None else b.difference(bufs[i - 1]) for i, b in enumerate(bufs)]
        for i, b in enumerate(bufs):
            per_radius[i].append(_geom_to_value(b, out_fmt))
    if not multi:
        df[geometry_column] = per_radius[0]
        out = df
    else:
        frames = []
        for i, r in enumerate(radii):
            f = df.copy()
            f[geometry_column] = per_radius[i]
            f[distance_column] = r
            f["_row"] = range(len(f))
            frames.append(f)
        out = (
            pd.concat(frames, ignore_index=True)
            .sort_values(["_row", distance_column], kind="stable")
            .drop(columns="_row")
            .reset_index(drop=True)
        )
    context.add_output_metadata({
        "dagster/row_count": MetadataValue.int(len(out)),
        "buffer_distance_meters": MetadataValue.float(float(radii[0] * factor)),
        "buffer_radii_meters": MetadataValue.json([float(r * factor) for r in radii]),
        "measurement": MetadataValue.text(measurement),
        "projected_crs": MetadataValue.text(projected_crs),
    })
    return out


# BEGIN scaffold partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port_scaffold.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from dagster import (  # noqa: E402,F401
    DailyPartitionsDefinition,
    DynamicPartitionsDefinition,
    HourlyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
    WeeklyPartitionsDefinition,
)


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
# END scaffold partitions-def builder

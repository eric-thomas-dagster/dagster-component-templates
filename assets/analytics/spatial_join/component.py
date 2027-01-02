"""Spatial Join Component.

Spatially join a points DataFrame against a regions DataFrame using GeoPandas,
enriching each point with attributes from the region it falls within.
"""

import json
from typing import Annotated, Any, Dict, List, Optional, Union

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



# --- backfill_policy support -------------------------------------------------
# A single_run backfill hands the asset a whole partition RANGE, on which
# `context.partition_key` raises. The compute below was written against one
# key at a time, so a range is run key-by-key through a thin context proxy and
# the per-partition frames are concatenated.
from typing import Literal  # noqa: E402,F401


class _SinglePartitionContext:
    """Presents ONE partition key of a range run to compute code that reads
    ``context.partition_key``; everything else delegates to the real context.
    ``add_output_metadata`` is captured (the real context only accepts one call
    per output) and merged by ``_run_per_partition``."""

    def __init__(self, context, partition_key):
        self._ctx = context
        self._key = partition_key
        self.captured_metadata = {}

    @property
    def has_partition_key(self):
        return self._key is not None

    @property
    def has_partition_key_range(self):
        return False

    @property
    def partition_key(self):
        if self._key is None:
            raise AttributeError("no partition key on this run")
        return self._key

    @property
    def partition_keys(self):
        return [] if self._key is None else [self._key]

    def add_output_metadata(self, metadata, output_name=None, mapping_key=None):
        self.captured_metadata.update(metadata or {})

    def __getattr__(self, name):
        return getattr(self._ctx, name)


def _run_per_partition(context, compute, partitions_def, loop, args, kwargs):
    """Run ``compute(context, *args, **kwargs)``; for a multi-partition range
    run it once per key (when ``loop``) and concatenate the DataFrames."""
    import pandas as pd
    from dagster import MetadataValue, Output

    if not (context.has_partition_key or context.has_partition_key_range):
        return compute(context, *args, **kwargs)
    keys = list(context.partition_keys)
    if len(keys) <= 1 and context.has_partition_key:
        return compute(context, *args, **kwargs)  # ordinary single-partition run

    if not loop:
        # Partition key does not change the computation: run once.
        proxy = _SinglePartitionContext(context, None)
        result = compute(proxy, *args, **kwargs)
        if isinstance(result, Output):
            proxy.captured_metadata.update(result.metadata or {})
            result = result.value
        if proxy.captured_metadata:
            context.add_output_metadata(proxy.captured_metadata)
        return result

    frames, merged = [], {}
    for key in keys:
        if hasattr(partitions_def, "partitions_defs") and not hasattr(key, "keys_by_dimension"):
            key = partitions_def.get_partition_key_from_str(key)
        proxy = _SinglePartitionContext(context, key)
        result = compute(proxy, *args, **kwargs)
        merged.update(proxy.captured_metadata)
        if isinstance(result, Output):
            merged.update(result.metadata or {})
            result = result.value
        if not isinstance(result, pd.DataFrame):
            raise TypeError(
                f"backfill_policy='single_run' needs a DataFrame result per partition; "
                f"got {type(result).__name__} for partition {key!r}"
            )
        result = result.copy()
        if "_partition_key" not in result.columns:
            result["_partition_key"] = str(key)
        frames.append(result)
    merged["partition_keys"] = MetadataValue.json([str(k) for k in keys])
    context.add_output_metadata(merged)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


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


class SpatialJoinComponent(Component, Model, Resolvable):
    """Spatially join a points DataFrame against a regions DataFrame.

    Uses GeoPandas to perform a spatial join between a points asset (with
    lat/lng columns) and a regions asset (with a GeoJSON geometry column).
    Each point is enriched with the attributes of the region it falls within.

    Example:
        ```yaml
        type: dagster_community_components.SpatialJoinComponent
        attributes:
          asset_name: events_joined_regions
          upstream_asset_key: events
          regions_asset_key: admin_regions
          lat_column: latitude
          lng_column: longitude
          geometry_column: geometry
          how: left
          group_name: geospatial
        ```
    """

    asset_name: str = Field(description="Output Dagster asset name")
    upstream_asset_key: Union[str, List[str]] = Field(description="Points asset key providing a DataFrame with lat/lng columns")
    regions_asset_key: str = Field(description="Regions asset key providing a DataFrame with a GeoJSON geometry column")
    lat_column: Union[str, int] = Field(default="latitude", description="Column name in the points DataFrame for latitude")
    lng_column: Union[str, int] = Field(default="longitude", description="Column name in the points DataFrame for longitude")
    points_geometry_column: Optional[Union[str, int]] = Field(
        default=None,
        description=(
            "If set, use this column from the points DataFrame as already-built "
            "Shapely geometries (Point/LineString/Polygon) instead of building "
            "from lat_column + lng_column. Useful when the upstream emits "
            "geometries directly (e.g. CreatePoints, PolyBuild, geocoder)."
        ),
    )
    geometry_column: Union[str, int] = Field(
        default="geometry",
        description="Column in the regions DataFrame containing GeoJSON geometry dicts or strings"
    )
    how: str = Field(
        default="left",
        description="Join type: 'left' (keep all points) or 'inner' (keep only matched points)"
    )
    predicate: Literal["within", "intersects", "contains", "touches", "overlaps", "crosses"] = Field(
        default="within",
        description=(
            "Spatial relationship a left (target) geometry must have with a region (universe) geometry to "
            "match: within (default), intersects, contains, touches, overlaps or crosses (Alteryx Spatial "
            "Match's method). Both sides may hold any geometry type (points, lines, polygons) as shapely "
            "objects or WKT / GeoJSON text; set points_geometry_column for non-point left geometries."
        ),
    )
    unmatched_asset_name: Optional[str] = Field(
        default=None,
        description=(
            "When set, a second asset with this key gets the left rows that matched no region, with their "
            "original columns (Alteryx Spatial Match's Unmatched output). Use with how='inner' to split "
            "matched and unmatched rows like Alteryx does."
        ),
    )
    right_prefix: Optional[str] = Field(
        default=None,
        description=(
            "Prefix for region columns whose name clashes with a left column, e.g. 'Universe_' as in "
            "Alteryx. Unset keeps the default '<name>_right' suffix."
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

    rename: Optional[Dict[str, Union[str, int]]] = Field(
        default=None,
        description=(
            "Post-join column renames applied to the joined DataFrame. Maps "
            "current column name → new column name. Use this when an upstream "
            "ETL tool's embedded select-and-rename block produced colliding "
            "left/right columns that need to land under specific names "
            "downstream (e.g. Target_address → NewAddress)."
        ),
    )
    drop_columns: Optional[_StrList] = Field(
        default=None,
        description=(
            "Post-join column drops applied to the joined DataFrame. Lists "
            "column names to remove. Use this when an upstream ETL tool's "
            "embedded select block opted columns OUT."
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
    def get_description(cls) -> str:
        return "Spatially join a points DataFrame against a regions DataFrame using GeoPandas."

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' materializes an entire backfill range in one run: the analysis runs once per partition in the range, each on the upstream rows filtered to that partition (via partition_date_column / partition_static_column), and the per-partition outputs are concatenated with a '_partition_key' column added. 'multi_run' launches one run per partition (optionally capped via backfill_policy_max_partitions_per_run). Leave unset for Dagster's default (one run per partition, uncapped). Ignored when partition_type is not set. 'single_run' requires a partition-range-aware IO manager (e.g. a DB-table IO manager with partition_expr set) -- a generic filesystem/default IO manager cannot persist a single_run output spanning multiple partitions and will raise a clear error at materialization time. If neither partition_date_column nor partition_static_column is set the partition key does not change the computation, so a range runs the analysis once. Components that persist side effects (e.g. model files) write them once per partition, so the last partition in the range wins."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    retry_policy_max_retries: Optional[int] = Field(

        default=None,

        description="Max retries on asset failure. Defines a RetryPolicy. Useful for transient network failures, rate limits, etc.",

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


    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Spatial Join', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        asset_name = self.asset_name
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        upstream_asset_key = self.upstream_asset_key
        regions_asset_key = self.regions_asset_key
        lat_column = self.lat_column
        lng_column = self.lng_column
        points_geometry_column = self.points_geometry_column
        geometry_column = self.geometry_column
        how = self.how
        group_name = self.group_name
        predicate = self.predicate
        unmatched_asset_name = self.unmatched_asset_name
        right_prefix = self.right_prefix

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
        _comp_name = "spatial_join"  # component directory name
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



        _backfill_policy_obj = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy_obj = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )
        _deco_asset = asset(description=self.description, retry_policy=_retry_policy, 
            key=AssetKey.from_user_string(asset_name),
            ins={
                "upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key)),
                "regions_df": AssetIn(key=AssetKey.from_user_string(regions_asset_key)),
            },
            partitions_def=partitions_def,
            backfill_policy=_backfill_policy_obj,
                        owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
group_name=group_name,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _asset_compute(
            context: AssetExecutionContext,
            upstream: Any,
            regions_df: pd.DataFrame,
            _unmatched_sink: Optional[list] = None,
        ) -> pd.DataFrame:
            # partition bridge dict-concat: when an unpartitioned
            # asset consumes a partitioned upstream, Dagster's IO
            # manager loads ALL partitions as a dict; concat to
            # a single DataFrame before any DataFrame ops.
            if isinstance(upstream, dict):
                _frames = [v for v in upstream.values() if isinstance(v, pd.DataFrame)]
                upstream = pd.concat(_frames, ignore_index=True) if _frames else pd.DataFrame()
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
            try:
                from shapely.geometry import Point, shape
            except ImportError:
                raise ImportError("shapely is required: pip install shapely")
            try:
                import geopandas as gpd
            except ImportError:
                gpd = None
            # shapely-only join: any predicate, any geometry types, unmatched rows, right_prefix;
            # also used whenever geopandas is not installed.
            _pure = gpd is None or predicate != "within" or bool(unmatched_asset_name) or bool(right_prefix)

            context.log.info(
                f"Spatial join: {len(upstream)} points against {len(regions_df)} regions (how={how})"
            )

            # Build the points GeoDataFrame from either a pre-built geometry
            # column (Point/Polygon/etc., either Shapely objects or WKT/GeoJSON
            # strings) or from lat/lng numeric columns.
            from shapely.geometry.base import BaseGeometry
            from shapely import wkt as _wkt
            def _parse_points_geom(g):
                if g is None:
                    return None
                if isinstance(g, float) and pd.isna(g):
                    return None
                if isinstance(g, BaseGeometry):
                    return g
                if isinstance(g, dict):
                    return shape(g)
                s = str(g).strip()
                if not s or s.upper() in ("NONE", "NAN", "NULL"):
                    return None
                try:
                    if s.startswith("{"):
                        return shape(json.loads(s))
                    return _wkt.loads(s)
                except Exception:
                    return None

            if _pure and points_geometry_column and points_geometry_column in upstream.columns:
                _left_geoms = [_parse_points_geom(g) for g in upstream[points_geometry_column]]
            elif _pure and lng_column in upstream.columns and lat_column in upstream.columns:
                _lat = pd.to_numeric(upstream[lat_column], errors="coerce")
                _lng = pd.to_numeric(upstream[lng_column], errors="coerce")
                _left_geoms = [
                    None if (pd.isna(_y) or pd.isna(_x)) else Point(float(_x), float(_y))
                    for _y, _x in zip(_lat, _lng)
                ]
            elif _pure:
                _left_geoms = None
            if _pure:
                if _left_geoms is None:
                    context.log.warning(
                        f"spatial_join: neither points_geometry_column={points_geometry_column!r} nor "
                        f"lat/lng columns ({lat_column!r}/{lng_column!r}) present in upstream "
                        f"(have {list(upstream.columns)[:10]}). Returning upstream unchanged."
                    )
                    return upstream.copy()
            elif points_geometry_column and points_geometry_column in upstream.columns:
                gdf_points = gpd.GeoDataFrame(
                    upstream,
                    geometry=upstream[points_geometry_column].apply(_parse_points_geom),
                    crs="EPSG:4326",
                )
            elif lng_column in upstream.columns and lat_column in upstream.columns:
                gdf_points = gpd.GeoDataFrame(
                    upstream,
                    geometry=gpd.points_from_xy(upstream[lng_column], upstream[lat_column]),
                    crs="EPSG:4326",
                )
            else:
                context.log.warning(
                    f"spatial_join: neither points_geometry_column={points_geometry_column!r} nor "
                    f"lat/lng columns ({lat_column!r}/{lng_column!r}) present in upstream "
                    f"(have {list(upstream.columns)[:10]}). Returning upstream unchanged."
                )
                return upstream.copy()

            regions = regions_df.copy()
            from shapely import wkt as _wkt
            from shapely.geometry.base import BaseGeometry
            def _parse_geom(g):
                # None / NaN / "NONE" / empty → None (skipped by sjoin)
                if g is None:
                    return None
                if isinstance(g, float) and pd.isna(g):
                    return None
                if isinstance(g, BaseGeometry):
                    return g
                if isinstance(g, dict):
                    return shape(g)
                s = str(g).strip()
                if not s or s.upper() in ("NONE", "NAN", "NULL"):
                    return None
                # GeoJSON starts with `{`; WKT with POINT / POLYGON / etc.
                try:
                    if s.startswith("{"):
                        return shape(json.loads(s))
                    return _wkt.loads(s)
                except Exception:
                    return None
            _geom_col = geometry_column
            if _geom_col not in regions.columns:
                # Fall back to any existing geometry-typed column; common when
                # upstream is geocoder/CreatePoints/PolyBuild output where the
                # geom column is named "Centroid" or similar.
                for _alt in ("geometry", "Centroid", "geom", "shape", "SpatialObj"):
                    if _alt in regions.columns:
                        _geom_col = _alt
                        break
            if _geom_col not in regions.columns:
                context.log.warning(
                    f"spatial_join: geometry_column {geometry_column!r} not found in "
                    f"regions (have {list(regions.columns)[:10]}). Returning upstream "
                    "points unchanged."
                )
                return upstream.copy()
            regions["geometry"] = regions[_geom_col].apply(_parse_geom)
            if _pure:
                result_df, _right_names, _unmatched = _shapely_sjoin(
                    upstream, _left_geoms, regions, how=how, predicate=predicate, right_prefix=right_prefix,
                )
                if _unmatched_sink is not None:
                    _unmatched_sink.append(_unmatched)
            else:
                result_df, _right_names = _geopandas_sjoin(gpd, gdf_points, regions, upstream, how)
            # Add `Universe_<col>` aliases for the right-side (matched) columns.
            # This is the convention some ETL spatial-match tools use to make
            # "the target row's attributes that matched" addressable downstream.
            for _rc, _named in _right_names.items():
                _alias = f"Universe_{_rc}"
                if _alias in result_df.columns:
                    continue
                if _named in result_df.columns:
                    result_df[_alias] = result_df[_named]


            # Apply post-join renames + drops (from upstream ETL tool's
            # embedded select-and-rename block). Permissive: if a rename
            # key isn't a current column but its `Target_<key>` form is,
            # rename that instead — keeps the mapper independent of how
            # we suffix collision columns internally.
            _rename = dict(self.rename or {})
            if _rename:
                _cols = set(result_df.columns)
                _eff_rename: Dict[str, str] = {}
                for k, v in _rename.items():
                    if k in _cols:
                        _eff_rename[k] = v
                    elif f"Target_{k}" in _cols:
                        _eff_rename[f"Target_{k}"] = v
                if _eff_rename:
                    result_df = result_df.rename(columns=_eff_rename)
            _drops = list(self.drop_columns or [])
            if _drops:
                _eff_drops = [c for c in _drops if c in result_df.columns]
                if _eff_drops:
                    result_df = result_df.drop(columns=_eff_drops)

            context.log.info(f"Spatial join complete: {len(result_df)} rows in result")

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
            if include_preview and len(result_df) > 0:
                try:
                    _prev = result_df.sample(min(preview_rows, len(result_df))) if len(result_df) > preview_rows * 10 else result_df.head(preview_rows)
                    _metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                except Exception as _e:
                    context.log.warning(f"preview emission failed: {_e}")
            context.add_output_metadata(_metadata)
            return result_df
        if not unmatched_asset_name:
            @_deco_asset
            def _asset(context: AssetExecutionContext, upstream: Any, regions_df: pd.DataFrame) -> pd.DataFrame:
                return _run_per_partition(context, _asset_compute, partitions_def, bool(partition_date_column or partition_static_column), [upstream, regions_df], {})
        else:
            from dagster import AssetOut, Output, multi_asset

            class _OutputContext:
                """Routes add_output_metadata to the main output of the multi_asset."""

                def __init__(self, ctx):
                    self._ctx = ctx

                def __getattr__(self, name):
                    return getattr(self._ctx, name)

                def add_output_metadata(self, metadata, output_name=None, **kw):
                    self._ctx.add_output_metadata(metadata, output_name=output_name or "result", **kw)

            _out_common = dict(group_name=group_name, owners=owners or None, tags=_all_tags or None)

            @multi_asset(
                outs={
                    "result": AssetOut(
                        key=AssetKey.from_user_string(asset_name),
                        description=self.description or self.get_description(),
                        **_out_common,
                    ),
                    "unmatched": AssetOut(
                        key=AssetKey.from_user_string(unmatched_asset_name),
                        description=f"Rows of {upstream_asset_key} that matched no region in {regions_asset_key}.",
                        **_out_common,
                    ),
                },
                ins={
                    "upstream": AssetIn(key=AssetKey.from_user_string(upstream_asset_key)),
                    "regions_df": AssetIn(key=AssetKey.from_user_string(regions_asset_key)),
                },
                partitions_def=partitions_def,
                backfill_policy=_backfill_policy_obj,
                retry_policy=_retry_policy,
                deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
                name=asset_name.replace("/", "__").replace("-", "_"),
            )
            def _asset(context: AssetExecutionContext, upstream: Any, regions_df: pd.DataFrame):
                _sink: list = []
                result = _run_per_partition(
                    _OutputContext(context), _asset_compute, partitions_def,
                    bool(partition_date_column or partition_static_column),
                    [upstream, regions_df], {"_unmatched_sink": _sink},
                )
                _frames = [f for f in _sink if f is not None]
                unmatched = pd.concat(_frames) if _frames else upstream.iloc[0:0].copy()
                yield Output(result, output_name="result")
                yield Output(unmatched, output_name="unmatched", metadata={"dagster/row_count": MetadataValue.int(len(unmatched))})


        from dagster import build_column_schema_change_checks


        _schema_checks = build_column_schema_change_checks(assets=[_asset])


        return Definitions(assets=[_asset], asset_checks=list(_schema_checks))


def _geopandas_sjoin(gpd, gdf_points, regions, upstream, how):
    """The original GeoPandas join (predicate 'within'). Returns (result_df, {right column: its name in result_df})."""
    gdf_regions = gpd.GeoDataFrame(regions, geometry="geometry", crs="EPSG:4326")
    # lsuffix="" keeps left-side column names unchanged; only the right's
    # colliding columns get suffixed. Aligns with how SQL / pandas merges
    # preserve the left frame's column identity for downstream
    # group_by / filter references.
    result = gpd.sjoin(
        gdf_points, gdf_regions, how=how, predicate="within",
        lsuffix="", rsuffix="right",
    )
    # Compute IntersectPoly + Country Geo aliases BEFORE dropping
    # geometry: the intersection of each matched (point, region) pair
    # is the common subset of the two geometries. Useful for
    # area-of-overlap analyses and matches the ETL convention some
    # spatial-match tools emit.
    try:
        # Recover the right-side geometry from gdf_regions via index_right.
        _index_right_col = "index_right" if "index_right" in result.columns else None
        if _index_right_col is not None:
            _right_geom = gdf_regions.geometry.reindex(result[_index_right_col]).reset_index(drop=True)
            _left_geom = result.geometry.reset_index(drop=True)
            _intersect = [
                (lg.intersection(rg) if lg is not None and rg is not None else None)
                for lg, rg in zip(_left_geom, _right_geom)
            ]
            result["IntersectPoly"] = _intersect
            # `Country Geo` (or the canonical right-side geom alias)
            # is a common ref for "the matched region's full polygon".
            result["Country Geo"] = _right_geom.values
    except Exception:
        pass
    result_df = pd.DataFrame(result.drop(columns=["geometry"]))
    # gpd.sjoin with lsuffix="" emits left-collision columns as
    # "<name>_" (trailing underscore from the suffix join). Strip it
    # so callers see the original column name.
    result_df.columns = [
        (c[:-1] if c.endswith("_") and c[:-1] in upstream.columns else c)
        for c in result_df.columns
    ]
    _names = {}
    for _rc in regions.columns:
        if _rc == "geometry":
            continue
        _names[_rc] = f"{_rc}_right" if f"{_rc}_right" in result_df.columns else _rc
    return result_df, _names


def _shapely_sjoin(upstream, left_geoms, regions, *, how, predicate, right_prefix):
    """Spatial join with shapely's STRtree: left geometry PREDICATE region geometry.

    Mirrors the GeoPandas output: left columns (minus a 'geometry' column), index_right, the region
    columns (clashing names get right_prefix or '_right'), IntersectPoly and Country Geo. Returns
    (result_df, {right column: its name in result_df}, unmatched left rows)."""
    import numpy as np
    from shapely import STRtree

    if how not in ("left", "inner"):
        raise ValueError(f"spatial_join: how must be 'left' or 'inner' here, got {how!r}")
    right_geoms = list(regions["geometry"])
    valid = [i for i, g in enumerate(right_geoms) if g is not None and not g.is_empty]
    tree = STRtree([right_geoms[i] for i in valid]) if valid else None
    left_pos, right_pos, unmatched = [], [], []
    for li, g in enumerate(left_geoms):
        hits = []
        if tree is not None and g is not None and not g.is_empty:
            hits = sorted(valid[j] for j in tree.query(g, predicate=predicate))
        if not hits:
            unmatched.append(li)
            if how == "left":
                left_pos.append(li)
                right_pos.append(-1)
            continue
        for ri in hits:
            left_pos.append(li)
            right_pos.append(ri)

    left = upstream.drop(columns=["geometry"], errors="ignore")
    out = left.iloc[left_pos].copy()
    rp = np.asarray(right_pos, dtype=int)
    matched = rp >= 0
    out["index_right"] = [regions.index[r] if r >= 0 else np.nan for r in rp]
    names = {}
    for rc in regions.columns:
        if rc == "geometry":
            continue
        name = rc
        if rc in left.columns:
            name = f"{right_prefix}{rc}" if right_prefix else f"{rc}_right"
        names[rc] = name
        col = regions[rc].reset_index(drop=True)
        vals = col.reindex(np.where(matched, rp, 0)).to_numpy(dtype=object)
        vals[~matched] = None
        out[name] = vals
    rg = [right_geoms[r] if r >= 0 else None for r in rp]
    lg = [left_geoms[l] for l in left_pos]
    out["IntersectPoly"] = [a.intersection(b) if a is not None and b is not None else None for a, b in zip(lg, rg)]
    out["Country Geo"] = rg
    return out, names, upstream.iloc[unmatched].copy()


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

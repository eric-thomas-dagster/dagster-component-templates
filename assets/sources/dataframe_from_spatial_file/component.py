"""Read a shapefile or GeoJSON file -> pandas DataFrame.

Attributes become columns and the geometry becomes one text column (WKT or GeoJSON), reprojected to
WGS84 (or target_crs) when the file's .prj (or a GeoJSON "crs" member) says otherwise. Pure Python:
pyshp reads shapefiles, shapely builds the geometries and pyproj reprojects them; geopandas / GDAL are
not needed. Equivalent of an Alteryx Input Data tool pointed at a .shp or .geojson file.
"""
import os
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from dagster import (
    AssetExecutionContext,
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


class DataframeFromSpatialFileComponent(Component, Model, Resolvable):
    """Materialize a shapefile or GeoJSON file as a pandas DataFrame asset.

    Example:
        ```yaml
        type: dagster_community_components.DataframeFromSpatialFileComponent
        attributes:
          asset_name: county_boundaries
          file_path: /data/gis/counties.shp
          geometry_format: wkt
          group_name: spatial
        ```
    """

    asset_name: str = Field(description="Output Dagster asset name.")
    file_path: str = Field(
        description=(
            "Path to a shapefile (.shp, with its .dbf / .shx / .prj alongside, or a .zip holding them) or a "
            "GeoJSON file (.geojson / .json). Supports env var substitution (e.g. ${GIS_DIR}/counties.shp). "
            "On a partitioned run {partition_key}, {partition_date}, {partition_start} and {partition_end} "
            "(and {partition_<dimension>} for multi-partitions) are substituted."
        ),
    )
    file_format: Literal["auto", "shapefile", "geojson"] = Field(
        default="auto",
        description="File type: 'auto' (default; from the extension: .shp / .zip = shapefile, .geojson / .json = GeoJSON), 'shapefile' or 'geojson'.",
    )
    geometry_column: str = Field(default="geometry", description="Name of the output geometry column.")
    geometry_format: Literal["wkt", "geojson"] = Field(
        default="wkt",
        description="Text format of the geometry column: 'wkt' (default) or 'geojson'. Rows with a null shape get a null geometry.",
    )
    target_crs: str = Field(
        default="EPSG:4326",
        description="CRS of the output geometries (default WGS84 lon/lat). Geometries are reprojected when the file's CRS differs.",
    )
    source_crs: Optional[str] = Field(
        default=None,
        description=(
            "CRS of the file's coordinates when it has no .prj (or GeoJSON 'crs' member), or to override it, "
            "e.g. 'EPSG:2263'. Unset and no .prj: the coordinates are taken as already in target_crs."
        ),
    )
    encoding: Optional[str] = Field(
        default=None,
        description="Text encoding of the shapefile's .dbf attributes. Unset: the .cpg file's encoding, else utf-8.",
    )
    nrows: Optional[int] = Field(
        default=None,
        description="Optional row limit; defaults to all rows.",
    )
    if_missing: str = Field(
        default="raise",
        description=(
            "Behavior when the file_path doesn't exist: 'raise' (default) or 'empty' (return an empty "
            "DataFrame and log a warning so downstream assets continue with empty inputs)."
        ),
    )

    group_name: Optional[str] = Field(default=None, description="Dagster asset group name.")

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
    description: Optional[str] = Field(default=None, description="Asset description.")
    owners: Optional[List[str]] = Field(default=None, description="Asset owners.")
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None, description="Extra asset tags.")
    kinds: Optional[List[str]] = Field(
        default=None,
        description="Asset kinds for the Dagster catalog. Defaults to ['python', 'spatial'].",
    )
    deps: Optional[List[str]] = Field(default=None, description="Lineage-only upstream asset keys.")

    freshness_max_lag_minutes: Optional[int] = Field(default=None, description="FreshnessPolicy max lag (min).")
    freshness_cron: Optional[str] = Field(default=None, description="FreshnessPolicy deadline cron.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Retry on transient failures.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries.")
    retry_policy_backoff: str = Field(
        default="fixed",
        description=(
            "Backoff strategy: 'fixed' (default -- same delay every retry), 'linear', or "
            "'exponential'. null/None is treated the same as 'fixed'."
        ),
    )

    backfill_policy: Optional[Literal["single_run", "multi_run"]] = Field(
        default=None,
        description=(
            "Backfill execution strategy for a partitioned asset. 'single_run' "
            "reads one file path covering the whole backfill range (file_path's "
            "{partition_key} token reflects the full range, comma-joined) rather "
            "than one read per partition. 'multi_run' launches one run per "
            "partition (optionally capped via backfill_policy_max_partitions_per_run). "
            "Leave unset for Dagster's default (one run per partition, uncapped). "
            "Ignored when partition_type is not set. 'single_run' requires a "
            "partition-range-aware IO manager (e.g. a DB-table IO manager with "
            "partition_expr set) -- a generic filesystem/default IO manager cannot "
            "persist a single_run output spanning multiple partitions and will "
            "raise a clear error at materialization time."
        ),
    )
    backfill_policy_max_partitions_per_run: Optional[int] = Field(
        default=None,
        description="For backfill_policy='multi_run' only: maximum partitions materialized per run. Leave unset for Dagster's default (1 partition per run).",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), csv=(), tags=('asset_tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Dataframe From Spatial File', editable=True)

    def build_defs(self, load_context: ComponentLoadContext) -> Definitions:
        partitions_def = _build_partitions_def(
            self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions
        ,
    cron_schedule=self.partition_cron_schedule,
    cron_fmt=self.partition_cron_fmt or "%Y-%m-%d", end_offset=self.partition_end_offset, timezone=self.partition_timezone,
)

        asset_name = self.asset_name
        file_path = self.file_path
        nrows = self.nrows
        if_missing = self.if_missing
        _read_opts = dict(
            file_format=self.file_format, geometry_column=self.geometry_column,
            geometry_format=self.geometry_format, target_crs=self.target_crs,
            source_crs=self.source_crs, encoding=self.encoding,
        )
        group_name = self.group_name
        description = self.description
        owners = self.owners or []

        _inferred_kinds = list(self.kinds or ["python", "spatial"])
        _all_tags = dict(self.asset_tags or {})
        for _kind in _inferred_kinds:
            _all_tags[f"dagster/kind/{_kind}"] = ""

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from datetime import timedelta
            from dagster import FreshnessPolicy
            _lag = timedelta(minutes=int(self.freshness_max_lag_minutes))
            _freshness_policy = (
                FreshnessPolicy.cron(deadline_cron=self.freshness_cron, lower_bound_delta=_lag)
                if self.freshness_cron
                else FreshnessPolicy.time_window(fail_window=_lag)
            )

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

        _backfill_policy = None
        if partitions_def is not None and self.backfill_policy == "single_run":
            from dagster import BackfillPolicy
            _backfill_policy = BackfillPolicy.single_run()
        elif partitions_def is not None and self.backfill_policy == "multi_run":
            from dagster import BackfillPolicy
            _backfill_policy = BackfillPolicy.multi_run(
                max_partitions_per_run=self.backfill_policy_max_partitions_per_run or 1
            )

        @asset(partitions_def=partitions_def,
            key=AssetKey.from_user_string(asset_name),
            group_name=group_name,
            description=description,
            owners=owners,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            retry_policy=_retry_policy,
            backfill_policy=_backfill_policy,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])],
        )
        def _spatial_file_asset(context: AssetExecutionContext):
            resolved_path = os.path.expandvars(_substitute_partition(file_path, _partition_vars(context)))
            if not os.path.exists(resolved_path):
                if if_missing == "empty":
                    import pandas as pd
                    context.log.warning(
                        f"spatial file not found: {resolved_path} — returning "
                        "empty DataFrame (if_missing='empty'). Downstream "
                        "assets will materialize with no rows."
                    )
                    return pd.DataFrame()
                raise FileNotFoundError(f"spatial file not found: {resolved_path}")

            df, source_crs = _read_spatial_file(resolved_path, nrows=nrows, **_read_opts)

            context.add_output_metadata({
                "spatial_file_path": MetadataValue.text(resolved_path),
                "source_crs": MetadataValue.text(source_crs or "(none; taken as target_crs)"),
                "file_size_bytes": MetadataValue.int(os.path.getsize(resolved_path)),
                "dagster/row_count": MetadataValue.int(len(df)),
                "dagster/column_schema": MetadataValue.table_schema(
                    dg.TableSchema(columns=[
                        dg.TableColumn(name=str(c), type=str(df.dtypes[c]))
                        for c in df.columns
                    ])
                ),
            })
            return df

        return Definitions(assets=[_spatial_file_asset])


def _read_spatial_file(path, *, nrows, file_format, geometry_column, geometry_format, target_crs, source_crs, encoding):
    """Read a shapefile or GeoJSON file. Returns (DataFrame, the CRS the coordinates were read in or None)."""
    import json

    import pandas as pd
    from shapely.geometry import mapping, shape

    fmt = file_format
    if fmt == "auto":
        ext = os.path.splitext(path)[1].lower()
        if ext in (".shp", ".zip", ".dbf", ".shx"):
            fmt = "shapefile"
        elif ext in (".geojson", ".json"):
            fmt = "geojson"
        else:
            raise ValueError(f"Cannot tell the format of {path!r} from its extension; set file_format.")

    if fmt == "shapefile" and path.lower().endswith(".zip"):
        import tempfile
        import zipfile

        with tempfile.TemporaryDirectory() as tmp, zipfile.ZipFile(path) as zf:
            zf.extractall(tmp)
            shps = sorted(
                os.path.join(root, name) for root, _, names in os.walk(tmp) for name in names
                if name.lower().endswith(".shp")
            )
            if not shps:
                raise ValueError(f"No .shp file inside {path!r}")
            return _read_spatial_file(
                shps[0], nrows=nrows, file_format="shapefile", geometry_column=geometry_column,
                geometry_format=geometry_format, target_crs=target_crs, source_crs=source_crs, encoding=encoding,
            )

    records, geoms, file_crs = [], [], None
    if fmt == "shapefile":
        import shapefile  # pyshp

        base = os.path.splitext(path)[0]
        if encoding is None and os.path.exists(base + ".cpg"):
            with open(base + ".cpg", encoding="ascii", errors="ignore") as f:
                encoding = f.read().strip() or None
        if os.path.exists(base + ".prj"):
            with open(base + ".prj", encoding="utf-8", errors="ignore") as f:
                file_crs = f.read().strip() or None
        reader = shapefile.Reader(path, encoding=encoding or "utf-8")
        try:
            for n, sr in enumerate(reader.iterShapeRecords()):
                if nrows is not None and n >= nrows:
                    break
                records.append(sr.record.as_dict())
                shp = sr.shape
                geoms.append(None if shp.shapeType == shapefile.NULL or not shp.points else shape(shp.__geo_interface__))
        finally:
            reader.close()
    else:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        name = ((data.get("crs") or {}).get("properties") or {}).get("name")
        file_crs = name or None
        if data.get("type") == "FeatureCollection":
            features = data.get("features") or []
        elif data.get("type") == "Feature":
            features = [data]
        else:  # a bare geometry
            features = [{"type": "Feature", "properties": {}, "geometry": data}]
        for n, feat in enumerate(features):
            if nrows is not None and n >= nrows:
                break
            records.append(dict(feat.get("properties") or {}))
            g = feat.get("geometry")
            geoms.append(shape(g) if g else None)

    crs_in = source_crs or file_crs
    if crs_in:
        import numpy as np
        import shapely
        from pyproj import CRS, Transformer

        src, dst = CRS.from_user_input(crs_in), CRS.from_user_input(target_crs)
        if not src.equals(dst, ignore_axis_order=True):
            tr = Transformer.from_crs(src, dst, always_xy=True)
            geoms = [None if g is None or g.is_empty else shapely.transform(g, lambda c: np.column_stack(tr.transform(c[:, 0], c[:, 1]))) for g in geoms]

    df = pd.DataFrame.from_records(records) if records else pd.DataFrame()
    if geometry_format == "wkt":
        df[geometry_column] = [None if g is None else g.wkt for g in geoms]
    else:
        df[geometry_column] = [None if g is None else json.dumps(mapping(g)) for g in geoms]
    return df, crs_in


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

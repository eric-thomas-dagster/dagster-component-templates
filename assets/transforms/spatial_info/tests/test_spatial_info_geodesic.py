"""measurement='geodesic' and WKT / GeoJSON text input (Alteryx Spatial Info measures on the ellipsoid)."""
import json

import dagster as dg
import pandas as pd
import pytest

pytest.importorskip("shapely")
pytest.importorskip("pyproj")

from .conftest import load_component_module  # noqa: E402

UP = "shapes"
# A 1 x 1 degree cell at 40N: about 9,480 km2 on the ellipsoid.
CELL = "POLYGON ((-75 40, -74 40, -74 41, -75 41, -75 40))"


@pytest.fixture
def mod():
    return load_component_module()


class _FramesIO(dg.InMemoryIOManager):
    def __init__(self, frames):
        super().__init__()
        self._frames = frames

    def load_input(self, context):
        key = context.asset_key.to_user_string()
        return self._frames[key] if key in self._frames else super().load_input(context)


def _run(mod, frame, **attrs):
    comp = mod.SpatialInfoComponent(asset_name="info", upstream_asset_key=UP, **attrs)
    result = dg.materialize(
        [comp.build_defs(None).assets[0], dg.SourceAsset(UP)],
        resources={"io_manager": _FramesIO({UP: frame})},
    )
    assert result.success
    return result.output_for_node("info")


def _expected_km2():
    from pyproj import Geod
    from shapely import wkt

    return abs(Geod(ellps="WGS84").geometry_area_perimeter(wkt.loads(CELL))[0]) / 1e6


def test_geodesic_area_matches_the_ellipsoid(mod):
    out = _run(mod, pd.DataFrame({"geometry": [CELL]}), measurement="geodesic", area_unit="sq_km",
               metrics=["area", "length"])
    assert out["area_sq_km"].iloc[0] == pytest.approx(_expected_km2(), rel=1e-9)
    assert 9000 < out["area_sq_km"].iloc[0] < 10000
    assert out["AreaSqKm"].iloc[0] == out["area_sq_km"].iloc[0]
    assert out["length_meters"].iloc[0] > 390_000  # perimeter: ~2 x 111 km + 2 x 85 km


def test_default_projected_area_is_web_mercator_and_inflated(mod):
    out = _run(mod, pd.DataFrame({"geometry": [CELL]}), area_unit="sq_km", metrics=["area"])
    ratio = out["area_sq_km"].iloc[0] / _expected_km2()
    assert 1.6 < ratio < 1.8


def test_geojson_text_input_and_other_metrics(mod):
    from shapely import wkt
    from shapely.geometry import mapping

    gj = json.dumps(mapping(wkt.loads(CELL)))
    out = _run(mod, pd.DataFrame({"geometry": [gj, None]}), measurement="geodesic", area_unit="sq_km")
    assert out["area_sq_km"].iloc[0] == pytest.approx(_expected_km2(), rel=1e-9)
    assert pd.isna(out["area_sq_km"].iloc[1])
    assert out["geom_type"].iloc[0] == "Polygon" and pd.isna(out["geom_type"].iloc[1])
    assert out["centroid_x"].iloc[0] == pytest.approx(-74.5)
    assert out["minx"].iloc[0] == -75 and out["maxy"].iloc[0] == 41

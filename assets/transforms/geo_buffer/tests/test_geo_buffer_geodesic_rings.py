"""geodesic buffers, WKT / GeoJSON text input, several radii and rings (Alteryx Trade Area)."""
import json

import dagster as dg
import pandas as pd
import pytest

pytest.importorskip("shapely")
pytest.importorskip("pyproj")

from .conftest import load_component_module  # noqa: E402

UP = "stores"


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
    comp = mod.GeoBufferComponent(asset_name="buf", upstream_asset_key=UP, **attrs)
    result = dg.materialize(
        [comp.build_defs(None).assets[0], dg.SourceAsset(UP)],
        resources={"io_manager": _FramesIO({UP: frame})},
    )
    assert result.success
    return result.output_for_node("buf")


def _area_km2(text):
    from pyproj import Geod
    from shapely import wkt

    return abs(Geod(ellps="WGS84").geometry_area_perimeter(wkt.loads(text))[0]) / 1e6


def _radius_km(text, lon, lat):
    """Geodesic distance from the centre to the first vertex of the buffer."""
    from pyproj import Geod
    from shapely import wkt

    x, y = wkt.loads(text).exterior.coords[0]
    return Geod(ellps="WGS84").inv(lon, lat, x, y)[2] / 1000


def test_geodesic_buffer_has_the_true_radius(mod):
    out = _run(mod, pd.DataFrame({"id": [1], "geometry": ["POINT (-74 40)"]}),
               distance=10, units="km", measurement="geodesic")
    text = out["geometry"].iloc[0]
    assert isinstance(text, str) and text.startswith("POLYGON")  # WKT in, WKT out
    assert _radius_km(text, -74, 40) == pytest.approx(10, rel=1e-6)
    assert _area_km2(text) == pytest.approx(3.14159 * 100, rel=0.01)


def test_default_projected_buffer_shrinks_on_the_ground(mod):
    out = _run(mod, pd.DataFrame({"geometry": ["POINT (-74 40)"]}), distance=10, units="km")
    assert _radius_km(out["geometry"].iloc[0], -74, 40) == pytest.approx(10 * 0.766, rel=0.01)


def test_several_radii_one_row_each_and_rings(mod):
    frame = pd.DataFrame({"id": [1, 2], "geometry": ["POINT (-74 40)", "POINT (-80 35)"]})
    out = _run(mod, frame, distances=[2, 1], units="miles", measurement="geodesic", rings=True)
    assert out["id"].tolist() == [1, 1, 2, 2]
    assert out["buffer_distance"].tolist() == [1.0, 2.0, 1.0, 2.0]
    inner, ring = out["geometry"].iloc[0], out["geometry"].iloc[1]
    mi2 = 2.589988110336
    assert _area_km2(inner) == pytest.approx(3.14159 * 1 * mi2, rel=0.01)
    assert _area_km2(ring) == pytest.approx(3.14159 * (4 - 1) * mi2, rel=0.01)
    from shapely import wkt
    assert wkt.loads(ring).intersection(wkt.loads(inner)).area < 1e-12


def test_geojson_input_is_written_back_as_geojson(mod):
    frame = pd.DataFrame({"geometry": [json.dumps({"type": "Point", "coordinates": [-74, 40]})]})
    out = _run(mod, frame, distances=[1, 2], units="km", measurement="geodesic")
    assert [json.loads(g)["type"] for g in out["geometry"]] == ["Polygon", "Polygon"]
    assert out["buffer_distance"].tolist() == [1.0, 2.0]


def test_rings_need_several_radii(mod):
    with pytest.raises(ValueError, match="rings"):
        mod.GeoBufferComponent(asset_name="b", upstream_asset_key=UP, distance=1, rings=True).build_defs(None)

"""FindNearestComponent (Alteryx Find Nearest): N nearest universe objects with rank, distance, direction."""
import dagster as dg
import pandas as pd
import pytest

pytest.importorskip("shapely")
pytest.importorskip("pyproj")

from .conftest import load_component_module  # noqa: E402

T = "customers"
U = "stores"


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


def _run(mod, targets, universe, **attrs):
    comp = mod.FindNearestComponent(asset_name="nearest", upstream_asset_key=T, universe_asset_key=U, **attrs)
    result = dg.materialize(
        [comp.build_defs(None).assets[0], dg.SourceAsset(T), dg.SourceAsset(U)],
        resources={"io_manager": _FramesIO({T: targets, U: universe})},
    )
    assert result.success
    return result.output_for_node("nearest")


def _targets():
    return pd.DataFrame({"cid": ["c1", "c2"], "latitude": [40.0, 0.0], "longitude": [-74.0, 0.0]})


def _universe():
    # north of c1 by 0.1 deg, east of c1 by 0.2 deg, far away
    return pd.DataFrame({
        "store": ["north", "east", "far"],
        "latitude": [40.1, 40.0, 10.0],
        "longitude": [-74.0, -73.8, 10.0],
    })


def _geod_miles(lon1, lat1, lon2, lat2):
    from pyproj import Geod

    return Geod(ellps="WGS84").inv(lon1, lat1, lon2, lat2)[2] / 1609.344


def test_two_nearest_with_rank_distance_direction(mod):
    out = _run(mod, _targets().iloc[:1], _universe(), num_nearest=2)
    assert out["store"].tolist() == ["north", "east"]
    assert out["rank"].tolist() == [1, 2]
    assert out["distance"].iloc[0] == pytest.approx(_geod_miles(-74, 40, -74, 40.1))
    assert out["direction"].tolist() == ["N", "E"]


def test_max_distance_units_degrees_and_keep_unmatched(mod):
    out = _run(mod, _targets(), _universe(), num_nearest=3, max_distance=30, distance_units="km",
               direction_format="degrees", keep_unmatched=True)
    assert out["cid"].tolist() == ["c1", "c1", "c2"]
    assert out["store"].tolist()[:2] == ["north", "east"] and pd.isna(out["store"].iloc[2])
    assert out["distance"].iloc[0] == pytest.approx(_geod_miles(-74, 40, -74, 40.1) * 1.609344)
    assert out["direction"].iloc[0] == pytest.approx(0.0, abs=1e-6)
    assert 89 < out["direction"].iloc[1] < 91
    assert pd.isna(out["rank"].iloc[2]) and pd.isna(out["distance"].iloc[2])


def test_clashing_columns_get_the_universe_prefix(mod):
    out = _run(mod, _targets().iloc[:1], _universe())
    assert {"latitude", "universe_latitude", "universe_longitude", "store"} <= set(out.columns)
    assert out["universe_latitude"].iloc[0] == 40.1


def test_geometry_columns_polygons_and_ignore_zero(mod):
    targets = pd.DataFrame({"tid": [1], "geometry": ["POINT (0 0)"]})
    universe = pd.DataFrame({
        "uid": ["same", "square"],
        "wkt": ["POINT (0 0)", "POLYGON ((1 -1, 2 -1, 2 1, 1 1, 1 -1))"],
    })
    out = _run(mod, targets, universe, target_geometry_column="geometry", universe_geometry_column="wkt",
               num_nearest=5, ignore_zero_distance=True, distance_units="m")
    assert out["uid"].tolist() == ["square"]
    # nearest point of the square is (1, 0): one degree of longitude at the equator
    assert out["distance"].iloc[0] == pytest.approx(111_319.49, rel=1e-4)
    assert out["direction"].iloc[0] == "E"

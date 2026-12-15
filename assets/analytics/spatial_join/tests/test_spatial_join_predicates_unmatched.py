"""predicate, any geometry types, unmatched_asset_name and right_prefix (Alteryx Spatial Match)."""
import dagster as dg
import pandas as pd
import pytest

pytest.importorskip("shapely")

from .conftest import load_component_module  # noqa: E402

LEFT = "targets"
RIGHT = "universe"
WEST = "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))"
EAST = "POLYGON ((20 0, 30 0, 30 10, 20 10, 20 0))"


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


def _regions():
    return pd.DataFrame({"name": ["west", "east"], "geometry": [WEST, EAST]})


def _defs(mod, **attrs):
    kwargs = dict(asset_name="matched", upstream_asset_key=LEFT, regions_asset_key=RIGHT)
    kwargs.update(attrs)
    return mod.SpatialJoinComponent(**kwargs).build_defs(None)


def _run(mod, left, right=None, **attrs):
    defs = _defs(mod, **attrs)
    result = dg.materialize(
        [*defs.assets, dg.SourceAsset(LEFT), dg.SourceAsset(RIGHT)],
        resources={"io_manager": _FramesIO({LEFT: left, RIGHT: _regions() if right is None else right})},
    )
    assert result.success
    return result


def test_lines_intersect_polygons_with_prefix_and_unmatched(mod):
    left = pd.DataFrame({
        "lid": ["crosses_both", "inside_west", "nowhere"],
        "name": ["a", "b", "c"],
        "geometry": [
            "LINESTRING (5 5, 25 5)",
            "LINESTRING (1 1, 2 2)",
            "LINESTRING (50 50, 60 60)",
        ],
    })
    result = _run(mod, left, points_geometry_column="geometry", predicate="intersects", how="inner",
                  unmatched_asset_name="unmatched", right_prefix="Universe_")
    out = result.output_for_node("matched", "result")
    assert out["lid"].tolist() == ["crosses_both", "crosses_both", "inside_west"]
    assert out["name"].tolist() == ["a", "a", "b"]  # left column kept
    assert out["Universe_name"].tolist() == ["west", "east", "west"]  # clash prefixed
    unmatched = result.output_for_node("matched", "unmatched")
    assert unmatched["lid"].tolist() == ["nowhere"]
    assert list(unmatched.columns) == ["lid", "name", "geometry"]


def test_two_assets_are_defined(mod):
    keys = {k.to_user_string() for k in _defs(mod, unmatched_asset_name="no_region").assets[0].keys}
    assert keys == {"matched", "no_region"}


def test_contains_polygon_left_point_right(mod):
    left = pd.DataFrame({"zone": ["z"], "shape": [WEST]})
    right = pd.DataFrame({"store": ["s1", "s2"], "wkt": ["POINT (1 1)", "POINT (25 5)"]})
    out = _run(mod, left, right, points_geometry_column="shape", geometry_column="wkt",
               predicate="contains").output_for_node("matched")
    assert out["store"].tolist() == ["s1"]


def test_within_points_left_join_keeps_unmatched_with_nulls(mod):
    left = pd.DataFrame({"pid": [1, 2], "latitude": [5.0, 50.0], "longitude": [5.0, 50.0]})
    out = _run(mod, left, right_prefix="R_").output_for_node("matched")
    assert out["pid"].tolist() == [1, 2]
    assert out["name"].iloc[0] == "west" and pd.isna(out["name"].iloc[1])
    assert out["Universe_name"].iloc[0] == "west" and pd.isna(out["Universe_name"].iloc[1])


def test_default_suffix_without_prefix(mod):
    left = pd.DataFrame({"name": ["p"], "geometry": ["POINT (5 5)"]})
    out = _run(mod, left, points_geometry_column="geometry", predicate="intersects").output_for_node("matched")
    assert out["name"].tolist() == ["p"]
    assert out["name_right"].tolist() == ["west"]

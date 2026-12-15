"""Two-field operations (intersection / difference / symmetric_difference / union) and dissolve
(Alteryx Spatial Process Intersect, Cut and Combine)."""
import dagster as dg
import pandas as pd
import pytest

pytest.importorskip("shapely")

from .conftest import load_component_module  # noqa: E402

UP = "shapes"
A = "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))"
B = "POLYGON ((1 0, 3 0, 3 2, 1 2, 1 0))"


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
    comp = mod.SpatialProcessComponent(asset_name="out", upstream_asset_key=UP, **attrs)
    result = dg.materialize(
        [comp.build_defs(None).assets[0], dg.SourceAsset(UP)],
        resources={"io_manager": _FramesIO({UP: frame})},
    )
    assert result.success
    return result.output_for_node("out")


@pytest.mark.parametrize("method,area", [
    ("intersection", 2.0), ("difference", 2.0), ("symmetric_difference", 4.0), ("union", 6.0),
])
def test_two_field_methods(mod, method, area):
    frame = pd.DataFrame({"a": [A], "b": [B]})
    out = _run(mod, frame, method=method, geometry_column="a", second_geometry_column="b", output_column="r")
    assert out["r"].iloc[0].area == pytest.approx(area)
    assert out["a"].iloc[0] == A  # inputs untouched when output_column is set


def test_difference_is_first_minus_second(mod):
    out = _run(mod, pd.DataFrame({"a": [A], "b": [B]}), method="difference",
               geometry_column="a", second_geometry_column="b")
    assert out["a"].iloc[0].bounds == (0.0, 0.0, 1.0, 2.0)


def test_missing_side(mod):
    frame = pd.DataFrame({"a": [A, None], "b": [None, B]})
    union = _run(mod, frame, method="union", geometry_column="a", second_geometry_column="b", output_column="r")
    assert [g.area for g in union["r"]] == [4.0, 4.0]
    inter = _run(mod, frame, method="intersection", geometry_column="a", second_geometry_column="b", output_column="r")
    assert inter["r"].isna().all()


def test_two_field_needs_second_column(mod):
    with pytest.raises(ValueError, match="second_geometry_column"):
        mod.SpatialProcessComponent(asset_name="o", upstream_asset_key=UP, method="intersection").build_defs(None)


def test_dissolve_all_rows(mod):
    out = _run(mod, pd.DataFrame({"geometry": [A, B]}), method="dissolve")
    assert len(out) == 1
    assert out["geometry"].iloc[0].area == pytest.approx(6.0)


def test_dissolve_grouped(mod):
    c = "POLYGON ((10 10, 11 10, 11 11, 10 11, 10 10))"
    frame = pd.DataFrame({"region": ["w", "w", "e"], "geometry": [A, B, c], "other": [1, 2, 3]})
    out = _run(mod, frame, method="dissolve", group_by=["region"])
    assert out["region"].tolist() == ["w", "e"]
    assert list(out.columns) == ["region", "geometry"]
    assert [round(g.area, 6) for g in out["geometry"]] == [6.0, 1.0]

"""geometry_format and null_invalid (Alteryx Create Points: GeoJSON Centroid, Null object for missing coordinates)."""
import json

import dagster as dg
import pandas as pd
import pytest

pytest.importorskip("shapely")

from .conftest import load_component_module  # noqa: E402

UP = "stores_raw"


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
    comp = mod.CreatePointsComponent(asset_name="pts", upstream_asset_key=UP, **attrs)
    result = dg.materialize(
        [comp.build_defs(None).assets[0], dg.SourceAsset(UP)],
        resources={"io_manager": _FramesIO({UP: frame})},
    )
    assert result.success
    return result.output_for_node("pts")


def _frame():
    return pd.DataFrame({"id": [1, 2, 3], "lat": [40.75, None, "x"], "lng": [-73.98, -73.9, -73.8]})


def test_default_is_wkt_and_drops_rows_without_coordinates(mod):
    out = _run(mod, _frame())
    assert list(out["id"]) == [1]
    assert out["geometry"].iloc[0] == "POINT (-73.98 40.75)"


def test_geojson_output(mod):
    out = _run(mod, _frame(), geometry_format="geojson")
    assert json.loads(out["geometry"].iloc[0]) == {"type": "Point", "coordinates": [-73.98, 40.75]}


def test_null_invalid_keeps_rows_with_a_null_geometry(mod):
    out = _run(mod, _frame(), null_invalid=True, geometry_format="geojson")
    assert list(out["id"]) == [1, 2, 3]
    assert out["geometry"].iloc[0] is not None
    assert pd.isna(out["geometry"].iloc[1]) and pd.isna(out["geometry"].iloc[2])

"""sum_all_null and the spatial aggregations (Combine / Convex Hull / Bounding Rectangle)."""
import json

import dagster as dg
import numpy as np
import pandas as pd
import pytest

from .conftest import load_component_module

shapely = pytest.importorskip("shapely")


@pytest.fixture
def mod():
    return load_component_module()


def _run(mod, df, **kw):
    @dg.asset(name="upstream")
    def _up():
        return df

    defs = mod.SummarizeComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets])
    assert result.success
    return result.asset_value("out")


def _df():
    return pd.DataFrame({"g": ["a", "a", "b"], "v": [1.0, 2.0, np.nan]})


def test_sum_all_null_default_zero(mod):
    out = _run(mod, _df(), group_by=["g"], aggregations={"v": "sum"}).set_index("g")
    assert out.loc["b", "v"] == 0


def test_sum_all_null_null(mod):
    out = _run(mod, _df(), group_by=["g"], aggregations={"v": "sum"}, sum_all_null="null").set_index("g")
    assert out.loc["a", "v"] == 3 and pd.isna(out.loc["b", "v"])
    out = _run(mod, _df()[_df()["g"] == "b"], group_by=[], aggregations={"v": "sum"}, sum_all_null="null")
    assert pd.isna(out.loc[0, "v"])


def test_sum_all_null_with_numeric_strings(mod):
    df = pd.DataFrame({"g": ["a", "a", "b"], "v": pd.Series(["1", "2", None], dtype="str")})
    out = _run(mod, df, group_by=["g"], aggregations={"v": "sum"}, sum_all_null="null").set_index("g")
    assert out.loc["a", "v"] == 3 and pd.isna(out.loc["b", "v"])


def _pts():
    return pd.DataFrame({
        "g": ["a"] * 4,
        "geom": ["POINT (0 0)", "POINT (2 0)", "POINT (0 1)", None],
    })


def test_spatial_wkt_in_wkt_out(mod):
    out = _run(mod, _pts(), group_by=["g"], aggregations={
        "hull": {"col": "geom", "agg": "SpatialObjConvexHull"},
        "box": {"col": "geom", "agg": "SpatialObjBoundingRect"},
        "all": {"col": "geom", "agg": "SpatialObjCombine"},
    })
    row = out.iloc[0]
    from shapely import wkt
    assert isinstance(row["hull"], str) and wkt.loads(row["hull"]).area == pytest.approx(1.0)
    assert wkt.loads(row["box"]).area == pytest.approx(2.0)
    assert wkt.loads(row["all"]).geom_type == "MultiPoint"


def test_spatial_geojson_in_geojson_out(mod):
    df = pd.DataFrame({"g": ["a", "a"], "geom": [
        json.dumps({"type": "Point", "coordinates": [0, 0]}),
        json.dumps({"type": "Point", "coordinates": [3, 2]}),
    ]})
    out = _run(mod, df, group_by=["g"], aggregations={"box": {"col": "geom", "agg": "bounding_rectangle"}})
    g = json.loads(out.iloc[0]["box"])
    assert g["type"] == "Polygon"
    from shapely.geometry import shape
    assert shape(g).area == pytest.approx(6.0)

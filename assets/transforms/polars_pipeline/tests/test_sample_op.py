"""The `sample` op on polars_pipeline: same rows as pandas_pipeline for the same seed, original order kept."""
import random

import pytest

from .conftest import load_component_module

pl = pytest.importorskip("polars")

import dagster as dg


@pytest.fixture()
def mod():
    return load_component_module()


DF = pl.DataFrame({"id": list(range(20)), "v": [i * 10 for i in range(20)]})


def _run(mod, op):
    @dg.asset
    def src():
        return DF

    comp = mod.PolarsPipelineComponent(asset_name="out_asset", upstream_asset_key="src", operations=[op])
    defs = dg.Definitions.merge(dg.Definitions(assets=[src]), comp.build_defs(None))
    out = dg.materialize([src, defs.get_assets_def(dg.AssetKey("out_asset"))],
                         resources={"io_manager": dg.InMemoryIOManager()}).output_for_node("out_asset")
    return out.collect() if hasattr(out, "collect") else out


def test_random_n_with_seed_matches_python_random(mod):
    out = _run(mod, {"op": "sample", "n": 5, "seed": 7})
    expected = sorted(random.Random(7).sample(range(20), 5))
    assert out["id"].to_list() == expected
    assert out["v"].to_list() == [i * 10 for i in expected]


def test_fraction_and_first_rows(mod):
    assert _run(mod, {"op": "sample", "fraction": 0.25, "seed": 1}).height == 5
    assert _run(mod, {"op": "sample", "fraction": 0.5, "random": False})["id"].to_list() == list(range(10))
    assert _run(mod, {"op": "sample", "n": 3, "random": False})["id"].to_list() == [0, 1, 2]


def test_n_larger_than_rows_keeps_all(mod):
    assert _run(mod, {"op": "sample", "n": 500}).height == 20


def test_missing_n_and_fraction_fails_at_load(mod):
    with pytest.raises(Exception):
        mod.PolarsPipelineComponent(asset_name="x", upstream_asset_key="src",
                                    operations=[{"op": "sample"}]).build_defs(None)


@pytest.mark.parametrize("op", [{"op": "sample", "n": 2, "fraction": 0.5}, {"op": "sample", "fraction": 1.5}])
def test_bad_settings_fail_clearly(mod, op):
    with pytest.raises(Exception, match="sample op"):
        _run(mod, op)

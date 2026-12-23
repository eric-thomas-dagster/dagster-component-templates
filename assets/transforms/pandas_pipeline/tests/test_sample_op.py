"""The `sample` op: N rows or a fraction of rows, random (seedable) or the first rows; original order kept."""
import random

import dagster as dg
import pandas as pd
import pytest


def _run(mod, df, op):
    @dg.asset
    def src():
        return df

    comp = mod.PandasPipelineComponent(asset_name="out_asset", upstream_asset_key="src", operations=[op])
    defs = dg.Definitions.merge(dg.Definitions(assets=[src]), comp.build_defs(None))
    return dg.materialize([src, defs.get_assets_def(dg.AssetKey("out_asset"))]).output_for_node("out_asset")


DF = pd.DataFrame({"id": list(range(20)), "v": [i * 10 for i in range(20)]})


def test_random_n_with_seed_is_reproducible_and_ordered(mod):
    out = _run(mod, DF, {"op": "sample", "n": 5, "seed": 7})
    expected = sorted(random.Random(7).sample(range(20), 5))
    assert out["id"].tolist() == expected
    assert out["v"].tolist() == [i * 10 for i in expected]


def test_fraction_random_count(mod):
    out = _run(mod, DF, {"op": "sample", "fraction": 0.25, "seed": 1})
    assert len(out) == 5
    assert out["id"].is_monotonic_increasing


def test_not_random_takes_first_rows(mod):
    assert _run(mod, DF, {"op": "sample", "fraction": 0.5, "random": False})["id"].tolist() == list(range(10))
    assert _run(mod, DF, {"op": "sample", "n": 3, "random": False})["id"].tolist() == [0, 1, 2]


def test_n_larger_than_rows_keeps_all(mod):
    assert len(_run(mod, DF, {"op": "sample", "n": 500})) == 20


@pytest.mark.parametrize("op", [
    {"op": "sample"},
    {"op": "sample", "n": 2, "fraction": 0.5},
    {"op": "sample", "fraction": 1.5},
    {"op": "sample", "n": -1},
])
def test_bad_settings_fail_clearly(mod, op):
    with pytest.raises(Exception, match="sample op"):
        _run(mod, DF, op)

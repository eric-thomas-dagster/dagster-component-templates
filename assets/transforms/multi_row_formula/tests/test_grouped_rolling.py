"""Grouped rolling operations used to come out all NaN (index misalignment)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


def _run(mod, df, **kw):
    @dg.asset(name="upstream")
    def _up():
        return df

    defs = mod.MultiRowFormulaComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets])
    assert result.success
    return result.asset_value("out")


def test_grouped_rolling_sum(mod):
    df = pd.DataFrame({"g": ["a", "b", "a", "b", "a"], "v": [1, 10, 2, 20, 3]})
    out = _run(mod, df, group_by=["g"], operations=[
        {"column": "v", "output_column": "rs", "operation": "rolling_sum", "window": 2},
        {"column": "v", "output_column": "rm", "operation": "rolling_mean", "window": 2},
    ])
    assert out["rs"].tolist() == [1, 10, 3, 30, 5]
    assert out["rm"].tolist() == [1, 10, 1.5, 15, 2.5]


def test_ungrouped_rolling_unchanged(mod):
    df = pd.DataFrame({"v": [1, 2, 3]})
    out = _run(mod, df, operations=[{"column": "v", "output_column": "rs", "operation": "rolling_sum", "window": 2}])
    assert out["rs"].tolist() == [1, 3, 5]

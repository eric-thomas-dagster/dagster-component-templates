"""A str-dtype (pandas 3) value column is coerced to numbers before a running sum."""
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

    defs = mod.RunningTotalComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets])
    assert result.success
    return result.asset_value("out")


@pytest.mark.parametrize("dtype", ["object", "str"])
def test_text_value_column_is_summed_numerically(mod, dtype):
    df = pd.DataFrame({"v": pd.Series(["1", "2", "3"], dtype=dtype)})
    out = _run(mod, df, value_column="v")
    assert [float(x) for x in out.iloc[:, -1].tolist()] == [1, 3, 6]

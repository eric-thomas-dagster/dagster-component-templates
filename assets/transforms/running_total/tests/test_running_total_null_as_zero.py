"""null_as_zero (Alteryx Running Total treats Null as 0)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


def _run(cls, df, ok=True, **kw):
    @dg.asset(name="upstream")
    def _up():
        return df

    defs = cls(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets], raise_on_error=False)
    assert result.success is ok
    return result.asset_value("out") if ok else result


def test_null_as_zero(mod):
    df = pd.DataFrame({"v": [1.0, None, 2.0]})
    default = _run(mod.RunningTotalComponent, df, value_column="v", output_column="rt")
    assert pd.isna(default["rt"].iloc[1])
    out = _run(mod.RunningTotalComponent, df, value_column="v", output_column="rt", null_as_zero=True)
    assert out["rt"].tolist() == [1, 1, 3]

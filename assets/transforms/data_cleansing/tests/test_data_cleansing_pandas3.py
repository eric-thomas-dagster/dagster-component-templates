"""With no `columns` given, str-dtype (pandas 3) columns are cleansed like object columns."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


@pytest.mark.parametrize("dtype", ["object", "str"])
def test_default_columns_include_text_columns(mod, dtype):
    df = pd.DataFrame({"s": pd.Series(["  Ab ", "c "], dtype=dtype), "n": [1, 2]})

    @dg.asset(name="upstream")
    def _up():
        return df

    defs = mod.DataCleansingComponent(
        asset_name="out", upstream_asset_key="upstream", trim_whitespace=True, normalize_case="lower",
    ).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets])
    assert result.success
    out = result.asset_value("out")
    assert out["s"].tolist() == ["ab", "c"]
    assert out["n"].tolist() == [1, 2]

"""strip_whitespace must work on the pandas 3 str dtype, not only object columns."""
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

    cls = mod.TextToColumns
    defs = cls(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets])
    assert result.success
    return result.asset_value("out")


@pytest.mark.parametrize("dtype", ["object", "str"])
def test_strip_whitespace_on_text_columns(mod, dtype):
    df = pd.DataFrame({"f": pd.Series(["a , b", " c,d "], dtype=dtype)})
    out = _run(mod, df, column="f", separator=",")
    assert out["f_0"].tolist() == ["a", "c"]
    assert out["f_1"].tolist() == ["b", "d"]


def test_null_source_value_is_not_stringified(mod):
    df = pd.DataFrame({"f": pd.Series(["a,b", None], dtype="str")})
    out = _run(mod, df, column="f", separator=",")
    assert pd.isna(out["f_0"].iloc[1])

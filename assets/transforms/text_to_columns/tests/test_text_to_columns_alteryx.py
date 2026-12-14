"""delimiter_mode and column_naming (Alteryx Text To Columns)."""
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


def test_characters_mode_splits_on_each_character(mod):
    df = pd.DataFrame({"f": ["a,b;c", "d;;e"]})
    out = _run(mod.TextToColumns, df, column="f", separator=",;", delimiter_mode="characters", column_naming="one_based")
    assert out["f1"].tolist() == ["a", "d"]
    assert out["f2"].tolist() == ["b", ""]
    assert out["f3"].tolist() == ["c", "e"]


def test_literal_mode_does_not_treat_separator_as_regex(mod):
    df = pd.DataFrame({"f": ["a.b", "c.d"]})
    out = _run(mod.TextToColumns, df, column="f", separator=".", delimiter_mode="literal")
    assert out["f_0"].tolist() == ["a", "c"]
    df2 = pd.DataFrame({"f": ["a||b"]})
    out2 = _run(mod.TextToColumns, df2, column="f", separator="||", delimiter_mode="literal")
    assert out2["f_0"].tolist() == ["a"] and out2["f_1"].tolist() == ["b"]

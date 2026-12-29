"""dropna_groups (keep Null group keys) and column_order (Alteryx Cross Tab)."""
import dagster as dg
import numpy as np
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


def _run(cls, df, **kw):
    @dg.asset(name="upstream")
    def _up():
        return df

    defs = cls(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets])
    return result.asset_value("out")


def _df():
    return pd.DataFrame({
        "k": ["x", None, "x", "y", None],
        "p": ["a10", "a9", "B", "a", "a9"],
        "v": [1, 2, 3, 4, 5],
    })


def test_default_drops_null_groups_and_sorts_code_point(mod):
    out = _run(mod.CrossTabComponent, _df(), index_column="k", pivot_column="p", value_column="v")
    assert list(out["k"]) == ["x", "y"]
    assert list(out.columns) == ["k", "B", "a", "a10"]


def test_keep_null_groups(mod):
    out = _run(mod.CrossTabComponent, _df(), index_column="k", pivot_column="p", value_column="v",
               dropna_groups=False, fill_value=None)
    assert pd.isna(out["k"].iloc[0]) and list(out["k"].iloc[1:]) == ["x", "y"]
    assert out["a9"].iloc[0] == 7
    assert list(out.columns) == ["k", "B", "a", "a10", "a9"]


def test_keep_null_numeric_group_keys(mod):
    df = pd.DataFrame({"k": [2.0, np.nan, 1.0], "p": ["P", "P", "Q"], "v": [1, 2, 3]})
    out = _run(mod.CrossTabComponent, df, index_column="k", pivot_column="p", value_column="v",
               dropna_groups=False)
    assert out["k"].dtype == "float64"
    assert pd.isna(out["k"].iloc[0]) and list(out["k"].iloc[1:]) == [1.0, 2.0]


def test_dictionary_and_input_order(mod):
    out = _run(mod.CrossTabComponent, _df(), index_column="k", pivot_column="p", value_column="v",
               column_order="dictionary")
    assert list(out.columns) == ["k", "a", "a10", "B"]  # a9 only occurs in the dropped Null group
    out = _run(mod.CrossTabComponent, _df(), index_column="k", pivot_column="p", value_column="v",
               column_order="input")
    assert list(out.columns) == ["k", "a10", "B", "a"]


def test_dictionary_order_multiple_value_columns(mod):
    df = _df().assign(w=lambda d: d["v"] * 10)
    out = _run(mod.CrossTabComponent, df, index_column="k", pivot_column="p", value_column=["v", "w"],
               column_order="dictionary", dropna_groups=False)
    assert list(out.columns) == ["k", "v_a", "v_a9", "v_a10", "v_B", "w_a", "w_a9", "w_a10", "w_B"]


def test_null_header_keeps_the_rows(mod, capfd):
    df = pd.DataFrame({"k": ["x", "x", "y"], "p": ["a", None, None], "v": [1, 2, 3]})
    kw = dict(index_column="k", pivot_column="p", value_column="v", fill_value=None)
    out = _run(mod.CrossTabComponent, df, null_header="Null", **kw)
    assert out.set_index("k")["Null"].tolist() == [2, 3]
    capfd.readouterr()
    out = _run(mod.CrossTabComponent, df, **kw)
    assert list(out.columns) == ["k", "a"] and "2 row(s) with a Null 'p'" in capfd.readouterr().err

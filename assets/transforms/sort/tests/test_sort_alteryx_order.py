"""stable (default) and dictionary_order sorts (Alteryx Sort)."""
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


def test_stable_single_key_keeps_input_order_for_ties(mod):
    df = pd.DataFrame({"k": [1, 0] * 50, "i": range(100)})
    out = _run(mod.SortComponent, df, by=["k"])
    for k in (0, 1):
        ids = out[out["k"] == k]["i"].tolist()
        assert ids == sorted(ids)


def test_dictionary_order_is_case_blind_and_numeric(mod):
    df = pd.DataFrame({"name": ["item10", "Item2", "apple", "Banana", None, "item1"]})
    out = _run(mod.SortComponent, df, by=["name"], dictionary_order=True)
    assert out["name"].tolist()[:5] == ["apple", "Banana", "item1", "Item2", "item10"]
    assert pd.isna(out["name"].iloc[-1])
    plain = _run(mod.SortComponent, df, by=["name"])
    assert plain["name"].tolist()[0] == "Banana"


def test_dictionary_order_with_per_column_na_and_numbers(mod):
    df = pd.DataFrame({"g": ["b", "B", "a"], "v": [2, 1, 3]})
    out = _run(mod.SortComponent, df, by=["g", "v"], dictionary_order=True, na_position_per_column=["last", "last"])
    assert out["v"].tolist() == [3, 1, 2]

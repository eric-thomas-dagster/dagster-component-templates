"""'*Unknown' entry in columns: unlisted columns go at that position (Alteryx Select)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


def _run(mod, **kw):
    df = pd.DataFrame({"a": [1], "b": [2], "c": [3], "d": [4], "e": [5]})

    @dg.asset(name="upstream")
    def _up():
        return df

    defs = mod.SelectColumnsComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    return dg.materialize([_up, *defs.assets]).asset_value("out")


def test_default_keeps_only_listed(mod):
    assert list(_run(mod, columns=["d", "a"]).columns) == ["d", "a"]


def test_unknown_placeholder_position(mod):
    out = _run(mod, columns=["d", "*Unknown", "a"], drop_columns=["e"])
    assert list(out.columns) == ["d", "b", "c", "a"]


def test_unknown_placeholder_first_with_rename(mod):
    out = _run(mod, columns=["*Unknown", "a"], rename={"a": "A"})
    assert list(out.columns) == ["b", "c", "d", "e", "A"]

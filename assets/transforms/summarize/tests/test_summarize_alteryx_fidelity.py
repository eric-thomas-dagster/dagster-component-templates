"""Summarize fixes for Alteryx migration: numeric-looking text sums, whole-frame first/last,
Null groups (dropna_groups) and the concat separator."""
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

    defs = mod.SummarizeComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets])
    assert result.success
    return result.asset_value("out")


def test_sum_over_numeric_strings_adds_instead_of_concatenating(mod):
    df = pd.DataFrame({"g": ["a", "a", "b"], "amt": pd.Series(["1", "2", "5"], dtype="str")})
    out = _run(mod, df, group_by=["g"], aggregations={"amt": "sum"})
    assert out.set_index("g")["amt"].to_dict() == {"a": 3, "b": 5}


def test_max_over_real_text_stays_alphabetical(mod):
    df = pd.DataFrame({"g": ["a", "a"], "name": pd.Series(["Ann", "Zed"], dtype="str")})
    out = _run(mod, df, group_by=["g"], aggregations={"name": "max"})
    assert out["name"].tolist() == ["Zed"]


def test_whole_frame_first_and_last(mod):
    df = pd.DataFrame({"v": [None, 2, 3, None]})
    out = _run(mod, df, group_by=[], aggregations={"f": {"col": "v", "agg": "first"}, "l": {"col": "v", "agg": "last"}})
    assert out["f"].iloc[0] == 2 and out["l"].iloc[0] == 3


def test_dropna_groups_false_keeps_a_null_group(mod):
    df = pd.DataFrame({"g": ["a", None, None], "v": [1, 2, 3]})
    assert len(_run(mod, df, group_by=["g"], aggregations={"v": "sum"})) == 1
    out = _run(mod, df, group_by=["g"], aggregations={"v": "sum"}, dropna_groups=False)
    assert sorted(out["v"].tolist()) == [1, 5]


def test_concat_separator(mod):
    df = pd.DataFrame({"g": ["a", "a"], "v": ["x", "y"]})
    assert _run(mod, df, group_by=["g"], aggregations={"v": "concat"})["v"].tolist() == ["x, y"]
    assert _run(mod, df, group_by=["g"], aggregations={"v": "concat"}, concat_separator=",")["v"].tolist() == ["x,y"]

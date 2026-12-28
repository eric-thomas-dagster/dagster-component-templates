"""method='alteryx' on OversampleFieldComponent: Alteryx's Oversample Field (keep every row with
the target value, sample the others so the value is target_percent of the output)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, df, **kwargs):
    comp = mod.OversampleFieldComponent(asset_name="over", upstream_asset_key="src", **kwargs)
    asset_def = list(comp.build_defs(load_context=None).assets)[0]

    @dg.asset(name="src")
    def src():
        return df

    result = dg.materialize([src, asset_def])
    assert result.success
    return result.output_for_node("over")


def _frame():
    # 2 responders out of 10, with a text column the imblearn samplers could not handle
    return pd.DataFrame({"id": range(10), "name": list("abcdefghij"),
                         "resp": [0, 1, 0, 0, 0, 0, 1, 0, 0, 0]})


def test_fifty_percent_keeps_all_values_and_samples_others(mod):
    out = _run(mod, _frame(), target_column="resp", method="alteryx", target_value=1, random_state=7)
    assert len(out) == 4
    assert out["resp"].tolist().count(1) == 2
    assert set(out.loc[out["resp"] == 1, "id"]) == {1, 6}
    assert out["id"].is_monotonic_increasing  # input order kept
    assert list(out.columns) == ["id", "name", "resp"]
    again = _run(mod, _frame(), target_column="resp", method="alteryx", target_value=1, random_state=7)
    assert out["id"].tolist() == again["id"].tolist()  # seeded


def test_percent_and_text_value(mod):
    out = _run(mod, _frame(), target_column="resp", method="alteryx", target_value="1", target_percent=25)
    # others = round(2 * 75 / 25) = 6
    assert len(out) == 8
    assert out["resp"].tolist().count(1) == 2


def test_fewer_others_than_wanted_keeps_all(mod):
    out = _run(mod, _frame(), target_column="resp", method="alteryx", target_value=1, target_percent=10)
    assert len(out) == 10


def test_missing_value_fails(mod):
    comp = mod.OversampleFieldComponent(asset_name="over", upstream_asset_key="src", target_column="resp",
                                        method="alteryx", target_value=5)
    asset_def = list(comp.build_defs(load_context=None).assets)[0]

    @dg.asset(name="src")
    def src():
        return _frame()

    with pytest.raises(Exception, match="no rows have"):
        dg.materialize([src, asset_def])

"""concat aggregation, null fill, header merging/sanitizing (Alteryx Cross Tab)."""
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


def _df():
    return pd.DataFrame({
        "k": ["x", "x", "y", "x"],
        "region": ["New York", "new york", "East", "East"],
        "v": ["a", "b", "c", "d"],
    })


def test_concat_joins_values(mod):
    out = _run(mod.CrossTabComponent, _df(), index_column="k", pivot_column="region", value_column="v",
               agg_func="concat", fill_value=None)
    row = out.set_index("k").loc["x"]
    assert row["New York"] == "a" and row["new york"] == "b"


def test_merge_case_and_sanitize_and_null_fill(mod):
    out = _run(mod.CrossTabComponent, _df(), index_column="k", pivot_column="region", value_column="v",
               agg_func="concat", fill_value=None, merge_case_insensitive_headers=True, sanitize_headers=True,
               concat_separator="|")
    assert set(out.columns) == {"k", "New_York", "East"}
    out = out.set_index("k")
    assert out.loc["x", "New_York"] == "a|b"
    assert pd.isna(out.loc["y", "New_York"])

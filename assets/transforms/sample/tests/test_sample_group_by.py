"""group_by: sample within each group (Alteryx Sample Group By)."""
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


def test_head_per_group_keeps_input_order(mod):
    df = pd.DataFrame({"g": ["a", "b", "a", "b", "a", None], "i": range(6)})
    out = _run(mod.SampleComponent, df, method="head", sample_size=2, group_by=["g"])
    assert out["i"].tolist() == [0, 1, 2, 3, 5]
    assert list(out.columns) == ["g", "i"]


def test_random_per_group(mod):
    df = pd.DataFrame({"g": ["a"] * 5 + ["b"] * 5, "i": range(10)})
    out = _run(mod.SampleComponent, df, method="random", sample_size=2, group_by=["g"])
    assert out.groupby("g").size().to_dict() == {"a": 2, "b": 2}


def test_without_group_by_unchanged(mod):
    out = _run(mod.SampleComponent, pd.DataFrame({"i": range(5)}), method="tail", sample_size=2)
    assert out["i"].tolist() == [3, 4]

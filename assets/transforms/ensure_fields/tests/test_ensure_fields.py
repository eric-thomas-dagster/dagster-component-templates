"""Ensure Fields: missing columns added with fill / dtype, existing ones untouched, optional reorder."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


def _run(mod, df, ok=True, **kw):
    @dg.asset(name="upstream")
    def _up():
        return df

    defs = mod.EnsureFieldsComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(None)
    result = dg.materialize([_up, *defs.assets], raise_on_error=False)
    assert result.success is ok
    return result.asset_value("out") if ok else result


def _df():
    return pd.DataFrame({"b": [1, 2], "a": ["x", None]})


def test_adds_missing_keeps_existing(mod):
    out = _run(mod, _df(), fields=["a", "c", {"name": "d", "dtype": "Float64", "fill_value": 0}], fill_value=None)
    assert list(out.columns) == ["b", "a", "c", "d"]
    assert list(out["a"].iloc[:1]) == ["x"] and pd.isna(out["a"].iloc[1])
    assert out["c"].isna().all()
    assert str(out["d"].dtype) == "Float64" and list(out["d"]) == [0, 0]


def test_global_dtype_and_reorder(mod):
    out = _run(mod, _df(), fields=["c", "a"], dtype="Int64", reorder=True)
    assert list(out.columns) == ["c", "a", "b"]
    assert str(out["c"].dtype) == "Int64" and out["c"].isna().all()
    assert out["a"].dtype == _df()["a"].dtype  # existing column untouched


def test_bad_dtype_for_null_fails(mod):
    _run(mod, _df(), ok=False, fields=["c"], dtype="int64")

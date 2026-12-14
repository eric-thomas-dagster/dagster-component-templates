"""operation: expression (Alteryx Multi-Row Formula with [Row-1:Field] references)."""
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

    defs = mod.MultiRowFormulaComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets], raise_on_error=False)
    assert result.success is ok
    return result.asset_value("out") if ok else result


def test_recursive_running_total_per_group(mod):
    df = pd.DataFrame({"g": ["a", "b", "a", "b", "a"], "amt": [1, 10, 2, 20, 3]})
    out = _run(mod, df, group_by=["g"], operations=[{
        "operation": "expression", "output_column": "total",
        "expression": "[Row-1:total] + [amt]", "missing_value": 0,
    }])
    assert out["total"].tolist() == [1, 10, 3, 30, 6]


def test_lead_reference_and_missing_null(mod):
    df = pd.DataFrame({"v": [1, 2, 3]})
    out = _run(mod, df, operations=[{
        "operation": "expression", "output_column": "nxt",
        "expression": "[Row+1:v] if [Row+1:v] is not None else -1",
    }])
    assert out["nxt"].tolist() == [2, 3, -1]


def test_unknown_column_fails(mod):
    _run(mod, pd.DataFrame({"v": [1]}), ok=False, operations=[{
        "operation": "expression", "output_column": "x", "expression": "[nope] + 1"}])

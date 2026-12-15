"""Flattening a multi-row expression must not collapse spaces inside quoted string literals."""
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

    defs = mod.MultiRowFormulaComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets], raise_on_error=False)
    assert result.success
    return result.asset_value("out")


def test_flatten_expression_preserves_quoted_literals(mod):
    f = mod._flatten_expression
    assert f('"x  y" if a ==\n  "a  b" else  "z"') == '"x  y" if a == "a  b" else "z"'


def test_expression_keeps_double_space_literals(mod):
    df = pd.DataFrame({"s": ["a  b", "a b", "a  b"]})
    out = _run(mod, df, operations=[{
        "operation": "expression", "output_column": "hit",
        "expression": '"yes  sir" if [s] ==\n    "a  b" else "no"',
    }])
    assert out["hit"].tolist() == ["yes  sir", "no", "yes  sir"]


def test_column_name_with_double_space(mod):
    df = pd.DataFrame({"a  b": [1, 2, 3]})
    out = _run(mod, df, operations=[{
        "operation": "expression", "output_column": "prev",
        "expression": "[Row-1:a  b]", "missing_value": 0,
    }])
    assert out["prev"].tolist() == [0, 1, 2]

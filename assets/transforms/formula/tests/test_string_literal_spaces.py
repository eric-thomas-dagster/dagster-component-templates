"""Flattening a multi-line expression must not collapse spaces inside quoted string literals."""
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

    defs = mod.FormulaComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets], raise_on_error=False)
    assert result.success
    return result.asset_value("out")


def test_flatten_expression_preserves_quoted_literals(mod):
    f = mod._flatten_expression
    assert f('np.where(s ==\n  "a  b",  "x", "y")') == 'np.where(s == "a  b", "x", "y")'
    assert f("'it\\'s   fine'  +  t") == "'it\\'s   fine' + t"


def test_fallback_eval_keeps_double_space_literals(mod):
    df = pd.DataFrame({"s": ["a  b", "a b"]})
    out = _run(mod, df, strict=True, expressions={
        "hit": 'np.where(df["s"] ==\n    "a  b",\n    "yes  sir", "no")',
    })
    assert out["hit"].tolist() == ["yes  sir", "no"]

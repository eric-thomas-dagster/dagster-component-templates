"""Flattening a multi-line condition must not collapse spaces inside quoted string literals."""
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

    defs = mod.FilterComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets], raise_on_error=False)
    assert result.success
    return result.asset_value("out")


def test_flatten_expression_preserves_quoted_literals(mod):
    f = mod._flatten_expression
    assert f('df["s"]  ==\n   "a  b"') == 'df["s"] == "a  b"'
    assert f("x ==  'a   b'  or  y") == "x == 'a   b' or y"
    assert f('s == "say \\"hi  there\\""\n and t') == 's == "say \\"hi  there\\"" and t'
    assert f("s == 'it\\'s  ok'   ") == "s == 'it\\'s  ok'"
    assert f('  a\n\n+   b  ') == "a + b"


def test_fallback_eval_keeps_double_space_literal(mod):
    df = pd.DataFrame({"s": ["a  b", "a b", "c"]})
    # `df[...]` is not valid in pandas.query, so this goes through the flattening eval fallback.
    out = _run(mod, df, condition='df["s"] ==\n    "a  b"')
    assert out["s"].tolist() == ["a  b"]

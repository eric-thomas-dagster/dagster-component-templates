"""strict: an expression error fails the run instead of writing NaN (Alteryx Formula)."""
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


def test_default_missing_column_gives_nan(mod):
    out = _run(mod.FormulaComponent, pd.DataFrame({"a": [1, 2]}), expressions={"b": "df['nope'] + 1"})
    assert out["b"].isna().all()


def test_strict_missing_column_fails(mod):
    _run(mod.FormulaComponent, pd.DataFrame({"a": [1, 2]}), ok=False, expressions={"b": "df['nope'] + 1"}, strict=True)


def test_strict_good_expression_still_works(mod):
    out = _run(mod.FormulaComponent, pd.DataFrame({"a": [1, 2]}), expressions={"b": "a * 2"}, strict=True)
    assert out["b"].tolist() == [2, 4]

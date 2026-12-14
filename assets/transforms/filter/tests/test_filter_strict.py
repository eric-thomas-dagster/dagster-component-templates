"""strict: a condition error fails the run instead of passing rows through (Alteryx Filter)."""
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


def test_strict_non_boolean_condition_fails(mod):
    _run(mod.FilterComponent, pd.DataFrame({"a": [1, 2]}), ok=False, condition="df['a'] + 1", strict=True)


def test_strict_missing_column_fails(mod):
    _run(mod.FilterComponent, pd.DataFrame({"a": [1, 2]}), ok=False, condition="df['nope'] > 1", strict=True)


def test_strict_good_condition(mod):
    out = _run(mod.FilterComponent, pd.DataFrame({"a": [1, 2, 3]}), condition="a > 1", strict=True)
    assert out["a"].tolist() == [2, 3]

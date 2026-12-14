"""output: name_value (Alteryx Transpose: key fields kept, data fields as Name/Value rows, row by row)."""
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

    defs = mod.TransposeComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    result = dg.materialize([_up, *defs.assets])
    assert result.success
    return result.asset_value("out")


def test_name_value_row_major(mod):
    df = pd.DataFrame({"id": [1, 2], "x": ["a", "b"], "y": ["c", "d"]})
    out = _run(mod, df, output="name_value", key_columns=["id"])
    assert out.values.tolist() == [[1, "x", "a"], [1, "y", "c"], [2, "x", "b"], [2, "y", "d"]]
    assert list(out.columns) == ["id", "Name", "Value"]


def test_matrix_default_unchanged(mod):
    df = pd.DataFrame({"x": [1, 2], "y": [3, 4]})
    out = _run(mod, df)
    assert out["field"].tolist() == ["x", "y"]

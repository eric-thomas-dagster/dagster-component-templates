"""order: row_major (Alteryx Transpose row order) vs pandas' column_major default."""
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

    defs = mod.UnpivotComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(None)
    result = dg.materialize([_up, *defs.assets])
    assert result.success
    return result.asset_value("out")


DF = pd.DataFrame({"id": [1, 2], "a": [10, 20], "b": [None, 40]})


def test_default_column_major(mod):
    out = _run(mod, DF, id_columns=["id"])
    assert out["id"].tolist() == [1, 2, 1, 2]


def test_row_major_and_drop_nulls(mod):
    out = _run(mod, DF, id_columns=["id"], order="row_major")
    assert out[["id", "variable"]].values.tolist() == [[1, "a"], [1, "b"], [2, "a"], [2, "b"]]
    out = _run(mod, DF, id_columns=["id"], order="row_major", drop_null_values=True, value_name="Value")
    assert out["Value"].tolist() == [10, 20, 40]

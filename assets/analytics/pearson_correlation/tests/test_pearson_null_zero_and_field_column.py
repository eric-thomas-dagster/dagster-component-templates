"""null_handling (zero vs pairwise) and the matrix_with_field_column shape (FieldName column)."""
import dagster as dg
import numpy as np
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


def _df():
    return pd.DataFrame({"x": [1.0, 2.0, 3.0, 4.0, np.nan], "y": [2.0, 1.0, 4.0, np.nan, 5.0]})


def _run(mod, **kw):
    df = _df()

    @dg.asset(name="upstream")
    def _up():
        return df

    defs = mod.PearsonCorrelationComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(None)
    return dg.materialize([_up, *defs.assets]).asset_value("out")


def test_pairwise_default(mod):
    out = _run(mod, output_shape="wide").set_index("field")
    assert out.loc["x", "y"] == pytest.approx(_df().corr().loc["x", "y"])


def test_zero_and_field_column_matrix(mod):
    out = _run(mod, output_shape="matrix_with_field_column", null_handling="zero")
    assert list(out.columns) == ["FieldName", "x", "y"]
    expected = _df().fillna(0).corr().loc["x", "y"]
    assert out.set_index("FieldName").loc["x", "y"] == pytest.approx(expected)
    assert expected != pytest.approx(_df().corr().loc["x", "y"])

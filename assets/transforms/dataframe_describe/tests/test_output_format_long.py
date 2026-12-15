"""output_format: long (FieldName / Name / Value rows, Alteryx Basic Data Profile)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


def _run(mod, **kw):
    df = pd.DataFrame({"n": [1.0, 2.0, None], "s": ["a", "a", "b"]})

    @dg.asset(name="upstream")
    def _up():
        return df

    defs = mod.DataframeDescribeComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(load_context=None)
    return dg.materialize([_up, *defs.assets]).asset_value("out")


def test_wide_default(mod):
    out = _run(mod)
    assert "column" in out.columns and len(out) == 2


def test_long(mod):
    out = _run(mod, output_format="long")
    assert list(out.columns) == ["FieldName", "Name", "Value"]
    n = out[out["FieldName"] == "n"].set_index("Name")["Value"]
    assert n["count"] == "2.0" and n["mean"] == "1.5" and n["dtype"] == "float64"
    assert "top" not in n.index  # not applicable to a numeric column
    s = out[out["FieldName"] == "s"].set_index("Name")["Value"]
    assert s["top"] == "a" and s["unique"] == "2"
    assert list(out["FieldName"].drop_duplicates()) == ["n", "s"]

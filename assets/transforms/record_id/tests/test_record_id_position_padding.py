"""position and pad_width (Alteryx Record ID)."""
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


def test_default_last_integer(mod):
    out = _run(mod.RecordIdComponent, pd.DataFrame({"a": ["x", "y"]}), output_column="RecordID")
    assert list(out.columns) == ["a", "RecordID"] and out["RecordID"].tolist() == [1, 2]


def test_first_and_padded(mod):
    out = _run(mod.RecordIdComponent, pd.DataFrame({"a": ["x", "y"]}), output_column="RecordID", position="first", pad_width=4)
    assert list(out.columns) == ["RecordID", "a"] and out["RecordID"].tolist() == ["0001", "0002"]

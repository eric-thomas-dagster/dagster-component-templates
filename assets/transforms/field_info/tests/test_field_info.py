"""Field Info: Name / Type / Size / Scale / Source / Description per input column."""
import datetime as dt
import decimal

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

    defs = mod.FieldInfoComponent(asset_name="out", upstream_asset_key="upstream", **kw).build_defs(None)
    return dg.materialize([_up, *defs.assets]).asset_value("out")


def test_field_info(mod):
    df = pd.DataFrame({
        "id": pd.Series([1, 2], dtype="int32"),
        "amt": [1.5, None],
        "name": ["abc", "de"],
        "city": ["Zürich", None],
        "flag": [True, False],
        "ts": pd.to_datetime(["2024-01-01", "2024-02-01"]),
        "d": [dt.date(2024, 1, 1), None],
        "price": [decimal.Decimal("12.345"), decimal.Decimal("1.5")],
    })
    out = _run(mod, df, source="File: x.csv", descriptions={"id": "key"}, include_pandas_dtype=True)
    assert list(out.columns) == ["Name", "Type", "Size", "Scale", "Source", "Description", "PandasType"]
    info = out.set_index("Name")
    assert list(info.index) == list(df.columns)
    assert info.loc["id", ["Type", "Size"]].tolist() == ["Int32", 4]
    assert info.loc["amt", "Type"] == "Double"
    assert info.loc["name", ["Type", "Size"]].tolist() == ["V_String", 3]
    assert info.loc["city", "Type"] == "V_WString"
    assert info.loc["flag", "Type"] == "Bool"
    assert info.loc["ts", "Type"] == "DateTime"
    assert info.loc["d", "Type"] == "Date"
    assert info.loc["price", ["Type", "Scale"]].tolist() == ["FixedDecimal", 3]
    assert info.loc["id", "Description"] == "key" and pd.isna(info.loc["amt", "Description"])
    assert (info["Source"] == "File: x.csv").all()

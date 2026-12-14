"""json_parse_long: one row per JSON leaf (Alteryx JSON Parse long format)."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


def _run(mod, df, ok=True, **kw):
    @dg.asset(name="upstream")
    def _up():
        return df

    comp = mod.JsonParseLongComponent(asset_name="out", upstream_asset_key="upstream", **kw)
    result = dg.materialize([_up, *comp.build_defs(None).assets], raise_on_error=False)
    assert result.success is ok
    return result.asset_value("out") if ok else result


DOC = '{"id": 7, "tags": ["a", "b"], "price": 1.5, "ok": true, "none": null, "empty": {}, "nested": {"x": "y"}}'


def test_string_mode_paths_and_values(mod):
    out = _run(mod, pd.DataFrame({"k": [1], "j": [DOC]}), json_column="j")
    assert out["JSON_Name"].tolist() == ["id", "tags.0", "tags.1", "price", "ok", "none", "nested.x"]
    assert out["JSON_ValueString"].tolist()[:5] == ["7", "a", "b", "1.5", "true"]
    assert pd.isna(out["JSON_ValueString"].iloc[5])
    assert (out["k"] == 1).all() and "j" in out.columns


def test_typed_mode(mod):
    out = _run(mod, pd.DataFrame({"j": [DOC]}), json_column="j", typed_values=True, drop_json_column=True)
    assert "j" not in out.columns
    row = out.set_index("JSON_Name")
    assert row.loc["id", "JSON_ValueInt"] == 7 and pd.isna(row.loc["id", "JSON_ValueFloat"])
    assert row.loc["price", "JSON_ValueFloat"] == 1.5
    assert bool(row.loc["ok", "JSON_ValueBool"]) is True


def test_invalid_json(mod):
    df = pd.DataFrame({"j": ['{"a": 1}', "not json", None]})
    _run(mod, df, ok=False, json_column="j")
    assert _run(mod, df, json_column="j", on_invalid="skip")["JSON_Name"].tolist() == ["a"]
    out = _run(mod, df, json_column="j", on_invalid="error_column")
    assert len(out) == 2 and out["JSON_Error"].notna().tolist() == [False, True]

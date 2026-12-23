"""on_missing_file and keep_default_na (Alteryx errors on a missing file and keeps empty strings)."""
import dagster as dg
import pandas as pd

from .conftest import load_component_module


def _mat(comp):
    return dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)


def test_missing_file_default_empty_and_fail(tmp_path):
    mod = load_component_module()
    path = str(tmp_path / "nope.csv")
    r = _mat(mod.DataframeFromCsvComponent(asset_name="x", file_path=path))
    assert r.success and len(r.output_for_node("x")) == 0
    r = _mat(mod.DataframeFromCsvComponent(asset_name="x", file_path=path, on_missing_file="fail"))
    assert not r.success


def test_keep_default_na_false_keeps_empty_strings(tmp_path):
    mod = load_component_module()
    f = tmp_path / "x.csv"
    f.write_text("a,b\n,NA\n1,2\n", encoding="utf-8")
    r = _mat(mod.DataframeFromCsvComponent(asset_name="x", file_path=str(f)))
    assert pd.isna(r.output_for_node("x")["a"].iloc[0])
    r = _mat(mod.DataframeFromCsvComponent(asset_name="x", file_path=str(f), keep_default_na=False))
    df = r.output_for_node("x")
    assert df["a"].iloc[0] == "" and df["b"].iloc[0] == "NA"

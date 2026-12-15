"""'Output File Name as Field' on the .yxdb reader (the yxdb decoding itself is stubbed)."""
import importlib.util
import pathlib

import dagster as dg
import pandas as pd


def test_file_name_field(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("yxdb_comp", pathlib.Path(__file__).resolve().parent.parent / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "_read_yxdb", lambda path, nrows, log: pd.DataFrame({"a": [1]}))
    f = tmp_path / "cust.yxdb"
    f.write_bytes(b"x")
    comp = mod.DataframeFromYxdbComponent(asset_name="x", file_path=str(f), file_name_field="F", file_name_format="full_path")
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.output_for_node("x")["F"].iloc[0] == str(f.resolve())

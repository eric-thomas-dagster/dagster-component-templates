"""sinks on the .yxdb reader (the yxdb decoding itself is stubbed)."""
import importlib.util
import pathlib
import sqlite3

import dagster as dg
import pandas as pd


class _Db:
    def __init__(self, path):
        self.path = str(path)

    def get_connection(self):
        return sqlite3.connect(self.path)


def test_sink_writes_table_and_returns_df(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("yxdb_comp_sinks", pathlib.Path(__file__).resolve().parent.parent / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, "_read_yxdb", lambda path, nrows, log: pd.DataFrame({"id": [1, 2]}))
    f = tmp_path / "cust.yxdb"
    f.write_bytes(b"x")
    db = tmp_path / "wh.db"
    comp = mod.DataframeFromYxdbComponent(
        asset_name="cust", file_path=str(f),
        sinks=[{"kind": "table", "resource_key": "wh", "table": "customers"}],
    )
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager(), "wh": _Db(db)})
    assert r.output_for_node("cust")["id"].tolist() == [1, 2]
    with sqlite3.connect(db) as con:
        assert con.execute("select id from customers order by id").fetchall() == [(1,), (2,)]

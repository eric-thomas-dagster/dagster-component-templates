"""sinks on the Excel reader: the rows also land in a warehouse table, and the asset still returns the DataFrame."""
import sqlite3

import dagster as dg
import pandas as pd

from .conftest import load_component_module


class _Db:
    """A stand-in warehouse resource: get_connection() hands back a sqlite3 connection (the SQLAlchemy/to_sql path)."""

    def __init__(self, path):
        self.path = str(path)

    def get_connection(self):
        return sqlite3.connect(self.path)


def test_sink_writes_table_and_returns_df(tmp_path):
    book = tmp_path / "book.xlsx"
    pd.DataFrame({"region": ["east", "west"], "revenue": [10, 20]}).to_excel(book, index=False)
    db = tmp_path / "wh.db"
    mod = load_component_module()
    comp = mod.DataframeFromExcelComponent(
        asset_name="sales",
        file_path=str(book),
        sinks=[{"kind": "table", "resource_key": "wh", "table": "sales", "if_exists": "replace"}],
    )
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager(), "wh": _Db(db)})
    assert r.output_for_node("sales")["revenue"].tolist() == [10, 20]
    with sqlite3.connect(db) as con:
        assert con.execute("select region, revenue from sales order by region").fetchall() == [("east", 10), ("west", 20)]

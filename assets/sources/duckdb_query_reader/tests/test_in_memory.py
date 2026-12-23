"""database_path ':memory:' queries files directly, with no database file."""
import importlib.util
import pathlib

import dagster as dg
import pandas as pd


def _load():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("duckdb_query_reader_component_mem", here / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_in_memory_reads_parquet_and_csv_files(tmp_path):
    pd.DataFrame({"zone_id": [1, 2], "trips": [10, 20]}).to_parquet(tmp_path / "trips.parquet")
    (tmp_path / "zones.csv").write_text("zone_id,name\n1,Airport\n2,Midtown\n", encoding="utf-8")
    q = (f"SELECT z.name, t.trips FROM read_parquet('{(tmp_path / 'trips.parquet').as_posix()}') t "
         f"JOIN read_csv_auto('{(tmp_path / 'zones.csv').as_posix()}') z USING (zone_id) ORDER BY 1")
    comp = _load().DuckDBQueryReaderComponent(asset_name="joined", database_path=":memory:", query=q)
    result = dg.materialize(list(comp.build_defs(None).assets))
    assert result.success
    assert result.output_for_node("joined").to_dict("list") == {"name": ["Airport", "Midtown"], "trips": [10, 20]}

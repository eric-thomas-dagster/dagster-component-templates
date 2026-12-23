"""'Output File Name as Field' on file_ingestion (any format)."""
import json

import dagster as dg

from .conftest import load_component_module


def test_file_name_field_on_json(tmp_path):
    f = tmp_path / "rows.json"
    f.write_text(json.dumps([{"a": 1}, {"a": 2}]), encoding="utf-8")
    mod = load_component_module()
    comp = mod.FileIngestionComponent(asset_name="x", file_path=str(f), file_name_field="FileName", file_name_format="name")
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.output_for_node("x")["FileName"].tolist() == ["rows.json", "rows.json"]

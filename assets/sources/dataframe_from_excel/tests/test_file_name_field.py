"""'Output File Name as Field' on the Excel reader."""
import dagster as dg
import pandas as pd

from .conftest import load_component_module


def test_file_name_field(tmp_path):
    f = tmp_path / "book.xlsx"
    pd.DataFrame({"a": [1, 2]}).to_excel(f, index=False)
    mod = load_component_module()
    comp = mod.DataframeFromExcelComponent(asset_name="x", file_path=str(f), file_name_field="Src", file_name_format="stem")
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.output_for_node("x")["Src"].tolist() == ["book", "book"]

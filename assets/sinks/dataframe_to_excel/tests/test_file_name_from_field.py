"""One workbook per value of a field (Alteryx 'Take File/Table Name From Field')."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


def test_one_workbook_per_value(tmp_path):
    mod = load_component_module()

    @dg.asset(name="src")
    def src():
        return pd.DataFrame({"region": ["N", "S", "N"], "v": [1, 2, 3]})

    comp = mod.DataframeToExcelComponent(
        asset_name="out", upstream_asset_key="src", file_path=str(tmp_path / "report.xlsx"),
        file_name_from_field="region", file_name_mode="suffix", keep_file_name_field=False,
    )
    assert dg.materialize([src, *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()}).success
    n = pd.read_excel(tmp_path / "reportN.xlsx")
    assert list(n.columns) == ["v"] and n["v"].tolist() == [1, 3]
    assert pd.read_excel(tmp_path / "reportS.xlsx")["v"].tolist() == [2]


def test_needs_a_file_path():
    mod = load_component_module()
    with pytest.raises(Exception):
        mod.DataframeToExcelComponent(asset_name="o", upstream_asset_key="s", output_bytes=True, file_name_from_field="r")

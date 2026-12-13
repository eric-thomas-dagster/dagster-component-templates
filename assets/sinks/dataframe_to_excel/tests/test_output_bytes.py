"""output_bytes: the workbook is the asset's value (real openpyxl)."""
import io

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

pytest.importorskip("openpyxl")


@pytest.fixture()
def mod():
    return load_component_module()


def _up():
    @dg.asset(name="src")
    def src() -> pd.DataFrame:
        return pd.DataFrame({"id": [1, 2], "v": ["a", "b"]})
    return src


def test_output_bytes_returns_xlsx_bytes(mod):
    comp = mod.DataframeToExcelComponent(asset_name="xlsx", upstream_asset_key="src", output_bytes=True, sheet_name="S")
    res = dg.materialize([_up(), *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    data = res.output_for_node("xlsx")
    assert isinstance(data, bytes) and data[:2] == b"PK"
    assert pd.read_excel(io.BytesIO(data), sheet_name="S").to_dict("list") == {"id": [1, 2], "v": ["a", "b"]}
    md = res.asset_materializations_for_node("xlsx")[0].metadata
    assert md["byte_size"].value == len(data)


def test_output_bytes_with_file_path_also_writes_the_file(mod, tmp_path):
    path = tmp_path / "out" / "o.xlsx"
    comp = mod.DataframeToExcelComponent(asset_name="xlsx", upstream_asset_key="src", output_bytes=True,
                                         file_path=str(path))
    res = dg.materialize([_up(), *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    assert path.read_bytes() == res.output_for_node("xlsx")


def test_needs_file_path_or_output_bytes(mod):
    with pytest.raises(Exception, match="output_bytes"):
        mod.DataframeToExcelComponent(asset_name="xlsx", upstream_asset_key="src")

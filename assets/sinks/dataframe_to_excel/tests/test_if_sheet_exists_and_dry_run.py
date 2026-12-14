"""if_sheet_exists (append | replace | new) and dry_run, against real openpyxl workbooks in tmp_path."""
import dagster as dg
import pandas as pd
import pytest

openpyxl = pytest.importorskip("openpyxl")

from .conftest import load_component_module  # noqa: E402


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, path, frame, **kw):
    @dg.asset(name="rows_src")
    def _up() -> pd.DataFrame:
        return frame

    sink = mod.DataframeToExcelComponent(
        asset_name="to_xlsx", upstream_asset_key="rows_src", file_path=str(path), **kw
    ).build_defs(None).assets[0]
    res = dg.materialize([_up, sink])
    assert res.success
    return res.asset_materializations_for_node(sink.op.name)[0].metadata


def _seed(path):
    with pd.ExcelWriter(path, engine="openpyxl") as w:
        pd.DataFrame({"id": [1, 2], "name": ["a", "b"]}).to_excel(w, sheet_name="Data", index=False)
        pd.DataFrame({"note": ["keep me"]}).to_excel(w, sheet_name="Other", index=False)


NEW = pd.DataFrame({"id": [3], "name": ["c"]})


def test_default_overwrites_whole_workbook(mod, tmp_path):
    p = tmp_path / "out.xlsx"
    _seed(p)
    _run(mod, p, NEW, sheet_name="Data")
    assert openpyxl.load_workbook(p).sheetnames == ["Data"]


def test_append_adds_rows_under_existing_data_and_keeps_other_sheets(mod, tmp_path):
    p = tmp_path / "out.xlsx"
    _seed(p)
    md = _run(mod, p, NEW, sheet_name="Data", if_sheet_exists="append")
    got = pd.read_excel(p, sheet_name="Data")
    assert got.to_dict("list") == {"id": [1, 2, 3], "name": ["a", "b", "c"]}
    assert pd.read_excel(p, sheet_name="Other")["note"].tolist() == ["keep me"]
    assert md["existing_workbook"].value is True


def test_append_to_missing_sheet_writes_header(mod, tmp_path):
    p = tmp_path / "out.xlsx"
    _seed(p)
    _run(mod, p, NEW, sheet_name="Fresh", if_sheet_exists="append")
    assert pd.read_excel(p, sheet_name="Fresh").to_dict("list") == {"id": [3], "name": ["c"]}


def test_replace_replaces_only_the_sheet(mod, tmp_path):
    p = tmp_path / "out.xlsx"
    _seed(p)
    _run(mod, p, NEW, sheet_name="Data", if_sheet_exists="replace")
    assert pd.read_excel(p, sheet_name="Data")["id"].tolist() == [3]
    assert "Other" in openpyxl.load_workbook(p).sheetnames


def test_new_writes_a_second_sheet(mod, tmp_path):
    p = tmp_path / "out.xlsx"
    _seed(p)
    md = _run(mod, p, NEW, sheet_name="Data", if_sheet_exists="new")
    names = openpyxl.load_workbook(p).sheetnames
    assert len(names) == 3 and md["sheet_name"].value in names and md["sheet_name"].value != "Data"
    assert pd.read_excel(p, sheet_name="Data")["id"].tolist() == [1, 2]


def test_mode_on_missing_file_creates_workbook(mod, tmp_path):
    p = tmp_path / "sub" / "out.xlsx"
    _run(mod, p, NEW, sheet_name="Data", if_sheet_exists="append")
    assert pd.read_excel(p, sheet_name="Data")["id"].tolist() == [3]


def test_dry_run_writes_nothing(mod, tmp_path):
    p = tmp_path / "out.xlsx"
    md = _run(mod, p, NEW, dry_run=True)
    assert not p.exists()
    assert "dry_run" in md["status"].value
    _seed(p)
    before = p.read_bytes()
    _run(mod, p, NEW, sheet_name="Data", if_sheet_exists="append", dry_run=True)
    assert p.read_bytes() == before

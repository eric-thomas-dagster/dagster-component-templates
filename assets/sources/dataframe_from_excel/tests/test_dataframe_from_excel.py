"""Real .xlsx files written via pandas/openpyxl in-test; nothing to mock (pure local file I/O)."""
import dagster as dg
import pandas as pd

from .conftest import load_component_module


def _write_xlsx(path, df, sheet_name="Sheet1"):
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name=sheet_name, index=False)


def test_materializes_real_xlsx(tmp_path):
    mod = load_component_module()
    f = tmp_path / "x.xlsx"
    _write_xlsx(f, pd.DataFrame({"a": [1, 3], "b": [2, 4]}))
    comp = mod.DataframeFromExcelComponent(asset_name="x", file_path=str(f))
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    out = r.output_for_node("x")
    assert len(out) == 2
    assert list(out.columns) == ["a", "b"]


def test_sheet_name_selects_the_right_sheet(tmp_path):
    mod = load_component_module()
    f = tmp_path / "multi.xlsx"
    with pd.ExcelWriter(f, engine="openpyxl") as writer:
        pd.DataFrame({"a": [1]}).to_excel(writer, sheet_name="First", index=False)
        pd.DataFrame({"b": [2, 3]}).to_excel(writer, sheet_name="Second", index=False)
    comp = mod.DataframeFromExcelComponent(asset_name="x", file_path=str(f), sheet_name="Second")
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    out = r.output_for_node("x")
    assert list(out.columns) == ["b"]
    assert len(out) == 2


def test_header_row_skips_leading_rows(tmp_path):
    mod = load_component_module()
    f = tmp_path / "header.xlsx"
    # Row 0 is a title/banner row; the real header is on row 1.
    raw = pd.DataFrame([["ignored banner", ""], ["a", "b"], [1, 2], [3, 4]])
    with pd.ExcelWriter(f, engine="openpyxl") as writer:
        raw.to_excel(writer, sheet_name="Sheet1", index=False, header=False)
    comp = mod.DataframeFromExcelComponent(asset_name="x", file_path=str(f), header_row=1)
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    out = r.output_for_node("x")
    assert list(out.columns) == ["a", "b"]
    assert len(out) == 2


def test_header_row_none_auto_numbers_columns(tmp_path):
    mod = load_component_module()
    f = tmp_path / "noheader.xlsx"
    raw = pd.DataFrame([[1, 2], [3, 4]])
    with pd.ExcelWriter(f, engine="openpyxl") as writer:
        raw.to_excel(writer, sheet_name="Sheet1", index=False, header=False)
    comp = mod.DataframeFromExcelComponent(asset_name="x", file_path=str(f), header_row=None)
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    out = r.output_for_node("x")
    assert len(out) == 2  # no row consumed as header
    assert list(out.columns) == [0, 1]


def test_sheet_name_only_accepts_a_single_sheet_by_name_or_position(tmp_path):
    """`sheet_name` is typed Union[str, int] -- a str name or 0-based position -- not a
    list/None, so a single DataFrame is always the output shape (never pandas'
    {sheet: DataFrame} dict-of-all-sheets shape, which this component doesn't support)."""
    mod = load_component_module()
    f = tmp_path / "multi.xlsx"
    with pd.ExcelWriter(f, engine="openpyxl") as writer:
        pd.DataFrame({"a": [1]}).to_excel(writer, sheet_name="First", index=False)
        pd.DataFrame({"b": [2]}).to_excel(writer, sheet_name="Second", index=False)
    import pytest
    from pydantic import ValidationError
    with pytest.raises(ValidationError):
        mod.DataframeFromExcelComponent(asset_name="x", file_path=str(f), sheet_name=None)


def test_env_var_substitution_in_path(tmp_path, monkeypatch):
    mod = load_component_module()
    f = tmp_path / "envpath.xlsx"
    _write_xlsx(f, pd.DataFrame({"a": [1]}))
    monkeypatch.setenv("TEST_XLSX_DIR", str(tmp_path))
    comp = mod.DataframeFromExcelComponent(asset_name="x", file_path="${TEST_XLSX_DIR}/envpath.xlsx")
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success


def test_partitioned_run_still_works(tmp_path):
    mod = load_component_module()
    f = tmp_path / "x.xlsx"
    _write_xlsx(f, pd.DataFrame({"a": [1]}))
    comp = mod.DataframeFromExcelComponent(
        asset_name="x", file_path=str(f),
        partition_type="daily", partition_start="2024-01-01",
    )
    r = dg.materialize(
        comp.build_defs(None).assets, partition_key="2024-01-02",
        resources={"io_manager": dg.InMemoryIOManager()},
    )
    assert r.success


def test_preview_metadata_emitted_when_enabled(tmp_path):
    mod = load_component_module()
    f = tmp_path / "x.xlsx"
    _write_xlsx(f, pd.DataFrame({"a": [1, 2, 3]}))
    comp = mod.DataframeFromExcelComponent(asset_name="x", file_path=str(f), include_preview_metadata=True)
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    mats = r.get_asset_materialization_events()
    meta = mats[0].materialization.metadata
    assert "preview" in meta


def test_reads_workbook_bytes_from_an_upstream_asset(tmp_path):
    import io

    import dagster as dg
    import pandas as pd

    from .conftest import load_component_module

    mod = load_component_module()
    buf = io.BytesIO()
    pd.DataFrame({"id": [1, 2], "v": ["a", "b"]}).to_excel(buf, sheet_name="Data", index=False)

    @dg.asset(name="download")
    def download() -> bytes:
        return buf.getvalue()

    comp = mod.DataframeFromExcelComponent(asset_name="parsed", upstream_asset_key="download", sheet_name="Data")
    res = dg.materialize([download, *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    df = res.output_for_node("parsed")
    assert df.to_dict("list") == {"id": [1, 2], "v": ["a", "b"]}


def test_file_path_or_upstream_exactly_one():
    import pytest

    from .conftest import load_component_module

    mod = load_component_module()
    with pytest.raises(Exception, match="exactly one"):
        mod.DataframeFromExcelComponent(asset_name="x")
    with pytest.raises(Exception, match="exactly one"):
        mod.DataframeFromExcelComponent(asset_name="x", file_path="a.xlsx", upstream_asset_key="u")

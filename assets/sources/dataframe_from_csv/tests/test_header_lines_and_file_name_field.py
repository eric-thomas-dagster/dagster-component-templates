"""Alteryx Input Data options: no header row (Field_1..n), one line per record, and 'Output File Name as Field'."""
import os

import dagster as dg

from .conftest import load_component_module


def _read(**kwargs):
    mod = load_component_module()
    comp = mod.DataframeFromCsvComponent(asset_name="x", **kwargs)
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    return r.output_for_node("x")


def test_no_header_names_fields(tmp_path):
    f = tmp_path / "a.csv"
    f.write_text("1,x\n2,y\n", encoding="utf-8")
    df = _read(file_path=str(f), delimiter=",", has_header=False, dtype={"Field_1": "str"})
    assert list(df.columns) == ["Field_1", "Field_2"]
    assert df["Field_1"].tolist() == ["1", "2"] and len(df) == 2


def test_lines_mode_keeps_lines_as_is(tmp_path):
    f = tmp_path / "a.txt"
    f.write_bytes(b'head\r\n a,"b" \r\n\r\nlast')
    df = _read(file_path=str(f), read_mode="lines", has_header=False)
    assert list(df.columns) == ["Field_1"]
    assert df["Field_1"].tolist() == ["head", ' a,"b" ', "", "last"]
    df = _read(file_path=str(f), read_mode="lines")
    assert list(df.columns) == ["head"] and len(df) == 3
    df = _read(file_path=str(f), read_mode="lines", has_header=False, line_column_name="Text", nrows=1)
    assert df["Text"].tolist() == ["head"]


def test_file_name_field_formats(tmp_path):
    f = tmp_path / "sales.csv"
    f.write_text("a\n1\n", encoding="utf-8")
    assert _read(file_path=str(f), file_name_field="F")["F"].iloc[0] == "sales.csv"
    assert _read(file_path=str(f), file_name_field="F", file_name_format="stem")["F"].iloc[0] == "sales"
    assert _read(file_path=str(f), file_name_field="F", file_name_format="full_path")["F"].iloc[0] == os.path.abspath(str(f))
    # the older option still works
    df = _read(file_path=str(f), add_filename_column=True, filename_strip_extension=True)
    assert df["FileName"].iloc[0] == "sales"

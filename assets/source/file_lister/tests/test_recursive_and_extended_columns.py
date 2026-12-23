"""file_lister: recursive listing and the extended column set."""
import importlib.util
import os
import pathlib

import dagster as dg


def _mod():
    spec = importlib.util.spec_from_file_location("file_lister_comp", pathlib.Path(__file__).resolve().parent.parent / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _list(**kwargs):
    comp = _mod().FileListerComponent(asset_name="files", download=False, **kwargs)
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    return r.output_for_node("files")


def _tree(tmp_path):
    (tmp_path / "sub" / "deep").mkdir(parents=True)
    (tmp_path / "a.csv").write_text("x", encoding="utf-8")
    (tmp_path / "b.txt").write_text("x", encoding="utf-8")
    (tmp_path / "sub" / "c.csv").write_text("xyz", encoding="utf-8")
    (tmp_path / "sub" / "deep" / "d.csv").write_text("x", encoding="utf-8")


def test_recursive_glob_and_directory(tmp_path):
    _tree(tmp_path)
    flat = _list(path=str(tmp_path / "*.csv"))
    assert sorted(flat["filename"]) == ["a.csv"]
    deep = _list(path=str(tmp_path / "*.csv"), recursive=True)
    assert sorted(deep["filename"]) == ["a.csv", "c.csv", "d.csv"]
    everything = _list(path=str(tmp_path), recursive=True)
    assert sorted(everything["filename"]) == ["a.csv", "b.txt", "c.csv", "d.csv"]


def test_extended_columns(tmp_path):
    _tree(tmp_path)
    df = _list(path=str(tmp_path / "sub" / "*.csv"), column_set="extended")
    assert list(df.columns) == _mod().EXTENDED_COLUMNS
    row = df.iloc[0]
    assert row["FullPath"] == os.path.normpath(str(tmp_path / "sub" / "c.csv"))
    assert row["Directory"] == os.path.normpath(str(tmp_path / "sub"))
    assert row["FileName"] == "c.csv" and row["Size"] == 3
    assert row["LastWriteTime"] is not None and row["ReadOnly"] in (True, False)

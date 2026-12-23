"""dataframe_from_file_list: read a list of files (mixed formats) and union them; blob mode returns bytes."""
import json
import os

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


def _run(listing, **kwargs):
    mod = load_component_module()

    @dg.asset(name="files")
    def files():
        return listing

    comp = mod.DataframeFromFileListComponent(asset_name="data", upstream_asset_key="files", **kwargs)
    r = dg.materialize([files, *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()},
                       raise_on_error=False)
    return r


def _files(tmp_path):
    (tmp_path / "a.csv").write_text("id,x\n1,a\n", encoding="utf-8")
    (tmp_path / "b.json").write_text(json.dumps([{"id": 2, "y": "b"}]), encoding="utf-8")
    pd.DataFrame({"id": [3], "x": ["c"]}).to_parquet(tmp_path / "c.parquet")
    pd.DataFrame({"id": [4]}).to_excel(tmp_path / "d.xlsx", index=False)
    return [str(tmp_path / n) for n in ("a.csv", "b.json", "c.parquet", "d.xlsx")]


def test_union_by_extension_with_source_field(tmp_path):
    paths = _files(tmp_path)
    r = _run(pd.DataFrame({"path": paths}), file_name_field="Source", file_name_format="name")
    assert r.success
    df = r.output_for_node("data")
    assert df["id"].tolist() == [1, 2, 3, 4]
    assert df["Source"].tolist() == ["a.csv", "b.json", "c.parquet", "d.xlsx"]
    assert df.loc[1, "y"] == "b" and pd.isna(df.loc[0, "y"]) and df.loc[2, "x"] == "c"


def test_format_column_and_missing_file(tmp_path):
    (tmp_path / "data.dat").write_text("id|v\n9|z\n", encoding="utf-8")
    listing = pd.DataFrame({"FullPath": [str(tmp_path / "data.dat"), str(tmp_path / "gone.csv")], "fmt": ["csv", "csv"]})
    assert not _run(listing, path_column="FullPath", format_column="fmt", delimiter="|").success
    r = _run(listing, path_column="FullPath", format_column="fmt", delimiter="|", on_missing_file="skip")
    assert r.output_for_node("data").to_dict("records") == [{"id": 9, "v": "z"}]


def test_blob_mode(tmp_path):
    f = tmp_path / "img.bin"
    f.write_bytes(b"\x00\x01binary")
    r = _run(pd.DataFrame({"path": [str(f)]}), read_mode="blob")
    df = r.output_for_node("data")
    assert list(df.columns) == ["FileName", "Blob"]
    assert df.loc[0, "Blob"] == b"\x00\x01binary" and df.loc[0, "FileName"] == os.path.abspath(str(f))

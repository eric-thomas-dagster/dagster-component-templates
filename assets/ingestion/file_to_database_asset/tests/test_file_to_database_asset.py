"""FileToDatabaseAssetComponent against real local files and a real temp-file SQLite database."""
import dagster as dg
import pandas as pd
import pytest
from sqlalchemy import create_engine

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def dst(tmp_path, monkeypatch):
    url = f"sqlite:///{tmp_path / 'dst.db'}"
    monkeypatch.setenv("DST_DB_URL", url)
    return url


def _run(mod, **kw):
    kw.setdefault("destination_url_env_var", "DST_DB_URL")
    kw.setdefault("destination_table", "stg")
    comp = mod.FileToDatabaseAssetComponent(asset_name="load_file", **kw)
    res = dg.materialize(comp.build_defs(None).assets)
    assert res.success
    return res.asset_materializations_for_node("load_file")[0].metadata


def _table(url, sql="select * from stg"):
    e = create_engine(url)
    try:
        return pd.read_sql(sql, e)
    finally:
        e.dispose()


def test_pipe_delimited_with_qualifier_and_code_page(mod, dst, tmp_path):
    p = tmp_path / "vendors.txt"
    p.write_bytes('id|name|city\n1|"Caf\xe9 | Bar"|Paris\n2|Acme|"New York"\n'.encode("cp1252"))
    md = _run(mod, file_path=str(p), delimiter="|", text_qualifier='"', code_page=1252)
    df = _table(dst)
    assert df.to_dict("list") == {"id": [1, 2], "name": ["Caf\xe9 | Bar", "Acme"], "city": ["Paris", "New York"]}
    assert md["num_rows"].value == 2 and md["encoding"].value == "cp1252"


def test_glob_reads_every_file_with_file_name_column(mod, dst, tmp_path):
    for i in (1, 2, 3):
        (tmp_path / f"orders_{i}.csv").write_text(f"order_id,total\n{i},{i * 10}\n", encoding="utf-8")
    (tmp_path / "other.csv").write_text("order_id,total\n99,0\n", encoding="utf-8")
    md = _run(mod, file_path=str(tmp_path / "orders_*.csv"), file_name_column="source_file")
    df = _table(dst, "select * from stg order by order_id")
    assert df["order_id"].tolist() == [1, 2, 3]
    assert df["source_file"].str.endswith("orders_2.csv").tolist() == [False, True, False]
    assert md["num_files"].value == 3


def test_header_and_data_rows_to_skip(mod, dst, tmp_path):
    p = tmp_path / "report.csv"
    p.write_text("Exported 2024-01-01\nby ops\nsku,qty\n----,---\nA,1\nB,2\n", encoding="utf-8")
    _run(mod, file_path=str(p), header_rows_to_skip=2, data_rows_to_skip=1)
    assert _table(dst).to_dict("list") == {"sku": ["A", "B"], "qty": [1, 2]}


def test_no_header_with_column_names_and_utf16(mod, dst, tmp_path):
    p = tmp_path / "noheader.csv"
    p.write_bytes("1;x\n2;y\n".encode("utf-16-le"))
    _run(mod, file_path=str(p), delimiter=";", header_row=False, column_names=["id", "code"], code_page=1200)
    assert _table(dst).to_dict("list") == {"id": [1, 2], "code": ["x", "y"]}


def test_no_text_qualifier_keeps_quotes(mod, dst, tmp_path):
    p = tmp_path / "q.csv"
    p.write_text('id,label\n1,"quoted"\n', encoding="utf-8")
    _run(mod, file_path=str(p), text_qualifier=None)
    assert _table(dst)["label"].tolist() == ['"quoted"']


def test_column_mapping_mapped_only_and_dtype(mod, dst, tmp_path):
    p = tmp_path / "c.csv"
    p.write_text("CustId,CustName,Zip\n1,Ann,01234\n", encoding="utf-8")
    _run(mod, file_path=str(p), column_mapping={"CustId": "customer_id", "Zip": "zip"},
         column_mapping_mode="mapped_only", dtype={"Zip": "str"})
    assert _table(dst).to_dict("list") == {"customer_id": [1], "zip": ["01234"]}


def test_if_exists_replace_and_append(mod, dst, tmp_path):
    p = tmp_path / "a.csv"
    p.write_text("id\n1\n2\n", encoding="utf-8")
    _run(mod, file_path=str(p))
    _run(mod, file_path=str(p))
    assert len(_table(dst)) == 4
    _run(mod, file_path=str(p), if_exists="replace")
    assert len(_table(dst)) == 2


def test_fixed_width(mod, dst, tmp_path):
    p = tmp_path / "fw.txt"
    p.write_text("id  name  \n1   Ann   \n22  Bob   \n", encoding="utf-8")
    _run(mod, file_path=str(p), file_format="fixed_width", column_widths=[4, 6])
    assert _table(dst).to_dict("list") == {"id": [1, 22], "name": ["Ann", "Bob"]}


def test_null_values(mod, dst, tmp_path):
    p = tmp_path / "n.csv"
    p.write_text("id,v\n1,NULL\n2,NA\n", encoding="utf-8")
    _run(mod, file_path=str(p), null_values=["NULL"], dtype={"v": "str"})
    df = _table(dst, "select * from stg order by id")
    assert df["v"].isna().tolist() == [True, False] and df["v"][1] == "NA"


def test_dry_run_lists_files_and_writes_nothing(mod, dst, tmp_path):
    p = tmp_path / "a.csv"
    p.write_text("id\n1\n", encoding="utf-8")
    md = _run(mod, file_path=str(tmp_path / "*.csv"), dry_run=True)
    assert "dry_run" in md["status"].value and len(md["files"].value) == 1
    from sqlalchemy import inspect
    assert not inspect(create_engine(dst)).has_table("stg")


def test_no_files_fail_or_skip(mod, dst, tmp_path):
    comp = mod.FileToDatabaseAssetComponent(asset_name="load_file", file_path=str(tmp_path / "none_*.csv"),
                                            destination_url_env_var="DST_DB_URL", destination_table="stg")
    with pytest.raises(Exception, match="no file matches"):
        dg.materialize(comp.build_defs(None).assets)
    md = _run(mod, file_path=str(tmp_path / "none_*.csv"), if_no_files="skip")
    assert md["num_rows"].value == 0


def test_storage_options_from_env(mod, dst, tmp_path, monkeypatch):
    """Storage options are read from the named env vars and handed to fsspec (memory filesystem)."""
    import fsspec

    fs = fsspec.filesystem("memory")
    fs.pipe("/bucket/in/x.csv", b"id\n7\n")
    monkeypatch.setenv("MEM_OPT", "ignored-by-memoryfs")
    seen = {}
    real_open = fsspec.open

    def spy(path, mode="rb", **kw):
        seen.update(kw)
        return real_open(path, mode)

    monkeypatch.setattr(fsspec, "open", spy)
    monkeypatch.setattr(mod, "list_files", lambda fp, so: (seen.update(so) or ["memory://bucket/in/x.csv"]))
    _run(mod, file_path="memory://bucket/in/*.csv", storage_options_env_vars={"token": "MEM_OPT"})
    assert seen["token"] == "ignored-by-memoryfs"
    assert _table(dst)["id"].tolist() == [7]


def test_fixed_width_needs_widths(mod):
    with pytest.raises(Exception, match="column_widths"):
        mod.FileToDatabaseAssetComponent(asset_name="a", file_path="x", destination_table="t", file_format="fixed_width")

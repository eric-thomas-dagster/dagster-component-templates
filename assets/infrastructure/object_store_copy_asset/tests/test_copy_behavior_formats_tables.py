"""The options object_store_copy_asset took over from cloud_storage_copy_asset and the *_to_database assets:
wildcard_folder / '?' / modified-time filters, copy_behavior (flatten / merge), dest_format conversion with the
read and write options, the table destination, verify_manifest, and partitions."""
import gzip
import hashlib
import json
import os
import sqlite3

import dagster as dg
import fsspec
import pandas as pd
import pytest

from .conftest import materialize


def _md(result):
    return result.get_asset_materialization_events()[0].materialization.metadata


def _write(path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


@pytest.fixture()
def src(tmp_path):
    root = tmp_path / "src"
    _write(root / "2026-01" / "a.csv", b"id,name\n1,x\n")
    _write(root / "2026-02" / "b.csv", b"id,name\n2,y\n")
    _write(root / "other" / "c.csv", b"id,name\n3,z\n")
    return root


def _c(mod, **kw):
    return mod.ObjectStoreCopyAssetComponent(asset_name="t", **kw)


# ── which files ──────────────────────────────────────────────────────────────────────────────────────────

def test_wildcard_folder_copies_only_matching_folders(mod, src, tmp_path):
    dst = tmp_path / "dst"
    md = _md(materialize(_c(mod, source_url=str(src), dest_url=str(dst), wildcard_folder="2026-*", wildcard="*.csv")))
    assert sorted(p.relative_to(dst).as_posix() for p in dst.rglob("*.csv")) == ["2026-01/a.csv", "2026-02/b.csv"]
    assert md["wildcard_folder"].value == "2026-*"


def test_wildcard_folder_alone_means_every_file(mod, src, tmp_path):
    dst = tmp_path / "dst"
    materialize(_c(mod, source_url=str(src), dest_url=str(dst), wildcard_folder="other"))
    assert (dst / "other" / "c.csv").exists() and not (dst / "2026-01").exists()


def test_question_mark_zero_or_one(mod, tmp_path):
    root = tmp_path / "q"
    for name in ("file.csv", "file1.csv", "file12.csv"):
        _write(root / name, b"x")
    for mark, expected in (("exactly_one", ["file1.csv"]), ("zero_or_one", ["file.csv", "file1.csv"])):
        dst = tmp_path / f"out_{mark}"
        materialize(_c(mod, source_url=str(root), dest_url=str(dst), wildcard="file?.csv", wildcard_question_mark=mark))
        assert sorted(p.name for p in dst.iterdir()) == expected


def test_modified_after_and_before(mod, tmp_path):
    root = tmp_path / "m"
    old = _write(root / "old.csv", b"o")
    mid = _write(root / "mid.csv", b"m")
    new = _write(root / "new.csv", b"n")
    os.utime(old, (1_600_000_000, 1_600_000_000))   # 2020-09
    os.utime(mid, (1_700_000_000, 1_700_000_000))   # 2023-11
    os.utime(new, (1_800_000_000, 1_800_000_000))   # 2027-01
    dst = tmp_path / "out"
    md = _md(materialize(_c(mod, source_url=str(root), dest_url=str(dst), wildcard="*.csv",
                            modified_after="2023-01-01", modified_before="2026-01-01T00:00:00Z")))
    assert [p.name for p in dst.iterdir()] == ["mid.csv"]
    assert md["files_skipped_by_modified"].value == 2


def test_sync_does_not_delete_files_left_out_by_modified_filter(mod, tmp_path):
    root = tmp_path / "s"
    old = _write(root / "old.csv", b"o")
    _write(root / "new.csv", b"n")
    os.utime(old, (1_600_000_000, 1_600_000_000))
    dst = tmp_path / "d"
    _write(dst / "old.csv", b"o")
    _write(dst / "gone.csv", b"g")
    materialize(_c(mod, source_url=str(root), dest_url=str(dst), wildcard="*.csv", mode="sync", modified_after="2024-01-01"))
    assert (dst / "old.csv").exists() and (dst / "new.csv").exists() and not (dst / "gone.csv").exists()


# ── copy_behavior ────────────────────────────────────────────────────────────────────────────────────────

def test_flatten_puts_every_file_in_the_root(mod, src, tmp_path):
    dst = tmp_path / "flat"
    md = _md(materialize(_c(mod, source_url=str(src), dest_url=str(dst), wildcard="*.csv", recursive=True, copy_behavior="flatten")))
    assert sorted(p.name for p in dst.iterdir()) == ["a.csv", "b.csv", "c.csv"]
    assert md["copy_behavior"].value == "flatten"


def test_flatten_name_conflict_fail_and_rename(mod, tmp_path):
    root = tmp_path / "dup"
    _write(root / "x" / "data.csv", b"1")
    _write(root / "y" / "data.csv", b"2")
    _write(root / "y" / "solo.csv", b"3")
    with pytest.raises(dg.Failure, match="flatten_name_conflict"):
        materialize(_c(mod, source_url=str(root), dest_url=str(tmp_path / "f1"), wildcard="*.csv", recursive=True, copy_behavior="flatten"))
    dst = tmp_path / "f2"
    materialize(_c(mod, source_url=str(root), dest_url=str(dst), wildcard="*.csv", recursive=True,
                   copy_behavior="flatten", flatten_name_conflict="rename"))
    names = sorted(p.name for p in dst.iterdir())
    expected = sorted([f"data_{hashlib.sha1(r.encode()).hexdigest()[:8]}.csv" for r in ("x/data.csv", "y/data.csv")] + ["solo.csv"])
    assert names == expected


def test_merge_concatenates_bytes(mod, src, tmp_path):
    out = tmp_path / "merged.csv"
    materialize(_c(mod, source_url=str(src), dest_url=str(out), wildcard_folder="2026-*", copy_behavior="merge"))
    assert out.read_bytes() == b"id,name\n1,x\nid,name\n2,y\n"


def test_merge_skip_header_rows_and_missing_newline(mod, tmp_path):
    root = tmp_path / "h"
    _write(root / "1.csv", b"id\r\n1")          # no trailing newline
    _write(root / "2.csv", b"id\r\n2\r\n")
    _write(root / "3.csv", b"id\n")             # header only
    out = tmp_path / "m.csv"
    materialize(_c(mod, source_url=str(root), dest_url=str(out), wildcard="*.csv", copy_behavior="merge", merge_skip_header_rows=True))
    assert out.read_bytes() == b"id\r\n1\n2\r\n"


def test_merge_then_delete_sources(mod, src, tmp_path):
    out = tmp_path / "m.csv"
    materialize(_c(mod, source_url=str(src), dest_url=str(out), wildcard_folder="2026-*", copy_behavior="merge", after_transfer="delete"))
    assert out.exists() and not (src / "2026-01" / "a.csv").exists() and (src / "other" / "c.csv").exists()


def test_merge_overwrite_false_fails_on_existing(mod, src, tmp_path):
    out = _write(tmp_path / "m.csv", b"old")
    with pytest.raises(dg.Failure, match="overwrite=false"):
        materialize(_c(mod, source_url=str(src), dest_url=str(out), wildcard="*.csv", recursive=True, copy_behavior="merge", overwrite=False))


# ── dest_format conversion ───────────────────────────────────────────────────────────────────────────────

def test_single_csv_to_parquet(mod, tmp_path):
    s = _write(tmp_path / "in.csv", b"id,amount\n1,2.5\n2,3.5\n")
    out = tmp_path / "out" / "o.parquet"
    md = _md(materialize(_c(mod, source_url=str(s), dest_url=str(out), dest_format="parquet", compression="snappy")))
    df = pd.read_parquet(out)
    assert df["amount"].tolist() == [2.5, 3.5]
    assert md["num_rows"].value == 2 and md["dest_format"].value == "parquet"


def test_wildcard_conversion_names_files_by_format(mod, src, tmp_path):
    dst = tmp_path / "j"
    materialize(_c(mod, source_url=str(src), dest_url=str(dst), wildcard="*.csv", recursive=True, dest_format="jsonl"))
    assert sorted(p.relative_to(dst).as_posix() for p in dst.rglob("*.*")) == ["2026-01/a.jsonl", "2026-02/b.jsonl", "other/c.jsonl"]
    assert json.loads((dst / "2026-01" / "a.jsonl").read_text(encoding="utf-8").strip()) == {"id": 1, "name": "x"}
    dst2 = tmp_path / "j2"
    materialize(_c(mod, source_url=str(src), dest_url=str(dst2), wildcard="*.csv", recursive=True, copy_behavior="flatten",
                   dest_format="jsonl", dest_file_naming=".json"))
    assert sorted(p.name for p in dst2.iterdir()) == ["a.json", "b.json", "c.json"]


def test_merge_with_dest_format_writes_one_header(mod, src, tmp_path):
    out = tmp_path / "all.csv"
    materialize(_c(mod, source_url=str(src), dest_url=str(out), wildcard="*.csv", recursive=True, copy_behavior="merge",
                   dest_format="csv", dest_csv_delimiter="|", dest_csv_line_terminator="lf", dest_csv_quote_all=True))
    assert out.read_text(encoding="utf-8") == '"id"|"name"\n"1"|"x"\n"2"|"y"\n"3"|"z"\n'


def test_csv_gzip_output_and_read_options(mod, tmp_path):
    s = _write(tmp_path / "in.txt", b"001;NULL\n002;b\n")
    out = tmp_path / "o.csv.gz"
    materialize(_c(mod, source_url=str(s), dest_url=str(out), source_format="csv", csv_delimiter=";", header_row=None,
                   headerless_column_prefix="Prop_", read_as_text=True, null_value="NULL", dest_format="csv",
                   compression="gzip", dest_null_value="\\N", dest_csv_line_terminator="lf"))
    assert gzip.decompress(out.read_bytes()).decode("utf-8") == "Prop_0,Prop_1\n001,\\N\n002,b\n"


def test_json_options_and_path_mappings(mod, tmp_path):
    doc = {"customer": {"email": "a@b.com"}, "orders": [{"sku": "x/1", "qty": 2}, {"sku": "y", "qty": 3}]}
    s = _write(tmp_path / "in.json", json.dumps(doc).encode())
    out = tmp_path / "o.jsonl"
    materialize(_c(mod, source_url=str(s), dest_url=str(out), dest_format="jsonl", dest_json_escape_slashes=False,
                   json_path_mappings=[{"path": "$['customer']['email']", "column": "email"}, {"path": "['sku']", "column": "sku"}],
                   collection_reference="$['orders']"))
    lines = out.read_text(encoding="utf-8").splitlines()
    assert lines == ['{"email":"a@b.com","sku":"x/1"}', '{"email":"a@b.com","sku":"y"}']


def test_avro_round_trip(mod, tmp_path):
    s = _write(tmp_path / "in.csv", b"id,name\n1,x\n")
    out = tmp_path / "o.avro"
    materialize(_c(mod, source_url=str(s), dest_url=str(out), dest_format="avro"))
    back = tmp_path / "back.csv"
    materialize(_c(mod, source_url=str(out), dest_url=str(back), dest_format="csv", dest_csv_line_terminator="lf"))
    assert back.read_text(encoding="utf-8") == "id,name\n1,x\n"


def test_conversion_dry_run_writes_nothing(mod, src, tmp_path):
    dst = tmp_path / "none"
    md = _md(materialize(_c(mod, source_url=str(src), dest_url=str(dst), wildcard="*.csv", recursive=True, dest_format="parquet", dry_run=True)))
    assert not dst.exists() and md["files_matched"].value == 3


# ── table destination ────────────────────────────────────────────────────────────────────────────────────

@pytest.fixture()
def db(tmp_path, monkeypatch):
    path = tmp_path / "w.db"
    monkeypatch.setenv("COPY_TEST_DB", f"sqlite:///{path.as_posix()}")
    return path


def _rows(path, sql):
    with sqlite3.connect(path) as conn:
        return conn.execute(sql).fetchall()


def test_files_to_table_append_and_column_mapping(mod, src, db):
    c = _c(mod, source_url=str(src), wildcard="*.csv", recursive=True, dest_table="orders",
           table_url_env_var="COPY_TEST_DB", table_column_mapping={"name": "customer"})
    md = _md(materialize(c))
    assert _rows(db, "SELECT id, customer FROM orders ORDER BY id") == [(1, "x"), (2, "y"), (3, "z")]
    assert md["num_rows"].value == 3 and md["table"].value == "orders" and md["files_read"].value == 3
    materialize(c)
    assert _rows(db, "SELECT COUNT(*) FROM orders") == [(6,)]


def test_table_replace_fail_and_pre_sql(mod, tmp_path, db):
    s = _write(tmp_path / "one.csv", b"id\n7\n")
    base = dict(source_url=str(s), dest_table="t", table_url_env_var="COPY_TEST_DB")
    materialize(_c(mod, **base))
    materialize(_c(mod, **base, table_if_exists="replace"))
    assert _rows(db, "SELECT id FROM t") == [(7,)]
    with pytest.raises(dg.Failure, match="already exists"):
        materialize(_c(mod, **base, table_if_exists="fail"))
    materialize(_c(mod, **base, table_pre_sql="DELETE FROM t"))
    assert _rows(db, "SELECT id FROM t") == [(7,)]


def test_table_upsert_replaces_matching_rows(mod, tmp_path, db):
    first = _write(tmp_path / "a.csv", b"id,v\n1,old\n2,keep\n")
    second = _write(tmp_path / "b.csv", b"id,v\n1,new\n3,add\n")
    for f in (first, second):
        materialize(_c(mod, source_url=str(f), dest_table="u", table_url_env_var="COPY_TEST_DB",
                       table_if_exists="upsert", table_upsert_keys=["id"]))
    assert _rows(db, "SELECT id, v FROM u ORDER BY id") == [(1, "new"), (2, "keep"), (3, "add")]


def test_table_from_resource_connection_string(mod, tmp_path, db):
    class _Res:
        connection_string = os.environ["COPY_TEST_DB"]

    s = _write(tmp_path / "in.json", b'[{"id": 1}, {"id": 2}]')
    asset_def = _c(mod, source_url=str(s), dest_table="j", table_resource_key="warehouse").build_defs(context=None).assets[0]
    dg.materialize([asset_def], resources={"warehouse": dg.ResourceDefinition.hardcoded_resource(_Res())})
    assert _rows(db, "SELECT id FROM j ORDER BY id") == [(1,), (2,)]


def test_table_on_duckdb_get_connection_resource(mod, src, tmp_path):
    duckdb = pytest.importorskip("duckdb")
    path = str(tmp_path / "w.duckdb")

    class _Duck:
        def get_connection(self):
            return duckdb.connect(path)

    asset_def = _c(mod, source_url=str(src), wildcard="*.csv", recursive=True, dest_table="main.orders",
                   table_resource_key="duck", table_if_exists="upsert", table_upsert_keys=["id"]).build_defs(context=None).assets[0]
    for _ in range(2):
        dg.materialize([asset_def], resources={"duck": dg.ResourceDefinition.hardcoded_resource(_Duck())})
    with duckdb.connect(path) as conn:
        assert conn.execute("SELECT id FROM main.orders ORDER BY id").fetchall() == [(1,), (2,), (3,)]


def test_table_dry_run_needs_no_database(mod, src, monkeypatch):
    monkeypatch.delenv("COPY_TEST_DB", raising=False)
    md = _md(materialize(_c(mod, source_url=str(src), wildcard="*.csv", recursive=True, dest_table="t",
                            table_url_env_var="COPY_TEST_DB", dry_run=True)))
    assert md["dry_run"].value is True and md["files_matched"].value == 3


# ── verify_manifest and partitions ───────────────────────────────────────────────────────────────────────

def test_verify_manifest_check(mod, src, tmp_path):
    dst = tmp_path / "v"
    manifest = tmp_path / "manifest.json"
    entries = [{"file": "2026-01/a.csv", "md5": hashlib.md5(b"id,name\n1,x\n").hexdigest()},
               {"file": "2026-02/b.csv", "md5": "0" * 32},
               {"file": "missing.csv", "md5": "0" * 32}]
    manifest.write_text(json.dumps(entries), encoding="utf-8")
    defs = _c(mod, source_url=str(src), dest_url=str(dst), wildcard_folder="2026-*",
              verify_manifest={"path": str(manifest), "hash_field": "md5", "blocking": False}).build_defs(context=None)
    result = dg.materialize([*defs.assets, *defs.asset_checks], raise_on_error=False)
    evaluation = result.get_asset_check_evaluations()[0]
    assert evaluation.passed is False
    assert evaluation.metadata["missing_files"].value == ["missing.csv"]
    assert evaluation.metadata["hash_mismatches"].value == ["2026-02/b.csv"]


def test_partitioned_copy_with_template_vars(mod, tmp_path):
    root = tmp_path / "p"
    _write(root / "2026-03-01.csv", b"a")
    _write(root / "2026-03-02.csv", b"b")
    c = _c(mod, source_url=str(root / "{partition_key}.csv"), dest_url=str(tmp_path / "out" / "{partition_key}.csv"),
           template_vars=True, partition_type="daily", partition_start="2026-03-01")
    assert isinstance(c.build_defs(context=None).assets[0].partitions_def, dg.DailyPartitionsDefinition)
    materialize(c, partition_key="2026-03-02")
    assert [p.name for p in (tmp_path / "out").iterdir()] == ["2026-03-02.csv"]


# ── defaults and validation ──────────────────────────────────────────────────────────────────────────────

def test_new_fields_default_to_plain_copy(mod):
    c = _c(mod, source_url="a", dest_url="b")
    assert (c.copy_behavior, c.dest_format, c.dest_table, c.wildcard_folder, c.partition_type, c.verify_manifest) == (
        "preserve", None, None, None, None, None)
    assert c.build_defs(context=None).assets[0].partitions_def is None


@pytest.mark.parametrize("kwargs, message", [
    (dict(dest_url="b", dest_table="t", table_url_env_var="X"), "not both"),
    (dict(dest_table="t"), "exactly one of table_resource_key"),
    (dict(dest_url="b", table_schema="s"), "only apply with dest_table"),
    (dict(dest_table="t", table_url_env_var="X", mode="sync"), "file destinations"),
    (dict(dest_table="t", table_url_env_var="X", table_if_exists="upsert"), "needs table_upsert_keys"),
    (dict(dest_url="b", csv_delimiter=";"), "only apply when the files are read"),
    (dict(dest_url="b", dest_csv_header=False), "only apply with dest_format"),
    (dict(dest_url="b", copy_behavior="flatten"), "needs wildcard"),
    (dict(dest_url="b", wildcard="*", mode="sync", copy_behavior="merge"), "copy_behavior='preserve'"),
    (dict(dest_url="b", modified_after="2026-01-01"), "needs wildcard"),
    (dict(dest_url="b", wildcard="*", modified_after="yesterday"), "ISO-8601"),
    (dict(dest_url="b", compression="snappy"), "compression must be one of"),
    (dict(dest_url="b", dest_format="csv", compression="snappy"), "compression must be one of"),
    (dict(dest_url="b", wildcard="*", copy_behavior="merge", merge_skip_header_rows=True, dest_format="csv"), "merge_skip_header_rows"),
    (dict(dest_url="b", verify_manifest={"path": "m.json"}), "hash_field"),
    (dict(dest_url="b", dest_format="csv", dest_file_naming="json"), "dest_file_naming"),
])
def test_validation(mod, kwargs, message):
    with pytest.raises(ValueError, match=message):
        _c(mod, source_url="a", **kwargs)


def test_parquet_accepts_format_codec(mod):
    assert _c(mod, source_url="a", dest_url="b", dest_format="parquet", compression="zstd").compression == "zstd"


def test_memory_filesystem_to_table(mod, db):
    fs = fsspec.filesystem("memory")
    fs.pipe("/tbl/in.csv", b"id\n5\n")
    try:
        materialize(_c(mod, source_url="memory://tbl/in.csv", dest_table="m", table_url_env_var="COPY_TEST_DB", after_transfer="delete"))
        assert _rows(db, "SELECT id FROM m") == [(5,)]
        assert not fs.exists("/tbl/in.csv")
    finally:
        fs.rm("/tbl", recursive=True) if fs.exists("/tbl") else None


def test_read_frame_detects_compressed_csv(mod, tmp_path):
    s = _write(tmp_path / "in.csv.gz", gzip.compress(b"id\n9\n"))
    c = _c(mod, source_url=str(s), dest_url=str(tmp_path / "o.csv"), dest_format="csv")
    fs = fsspec.filesystem("file")
    assert mod._read_frame(c, fs, str(s))["id"].tolist() == [9]

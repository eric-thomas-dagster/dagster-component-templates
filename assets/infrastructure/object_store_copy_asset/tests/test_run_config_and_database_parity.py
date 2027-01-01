"""What object_store_copy_asset took over from s3/adls/gcs/sftp_to_database_asset: the file named by a storage
monitor's run config, the extra read options, preview / lineage / partition-date metadata, single_run backfills,
Redshift COPY and SFTP known_hosts checking -- plus operation='create_directory'."""
import gzip
import importlib
import io
import json
import pathlib
import sqlite3

import dagster as dg
import fsspec
import pandas as pd
import pytest

from .conftest import materialize

ROOT = pathlib.Path(__file__).resolve().parents[4]


def _md(result):
    return result.get_asset_materialization_events()[0].materialization.metadata


def _c(mod, **kw):
    return mod.ObjectStoreCopyAssetComponent(asset_name="t", **kw)


def _write(path, data: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    return path


@pytest.fixture()
def db(tmp_path, monkeypatch):
    path = tmp_path / "w.db"
    monkeypatch.setenv("COPY_TEST_DB", f"sqlite:///{path.as_posix()}")
    return path


def _rows(path, sql):
    with sqlite3.connect(path) as conn:
        return conn.execute(sql).fetchall()


@pytest.fixture()
def mem():
    fs = fsspec.filesystem("memory")
    yield fs
    for root in ("/landing", "/out"):
        if fs.exists(root):
            fs.rm(root, recursive=True)


def _run(c, op_config):
    return materialize(c, run_config={"ops": {"t": {"config": op_config}}})


# ── run config from the storage monitors (the exact shapes they send) ────────────────────────────────────────

S3_MONITOR = {"bucket": "landing", "key": "inbox/2026/a.csv", "size": 12, "etag": "abc",
              "last_modified": "2026-01-01T00:00:00+00:00", "prefix": "inbox/", "region": ""}
GCS_MONITOR = {"bucket": "landing", "name": "inbox/2026/a.csv", "size": 12, "etag": "abc", "updated": "2026-01-01T00:00:00+00:00",
               "content_type": "text/csv", "prefix": "inbox/", "project": ""}
ADLS_MONITOR = {"container_name": "landing", "blob_name": "inbox/2026/a.csv", "blob_size": 12}
SFTP_MONITOR = {"remote_path": "/landing/inbox/2026/a.csv", "filename": "a.csv", "file_size": 12, "modified_time": 1767225600}


def test_monitor_sources_still_send_these_keys():
    """The shapes above are copied from the monitors; fail if a monitor stops sending one of the path keys."""
    expected = {
        "s3_monitor": ['"bucket": bucket_name', '"key": key'],
        "gcs_monitor": ['"bucket": bucket_name', '"name": blob.name'],
        "adls_monitor": ['"container_name": container_name', '"blob_name": file_path', '"blob_size": size'],
        "sftp_monitor": ['"remote_path": full_path', '"filename": name', '"file_size": size', '"modified_time": int(mtime)'],
    }
    for sensor, needles in expected.items():
        path = ROOT / "sensors" / sensor / "component.py"
        if not path.exists():  # components can be installed one at a time
            continue
        text = path.read_text(encoding="utf-8")
        for needle in needles:
            assert needle in text, (sensor, needle)


# memory:// treats the "host" as the first folder, so the sftp path here is relative to it
@pytest.mark.parametrize("shape", [S3_MONITOR, GCS_MONITOR, ADLS_MONITOR, dict(SFTP_MONITOR, remote_path="/inbox/2026/a.csv")],
                         ids=["s3", "gcs", "adls", "sftp"])
def test_each_monitor_shape_loads_its_file_into_a_table(mod, mem, db, shape):
    mem.pipe("/landing/inbox/2026/a.csv", b"id,v\n1,x\n2,y\n")
    mem.pipe("/landing/inbox/2026/other.csv", b"id,v\n9,z\n")
    c = _c(mod, source_url="memory://landing/inbox/", wildcard="*.csv", recursive=True,
           dest_table="orders", table_url_env_var="COPY_TEST_DB")
    md = _md(_run(c, shape))
    assert _rows(db, "SELECT id FROM orders ORDER BY id") == [(1,), (2,)]  # only the file the sensor named
    assert md["run_config_files"].value == ["memory://landing/inbox/2026/a.csv"]


def test_run_config_url_keeps_scheme_and_account_host(mod):
    f = mod._run_config_url
    assert f("s3://default/in/", S3_MONITOR) == "s3://landing/inbox/2026/a.csv"
    assert f("gs://default/in/", GCS_MONITOR) == "gs://landing/inbox/2026/a.csv"
    assert f("abfss://raw@acct.dfs.core.windows.net/in", ADLS_MONITOR) == "abfss://landing@acct.dfs.core.windows.net/inbox/2026/a.csv"
    assert f("az://raw/in", ADLS_MONITOR) == "az://landing/inbox/2026/a.csv"
    assert f("sftp://svc@partner.example.com:2222/outbound", SFTP_MONITOR) == "sftp://svc@partner.example.com:2222/landing/inbox/2026/a.csv"
    assert f("/data/in", {"remote_path": "/data/in/x.csv"}) == "/data/in/x.csv"
    assert f("s3://a/b", {"source_url": "gs://x/y.csv"}) == "gs://x/y.csv"
    assert f("s3://a/b", {"size": 3}) is None
    with pytest.raises(dg.Failure, match="no key/path"):
        f("s3://a/b", {"bucket": "a"})


def test_run_config_single_file_replaces_source_url(mod, mem):
    mem.pipe("/landing/inbox/2026/a.csv", b"abc")
    c = _c(mod, source_url="memory://landing/placeholder.csv", dest_url="memory://out/latest.csv")
    _run(c, S3_MONITOR)
    assert mem.cat("/out/latest.csv") == b"abc"


def test_run_config_in_wildcard_mode_copies_only_that_file_and_deletes_nothing(mod, mem):
    mem.pipe("/landing/inbox/2026/a.csv", b"a")
    mem.pipe("/landing/inbox/2026/b.csv", b"b")
    mem.pipe("/out/keep.csv", b"k")
    c = _c(mod, source_url="memory://landing/inbox", dest_url="memory://out", wildcard="*.csv", recursive=True,
           mode="sync", after_transfer="delete")
    _run(c, S3_MONITOR)
    assert mem.cat("/out/2026/a.csv") == b"a" and mem.exists("/out/keep.csv") and not mem.exists("/out/2026/b.csv")
    assert not mem.exists("/landing/inbox/2026/a.csv") and mem.exists("/landing/inbox/2026/b.csv")


def test_run_config_files_list_loads_every_file(mod, mem, db):
    mem.pipe("/landing/k/1.csv", b"id\n1\n")
    mem.pipe("/landing/k/2.csv", b"id\n2\n")
    c = _c(mod, source_url="memory://landing/k/1.csv", dest_table="b", table_url_env_var="COPY_TEST_DB")
    _run(c, {"files": [{"bucket": "landing", "key": "k/1.csv"}, {"bucket": "landing", "key": "k/2.csv"}]})
    assert _rows(db, "SELECT id FROM b ORDER BY id") == [(1,), (2,)]


def test_several_run_config_files_need_a_folder_destination(mod, mem):
    c = _c(mod, source_url="memory://landing/x.csv", dest_url="memory://out/x.csv")
    with pytest.raises(dg.Failure, match="needs wildcard"):
        _run(c, {"files": [{"bucket": "landing", "key": "a"}, {"bucket": "landing", "key": "b"}]})


def test_no_run_config_is_unchanged(mod, mem):
    mem.pipe("/landing/plain.csv", b"p")
    materialize(_c(mod, source_url="memory://landing/plain.csv", dest_url="memory://out/plain.csv"))
    assert mem.cat("/out/plain.csv") == b"p"


# ── read options ─────────────────────────────────────────────────────────────────────────────────────────────

def _frame(mod, tmp_path, name, data, **kw):
    s = _write(tmp_path / name, data)
    c = _c(mod, source_url=str(s), dest_url=str(tmp_path / "o.csv"), dest_format="csv", **kw)
    return mod._read_frame(c, fsspec.filesystem("file"), str(s))


def test_dtype_mapping_dict_and_json_string(mod, tmp_path):
    for mapping in ({"zip": "str", "amt": "float64"}, '{"zip": "str", "amt": "float64"}'):
        df = _frame(mod, tmp_path, "d.csv", b"zip,amt\n00123,5\n", dtype_mapping=mapping)
        assert df["zip"].tolist() == ["00123"] and str(df["amt"].dtype) == "float64"
    df = _frame(mod, tmp_path, "d.json", b'[{"zip": "007"}]', dtype_mapping={"zip": "str"})
    assert df["zip"].tolist() == ["007"]


def test_json_orient(mod, tmp_path):
    df = _frame(mod, tmp_path, "s.json", b'{"columns": ["a", "b"], "data": [[1, 2], [3, 4]]}', json_orient="split")
    assert df.to_dict("list") == {"a": [1, 3], "b": [2, 4]}


def test_json_lines_true_and_auto(mod, tmp_path):
    assert _frame(mod, tmp_path, "l.json", b'{"a": 1}\n{"a": 2}\n', json_lines=True)["a"].tolist() == [1, 2]
    for data, expected in ((b'{"a": 1}\n{"a": 2}\n', [1, 2]), (b'[{"a": 3}, {"a": 4}]', [3, 4]), (b'{"a": 5}', [5])):
        assert _frame(mod, tmp_path, "auto.json", data, json_lines="auto")["a"].tolist() == expected


def test_json_native_types(mod, tmp_path):
    df = _frame(mod, tmp_path, "n.json", b'[{"id": "001", "n": 1, "o": {"x": 2}}, {"id": "002", "tags": [1]}]', json_native_types=True)
    assert df["id"].tolist() == ["001", "002"] and str(df["n"].dtype) == "Int64" and df["o.x"].tolist()[0] == 2
    assert df["tags"].tolist()[1] == "[1]"


def test_excel_sheet_name_header_and_text(mod, tmp_path):
    pytest.importorskip("openpyxl")
    buf = io.BytesIO()
    with pd.ExcelWriter(buf) as xw:
        pd.DataFrame({"x": [1]}).to_excel(xw, sheet_name="First", index=False)
        pd.DataFrame({"zip": ["00123"], "n": [7]}).to_excel(xw, sheet_name="Orders", index=False)
    df = _frame(mod, tmp_path, "w.xlsx", buf.getvalue(), sheet_name="Orders", read_as_text=True)
    assert df.to_dict("list") == {"zip": ["00123"], "n": ["7"]}
    assert _frame(mod, tmp_path, "w.xlsx", buf.getvalue(), sheet_name=1)["n"].tolist() == [7]


def test_row_delimiter_and_source_compression(mod, tmp_path):
    assert _frame(mod, tmp_path, "r.csv", b"a,b\r1,2\r3,4", row_delimiter="\r")["a"].tolist() == [1, 3]
    df = _frame(mod, tmp_path, "noext", gzip.compress(b"a\n5\n"), source_format="csv", source_compression="gzip")
    assert df["a"].tolist() == [5]


# ── metadata parity ──────────────────────────────────────────────────────────────────────────────────────────

def test_preview_metadata_and_row_count(mod, tmp_path, db):
    s = _write(tmp_path / "p.csv", b"id,v\n1,a\n2,b\n")
    md = _md(materialize(_c(mod, source_url=str(s), dest_table="p", table_url_env_var="COPY_TEST_DB",
                            include_preview_metadata=True, preview_rows=1)))
    assert md["preview"].value.splitlines()[0] == "| id | v |" and len(md["preview"].value.splitlines()) == 3
    assert md["dagster/row_count"].value == 2
    assert "preview" not in _md(materialize(_c(mod, source_url=str(s), dest_table="p", table_url_env_var="COPY_TEST_DB")))


def test_column_lineage_metadata(mod, tmp_path):
    s = _write(tmp_path / "a.bin", b"x")
    c = _c(mod, source_url=str(s), dest_url=str(tmp_path / "b.bin"), deps=["raw/orders"], column_lineage={"total": ["price", "qty"]})
    deps = _md(materialize(c))["dagster/column_lineage"].value.deps_by_column
    assert [(d.asset_key.to_user_string(), d.column_name) for d in deps["total"]] == [("raw/orders", "price"), ("raw/orders", "qty")]
    with pytest.warns(UserWarning, match="column_lineage ignored"):
        _c(mod, source_url=str(s), dest_url="b", column_lineage={"v": ["x"]}).build_defs(context=None)


def test_partition_date_column_keeps_the_partition_rows(mod, tmp_path, db):
    s = _write(tmp_path / "all.csv", b"id,day\n1,2026-03-01\n2,2026-03-02\n3,2026-03-02T23:59:00\n4,2026-03-03\n")
    c = _c(mod, source_url=str(s), dest_table="d", table_url_env_var="COPY_TEST_DB", partition_type="daily",
           partition_start="2026-03-01", partition_date_column="day")
    materialize(c, partition_key="2026-03-02")
    assert _rows(db, "SELECT id FROM d ORDER BY id") == [(2,), (3,)]


def test_backfill_single_run_loads_every_partition_once(mod, tmp_path, db):
    for day, ident in (("2026-03-01", 1), ("2026-03-02", 2), ("2026-03-03", 3)):
        _write(tmp_path / "in" / f"{day}.csv", f"id\n{ident}\n".encode())
    c = _c(mod, source_url=str(tmp_path / "in" / "{partition_key}.csv"), template_vars=True, dest_table="r",
           table_url_env_var="COPY_TEST_DB", table_if_exists="replace", partition_type="daily",
           partition_start="2026-03-01", backfill_policy="single_run")
    asset_def = c.build_defs(context=None).assets[0]
    assert asset_def.backfill_policy == dg.BackfillPolicy.single_run()
    result = dg.materialize([asset_def], tags={"dagster/asset_partition_range_start": "2026-03-01",
                                               "dagster/asset_partition_range_end": "2026-03-03"})
    assert _rows(db, "SELECT id FROM r ORDER BY id") == [(1,), (2,), (3,)]  # one replace, every partition's rows
    md = _md(result)
    assert md["partition_keys"].value == ["2026-03-01", "2026-03-02", "2026-03-03"] and md["num_rows"].value == 3


def test_backfill_single_run_with_a_table_per_partition(mod, tmp_path, db):
    for key in ("acme", "globex"):
        _write(tmp_path / "in" / f"{key}.csv", f"name\n{key}\n".encode())
    c = _c(mod, source_url=str(tmp_path / "in" / "{partition_key}.csv"), template_vars=True, dest_table="t_{partition_key}",
           table_url_env_var="COPY_TEST_DB", partition_type="static", partition_values=["acme", "globex"], backfill_policy="single_run")
    md = _md(dg.materialize([c.build_defs(context=None).assets[0]],
                            tags={"dagster/asset_partition_range_start": "acme", "dagster/asset_partition_range_end": "globex"}))
    assert _rows(db, "SELECT name FROM t_acme") == [("acme",)] and _rows(db, "SELECT name FROM t_globex") == [("globex",)]
    assert md["table"].value == ["t_acme", "t_globex"]


def test_backfill_multi_run_policy(mod):
    c = _c(mod, source_url="a", dest_url="b", partition_type="daily", partition_start="2026-01-01",
           backfill_policy="multi_run", backfill_policy_max_partitions_per_run=7)
    assert c.build_defs(context=None).assets[0].backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=7)
    assert _c(mod, source_url="a", dest_url="b", backfill_policy="single_run").build_defs(context=None).assets[0].backfill_policy is None


# ── Redshift COPY ────────────────────────────────────────────────────────────────────────────────────────────

class _FakeRedshift:
    dialect = "redshift"

    def __init__(self):
        self.sql = []

    def begin(self):
        import contextlib
        outer = self

        class _Conn:
            def exec_driver_sql(self, sql):
                outer.sql.append(sql)

                class _R:
                    def scalar(self):
                        return 4
                return _R()

        return contextlib.nullcontext(_Conn())

    def dispose(self):
        pass


@pytest.fixture()
def s3_as_memory(monkeypatch):
    """s3:// served by an in-memory filesystem, so the plan is built without s3fs or AWS."""
    from fsspec.implementations.memory import MemoryFileSystem

    class _S3(MemoryFileSystem):
        protocol = ("s3",)
        store = {}
        pseudo_dirs = [""]

        @classmethod
        def _strip_protocol(cls, path):
            path = path[len("s3://"):] if path.startswith("s3://") else path
            return "/" + path.lstrip("/")

    reg = importlib.import_module("fsspec.registry")
    monkeypatch.setitem(reg._registry, "s3", _S3)
    return _S3()


def _redshift_run(mod, engine, run_config=None, **kw):
    class _Res:
        def get_engine(self):
            return engine

    asset_def = _c(mod, dest_table="orders", table_schema="raw", table_resource_key="rs", table_load_method="redshift_copy",
                   redshift_iam_role="arn:aws:iam::123:role/copy", **kw).build_defs(context=None).assets[0]
    return dg.materialize([asset_def], resources={"rs": dg.ResourceDefinition.hardcoded_resource(_Res())}, run_config=run_config)


def test_redshift_copy_append_per_file(mod, s3_as_memory):
    s3_as_memory.pipe("bkt/in/a.csv.gz", b"x")
    s3_as_memory.pipe("bkt/in/b.tsv", b"x")
    eng = _FakeRedshift()
    files = {"ops": {"t": {"config": {"files": [{"bucket": "bkt", "key": "in/a.csv.gz"}, {"bucket": "bkt", "key": "in/b.tsv"}]}}}}
    md = _md(_redshift_run(mod, eng, files, source_url="s3://bkt/in/a.csv.gz", redshift_copy_options="MAXERROR 3", table_pre_sql="SELECT 1"))
    copies = [q for q in eng.sql if q.startswith("COPY")]
    assert eng.sql[0] == "SELECT 1"
    assert copies == [
        "COPY raw.orders FROM 's3://bkt/in/a.csv.gz' IAM_ROLE 'arn:aws:iam::123:role/copy' FORMAT AS CSV IGNOREHEADER 1 GZIP MAXERROR 3",
        "COPY raw.orders FROM 's3://bkt/in/b.tsv' IAM_ROLE 'arn:aws:iam::123:role/copy' FORMAT AS CSV DELIMITER '\\t' IGNOREHEADER 1 MAXERROR 3",
    ]
    assert md["num_rows"].value == 8 and md["table_load_method"].value == "redshift_copy"


def test_redshift_copy_upsert_and_replace(mod, s3_as_memory):
    s3_as_memory.pipe("bkt/p.parquet", b"x")
    eng = _FakeRedshift()
    _redshift_run(mod, eng, source_url="s3://bkt/p.parquet", table_if_exists="upsert", table_upsert_keys=["id"])
    staging = eng.sql[0].split()[3]
    assert eng.sql[0] == f"CREATE TEMP TABLE {staging} (LIKE raw.orders)"
    assert eng.sql[1].startswith(f"COPY {staging} FROM 's3://bkt/p.parquet'") and eng.sql[1].endswith("FORMAT AS PARQUET")
    assert eng.sql[3:] == [f"DELETE FROM raw.orders USING {staging} WHERE raw.orders.id = {staging}.id",
                           f"INSERT INTO raw.orders SELECT * FROM {staging}", f"DROP TABLE {staging}"]
    eng = _FakeRedshift()
    _redshift_run(mod, eng, source_url="s3://bkt/p.parquet", table_if_exists="replace")
    assert eng.sql[0] == "TRUNCATE TABLE raw.orders"


@pytest.mark.parametrize("kwargs, message", [
    (dict(source_url="gs://b/k.csv"), "needs an s3:// source_url"),
    (dict(source_url="s3://b/k.csv", redshift_iam_role=None), "needs redshift_iam_role"),
    (dict(source_url="s3://b/k.csv", table_if_exists="fail"), "append, replace or upsert"),
    (dict(source_url="s3://b/k.csv", table_column_mapping={"a": "b"}), "table_column_mapping"),
])
def test_redshift_copy_validation(mod, kwargs, message):
    base = dict(dest_table="t", table_url_env_var="X", table_load_method="redshift_copy", redshift_iam_role="arn")
    with pytest.raises(ValueError, match=message):
        _c(mod, **{**base, **kwargs})


def test_redshift_options_need_redshift_copy(mod):
    with pytest.raises(ValueError, match="need table_load_method='redshift_copy'"):
        _c(mod, source_url="s3://b/k", dest_table="t", table_url_env_var="X", redshift_iam_role="arn")


# ── SFTP known_hosts ─────────────────────────────────────────────────────────────────────────────────────────

def test_sftp_known_hosts_policy(mod, tmp_path):
    paramiko = pytest.importorskip("paramiko")
    known, other = paramiko.RSAKey.generate(1024), paramiko.RSAKey.generate(1024)
    keys = paramiko.HostKeys()
    keys.add("[partner.example.com]:2222", known.get_name(), known)
    path = tmp_path / "known_hosts"
    keys.save(str(path))
    c = _c(mod, source_url="sftp://partner.example.com:2222/out/a.csv", dest_url="/tmp/a.csv", sftp_known_hosts=str(path))
    policy = mod._storage_options(c, "source")["host_key_policy"]
    policy.missing_host_key(None, "[partner.example.com]:2222", known)  # accepted
    with pytest.raises(paramiko.SSHException, match="not in"):
        policy.missing_host_key(None, "[partner.example.com]:2222", other)
    with pytest.raises(paramiko.SSHException, match="not in"):
        policy.missing_host_key(None, "elsewhere.example.com", known)
    assert "host_key_policy" not in mod._storage_options(c, "dest")  # a local destination
    assert "host_key_policy" not in mod._storage_options(_c(mod, source_url="sftp://h/a", dest_url="b"), "source")


# ── operation: create_directory ──────────────────────────────────────────────────────────────────────────────

def test_create_directory_local(mod, tmp_path):
    target = tmp_path / "a" / "b" / "c"
    c = _c(mod, operation="create_directory", dest_url=str(target))
    md = _md(materialize(c))
    assert target.is_dir() and md["created"].value is True
    assert _md(materialize(c))["created"].value is False  # an existing folder is used
    with pytest.raises(dg.Failure, match="already exists"):
        materialize(_c(mod, operation="create_directory", dest_url=str(target), fail_if_directory_exists=True))


def test_create_directory_memory_and_dry_run(mod, mem):
    md = _md(materialize(_c(mod, operation="create_directory", dest_url="memory://out/new", dry_run=True)))
    assert md["dry_run"].value is True and not mem.exists("/out/new")
    materialize(_c(mod, operation="create_directory", dest_url="memory://out/new"))
    assert mem.isdir("/out/new")
    mem.pipe("/out/file.txt", b"x")
    with pytest.raises(dg.Failure, match="is a file"):
        materialize(_c(mod, operation="create_directory", dest_url="memory://out/file.txt"))


def test_create_directory_with_template_vars(mod, tmp_path):
    c = _c(mod, operation="create_directory", dest_url=str(tmp_path / "{partition_key}"), template_vars=True,
           partition_type="static", partition_values=["x"])
    materialize(c, partition_key="x")
    assert (tmp_path / "x").is_dir()


@pytest.mark.parametrize("kwargs, message", [
    (dict(operation="create_directory", dest_url="d", source_url="s"), "leave source_url unset"),
    (dict(operation="create_directory", dest_url="d", wildcard="*"), "leave wildcard unset"),
    (dict(operation="create_directory"), "needs dest_url"),
    (dict(source_url="s", dest_url="d", fail_if_directory_exists=True), "needs operation='create_directory'"),
    (dict(dest_url="d"), "source_url is required"),
])
def test_create_directory_validation(mod, kwargs, message):
    with pytest.raises(ValueError, match=message):
        _c(mod, **kwargs)


# ── validation of the new options ────────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("kwargs, message", [
    (dict(dest_url="b", dtype_mapping={"a": "str"}), "only apply when the files are read"),
    (dict(dest_url="b", json_lines=True), "only apply when the files are read"),
    (dict(dest_url="b", dest_format="csv", row_delimiter="\r\n"), "one character"),
    (dict(dest_url="b", dest_format="csv", partition_date_column="d"), "time-partitioned"),
    (dict(dest_url="b", dest_format="csv", dtype_mapping="{not json"), "not a mapping or valid JSON"),
])
def test_new_option_validation(mod, kwargs, message):
    with pytest.raises(ValueError, match=message):
        _c(mod, source_url="a", **kwargs)


def test_new_options_default_to_todays_behaviour(mod):
    c = _c(mod, source_url="a", dest_url="b")
    assert (c.operation, c.table_load_method, c.json_lines, c.json_native_types, c.dtype_mapping, c.backfill_policy,
            c.sftp_known_hosts, c.include_preview_metadata, c.partition_date_column) == (
        "copy", "insert", False, False, None, None, None, False, None)
    assert json.dumps(mod._storage_options(c, "source")) == "{}"


def test_run_config_dest_url_replaces_the_destination(tmp_path):
    import importlib.util
    import pathlib

    import dagster as dg

    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("osca_dest_url", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    (tmp_path / "a.txt").write_text("a", encoding="utf-8")
    (tmp_path / "b.txt").write_text("b", encoding="utf-8")
    c = mod.ObjectStoreCopyAssetComponent(asset_name="copy", source_url=str(tmp_path / "a.txt"), dest_url=str(tmp_path / "x.txt"))
    defs = c.build_defs(None)
    for config, dest, text in (({"dest_url": str(tmp_path / "y.txt")}, "y.txt", "a"),
                               ({"source_url": str(tmp_path / "b.txt"), "dest_url": str(tmp_path / "z.txt")}, "z.txt", "b")):
        assert dg.materialize(list(defs.assets), run_config={"ops": {"copy": {"config": config}}}).success
        assert (tmp_path / dest).read_text(encoding="utf-8") == text
    assert not (tmp_path / "x.txt").exists()


def test_a_plain_copy_loads_with_the_preview_on(mod, tmp_path):
    """Tools switch the preview on for every step; a copy that doesn't open the files has nothing to show, and still copies."""
    (tmp_path / "a").mkdir()
    (tmp_path / "a/x.bin").write_bytes(b"1")
    made = mod.ObjectStoreCopyAssetComponent(asset_name="c", source_url=str(tmp_path / "a"), dest_url=str(tmp_path / "b"), wildcard="*", include_preview_metadata=True)
    defs = made.build_defs(None)
    assert dg.materialize(list(defs.assets)).success and (tmp_path / "b/x.bin").read_bytes() == b"1"

"""The steps that read and save files open a bucket with the project's connection (`bucket_resource_key`), so that a pipeline finds its files
where the project runs. The bucket is a stand-in that refuses whoever doesn't bring the right key."""
import importlib.util
import json
import sys
from pathlib import Path

import dagster as dg
import fsspec
import pandas as pd
import pytest

spec = importlib.util.spec_from_file_location("locked_bucket", Path(__file__).with_name("test_bucket_connections.py"))
other = importlib.util.module_from_spec(spec)
spec.loader.exec_module(other)
ROOT, LockedBucket, _refused, connection, load = other.ROOT, other.LockedBucket, other._refused, other.connection, other.load

KEY = {"key": "the-key", "secret": "the-secret"}
ROWS = pd.DataFrame({"id": [1, 2], "name": ["mug", "teapot"]})


@pytest.fixture(autouse=True)
def bucket(monkeypatch):
    monkeypatch.setitem(sys.modules["fsspec.registry"]._registry, "s3", LockedBucket)
    monkeypatch.setenv("BUCKET_KEY", "the-key")
    monkeypatch.setenv("BUCKET_SECRET", "the-secret")
    LockedBucket.store.clear()


def put(name, text):
    with fsspec.open(f"s3://shop/{name}", "w", encoding="utf-8", **KEY) as f:
        f.write(text)


def names():
    return sorted(k.lstrip("/") for k in LockedBucket.store)


def run(where, _rows=ROWS, **settings):
    m = load(next((ROOT / "assets").glob(f"*/{where}/component.py")))
    cls = next(c for n, c in vars(m).items() if n.endswith("Component") and isinstance(c, type) and c.__module__ == m.__name__)

    @dg.asset(name="rows")
    def rows():
        return _rows

    defs = dg.Definitions.merge(cls(asset_name="made", **settings).build_defs(None), connection())
    return m, dg.materialize([rows, *defs.assets], resources=defs.resources)


def refused(*a, **k):
    with pytest.raises(Exception) as e:
        run(*a, **k)
    return _refused(e.value)


def test_reads_a_table():
    put("in/orders.csv", "id,name\n1,mug\n")
    assert refused("file_ingestion", file_path="s3://shop/in/orders.csv")
    _, r = run("file_ingestion", file_path="s3://shop/in/orders.csv", bucket_resource_key="store")
    assert r.output_for_node("made").to_dict("records") == [{"id": 1, "name": "mug"}]


def test_lists_a_folder_and_brings_the_files(tmp_path):
    put("photos/a.jpg", "a")
    put("photos/b.txt", "b")
    assert refused("file_lister", path="s3://shop/photos/*.jpg")
    _, r = run("file_lister", path="s3://shop/photos/*.jpg", bucket_resource_key="store", download_dir=str(tmp_path))
    df = r.output_for_node("made")
    assert list(df["filename"]) == ["a.jpg"] and open(df["local_path"][0], encoding="utf-8").read() == "a"


@pytest.mark.parametrize("more", [{}, {"freeze_panes": [1, 0]}, {"if_sheet_exists": "replace"}])
def test_saves_an_excel_file(more):
    m = load(ROOT / "assets/sinks/dataframe_to_excel/component.py")
    if "if_sheet_exists" in more and "if_sheet_exists" not in m.DataframeToExcelComponent.model_fields:
        pytest.skip("no such setting")
    assert refused("dataframe_to_excel", upstream_asset_key="rows", file_path="s3://shop/out.xlsx", **more)
    for _ in range(2):
        run("dataframe_to_excel", upstream_asset_key="rows", file_path="s3://shop/out.xlsx", bucket_resource_key="store", **more)
    with fsspec.open("s3://shop/out.xlsx", "rb", **KEY) as f:
        assert pd.read_excel(f).equals(ROWS)


@pytest.mark.parametrize("more", [{}, {"delimiter": "", "columns": ["name"]}])
def test_saves_a_csv_file(more):
    assert refused("dataframe_to_csv", upstream_asset_key="rows", file_path="s3://shop/out.csv", **more)
    run("dataframe_to_csv", upstream_asset_key="rows", file_path="s3://shop/out.csv", bucket_resource_key="store", **more)
    with fsspec.open("s3://shop/out.csv", "r", encoding="utf-8", **KEY) as f:
        assert "teapot" in f.read()


def test_its_own_options_go_first():
    run("dataframe_to_csv", upstream_asset_key="rows", file_path="s3://shop/out.csv", storage_options=KEY)
    assert names() == ["shop/out.csv"]


def test_remembers_answers():
    m = load(ROOT / "assets/ai/data_enricher/component.py")
    said = []
    log = type("L", (), {"warning": staticmethod(said.append)})
    assert m._read_answers("s3://shop/.answers/a.json", log) == {} and "Access Denied" in said.pop()
    m._BUCKET_LOGIN.set(m._bucket_login(type("C", (), {"storage_options": KEY})()))
    m._write_answers("s3://shop/.answers/a.json", {"a": 1}, log)
    assert m._read_answers("s3://shop/.answers/a.json", log) == {"a": 1} and not said
    d = m.DataEnricherComponent(asset_name="made", upstream_asset_key="rows", model="gpt-5.4-mini", enrichment_fields={"x": "y"},
                                remember_answers_in="s3://shop/.answers/a.json", bucket_resource_key="store").build_defs(None)
    assert next(iter(d.assets)).required_resource_keys >= {"store"}


@pytest.mark.parametrize("more", [{}, {"timeout_seconds": 30}])
def test_copies_a_folder_into_the_bucket(tmp_path, more):
    (tmp_path / "one.txt").write_text("1", encoding="utf-8")
    to = {"source_url": str(tmp_path), "wildcard": "*", "dest_url": "s3://shop/pictures", **more}
    assert refused("object_store_copy_asset", **to)
    run("object_store_copy_asset", **to, bucket_resource_key="store")
    assert names() == ["shop/pictures/one.txt"]


def test_a_file_on_this_computer_never_gets_the_sign_in(tmp_path):
    here = tmp_path / "orders.csv"
    here.write_text("id\n1\n", encoding="utf-8")
    _, r = run("file_ingestion", file_path=str(here), bucket_resource_key="store")
    assert len(r.output_for_node("made")) == 1
    run("dataframe_to_csv", upstream_asset_key="rows", file_path=str(tmp_path / "o.csv"), bucket_resource_key="store")
    run("dataframe_to_excel", upstream_asset_key="rows", file_path=str(tmp_path / "o.xlsx"), bucket_resource_key="store")


def test_reads_every_csv_file_of_a_folder():
    put("in/may.csv", "id,name\n1,mug\n")
    put("in/june.csv", "id;name\n2;pot\n")
    put("in/notes.txt", "no")
    assert refused("dataframe_from_csv", file_path="s3://shop/in/*.csv")
    _, r = run("dataframe_from_csv", file_path="s3://shop/in/*.csv", file_name_field="file", bucket_resource_key="store")
    assert r.output_for_node("made").to_dict("records") == [{"id": 2, "name": "pot", "file": "june.csv"}, {"id": 1, "name": "mug", "file": "may.csv"}]
    _, r = run("dataframe_from_csv", file_path="s3://shop/in/may.csv", bucket_resource_key="store")
    assert len(r.output_for_node("made")) == 1
    with pytest.raises(FileNotFoundError):
        run("dataframe_from_csv", file_path="s3://shop/gone/*.csv", on_missing_file="fail", bucket_resource_key="store")


def watcher(**settings):
    m = load(ROOT / "sensors/filesystem_monitor/component.py")
    made = {"sensor_name": "new_files", "directory_path": "s3://shop/in", "file_pattern": r"\.csv$", "job_name": "j", "track_each_file": True, **settings}

    @dg.op
    def nothing():
        pass

    @dg.job(name="j")
    def j():
        nothing()

    defs = dg.Definitions.merge(m.FilesystemMonitorSensorComponent(**made).build_defs(None), connection(), dg.Definitions(jobs=[j]))
    [sensor], instance, cursor = defs.sensors, dg.DagsterInstance.ephemeral(), [None]

    def look():
        from dagster import build_sensor_context
        repo = defs.get_repository_def()
        c = build_sensor_context(instance=instance, cursor=cursor[0], repository_def=repo, sensor_name="new_files", resources=defs.resources)
        with c:
            r = sensor(c)
            cursor[0] = r.cursor or c.cursor
        return r

    return look


def test_a_new_file_in_the_bucket_starts_a_run_once():
    look = watcher(bucket_resource_key="store", partition_mode="dynamic_partition", partition_key_template="{file_name}", dynamic_partitions_name="files")
    assert not look().run_requests  # the folder isn't there yet
    put("in/may.csv", "1")
    put("in/notes.txt", "1")
    put("in/done/old.csv", "1")
    r = look()
    assert [x.partition_key for x in r.run_requests] == ["may.csv"]
    assert r.dynamic_partitions_requests[0].partition_keys == ["may.csv"]
    assert not look().run_requests
    put("in/june.csv", "1")
    assert [x.partition_key for x in look().run_requests] == ["june.csv"]


def test_all_new_files_in_one_run_and_folders_inside():
    look = watcher(bucket_resource_key="store", batch_into_one_run=True, recursive=True)
    put("in/a.csv", "1")
    put("in/deep/b.csv", "1")
    put("inside.csv", "1")
    r = look()
    assert len(r.run_requests) == 1 and set(json.loads(r.cursor)) == {"s3://shop/in/a.csv", "s3://shop/in/deep/b.csv"}
    look = watcher(bucket_resource_key="store", run_config_template={"ops": {"nothing": {"config": {"f": "{file_path}"}}}})
    assert look().run_requests[0].run_config["ops"]["nothing"]["config"] == {"f": "s3://shop/in/a.csv"}


def test_the_folder_trigger_needs_the_connection_and_says_what_it_cannot_move():
    put("in/a.csv", "1")
    with pytest.raises(Exception) as e:
        watcher()()
    assert _refused(e.value)
    with pytest.raises(ValueError, match="object_store_copy_asset"):
        watcher(move_after_processing=True, archive_directory="s3://shop/done")

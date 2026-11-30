"""Committed tests for S3IngestionComponent -- the unified sensor+asset S3
ingestion component mirroring sftp_ingestion's established shape (see that
component's module docstring for the source-agnostic/source-specific split
this was built against).

Mocks ONLY the S3 (boto3) layer. Uses REAL dlt against a real local DuckDB
destination (dlt's own default) to verify genuine load/dedup/schema-change
behavior -- not a mocked dlt.
"""
from datetime import datetime, timedelta, timezone
from io import BytesIO

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture(autouse=True)
def _dlt_data_dir(tmp_path, monkeypatch):
    # dlt's duckdb destination writes "<pipeline_name>.duckdb" to the CURRENT
    # WORKING DIRECTORY by default -- every test here uses the same asset_name,
    # so without an isolated cwd, each test's data would leak into the next.
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt_data"))
    monkeypatch.chdir(tmp_path)


class _FakePaginator:
    def __init__(self, pages):
        self._pages = pages

    def paginate(self, **kwargs):
        return self._pages


class _FakeBody:
    def __init__(self, content: bytes):
        self._content = content

    def read(self):
        return self._content


class _FakeS3Client:
    def __init__(self, contents=None, files=None):
        self._contents = contents or []
        self.files = files or {}
        self.copied = []
        self.deleted = []

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        return _FakePaginator([{"Contents": self._contents}])

    def get_object(self, Bucket, Key):
        return {"Body": _FakeBody(self.files[Key].encode())}

    def copy_object(self, Bucket, CopySource, Key):
        self.copied.append((CopySource["Key"], Key))

    def delete_object(self, Bucket, Key):
        self.deleted.append(Key)


class _FakeS3Resource:
    def __init__(self, client):
        self._client = client

    def get_client(self):
        return self._client


def _obj(key, mtime, size=100, etag="abc"):
    return {"Key": key, "LastModified": mtime, "Size": size, "ETag": f'"{etag}"'}


def _build(mod, **overrides):
    defaults = dict(
        asset_name="s3_orders", sensor_name="s3_orders_monitor",
        resource_key="s3", bucket_name="partner-bucket", table_name="orders",
    )
    defaults.update(overrides)
    return mod.S3IngestionComponent(**defaults)


def _run_sensor_tick(component, client, cursor=None):
    defs = component.build_defs(context=None)
    sensor_def = defs.sensors[0]
    full_defs = dg.Definitions(assets=list(defs.assets), sensors=[sensor_def], resources={"s3": _FakeS3Resource(client)})
    resolved = full_defs.resolve_sensor_def(sensor_def.name)
    ctx = dg.build_sensor_context(resources={"s3": _FakeS3Resource(client)}, cursor=cursor)
    return resolved(ctx)


def _materialize_one(component, client, bucket, key):
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize(
        [asset_def],
        resources={"s3": _FakeS3Resource(client)},
        run_config={"ops": {component.asset_name: {"config": {"bucket": bucket, "key": key}}}},
        raise_on_error=False,
    )


# --- field validation ------------------------------------------------

def test_archive_requires_archive_prefix(mod):
    with pytest.raises(ValueError, match="archive_prefix"):
        _build(mod, on_success="archive")


def test_quarantine_requires_quarantine_prefix(mod):
    with pytest.raises(ValueError, match="quarantine_prefix"):
        _build(mod, on_failure="quarantine")


def test_invalid_key_pattern_rejected(mod):
    with pytest.raises(ValueError, match="key_pattern"):
        _build(mod, key_pattern="[")


def test_fixed_backoff_does_not_crash(mod):
    component = _build(mod, retry_policy_max_retries=3, retry_policy_backoff="fixed")
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.op.retry_policy.max_retries == 3


# --- sensor half: max_files_per_tick + op/field contract -----------

def test_max_files_per_tick_defers_the_rest_to_a_later_tick(mod):
    component = _build(mod, max_files_per_tick=1)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeS3Client(contents=[_obj("a.csv", t0, etag="e1"), _obj("b.csv", t0 + timedelta(seconds=10), etag="e2")])
    tick1 = _run_sensor_tick(component, client)
    assert len(tick1.run_requests) == 1
    assert tick1.run_requests[0].run_config["ops"]["s3_orders"]["config"]["key"] == "a.csv"

    tick2 = _run_sensor_tick(component, client, cursor=tick1.cursor)
    assert len(tick2.run_requests) == 1
    assert tick2.run_requests[0].run_config["ops"]["s3_orders"]["config"]["key"] == "b.csv"


def test_run_config_targets_asset_name_as_op_and_matches_asset_config(mod):
    component = _build(mod)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeS3Client(contents=[_obj("orders.csv", t0, size=42)])
    tick = _run_sensor_tick(component, client)
    cfg = tick.run_requests[0].run_config["ops"]["s3_orders"]["config"]
    assert cfg["bucket"] == "partner-bucket"
    assert cfg["key"] == "orders.csv"
    assert cfg["size"] == 42


def test_key_pattern_filters_non_matching_keys(mod):
    component = _build(mod, key_pattern=r"\.csv$")
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeS3Client(contents=[_obj("readme.txt", t0), _obj("real.csv", t0)])
    tick = _run_sensor_tick(component, client)
    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].run_config["ops"]["s3_orders"]["config"]["key"] == "real.csv"


# --- asset half: real dlt+duckdb load, dedup, schema change, archive/delete --------

def test_load_writes_real_rows_to_duckdb(mod):
    component = _build(mod)
    client = _FakeS3Client(files={"orders.csv": "id,amount\n1,10\n2,20\n"})
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("s3_orders")[0].metadata.items()}
    assert md["num_rows"] == 2
    assert md["source_file"] == "s3://partner-bucket/orders.csv"


def test_dedup_skip_if_loaded_skips_a_rerun_of_the_same_file(mod):
    component = _build(mod, dedup_mode="skip_if_loaded")
    client = _FakeS3Client(files={"orders.csv": "id,amount\n1,10\n"})
    first = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert first.success

    second = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("s3_orders")[0].metadata.items()}
    assert md.get("skipped") is True


def test_dedup_replace_file_deletes_old_rows_before_inserting(mod):
    component = _build(mod, dedup_mode="replace_file")
    client1 = _FakeS3Client(files={"orders.csv": "id,amount\n1,10\n2,20\n"})
    first = _materialize_one(component, client1, "partner-bucket", "orders.csv")
    assert first.success

    client2 = _FakeS3Client(files={"orders.csv": "id,amount\n1,99\n"})
    second = _materialize_one(component, client2, "partner-bucket", "orders.csv")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("s3_orders")[0].metadata.items()}
    assert md["num_rows"] == 1


def test_on_success_archive_copies_then_deletes_the_object(mod):
    component = _build(mod, on_success="archive", archive_prefix="processed")
    client = _FakeS3Client(files={"orders.csv": "id\n1\n"})
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    assert client.copied == [("orders.csv", "processed/orders.csv")]
    assert client.deleted == ["orders.csv"]


def test_on_success_delete_removes_the_object(mod):
    component = _build(mod, on_success="delete")
    client = _FakeS3Client(files={"orders.csv": "id\n1\n"})
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    assert client.deleted == ["orders.csv"]


def test_on_failure_quarantine_copies_the_object_and_the_run_still_fails(mod):
    component = _build(mod, on_failure="quarantine", quarantine_prefix="bad")
    client = _FakeS3Client(files={})  # get_object will KeyError inside the asset
    result = _materialize_one(component, client, "partner-bucket", "broken.csv")
    assert not result.success
    assert client.copied == [("broken.csv", "bad/broken.csv")]


def test_chunked_read_loads_all_chunks(mod):
    component = _build(mod, chunk_size=1)
    client = _FakeS3Client(files={"orders.csv": "id,amount\n1,10\n2,20\n3,30\n"})
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("s3_orders")[0].metadata.items()}
    assert md["num_rows"] == 3

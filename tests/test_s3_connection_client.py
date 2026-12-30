"""Every S3 component that uses a saved connection works with both kinds: one that a step gets as it is, and one that
Dagster swaps for its boto3 client (S3Resource of dagster-aws)."""
import datetime
import importlib.util
import io
import subprocess
import sys
from pathlib import Path
from typing import ClassVar

import dagster as dg
import pandas as pd
import pytest
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[1]


def _component(folder, name):
    spec = importlib.util.spec_from_file_location(f"s3_client_{Path(folder).name}", ROOT / folder / "component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return getattr(module, name)


class FakeS3:
    """The boto3 calls these components make, on a dict. Like a real client it has no get_client."""

    def __init__(self):
        self.files = {"in/a.csv": b"id,name\n1,x\n2,y\n"}

    def put_object(self, Bucket, Key, Body, **_):
        self.files[Key] = Body

    def copy_object(self, Bucket, Key, CopySource, **_):
        self.files[Key] = self.files[CopySource["Key"]]

    def upload_file(self, local, bucket, key, **_):
        self.files[key] = Path(local).read_bytes()

    def delete_objects(self, Bucket, Delete, **_):
        return {"Deleted": [{"Key": self.files.pop(o["Key"]) and o["Key"]} for o in Delete["Objects"]]}

    def delete_object(self, Bucket, Key, **_):
        self.files.pop(Key)

    def head_object(self, Bucket, Key, **_):
        if Key not in self.files:
            raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadObject")
        return {"ContentLength": len(self.files[Key]), "ETag": '"e"', "LastModified": self._when()}

    def get_object(self, Bucket, Key, **_):
        return {**self.head_object(Bucket, Key), "Body": io.BytesIO(self.files[Key])}

    def download_file(self, Bucket, Key, Filename, **_):
        Path(Filename).write_bytes(self.files[Key])

    def download_fileobj(self, Bucket, Key, Fileobj, **_):
        Fileobj.write(self.files[Key])

    @staticmethod
    def _when():
        return datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)

    def list_objects_v2(self, Bucket, Prefix="", **_):
        found = [{"Key": k, "Size": len(v), "ETag": '"e"', "LastModified": self._when()} for k, v in self.files.items() if k.startswith(Prefix or "")]
        return {"Contents": found, "KeyCount": len(found), "IsTruncated": False}

    def get_paginator(self, _):
        class Pages:
            paginate = staticmethod(lambda **kwargs: [self.list_objects_v2(**kwargs)])
        return Pages()


class Plain(dg.ConfigurableResource):
    client: ClassVar = None

    def get_client(self):
        return type(self).client


class Swapped(Plain, dg.IAttachDifferentObjectToOpContext):
    def get_object_to_set_on_execution_context(self):
        return self.get_client()


@pytest.fixture(params=[Plain, Swapped])
def s3(request, monkeypatch):
    client = FakeS3()
    monkeypatch.setattr(Plain, "client", client)
    client.connection = request.param()
    return client


@dg.asset
def frame():
    return pd.DataFrame({"id": [1, 2]})


def _run(s3, component, *upstream):
    defs = component.build_defs(None)
    result = dg.materialize([*upstream, *defs.assets], resources={"store": s3.connection})
    assert result.success
    return result


def test_copy(s3):
    _run(s3, _component("assets/infrastructure/s3_copy_object_asset", "S3CopyObjectAssetComponent")(asset_name="a", source_s3_url="s3://b/in/a.csv", dest_s3_url="s3://b/out/a.csv", resource_key="store"))
    assert s3.files["out/a.csv"] == s3.files["in/a.csv"]


def test_create(s3):
    _run(s3, _component("assets/infrastructure/s3_create_object_asset", "S3CreateObjectAssetComponent")(asset_name="a", data="hi", dest_s3_url="s3://b/out/new.txt", resource_key="store"))
    assert s3.files["out/new.txt"] == b"hi"


def test_delete(s3):
    _run(s3, _component("assets/infrastructure/s3_delete_objects_asset", "S3DeleteObjectsAssetComponent")(asset_name="a", bucket="b", keys=["in/a.csv"], resource_key="store"))
    assert not s3.files


def test_upload(s3, tmp_path):
    (tmp_path / "r.csv").write_text("x", encoding="utf-8")
    _run(s3, _component("assets/infrastructure/s3_upload_file_asset", "S3UploadFileAssetComponent")(asset_name="a", local_path=str(tmp_path / "r.csv"), dest_s3_url="s3://b/out/r.csv", resource_key="store"))
    assert s3.files["out/r.csv"] == b"x"


def test_list(s3):
    result = _run(s3, _component("assets/sources/s3_list_keys_asset", "S3ListKeysAssetComponent")(asset_name="a", bucket="b", prefix="in/", resource_key="store"))
    assert result.asset_materializations_for_node("a")[0].metadata["count"].value == 1


def test_dataframe(s3):
    _run(s3, _component("assets/sinks/dataframe_to_s3", "DataframeToS3Component")(asset_name="a", upstream_asset_key="frame", bucket="b", key="out/f.csv", format="csv", resource_key="store"), frame)
    assert s3.files["out/f.csv"].split() == [b"id", b"1", b"2"]


def test_seed(s3):
    _run(s3, _component("assets/source/seed_data_asset", "SeedDataAssetComponent")(asset_name="a", s3_path="s3://b/out/s.parquet", s3_resource_key="store", row_count=3, columns=[{"name": "id", "rule": "sequence"}]))
    assert s3.files["out/s.parquet"][:4] == b"PAR1"


def _tick(s3, defs, name):
    defs = dg.Definitions.merge(defs, dg.Definitions(resources={"store": s3.connection}))
    context = dg.build_sensor_context(instance=dg.DagsterInstance.ephemeral(), definitions=defs, sensor_name=name, resources=defs.resources)
    return defs.get_sensor_def(name).evaluate_tick(context)


def test_monitor(s3):
    @dg.job
    def go():
        pass

    defs = _component("sensors/s3_monitor", "S3MonitorSensorComponent")(sensor_name="s", bucket_name="b", prefix="in/", job_name="go", resource_key="store").build_defs(None)
    tick = _tick(s3, dg.Definitions.merge(defs, dg.Definitions(jobs=[go])), "s")
    assert len(tick.run_requests) == 1, tick.skip_message


def test_ingestion_sensor(s3):
    pytest.importorskip("dlt")
    defs = _component("assets/ingestion/s3_ingestion", "S3IngestionComponent")(asset_name="a", sensor_name="s", bucket_name="b", prefix="in/", file_pattern="*.csv", table_name="t", resource_key="store").build_defs(None)
    tick = _tick(s3, defs, "s")
    assert len(tick.run_requests) == 1, tick.skip_message


def test_the_helper_is_the_same_everywhere():
    files = subprocess.run(["git", "grep", "-l", "def _s3_client_of"], cwd=ROOT, capture_output=True, text=True, encoding="utf-8").stdout.split()
    copies = {(ROOT / f).read_text(encoding="utf-8").split("def _s3_client_of")[1].split("\n\n\n")[0] for f in files if f.endswith("component.py")}
    assert len(copies) == 1

"""Loads component.py directly so tests don't need the parent package installed."""
import importlib.util
import pathlib
from types import ModuleType

import dagster as dg
import pytest


def load_component_module() -> ModuleType:
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("gcs_copy_asset_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


def materialize(component, **kwargs):
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, **kwargs)


class FakeBlob:
    def __init__(self, name, md5_hash="hash-a", size=10):
        self.name = name
        self.md5_hash = md5_hash
        self.size = size
        self.deleted = False

    def delete(self):
        self.deleted = True


class FakeBucket:
    def __init__(self, name):
        self.name = name
        self.copy_calls = []

    def blob(self, name):
        return FakeBlob(name)

    def copy_blob(self, blob, destination_bucket, new_name=None):
        self.copy_calls.append((blob.name, destination_bucket.name, new_name))


class FakeClient:
    def __init__(self):
        self.buckets = {}
        self._blobs_by_bucket = {}

    def bucket(self, name):
        if name not in self.buckets:
            self.buckets[name] = FakeBucket(name)
        return self.buckets[name]

    def list_blobs(self, bucket_name, prefix=None):
        blobs = self._blobs_by_bucket.get(bucket_name, [])
        if prefix is None:
            return blobs
        return [b for b in blobs if b.name.startswith(prefix)]

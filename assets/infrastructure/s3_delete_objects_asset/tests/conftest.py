"""Loads component.py directly so tests don't need the parent package installed."""
import importlib.util
import pathlib
from types import ModuleType

import dagster as dg
import pytest


def load_component_module() -> ModuleType:
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("s3_delete_objects_asset_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


class _FakeListObjectsV2Paginator:
    def __init__(self, objects):
        self._objects = objects  # list of {"Key": str, "LastModified": datetime}

    def paginate(self, Bucket, Prefix=""):
        matching = [o for o in self._objects if o["Key"].startswith(Prefix)]
        # Real ListObjectsV2 pages at up to 1000 keys/page -- split into 2 pages at 2 to
        # prove pagination is actually iterated, not just the first page read.
        page_size = 2
        for i in range(0, len(matching), page_size):
            yield {"Contents": matching[i:i + page_size]}


class FakeS3Client:
    def __init__(self, errors_on_chunk=None, delay_seconds=0, objects=None):
        self.delete_calls = []
        self.errors_on_chunk = errors_on_chunk or {}
        self.delay_seconds = delay_seconds
        self._objects = objects or []

    def get_paginator(self, operation_name):
        assert operation_name == "list_objects_v2"
        return _FakeListObjectsV2Paginator(self._objects)

    def delete_objects(self, Bucket, Delete):
        if self.delay_seconds:
            import time
            time.sleep(self.delay_seconds)
        idx = len(self.delete_calls)
        self.delete_calls.append(Delete)
        keys = [o["Key"] for o in Delete["Objects"]]
        if idx in self.errors_on_chunk:
            bad_keys = self.errors_on_chunk[idx]
            good = [k for k in keys if k not in bad_keys]
            return {
                "Deleted": [{"Key": k} for k in good],
                "Errors": [{"Key": k, "Code": "AccessDenied", "Message": "denied"} for k in bad_keys],
            }
        return {"Deleted": [{"Key": k} for k in keys]}

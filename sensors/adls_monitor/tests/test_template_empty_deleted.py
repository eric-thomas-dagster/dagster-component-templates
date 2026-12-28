"""run_config_template, ignore_empty_files and event_mode (deleted / both), against a
faked azure.storage.filedatalake module (no live Azure)."""
import json
import sys
import types
from datetime import datetime, timezone

import dagster as dg
import pytest

from .conftest import load_component_module

T0 = datetime(2026, 12, 1, 9, 0, 0, tzinfo=timezone.utc)
T1 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)


class _Item:
    def __init__(self, name, last_modified=T0, size=10, is_directory=False):
        self.name, self.last_modified, self.content_length, self.is_directory = (
            name, last_modified, size, is_directory,
        )


class _Service:
    def __init__(self, paths):
        self.paths = paths

    def get_file_system_client(self, container_name):
        svc = self

        class _Fs:
            def get_paths(self, path, recursive):
                return list(svc.paths)

        return _Fs()


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def instance():
    with dg.DagsterInstance.ephemeral() as inst:
        yield inst


@pytest.fixture()
def listing(monkeypatch):
    """A mutable file listing served by a fake DataLakeServiceClient."""
    svc = _Service([])

    class _Client:
        @staticmethod
        def from_connection_string(conn_str):
            return svc

    fdl = types.ModuleType("azure.storage.filedatalake")
    fdl.DataLakeServiceClient = _Client
    azure = sys.modules.get("azure") or types.ModuleType("azure")
    storage = sys.modules.get("azure.storage") or types.ModuleType("azure.storage")
    monkeypatch.setitem(sys.modules, "azure", azure)
    monkeypatch.setitem(sys.modules, "azure.storage", storage)
    monkeypatch.setitem(sys.modules, "azure.storage.filedatalake", fdl)
    monkeypatch.setattr(storage, "filedatalake", fdl, raising=False)
    monkeypatch.setenv("FAKE_ADLS_CONN", "x")
    return svc


def _sensor(mod, **kw):
    comp = mod.ADLSMonitorSensorComponent(
        sensor_name="watch", storage_account_name="acct", container_name="raw",
        job_name="ingest_job", connection_string_env_var="FAKE_ADLS_CONN", **kw,
    )
    return list(comp.build_defs(None).sensors)[0]


def _tick(sensor, instance, cursor=None):
    return sensor(dg.build_sensor_context(instance=instance, cursor=cursor))


def test_run_config_template_placeholders(mod, instance, listing):
    listing.paths = [_Item("incoming/2026/orders.csv", size=42)]
    s = _sensor(mod, run_config_template={"ops": {"load": {"config": {
        "path": "{file_path}", "name": "{file_name}", "folder": "{directory}",
        "bytes": "{size}", "label": "{container}:{file_name}", "literal": "{other}",
    }}}})
    res = _tick(s, instance)
    assert len(res.run_requests) == 1
    cfg = res.run_requests[0].run_config["ops"]["load"]["config"]
    assert cfg == {
        "path": "incoming/2026/orders.csv", "name": "orders.csv", "folder": "incoming/2026",
        "bytes": 42, "label": "raw:orders.csv", "literal": "{other}",
    }


def test_what_the_run_gets_without_template(mod, instance, listing):
    listing.paths = [_Item("a.csv")]
    event = json.loads(_tick(_sensor(mod), instance).run_requests[0].tags["sensor/event"])
    assert set(event) == {
        "storage_account", "container", "file_path", "file_name", "size",
        "last_modified", "directory_path",
    }


def test_ignore_empty_files(mod, instance, listing):
    listing.paths = [_Item("empty.csv", size=0), _Item("full.csv", size=5)]
    names = [json.loads(r.tags["sensor/event"])["file_name"]
             for r in _tick(_sensor(mod, ignore_empty_files=True), instance).run_requests]
    assert names == ["full.csv"]
    # Default keeps today's behaviour: both fire.
    assert len(_tick(_sensor(mod), instance).run_requests) == 2


def test_deleted_mode_baseline_then_fires_on_delete(mod, instance, listing):
    s = _sensor(mod, event_mode="deleted", run_config_template={"ops": {"purge": {"config": {
        "path": "{file_path}", "event": "{event}"}}}})
    listing.paths = [_Item("a.csv"), _Item("b.csv")]
    t1 = _tick(s, instance)
    assert t1.run_requests == []  # baseline only
    assert t1.cursor

    listing.paths = [_Item("a.csv")]
    t2 = _tick(s, instance, cursor=t1.cursor)
    assert [r.run_config["ops"]["purge"]["config"] for r in t2.run_requests] == [
        {"path": "b.csv", "event": "deleted"}
    ]
    assert t2.run_requests[0].run_key.startswith("deleted:acct/raw/b.csv-")

    # Nothing else changed: no runs, and a new file does not fire in deleted-only mode.
    listing.paths = [_Item("a.csv"), _Item("c.csv", T1)]
    t3 = _tick(s, instance, cursor=t2.cursor)
    assert t3.run_requests == []
    listing.paths = [_Item("a.csv")]
    t4 = _tick(s, instance, cursor=t3.cursor)
    assert [r.run_config["ops"]["purge"]["config"]["path"] for r in t4.run_requests] == ["c.csv"]


def test_both_mode_fires_created_and_deleted(mod, instance, listing):
    s = _sensor(mod, event_mode="both")
    listing.paths = [_Item("a.csv")]
    t1 = _tick(s, instance)
    assert len(t1.run_requests) == 1  # created
    listing.paths = [_Item("b.csv", T1)]
    t2 = _tick(s, instance, cursor=t1.cursor)
    events = sorted(
        (json.loads(r.tags["sensor/event"])["file_name"], json.loads(r.tags["sensor/event"]).get("event", "created"))
        for r in t2.run_requests
    )
    assert events == [("a.csv", "deleted"), ("b.csv", "created")]


def test_deleted_mode_requires_run_config_partition_mode(mod):
    comp = mod.ADLSMonitorSensorComponent(
        sensor_name="w", storage_account_name="a", container_name="c", job_name="j",
        event_mode="deleted", partition_mode="dynamic_partition", dynamic_partitions_name="files",
    )
    with pytest.raises(ValueError, match="partition_mode='run_config'"):
        comp.build_defs(None)

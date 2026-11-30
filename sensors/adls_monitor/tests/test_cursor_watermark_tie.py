"""ADLSMonitorSensorComponent: a bare time watermark (`if last_modified <= cursor: skip`)
silently drops a file that shares the watermark's EXACT timestamp but arrives on a
LATER tick than the file that originally set the watermark -- e.g. two files uploaded
in the same poll window, discovered one tick apart. Reproduces that failure mode and
confirms the identity-tracking fix (_parse_cursor/_serialize_cursor) closes it, while
files strictly older than the watermark are still skipped as before. Same fix already
applied to s3_monitor/gcs_monitor/sftp_monitor (see commit dfaeb0966); adls_monitor was
the one sensor in this family that had not yet been brought up to that bar.

Mocks azure.storage.filedatalake.DataLakeServiceClient only -- never the sensor's own
cursor logic. This component has no committed tests before this file.
"""
import sys
import types
from datetime import datetime, timezone
from unittest.mock import MagicMock

import dagster as dg
import pytest

from .conftest import load_component_module


def _install_fake_azure_module(monkeypatch):
    """The real `azure-storage-file-datalake` package isn't installed in this test
    environment -- inject a minimal fake `azure.storage.filedatalake` module into
    sys.modules so the component's lazy `from azure.storage.filedatalake import
    DataLakeServiceClient` resolves to our fake instead of failing on import. Uses
    monkeypatch.setitem/setattr (not a bare assignment) so every change is undone
    after this test -- a bare `sys.modules["azure"] = types.ModuleType(...)` would
    otherwise permanently shadow a real `azure` package for the rest of the test
    session if one is ever installed alongside this repo's other cloud SDKs (a real,
    previously-confirmed cross-test failure mode for the equivalent stub pattern in
    adls_to_database_asset's/gcs_to_database_asset's own tests)."""
    if "azure" in sys.modules:
        azure_mod = sys.modules["azure"]
    else:
        azure_mod = types.ModuleType("azure")
        monkeypatch.setitem(sys.modules, "azure", azure_mod)

    if "azure.storage" in sys.modules:
        storage_mod = sys.modules["azure.storage"]
    else:
        storage_mod = types.ModuleType("azure.storage")
        monkeypatch.setitem(sys.modules, "azure.storage", storage_mod)
        monkeypatch.setattr(azure_mod, "storage", storage_mod, raising=False)

    if "azure.storage.filedatalake" in sys.modules and hasattr(
        sys.modules["azure.storage.filedatalake"], "DataLakeServiceClient"
    ):
        fdl_mod = sys.modules["azure.storage.filedatalake"]
    else:
        fdl_mod = types.ModuleType("azure.storage.filedatalake")
        fdl_mod.DataLakeServiceClient = MagicMock()
        monkeypatch.setitem(sys.modules, "azure.storage.filedatalake", fdl_mod)
        monkeypatch.setattr(storage_mod, "filedatalake", fdl_mod, raising=False)
    return fdl_mod


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def instance():
    with dg.DagsterInstance.ephemeral() as inst:
        yield inst


class _FakePathItem:
    def __init__(self, name, last_modified, size=10, is_directory=False):
        self.name = name
        self.last_modified = last_modified
        self.content_length = size
        self.is_directory = is_directory


class _FakeFsClient:
    def __init__(self, paths):
        self._paths = paths

    def get_paths(self, path, recursive):
        return self._paths


class _FakeServiceClient:
    def __init__(self, paths):
        self._paths = paths

    def get_file_system_client(self, container_name):
        return _FakeFsClient(self._paths)


def _sensor(mod, monkeypatch, paths):
    fdl_mod = _install_fake_azure_module(monkeypatch)
    fdl_mod.DataLakeServiceClient.from_connection_string = staticmethod(
        lambda conn_str: _FakeServiceClient(paths)
    )
    monkeypatch.setenv("FAKE_ADLS_CONN_STR", "fake-connection-string")
    component = mod.ADLSMonitorSensorComponent(
        sensor_name="watch", storage_account_name="mydatalake", container_name="raw",
        job_name="ingest_job", target_op_name="ingest",
        connection_string_env_var="FAKE_ADLS_CONN_STR",
    )
    return list(component.build_defs(None).sensors)[0]


def _tick(sensor, instance, cursor=None):
    return sensor(dg.build_sensor_context(instance=instance, cursor=cursor))


def test_same_timestamp_file_on_a_later_tick_is_not_dropped(mod, instance, monkeypatch):
    t0 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)

    tick1 = _tick(_sensor(mod, monkeypatch, [_FakePathItem("incoming/a.csv", t0)]), instance)
    assert len(tick1.run_requests) == 1

    # Tick 2: file A reappears in the listing (same path+timestamp -- already seen)
    # alongside a brand-new file B sharing A's EXACT last_modified. A bare
    # "<= watermark" check would skip BOTH; the fix must only skip A.
    paths = [
        _FakePathItem("incoming/a.csv", t0),
        _FakePathItem("incoming/b.csv", t0),
    ]
    tick2 = _tick(_sensor(mod, monkeypatch, paths), instance, cursor=tick1.cursor)
    assert len(tick2.run_requests) == 1, "b.csv (new identity, same timestamp as the watermark) must not be skipped"
    assert tick2.run_requests[0].run_config["ops"]["ingest"]["config"]["blob_name"] == "incoming/b.csv"

    # Tick 3: nothing new -- both a.csv and b.csv now correctly fall in the seen-set.
    tick3 = _tick(_sensor(mod, monkeypatch, paths), instance, cursor=tick2.cursor)
    assert tick3.run_requests == []


def test_file_strictly_older_than_watermark_is_still_skipped(mod, instance, monkeypatch):
    t0 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)
    t_earlier = datetime(2026, 11, 25, 11, 0, 0, tzinfo=timezone.utc)

    tick1 = _tick(_sensor(mod, monkeypatch, [_FakePathItem("incoming/a.csv", t0)]), instance)
    assert len(tick1.run_requests) == 1

    tick2 = _tick(
        _sensor(mod, monkeypatch, [_FakePathItem("incoming/old.csv", t_earlier)]),
        instance, cursor=tick1.cursor,
    )
    assert tick2.run_requests == [], "a file older than the watermark must still be skipped"


def test_old_bare_string_cursor_upgrades_smoothly(mod, instance, monkeypatch):
    """A cursor stored by a sensor instance from before this fix is a bare ISO string,
    not the new JSON shape. The next tick must not error on it, and must treat it as the
    watermark with an empty seen-set."""
    t0 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)
    old_style_cursor = t0.isoformat()

    tick = _tick(
        _sensor(mod, monkeypatch, [_FakePathItem("incoming/new.csv", datetime(2026, 11, 25, 13, 0, 0, tzinfo=timezone.utc))]),
        instance, cursor=old_style_cursor,
    )
    assert len(tick.run_requests) == 1


def test_directories_are_skipped(mod, instance, monkeypatch):
    t0 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)
    paths = [
        _FakePathItem("incoming/subdir", t0, is_directory=True),
        _FakePathItem("incoming/real.csv", t0),
    ]
    tick = _tick(_sensor(mod, monkeypatch, paths), instance)
    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].run_config["ops"]["ingest"]["config"]["blob_name"] == "incoming/real.csv"

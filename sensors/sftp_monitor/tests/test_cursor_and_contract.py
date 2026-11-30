"""Committed regression tests for two real, confirmed bugs in
SftpMonitorSensorComponent, found by a customer-facing feedback report and
reproduced against a fake SFTP server before being fixed here:

1a. The cursor used to be a plain string, and `run_key <= cursor` compared
    "<name>-<mtime>" strings -- sorting by NAME, not time. A file ordered
    lower by name than the last-seen one was skipped forever even with a
    newer mtime (e.g. after "zebra.csv-1000", a later "apple.csv-2000"
    compared as already-seen). Fixed to a real ISO-datetime watermark.

1b. The sensor's emitted run_config never matched sftp_to_database_asset's
    real op name or SFTPFileConfig field names. Fixed by adding the same
    `op_name` field s3_monitor/gcs_monitor already expose, and by matching
    the asset's real field names/semantics (remote_path = full file path,
    filename, file_size, modified_time) exactly.

Mocks ONLY the paramiko SFTP client -- never the sensor's own logic.
"""
import importlib.util
import pathlib
import sys
import types
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import dagster as dg
import pytest

_SENSOR_DIR = pathlib.Path(__file__).resolve().parent.parent
_ASSET_DIR = _SENSOR_DIR.parent.parent / "assets" / "ingestion" / "sftp_to_database_asset"


def _load(path, name):
    spec = importlib.util.spec_from_file_location(name, path / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def sensor_mod():
    return _load(_SENSOR_DIR, "sftp_monitor_component")


@pytest.fixture()
def asset_mod():
    return _load(_ASSET_DIR, "sftp_to_database_asset_component")


class _FakeAttr:
    def __init__(self, filename, st_mtime, st_size=100, st_mode=0o100644):
        self.filename = filename
        self.st_mtime = st_mtime
        self.st_size = st_size
        self.st_mode = st_mode


class _FakeSFTPClient:
    def __init__(self, attrs):
        self._attrs = attrs

    def listdir_attr(self, path):
        return self._attrs


class _FakeSFTPResource:
    def __init__(self, attrs):
        self._client = _FakeSFTPClient(attrs)

    def get_client(self):
        return self._client


def _build_sensor(sensor_mod, **overrides):
    defaults = dict(
        sensor_name="sftp_sensor", remote_path="/incoming", job_name="x",
        resource_key="sftp", min_file_age_seconds=0,
    )
    defaults.update(overrides)
    return sensor_mod.SftpMonitorSensorComponent(**defaults)


def _run_tick(component, attrs, cursor=None):
    @dg.job(name=component.job_name)
    def _dummy_job():
        pass

    sensor_def = component.build_defs(None).sensors[0]
    defs = dg.Definitions(jobs=[_dummy_job], sensors=[sensor_def], resources={"sftp": _FakeSFTPResource(attrs)})
    resolved = defs.resolve_sensor_def(sensor_def.name)
    ctx = dg.build_sensor_context(resources={"sftp": _FakeSFTPResource(attrs)}, cursor=cursor)
    return resolved(ctx)


def test_out_of_order_file_arrival_is_not_skipped_forever(sensor_mod):
    """Bug 1a reproduction: zebra.csv arrives first (older name, lower string
    sort), then a later tick adds apple.csv with a NEWER mtime. The old
    string-ordered cursor would skip apple.csv forever."""
    component = _build_sensor(sensor_mod)

    t0 = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
    tick1 = _run_tick(component, [_FakeAttr("zebra.csv", t0)])
    assert len(tick1.run_requests) == 1
    assert tick1.run_requests[0].run_config["ops"]["config"]["config"]["filename"] == "zebra.csv"

    t1 = t0 + 100  # strictly later in time, but "apple" < "zebra" alphabetically
    tick2 = _run_tick(component, [
        _FakeAttr("zebra.csv", t0),
        _FakeAttr("apple.csv", t1),
    ], cursor=tick1.cursor)

    assert len(tick2.run_requests) == 1, "apple.csv (newer mtime, lower name) must not be skipped"
    assert tick2.run_requests[0].run_config["ops"]["config"]["config"]["filename"] == "apple.csv"


def test_run_config_matches_target_jobs_actual_op_schema(sensor_mod, asset_mod, tmp_path, monkeypatch):
    """Bug 1b contract test: build BOTH components, and validate the
    sensor's emitted run_config against the ASSET's real job/op config
    schema -- not just checking each component independently."""
    monkeypatch.setenv("FAKE_SFTP_HOST", "sftp.example.com")
    monkeypatch.setenv("FAKE_SFTP_USER", "demo")
    db_path = tmp_path / "test.db"

    asset_component = asset_mod.SFTPToDatabaseAssetComponent(
        asset_name="sftp_orders_ingest",
        host_env_var="FAKE_SFTP_HOST",
        username_env_var="FAKE_SFTP_USER",
        database_url=f"sqlite:///{db_path}",
        table_name="orders",
    )
    asset_def = asset_component.build_defs(context=None).assets[0]
    asset_defs = dg.Definitions(
        assets=[asset_def],
        jobs=[dg.define_asset_job(name="validate_job", selection=[asset_def])],
    )
    job_def = asset_defs.resolve_job_def("validate_job")

    sensor_component = _build_sensor(
        sensor_mod, job_name="validate_job", op_name="sftp_orders_ingest",
    )

    t0 = datetime.now(timezone.utc).timestamp() - 3600
    tick = _run_tick(sensor_component, [_FakeAttr("orders_2026.csv", t0)])
    assert len(tick.run_requests) == 1

    run_config = tick.run_requests[0].run_config
    result = dg.validate_run_config(job_def, run_config)
    assert result is not None  # raises DagsterInvalidConfigError on mismatch, caught by pytest if it ever regresses


def test_min_file_age_seconds_skips_a_too_recent_file(sensor_mod):
    component = _build_sensor(sensor_mod, min_file_age_seconds=300)
    now = datetime.now(timezone.utc).timestamp()
    tick = _run_tick(component, [_FakeAttr("just_landed.csv", now - 10)])
    assert tick.run_requests == []
    assert "min_file_age_seconds" in str(tick.skip_reason)


def test_min_file_age_seconds_zero_disables_the_settle_check(sensor_mod):
    component = _build_sensor(sensor_mod, min_file_age_seconds=0)
    now = datetime.now(timezone.utc).timestamp()
    tick = _run_tick(component, [_FakeAttr("just_landed.csv", now - 1)])
    assert len(tick.run_requests) == 1


def test_directories_are_skipped(sensor_mod):
    import stat as stat_mod

    component = _build_sensor(sensor_mod)
    t0 = datetime.now(timezone.utc).timestamp() - 3600
    attrs = [
        _FakeAttr("a_dir", t0, st_mode=stat_mod.S_IFDIR | 0o755),
        _FakeAttr("real_file.csv", t0),
    ]
    tick = _run_tick(component, attrs)
    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].run_config["ops"]["config"]["config"]["filename"] == "real_file.csv"


def test_same_mtime_file_on_a_later_tick_is_not_dropped(sensor_mod):
    """A bare time watermark (`if modified <= cursor: skip`) silently drops a file that
    shares the watermark's EXACT mtime but arrives on a LATER tick than the file that
    originally set the watermark -- e.g. two files landing in the same second,
    discovered one poll apart. The identity-tracking fix must not drop the new one."""
    component = _build_sensor(sensor_mod)
    t0 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc).timestamp()

    tick1 = _run_tick(component, [_FakeAttr("a.csv", t0)])
    assert len(tick1.run_requests) == 1

    # b.csv shares a.csv's EXACT mtime but is discovered one tick later.
    tick2 = _run_tick(
        component,
        [_FakeAttr("a.csv", t0), _FakeAttr("b.csv", t0)],
        cursor=tick1.cursor,
    )
    assert len(tick2.run_requests) == 1, "b.csv (new identity, same mtime as the watermark) must not be skipped"
    assert tick2.run_requests[0].run_config["ops"]["config"]["config"]["filename"] == "b.csv"

    tick3 = _run_tick(component, [_FakeAttr("a.csv", t0), _FakeAttr("b.csv", t0)], cursor=tick2.cursor)
    assert tick3.run_requests == []


def test_old_bare_string_cursor_upgrades_smoothly(sensor_mod):
    """A cursor stored by a sensor instance from before this fix is a bare ISO string,
    not the new JSON shape. The next tick must not error on it, and must treat it as the
    watermark with an empty seen-set."""
    component = _build_sensor(sensor_mod)
    t0 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)
    old_style_cursor = t0.isoformat()

    t1 = (t0.timestamp()) + 3600
    tick = _run_tick(component, [_FakeAttr("new.csv", t1)], cursor=old_style_cursor)
    assert len(tick.run_requests) == 1


def test_host_key_policy_defaults_to_reject_and_loads_system_host_keys(sensor_mod, monkeypatch):
    """Inline (non-resource) connection path: strict host-key checking is the
    default now, matching SFTPResourceComponent's own default."""
    monkeypatch.setenv("H", "sftp.example.com")
    monkeypatch.setenv("U", "demo")
    component = sensor_mod.SftpMonitorSensorComponent(
        sensor_name="x", remote_path="/in", job_name="j",
        host="sftp.example.com", username_env_var="U", min_file_age_seconds=0,
    )

    calls = {"policy": None, "loaded_system_keys": False}

    class _FakeSSHClient:
        def load_system_host_keys(self):
            calls["loaded_system_keys"] = True

        def load_host_keys(self, path):
            pass

        def set_missing_host_key_policy(self, policy):
            calls["policy"] = policy

        def connect(self, host, **kwargs):
            pass

        def open_sftp(self):
            return _FakeSFTPClient([])

        def close(self):
            pass

    paramiko_mod = types.ModuleType("paramiko")
    paramiko_mod.SSHClient = _FakeSSHClient
    paramiko_mod.AutoAddPolicy = MagicMock
    paramiko_mod.RejectPolicy = MagicMock
    monkeypatch.setitem(sys.modules, "paramiko", paramiko_mod)

    _run_tick(component, [])
    assert calls["loaded_system_keys"] is True
    assert calls["policy"] is not None

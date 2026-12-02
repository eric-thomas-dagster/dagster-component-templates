"""Committed tests for SftpIngestionComponent -- the unified sensor+asset
SFTP ingestion component (see component.py's module docstring for why this
exists: sftp_monitor + sftp_to_database_asset's op-name/field-name contract
could never be verified to match, since they're two independently
configured components; here the sensor and the asset are built together in
one build_defs() call so they can't drift apart).

Mocks ONLY the SFTP (paramiko) layer. Uses REAL dlt against a real local
DuckDB destination (dlt's own default) to verify genuine load/dedup/
schema-change behavior -- not a mocked dlt.
"""
import os
import stat as stat_mod
from datetime import datetime, timezone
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
    # WORKING DIRECTORY by default (independent of DLT_DATA_DIR, which only
    # controls pipeline state/schema) -- every test here uses the same
    # asset_name, so without an isolated cwd, each test's data would leak
    # into the next via a shared .duckdb file sitting in the repo root.
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt_data"))
    monkeypatch.chdir(tmp_path)


class _FakeAttr:
    def __init__(self, filename, st_mtime, st_size=100, st_mode=0o100644):
        self.filename = filename
        self.st_mtime = st_mtime
        self.st_size = st_size
        self.st_mode = st_mode


class _FakeSFTPClient:
    def __init__(self, attrs=None, files=None):
        self._attrs = attrs or []
        self.files = files or {}
        self.renamed = []
        self.removed = []

    def listdir_attr(self, path):
        return self._attrs

    def getfo(self, remote_path, buf):
        buf.write(self.files[remote_path].encode())

    def posix_rename(self, old, new):
        self.renamed.append((old, new))

    def remove(self, path):
        self.removed.append(path)


class _FakeSFTPResource:
    def __init__(self, client):
        self._client = client

    def get_client(self):
        return self._client


def _build(mod, **overrides):
    defaults = dict(
        asset_name="sftp_orders", sensor_name="sftp_orders_monitor",
        resource_key="sftp", remote_path="/incoming", table_name="orders",
        min_file_age_seconds=0,
    )
    defaults.update(overrides)
    return mod.SftpIngestionComponent(**defaults)


def _run_sensor_tick(component, client, cursor=None):
    defs = component.build_defs(context=None)
    sensor_def = defs.sensors[0]
    full_defs = dg.Definitions(assets=list(defs.assets), sensors=[sensor_def], resources={"sftp": _FakeSFTPResource(client)})
    resolved = full_defs.resolve_sensor_def(sensor_def.name)
    ctx = dg.build_sensor_context(resources={"sftp": _FakeSFTPResource(client)}, cursor=cursor)
    return resolved(ctx)


def _materialize_one(component, client, remote_path, filename, file_size=100, modified_time=1700000000):
    # file_size/modified_time default to real (non-None) values here because the REAL
    # sensor always supplies them (read straight off listdir_attr) -- this helper mirrors
    # that, since the dedup identity check (_source_file + _source_modified + _source_size)
    # needs real values to mean anything.
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize(
        [asset_def],
        resources={"sftp": _FakeSFTPResource(client)},
        run_config={"ops": {component.asset_name: {"config": {
            "remote_path": remote_path, "filename": filename,
            "file_size": file_size, "modified_time": modified_time,
        }}}},
        raise_on_error=False,
    )


# --- credential / field validation ------------------------------------------------

def test_raises_without_resource_key_or_full_credentials(mod):
    with pytest.raises(ValueError, match="resource_key"):
        mod.SftpIngestionComponent(asset_name="a", sensor_name="s", remote_path="/in", table_name="t")


def test_archive_requires_archive_path(mod):
    with pytest.raises(ValueError, match="archive_path"):
        _build(mod, on_success="archive")


def test_quarantine_requires_quarantine_path(mod):
    with pytest.raises(ValueError, match="quarantine_path"):
        _build(mod, on_failure="quarantine")


def test_fixed_backoff_does_not_crash(mod):
    component = _build(mod, retry_policy_max_retries=3, retry_policy_backoff="fixed")
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.op.retry_policy.max_retries == 3


# --- sensor half: settle check + max_files_per_tick + op/field contract -----------

def test_settle_check_skips_a_too_recent_file(mod):
    component = _build(mod, min_file_age_seconds=300)
    now = datetime.now(timezone.utc).timestamp()
    client = _FakeSFTPClient(attrs=[_FakeAttr("a.csv", now - 10)])
    tick = _run_sensor_tick(component, client)
    assert tick.run_requests == []


def test_max_files_per_tick_defers_the_rest_to_a_later_tick(mod):
    component = _build(mod, max_files_per_tick=1)
    t0 = datetime.now(timezone.utc).timestamp() - 3600
    client = _FakeSFTPClient(attrs=[_FakeAttr("a.csv", t0), _FakeAttr("b.csv", t0 + 10)])
    tick1 = _run_sensor_tick(component, client)
    assert len(tick1.run_requests) == 1
    assert tick1.run_requests[0].run_config["ops"]["sftp_orders"]["config"]["filename"] == "a.csv"

    tick2 = _run_sensor_tick(component, client, cursor=tick1.cursor)
    assert len(tick2.run_requests) == 1
    assert tick2.run_requests[0].run_config["ops"]["sftp_orders"]["config"]["filename"] == "b.csv"


def test_run_config_targets_asset_name_as_op_and_matches_asset_config(mod):
    """The whole point of the unified component: op_name is never
    user-configurable because sensor and asset are always built together."""
    component = _build(mod)
    t0 = datetime.now(timezone.utc).timestamp() - 3600
    client = _FakeSFTPClient(attrs=[_FakeAttr("orders.csv", t0, st_size=42)])
    tick = _run_sensor_tick(component, client)
    cfg = tick.run_requests[0].run_config["ops"]["sftp_orders"]["config"]
    assert cfg["remote_path"] == "/incoming/orders.csv"
    assert cfg["filename"] == "orders.csv"
    assert cfg["file_size"] == 42


def test_directories_are_skipped(mod):
    component = _build(mod)
    t0 = datetime.now(timezone.utc).timestamp() - 3600
    client = _FakeSFTPClient(attrs=[
        _FakeAttr("a_dir", t0, st_mode=stat_mod.S_IFDIR | 0o755),
        _FakeAttr("real.csv", t0),
    ])
    tick = _run_sensor_tick(component, client)
    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].run_config["ops"]["sftp_orders"]["config"]["filename"] == "real.csv"


# --- asset half: real dlt+duckdb load, dedup, schema change, archive/delete --------

def test_load_writes_real_rows_to_duckdb(mod):
    component = _build(mod)
    client = _FakeSFTPClient(files={"/incoming/orders.csv": "id,amount\n1,10\n2,20\n"})
    result = _materialize_one(component, client, "/incoming/orders.csv", "orders.csv")
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("sftp_orders")[0].metadata.items()}
    assert md["num_rows"] == 2
    assert md["files_loaded"] == ["/incoming/orders.csv"]


def test_dedup_skip_if_loaded_skips_a_rerun_of_the_same_file(mod):
    component = _build(mod, dedup_mode="skip_if_loaded")
    client = _FakeSFTPClient(files={"/incoming/orders.csv": "id,amount\n1,10\n"})
    first = _materialize_one(component, client, "/incoming/orders.csv", "orders.csv")
    assert first.success

    second = _materialize_one(component, client, "/incoming/orders.csv", "orders.csv")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("sftp_orders")[0].metadata.items()}
    assert md.get("files_skipped_already_loaded") == ["/incoming/orders.csv"]
    assert md.get("files_loaded") == []


def test_dedup_replace_file_deletes_old_rows_before_inserting(mod):
    component = _build(mod, dedup_mode="replace_file")
    client1 = _FakeSFTPClient(files={"/incoming/orders.csv": "id,amount\n1,10\n2,20\n"})
    first = _materialize_one(component, client1, "/incoming/orders.csv", "orders.csv")
    assert first.success

    # Re-upload the same file with DIFFERENT (corrected) contents.
    client2 = _FakeSFTPClient(files={"/incoming/orders.csv": "id,amount\n1,99\n"})
    second = _materialize_one(component, client2, "/incoming/orders.csv", "orders.csv")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("sftp_orders")[0].metadata.items()}
    assert md["num_rows"] == 1  # old 2 rows deleted, 1 new row inserted -- not 3


def test_on_success_archive_moves_the_remote_file(mod):
    component = _build(mod, on_success="archive", archive_path="/processed")
    client = _FakeSFTPClient(files={"/incoming/orders.csv": "id\n1\n"})
    result = _materialize_one(component, client, "/incoming/orders.csv", "orders.csv")
    assert result.success
    assert client.renamed == [("/incoming/orders.csv", "/processed/orders.csv")]


def test_on_success_delete_removes_the_remote_file(mod):
    component = _build(mod, on_success="delete")
    client = _FakeSFTPClient(files={"/incoming/orders.csv": "id\n1\n"})
    result = _materialize_one(component, client, "/incoming/orders.csv", "orders.csv")
    assert result.success
    assert client.removed == ["/incoming/orders.csv"]


def test_on_failure_quarantine_moves_the_file_and_the_run_still_fails(mod):
    component = _build(mod, on_failure="quarantine", quarantine_path="/bad")
    # No file registered for this path -> getfo raises KeyError inside the asset.
    client = _FakeSFTPClient(files={})
    result = _materialize_one(component, client, "/incoming/broken.csv", "broken.csv")
    assert not result.success
    assert client.renamed == [("/incoming/broken.csv", "/bad/broken.csv")]


def test_chunked_read_loads_all_chunks(mod):
    component = _build(mod, chunk_size=1)
    client = _FakeSFTPClient(files={"/incoming/orders.csv": "id,amount\n1,10\n2,20\n3,30\n"})
    result = _materialize_one(component, client, "/incoming/orders.csv", "orders.csv")
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("sftp_orders")[0].metadata.items()}
    assert md["num_rows"] == 3


# --- item 1: dedup is keyed on file IDENTITY (path+mtime+size), not path alone -----

def test_dedup_skip_if_loaded_still_loads_a_same_named_file_with_new_identity(mod):
    """The real, reported data-loss bug: a daily orders.csv that reuses its name must
    NOT be silently dropped just because a DIFFERENT file once lived at that path."""
    component = _build(mod, dedup_mode="skip_if_loaded")
    client1 = _FakeSFTPClient(files={"/incoming/orders.csv": "id,amount\n1,10\n"})
    first = _materialize_one(component, client1, "/incoming/orders.csv", "orders.csv", file_size=100, modified_time=1700000000)
    assert first.success

    client2 = _FakeSFTPClient(files={"/incoming/orders.csv": "id,amount\n2,20\n3,30\n"})
    second = _materialize_one(component, client2, "/incoming/orders.csv", "orders.csv", file_size=200, modified_time=1700086400)
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("sftp_orders")[0].metadata.items()}
    assert md["num_rows"] == 2
    assert md["files_loaded"] == ["/incoming/orders.csv"]


# --- item 3: environment errors never quarantine a good file ----------------------

def test_missing_dependency_error_does_not_quarantine_and_the_run_still_fails(mod, monkeypatch):
    import dlt
    from dlt.common.exceptions import MissingDependencyException

    component = _build(mod, on_failure="quarantine", quarantine_path="/bad", dedup_mode="none")
    client = _FakeSFTPClient(files={"/incoming/orders.csv": "id,amount\n1,10\n"})

    class _FakePipeline:
        def run(self, *a, **kw):
            raise MissingDependencyException("duckdb", ["dlt[duckdb]"])

    monkeypatch.setattr(dlt, "pipeline", lambda **kw: _FakePipeline())

    result = _materialize_one(component, client, "/incoming/orders.csv", "orders.csv")
    assert not result.success
    assert client.renamed == []  # NOT quarantined -- this is an environment error


def test_destination_exception_does_not_quarantine_and_the_run_still_fails(mod, monkeypatch):
    import dlt
    from dlt.destinations.exceptions import DestinationConnectionError

    component = _build(mod, on_failure="quarantine", quarantine_path="/bad", dedup_mode="none")
    client = _FakeSFTPClient(files={"/incoming/orders.csv": "id,amount\n1,10\n"})

    class _FakePipeline:
        def run(self, *a, **kw):
            raise DestinationConnectionError("duckdb", "sftp_orders", "connect", Exception("connection refused"))

    monkeypatch.setattr(dlt, "pipeline", lambda **kw: _FakePipeline())

    result = _materialize_one(component, client, "/incoming/orders.csv", "orders.csv")
    assert not result.success
    assert client.renamed == []  # NOT quarantined -- this is an environment error too


# --- item 4: a parsed-but-entirely-null file is a file-content error, not real data -

def test_all_null_file_is_a_file_content_error_and_is_quarantined(mod):
    """Reproduces the customer's exact finding: a CSV line of only empty/comma fields
    parses via pandas as one row of all-nulls with NO exception -- must be caught and
    treated as a file-content error (quarantined), not silently archived as real data."""
    component = _build(mod, on_failure="quarantine", quarantine_path="/bad", dedup_mode="none")
    client = _FakeSFTPClient(files={"/incoming/orders.csv": "id,amount\n,\n"})
    result = _materialize_one(component, client, "/incoming/orders.csv", "orders.csv")
    assert not result.success
    assert client.renamed == [("/incoming/orders.csv", "/bad/orders.csv")]


# --- item 5: watermark+seen-set cursor -- same-timestamp files are never dropped ---

def test_watermark_seen_set_does_not_drop_a_file_sharing_the_exact_same_timestamp(mod):
    component = _build(mod)
    t0 = datetime.now(timezone.utc).timestamp() - 3600
    client1 = _FakeSFTPClient(attrs=[_FakeAttr("a.csv", t0)])
    tick1 = _run_sensor_tick(component, client1)
    assert len(tick1.run_requests) == 1

    # "b.csv" lands with the EXACT SAME modified time as "a.csv" -- a naive
    # "skip if modified_dt <= watermark" cursor would drop this file FOREVER.
    client2 = _FakeSFTPClient(attrs=[_FakeAttr("a.csv", t0), _FakeAttr("b.csv", t0)])
    tick2 = _run_sensor_tick(component, client2, cursor=tick1.cursor)
    assert len(tick2.run_requests) == 1
    assert tick2.run_requests[0].run_config["ops"]["sftp_orders"]["config"]["filename"] == "b.csv"


# --- item 6: optional run_config -- self-resolving Materialize / schedule ----------

def test_self_resolving_materialize_with_no_run_config_loads_the_new_file(mod):
    component = _build(mod)
    t0 = datetime.now(timezone.utc).timestamp() - 3600
    client = _FakeSFTPClient(
        attrs=[_FakeAttr("orders.csv", t0, st_size=20)],
        files={"/incoming/orders.csv": "id,amount\n1,10\n"},
    )
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize(
        [asset_def], resources={"sftp": _FakeSFTPResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("sftp_orders")[0].metadata.items()}
    assert md["files_loaded"] == ["/incoming/orders.csv"]


def test_self_resolving_on_missing_file_fail_raises(mod):
    component = _build(mod, on_missing_file="fail")
    client = _FakeSFTPClient(attrs=[])
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize(
        [asset_def], resources={"sftp": _FakeSFTPResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert not result.success


def test_self_resolving_on_missing_file_skip_is_a_clean_noop(mod):
    component = _build(mod, on_missing_file="skip")
    client = _FakeSFTPClient(attrs=[])
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize(
        [asset_def], resources={"sftp": _FakeSFTPResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("sftp_orders")[0].metadata.items()}
    assert md.get("skipped") is True


def test_self_resolving_two_runs_in_a_row_do_not_load_the_same_file_twice(mod):
    component = _build(mod, on_missing_file="skip")
    t0 = datetime.now(timezone.utc).timestamp() - 3600
    client = _FakeSFTPClient(
        attrs=[_FakeAttr("orders.csv", t0, st_size=20)],
        files={"/incoming/orders.csv": "id,amount\n1,10\n"},
    )
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()

    first = dg.materialize(
        [asset_def], resources={"sftp": _FakeSFTPResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert first.success
    md1 = {k: (v.value if hasattr(v, "value") else v) for k, v in first.asset_materializations_for_node("sftp_orders")[0].metadata.items()}
    assert md1["files_loaded"] == ["/incoming/orders.csv"]

    # Same folder listing again (file is still there -- on_success='leave' default) --
    # the watermark read back from the first run's own materialization metadata must
    # prevent this from re-selecting the same file.
    second = dg.materialize(
        [asset_def], resources={"sftp": _FakeSFTPResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert second.success
    md2 = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("sftp_orders")[0].metadata.items()}
    assert md2.get("skipped") is True


def test_schedule_cron_builds_a_schedule_instead_of_a_sensor(mod):
    component = _build(mod, schedule_cron="0 6 * * *", schedule_timezone="America/New_York")
    defs = component.build_defs(context=None)
    assert len(list(defs.schedules or [])) == 1
    assert len(list(defs.sensors or [])) == 0
    sched = list(defs.schedules)[0]
    assert sched.cron_schedule == "0 6 * * *"


def test_no_schedule_cron_builds_a_sensor_instead_of_a_schedule(mod):
    component = _build(mod)
    defs = component.build_defs(context=None)
    assert len(list(defs.sensors or [])) == 1
    assert len(list(defs.schedules or [])) == 0


# --- sensor_name / dedup_mode default regressions (0.10.199 feedback) -------------

def test_sensor_name_defaults_to_asset_name_monitor_when_unset(mod):
    component = _build(mod, sensor_name=None)
    defs = component.build_defs(context=None)
    assert defs.sensors[0].name == "sftp_orders_monitor"


def test_sensor_name_still_resolves_a_default_when_schedule_cron_is_set(mod):
    # sensor_name is unused once schedule_cron takes over, but the resolved
    # default still backs the schedule's own name (not left unresolved/None).
    component = _build(mod, sensor_name=None, schedule_cron="0 6 * * *")
    defs = component.build_defs(context=None)
    sched = list(defs.schedules)[0]
    assert sched.name == "sftp_orders_monitor_schedule"


def test_explicit_sensor_name_still_wins_over_the_default(mod):
    component = _build(mod, sensor_name="custom_name")
    defs = component.build_defs(context=None)
    assert defs.sensors[0].name == "custom_name"


def test_dedup_mode_defaults_to_skip_if_loaded_without_being_set_explicitly(mod):
    # Real regression test for 0.10.199 feedback item 1 -- previously the
    # wizard forced an explicit choice because schema.json's `default` key
    # was missing/stale, even though the Pydantic field itself already
    # defaulted correctly. This confirms the ACTUAL runtime behavior, not
    # just the schema.json content.
    component = _build(mod)
    assert component.dedup_mode == "skip_if_loaded"

    client = _FakeSFTPClient(files={"/incoming/orders.csv": "id,amount\n1,10\n"})
    first = _materialize_one(component, client, "/incoming/orders.csv", "orders.csv")
    assert first.success

    second = _materialize_one(component, client, "/incoming/orders.csv", "orders.csv")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("sftp_orders")[0].metadata.items()}
    assert md.get("files_skipped_already_loaded") == ["/incoming/orders.csv"]


def test_kinds_include_destination_not_just_python(mod):
    component = _build(mod, destination="snowflake")
    spec = list(component.build_defs(context=None).assets[0].specs)[0]
    assert spec.kinds == {"sftp", "snowflake"}


def test_kinds_omit_python_when_no_destination_set(mod):
    component = _build(mod)
    spec = list(component.build_defs(context=None).assets[0].specs)[0]
    assert spec.kinds == {"sftp"}

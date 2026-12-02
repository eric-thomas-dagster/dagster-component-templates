"""Committed tests for ADLSIngestionComponent -- the unified sensor+asset ADLS
ingestion component mirroring sftp_ingestion's/s3_ingestion's/gcs_ingestion's
established shape (see sftp_ingestion's module docstring for the source-
agnostic/source-specific split this was built against).

Mocks ONLY the ADLS (azure-storage-file-datalake) layer -- azure-core/azure-
storage-file-datalake/azure-identity are NOT installed in this test
environment, so a fake azure module tree is injected (same pattern already
established in adls_to_database_asset's/gcs_to_database_asset's own tests).
Uses REAL dlt against a real local DuckDB destination (dlt's own default) to
verify genuine load/dedup/schema-change behavior -- not a mocked dlt.
"""
import sys
import types
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import dagster as dg
import pytest

from .conftest import load_component_module


class _FakeHttpResponseError(Exception):
    pass


class _FakeServiceRequestError(Exception):
    pass


class _FakeClientAuthenticationError(Exception):
    pass


def _install_fake_azure_module(monkeypatch):
    """azure-storage-file-datalake/azure-core/azure-identity aren't installed in
    this test environment -- inject a minimal fake `azure` package tree into
    sys.modules so the component's lazy `from azure.* import ...` calls resolve
    instead of failing on import. Uses monkeypatch.setitem/setattr (not a bare
    assignment) so every change is undone after this test -- see
    adls_to_database_asset's/gcs_to_database_asset's own tests for the same
    established pattern (there for azure.storage.blob / google.cloud.storage).
    Exception classes are REAL (not MagicMock) so the environment-error tests
    can actually raise/catch them.
    """
    if "azure" in sys.modules:
        azure_mod = sys.modules["azure"]
    else:
        azure_mod = types.ModuleType("azure")
        monkeypatch.setitem(sys.modules, "azure", azure_mod)

    if "azure.core" in sys.modules:
        core_mod = sys.modules["azure.core"]
    else:
        core_mod = types.ModuleType("azure.core")
        monkeypatch.setitem(sys.modules, "azure.core", core_mod)
        monkeypatch.setattr(azure_mod, "core", core_mod, raising=False)

    if "azure.core.exceptions" in sys.modules and hasattr(sys.modules["azure.core.exceptions"], "HttpResponseError"):
        exc_mod = sys.modules["azure.core.exceptions"]
    else:
        exc_mod = types.ModuleType("azure.core.exceptions")
        exc_mod.HttpResponseError = _FakeHttpResponseError
        exc_mod.ServiceRequestError = _FakeServiceRequestError
        exc_mod.ClientAuthenticationError = _FakeClientAuthenticationError
        monkeypatch.setitem(sys.modules, "azure.core.exceptions", exc_mod)
        monkeypatch.setattr(core_mod, "exceptions", exc_mod, raising=False)

    if "azure.core.credentials" in sys.modules:
        cred_mod = sys.modules["azure.core.credentials"]
    else:
        cred_mod = types.ModuleType("azure.core.credentials")
        cred_mod.AzureNamedKeyCredential = MagicMock()
        cred_mod.AzureSasCredential = MagicMock()
        monkeypatch.setitem(sys.modules, "azure.core.credentials", cred_mod)
        monkeypatch.setattr(core_mod, "credentials", cred_mod, raising=False)

    if "azure.identity" in sys.modules:
        identity_mod = sys.modules["azure.identity"]
    else:
        identity_mod = types.ModuleType("azure.identity")
        identity_mod.ClientSecretCredential = MagicMock()
        identity_mod.DefaultAzureCredential = MagicMock()
        monkeypatch.setitem(sys.modules, "azure.identity", identity_mod)
        monkeypatch.setattr(azure_mod, "identity", identity_mod, raising=False)

    if "azure.storage" in sys.modules:
        storage_mod = sys.modules["azure.storage"]
    else:
        storage_mod = types.ModuleType("azure.storage")
        monkeypatch.setitem(sys.modules, "azure.storage", storage_mod)
        monkeypatch.setattr(azure_mod, "storage", storage_mod, raising=False)

    if "azure.storage.filedatalake" in sys.modules and hasattr(sys.modules["azure.storage.filedatalake"], "DataLakeServiceClient"):
        fdl_mod = sys.modules["azure.storage.filedatalake"]
    else:
        fdl_mod = types.ModuleType("azure.storage.filedatalake")
        fdl_mod.DataLakeServiceClient = MagicMock()
        monkeypatch.setitem(sys.modules, "azure.storage.filedatalake", fdl_mod)
        monkeypatch.setattr(storage_mod, "filedatalake", fdl_mod, raising=False)
    return exc_mod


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


class _FakePathItem:
    def __init__(self, name, last_modified, size=100, is_directory=False):
        self.name = name
        self.last_modified = last_modified
        self.content_length = size
        self.is_directory = is_directory


class _FakeFileDownload:
    def __init__(self, content: bytes):
        self._content = content

    def readall(self):
        return self._content


class _FakeFileClient:
    def __init__(self, fs_client, file_path, content):
        self._fs_client = fs_client
        self._file_path = file_path
        self._content = content

    def download_file(self):
        return _FakeFileDownload(self._content)

    def rename_file(self, new_name):
        self._fs_client.renamed.append((self._file_path, new_name))

    def delete_file(self):
        self._fs_client.deleted.append(self._file_path)


class _FakeFsClient:
    def __init__(self, paths, files):
        self._paths = paths
        self._files = files
        self.renamed = []
        self.deleted = []

    def get_paths(self, path, recursive):
        return self._paths

    def get_file_client(self, file_path):
        content = self._files.get(file_path, b"")
        if isinstance(content, str):
            content = content.encode()
        return _FakeFileClient(self, file_path, content)


class _FakeServiceClient:
    def __init__(self, paths=None, files=None):
        self._fs_client = _FakeFsClient(paths or [], files or {})

    def get_file_system_client(self, container_name):
        return self._fs_client

    @property
    def renamed(self):
        return self._fs_client.renamed

    @property
    def deleted(self):
        return self._fs_client.deleted


class _FakeADLSResource:
    def __init__(self, client):
        self._client = client

    def get_client(self):
        return self._client


def _path(name, mtime, size=100):
    return _FakePathItem(name, mtime, size=size)


def _build(mod, **overrides):
    defaults = dict(
        asset_name="adls_orders", sensor_name="adls_orders_monitor",
        resource_key="adls", storage_account_name="mydatalake", container_name="raw",
        table_name="orders",
    )
    defaults.update(overrides)
    return mod.ADLSIngestionComponent(**defaults)


def _run_sensor_tick(component, client, monkeypatch, cursor=None):
    _install_fake_azure_module(monkeypatch)
    defs = component.build_defs(context=None)
    sensor_def = defs.sensors[0]
    full_defs = dg.Definitions(assets=list(defs.assets), sensors=[sensor_def], resources={"adls": _FakeADLSResource(client)})
    resolved = full_defs.resolve_sensor_def(sensor_def.name)
    ctx = dg.build_sensor_context(resources={"adls": _FakeADLSResource(client)}, cursor=cursor)
    return resolved(ctx)


def _materialize_one(component, client, monkeypatch, container, file_path, size=100, last_modified="2023-11-15T00:00:00+00:00"):
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize(
        [asset_def],
        resources={"adls": _FakeADLSResource(client)},
        run_config={"ops": {component.asset_name: {"config": {
            "storage_account_name": "mydatalake", "container_name": container,
            "file_path": file_path, "size": size, "last_modified": last_modified,
        }}}},
        raise_on_error=False,
    )


def _materialize_self_resolving(component, client, monkeypatch, on_missing_file=None):
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    return dg.materialize(
        [asset_def], resources={"adls": _FakeADLSResource(client)},
        instance=instance, raise_on_error=False,
    ), instance


# --- field validation ------------------------------------------------

def test_archive_requires_archive_path(mod):
    with pytest.raises(ValueError, match="archive_path"):
        _build(mod, on_success="archive")


def test_quarantine_requires_quarantine_path(mod):
    with pytest.raises(ValueError, match="quarantine_path"):
        _build(mod, on_failure="quarantine")


def test_invalid_file_pattern_regex_rejected(mod):
    with pytest.raises(ValueError, match="file_pattern_regex"):
        _build(mod, file_pattern_regex="[")


def test_fixed_backoff_does_not_crash(mod):
    component = _build(mod, retry_policy_max_retries=3, retry_policy_backoff="fixed")
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.op.retry_policy.max_retries == 3


# --- sensor half: max_files_per_tick + op/field contract -----------

def test_max_files_per_tick_defers_the_rest_to_a_later_tick(mod, monkeypatch):
    component = _build(mod, max_files_per_tick=1)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeServiceClient(paths=[_path("a.csv", t0), _path("b.csv", t0 + timedelta(seconds=10))])
    tick1 = _run_sensor_tick(component, client, monkeypatch)
    assert len(tick1.run_requests) == 1
    assert tick1.run_requests[0].run_config["ops"]["adls_orders"]["config"]["file_path"] == "a.csv"

    tick2 = _run_sensor_tick(component, client, monkeypatch, cursor=tick1.cursor)
    assert len(tick2.run_requests) == 1
    assert tick2.run_requests[0].run_config["ops"]["adls_orders"]["config"]["file_path"] == "b.csv"


def test_run_config_targets_asset_name_as_op_and_matches_asset_config(mod, monkeypatch):
    component = _build(mod)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeServiceClient(paths=[_path("orders.csv", t0, size=42)])
    tick = _run_sensor_tick(component, client, monkeypatch)
    cfg = tick.run_requests[0].run_config["ops"]["adls_orders"]["config"]
    assert cfg["storage_account_name"] == "mydatalake"
    assert cfg["container_name"] == "raw"
    assert cfg["file_path"] == "orders.csv"
    assert cfg["size"] == 42


def test_file_pattern_glob_filters_non_matching_files(mod, monkeypatch):
    component = _build(mod, file_pattern="*.csv")
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeServiceClient(paths=[_path("readme.txt", t0), _path("real.csv", t0)])
    tick = _run_sensor_tick(component, client, monkeypatch)
    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].run_config["ops"]["adls_orders"]["config"]["file_path"] == "real.csv"


def test_file_pattern_regex_takes_precedence_over_file_pattern(mod, monkeypatch):
    component = _build(mod, file_pattern="*", file_pattern_regex=r"^real\.csv$")
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeServiceClient(paths=[_path("readme.txt", t0), _path("other.csv", t0), _path("real.csv", t0)])
    tick = _run_sensor_tick(component, client, monkeypatch)
    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].run_config["ops"]["adls_orders"]["config"]["file_path"] == "real.csv"


def test_directories_are_skipped(mod, monkeypatch):
    component = _build(mod)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeServiceClient(paths=[_FakePathItem("subdir", t0, is_directory=True), _path("real.csv", t0)])
    tick = _run_sensor_tick(component, client, monkeypatch)
    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].run_config["ops"]["adls_orders"]["config"]["file_path"] == "real.csv"


# --- asset half: real dlt+duckdb load, dedup, schema change, archive/delete --------

def test_load_writes_real_rows_to_duckdb(mod, monkeypatch):
    component = _build(mod)
    client = _FakeServiceClient(files={"orders.csv": "id,amount\n1,10\n2,20\n"})
    result = _materialize_one(component, client, monkeypatch, "raw", "orders.csv")
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("adls_orders")[0].metadata.items()}
    assert md["num_rows"] == 2
    assert md["files_loaded"] == ["adls://mydatalake/raw/orders.csv"]


def test_dedup_skip_if_loaded_skips_a_rerun_of_the_same_file(mod, monkeypatch):
    component = _build(mod, dedup_mode="skip_if_loaded")
    client = _FakeServiceClient(files={"orders.csv": "id,amount\n1,10\n"})
    first = _materialize_one(component, client, monkeypatch, "raw", "orders.csv")
    assert first.success

    second = _materialize_one(component, client, monkeypatch, "raw", "orders.csv")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("adls_orders")[0].metadata.items()}
    assert md.get("files_skipped_already_loaded") == ["adls://mydatalake/raw/orders.csv"]
    assert md.get("files_loaded") == []


def test_dedup_replace_file_deletes_old_rows_before_inserting(mod, monkeypatch):
    component = _build(mod, dedup_mode="replace_file")
    client1 = _FakeServiceClient(files={"orders.csv": "id,amount\n1,10\n2,20\n"})
    first = _materialize_one(component, client1, monkeypatch, "raw", "orders.csv")
    assert first.success

    client2 = _FakeServiceClient(files={"orders.csv": "id,amount\n1,99\n"})
    second = _materialize_one(component, client2, monkeypatch, "raw", "orders.csv")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("adls_orders")[0].metadata.items()}
    assert md["num_rows"] == 1


def test_on_success_archive_renames_the_file(mod, monkeypatch):
    component = _build(mod, on_success="archive", archive_path="processed")
    client = _FakeServiceClient(files={"orders.csv": "id\n1\n"})
    result = _materialize_one(component, client, monkeypatch, "raw", "orders.csv")
    assert result.success
    assert client.renamed == [("orders.csv", "raw/processed/orders.csv")]
    assert client.deleted == []


def test_on_success_delete_removes_the_file(mod, monkeypatch):
    component = _build(mod, on_success="delete")
    client = _FakeServiceClient(files={"orders.csv": "id\n1\n"})
    result = _materialize_one(component, client, monkeypatch, "raw", "orders.csv")
    assert result.success
    assert client.deleted == ["orders.csv"]


def test_on_failure_quarantine_renames_the_file_and_the_run_still_fails(mod, monkeypatch):
    component = _build(mod, on_failure="quarantine", quarantine_path="bad", dedup_mode="none")
    client = _FakeServiceClient(files={})  # download_file will KeyError-equivalent inside the asset
    result = _materialize_one(component, client, monkeypatch, "raw", "broken.csv")
    assert not result.success
    assert client.renamed == [("broken.csv", "raw/bad/broken.csv")]


def test_chunked_read_loads_all_chunks(mod, monkeypatch):
    component = _build(mod, chunk_size=1)
    client = _FakeServiceClient(files={"orders.csv": "id,amount\n1,10\n2,20\n3,30\n"})
    result = _materialize_one(component, client, monkeypatch, "raw", "orders.csv")
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("adls_orders")[0].metadata.items()}
    assert md["num_rows"] == 3


# --- dedup is keyed on file IDENTITY (path+last_modified+size), not path alone -----

def test_dedup_skip_if_loaded_still_loads_a_same_named_file_with_new_identity(mod, monkeypatch):
    component = _build(mod, dedup_mode="skip_if_loaded")
    client1 = _FakeServiceClient(files={"orders.csv": "id,amount\n1,10\n"})
    first = _materialize_one(component, client1, monkeypatch, "raw", "orders.csv", size=100, last_modified="2023-11-15T00:00:00+00:00")
    assert first.success

    client2 = _FakeServiceClient(files={"orders.csv": "id,amount\n2,20\n3,30\n"})
    second = _materialize_one(component, client2, monkeypatch, "raw", "orders.csv", size=200, last_modified="2023-11-16T00:00:00+00:00")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("adls_orders")[0].metadata.items()}
    assert md["num_rows"] == 2
    assert md["files_loaded"] == ["adls://mydatalake/raw/orders.csv"]


# --- environment errors never quarantine a good file --------------------

def test_missing_dependency_error_does_not_quarantine_and_the_run_still_fails(mod, monkeypatch):
    import dlt
    from dlt.common.exceptions import MissingDependencyException

    component = _build(mod, on_failure="quarantine", quarantine_path="bad", dedup_mode="none")
    client = _FakeServiceClient(files={"orders.csv": "id,amount\n1,10\n"})

    class _FakePipeline:
        def run(self, *a, **kw):
            raise MissingDependencyException("duckdb", ["dlt[duckdb]"])

    monkeypatch.setattr(dlt, "pipeline", lambda **kw: _FakePipeline())

    result = _materialize_one(component, client, monkeypatch, "raw", "orders.csv")
    assert not result.success
    assert client.renamed == []  # NOT quarantined -- this is an environment error


def test_azure_http_response_error_does_not_quarantine_and_the_run_still_fails(mod, monkeypatch):
    import dlt

    component = _build(mod, on_failure="quarantine", quarantine_path="bad", dedup_mode="none")
    client = _FakeServiceClient(files={"orders.csv": "id,amount\n1,10\n"})
    _install_fake_azure_module(monkeypatch)
    from azure.core.exceptions import HttpResponseError

    class _FakePipeline:
        def run(self, *a, **kw):
            raise HttpResponseError("access denied")

    monkeypatch.setattr(dlt, "pipeline", lambda **kw: _FakePipeline())

    result = _materialize_one(component, client, monkeypatch, "raw", "orders.csv")
    assert not result.success
    assert client.renamed == []  # NOT quarantined -- this is an environment error too


# --- a parsed-but-entirely-null file is a file-content error, not real data --------

def test_all_null_file_is_a_file_content_error_and_is_quarantined(mod, monkeypatch):
    component = _build(mod, on_failure="quarantine", quarantine_path="bad", dedup_mode="none")
    client = _FakeServiceClient(files={"orders.csv": "id,amount\n,\n"})
    result = _materialize_one(component, client, monkeypatch, "raw", "orders.csv")
    assert not result.success
    assert client.renamed == [("orders.csv", "raw/bad/orders.csv")]


# --- watermark+seen-set cursor -- same-timestamp files are never dropped -----------

def test_watermark_seen_set_does_not_drop_a_file_sharing_the_exact_same_timestamp(mod, monkeypatch):
    component = _build(mod)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client1 = _FakeServiceClient(paths=[_path("a.csv", t0)])
    tick1 = _run_sensor_tick(component, client1, monkeypatch)
    assert len(tick1.run_requests) == 1

    # "b.csv" lands with the EXACT SAME last_modified as "a.csv".
    client2 = _FakeServiceClient(paths=[_path("a.csv", t0), _path("b.csv", t0)])
    tick2 = _run_sensor_tick(component, client2, monkeypatch, cursor=tick1.cursor)
    assert len(tick2.run_requests) == 1
    assert tick2.run_requests[0].run_config["ops"]["adls_orders"]["config"]["file_path"] == "b.csv"


# --- optional run_config -- self-resolving Materialize / schedule ---------

def test_self_resolving_materialize_with_no_run_config_loads_the_new_file(mod, monkeypatch):
    component = _build(mod)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeServiceClient(paths=[_path("orders.csv", t0, size=20)], files={"orders.csv": "id,amount\n1,10\n"})
    result, _ = _materialize_self_resolving(component, client, monkeypatch)
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("adls_orders")[0].metadata.items()}
    assert md["files_loaded"] == ["adls://mydatalake/raw/orders.csv"]


def test_self_resolving_on_missing_file_fail_raises(mod, monkeypatch):
    component = _build(mod, on_missing_file="fail")
    client = _FakeServiceClient(paths=[])
    result, _ = _materialize_self_resolving(component, client, monkeypatch)
    assert not result.success


def test_self_resolving_on_missing_file_skip_is_a_clean_noop(mod, monkeypatch):
    component = _build(mod, on_missing_file="skip")
    client = _FakeServiceClient(paths=[])
    result, _ = _materialize_self_resolving(component, client, monkeypatch)
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("adls_orders")[0].metadata.items()}
    assert md.get("skipped") is True


def test_self_resolving_two_runs_in_a_row_do_not_load_the_same_file_twice(mod, monkeypatch):
    component = _build(mod, on_missing_file="skip")
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeServiceClient(paths=[_path("orders.csv", t0, size=20)], files={"orders.csv": "id,amount\n1,10\n"})
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()

    first = dg.materialize(
        [asset_def], resources={"adls": _FakeADLSResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert first.success
    md1 = {k: (v.value if hasattr(v, "value") else v) for k, v in first.asset_materializations_for_node("adls_orders")[0].metadata.items()}
    assert md1["files_loaded"] == ["adls://mydatalake/raw/orders.csv"]

    second = dg.materialize(
        [asset_def], resources={"adls": _FakeADLSResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert second.success
    md2 = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("adls_orders")[0].metadata.items()}
    assert md2.get("skipped") is True


def test_schedule_cron_builds_a_schedule_instead_of_a_sensor(mod):
    component = _build(mod, schedule_cron="0 6 * * *", schedule_timezone="America/New_York")
    defs = component.build_defs(context=None)
    assert len(list(defs.schedules or [])) == 1
    assert len(list(defs.sensors or [])) == 0


def test_no_schedule_cron_builds_a_sensor_instead_of_a_schedule(mod):
    component = _build(mod)
    defs = component.build_defs(context=None)
    assert len(list(defs.sensors or [])) == 1
    assert len(list(defs.schedules or [])) == 0


# --- sensor_name / dedup_mode default regressions (0.10.199 feedback) -------------

def test_sensor_name_defaults_to_asset_name_monitor_when_unset(mod):
    component = _build(mod, sensor_name=None)
    defs = component.build_defs(context=None)
    assert defs.sensors[0].name == "adls_orders_monitor"


def test_sensor_name_still_resolves_a_default_when_schedule_cron_is_set(mod):
    component = _build(mod, sensor_name=None, schedule_cron="0 6 * * *")
    defs = component.build_defs(context=None)
    sched = list(defs.schedules)[0]
    assert sched.name == "adls_orders_monitor_schedule"


def test_dedup_mode_defaults_to_skip_if_loaded_without_being_set_explicitly(mod):
    component = _build(mod)
    assert component.dedup_mode == "skip_if_loaded"


def test_kinds_include_destination_not_just_python(mod):
    component = _build(mod, destination="synapse")
    spec = list(component.build_defs(context=None).assets[0].specs)[0]
    assert spec.kinds == {"azure"}  # synapse maps to "azure" -- same as the source kind, de-duped


def test_kinds_omit_python_when_no_destination_set(mod):
    component = _build(mod)
    spec = list(component.build_defs(context=None).assets[0].specs)[0]
    assert spec.kinds == {"azure"}


def test_kinds_include_a_distinct_destination(mod):
    component = _build(mod, destination="snowflake")
    spec = list(component.build_defs(context=None).assets[0].specs)[0]
    assert spec.kinds == {"azure", "snowflake"}

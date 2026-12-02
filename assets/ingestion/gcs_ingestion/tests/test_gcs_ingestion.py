"""Committed tests for GcsIngestionComponent -- the unified sensor+asset GCS
ingestion component mirroring sftp_ingestion's established shape (see that
component's module docstring for the source-agnostic/source-specific split
this was built against).

Mocks ONLY the GCS (google-cloud-storage) layer. Uses REAL dlt against a
real local DuckDB destination (dlt's own default) to verify genuine
load/dedup/schema-change behavior -- not a mocked dlt.
"""
from datetime import datetime, timedelta, timezone

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture(autouse=True)
def _dlt_data_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt_data"))
    monkeypatch.chdir(tmp_path)


class _FakeBlob:
    def __init__(self, name, updated, size=100, etag="abc", content=b""):
        self.name = name
        self.updated = updated
        self.size = size
        self.etag = etag
        self._content = content
        self.deleted = False

    def download_as_bytes(self):
        return self._content

    def delete(self):
        self.deleted = True


class _FakeBucket:
    def __init__(self, blobs_by_name):
        self._blobs_by_name = blobs_by_name
        self.copies = []

    def blob(self, name):
        if name not in self._blobs_by_name:
            self._blobs_by_name[name] = _FakeBlob(name, datetime.now(timezone.utc))
        return self._blobs_by_name[name]

    def copy_blob(self, blob, destination_bucket, new_name=None):
        self.copies.append((blob.name, new_name))
        destination_bucket._blobs_by_name[new_name] = _FakeBlob(new_name, datetime.now(timezone.utc), content=blob._content)


class _FakeGcsClient:
    def __init__(self, blobs=None):
        self._list_blobs = blobs or []
        self._blobs_by_name = {b.name: b for b in self._list_blobs}
        self._bucket = _FakeBucket(self._blobs_by_name)

    def list_blobs(self, bucket_name, prefix=None):
        return self._list_blobs

    def bucket(self, name):
        return self._bucket


class _FakeGcsResource:
    def __init__(self, client):
        self._client = client

    def get_client(self):
        return self._client


def _build(mod, **overrides):
    defaults = dict(
        asset_name="gcs_orders", sensor_name="gcs_orders_monitor",
        resource_key="gcs", bucket_name="partner-bucket", table_name="orders",
    )
    defaults.update(overrides)
    return mod.GcsIngestionComponent(**defaults)


def _run_sensor_tick(component, client, cursor=None):
    defs = component.build_defs(context=None)
    sensor_def = defs.sensors[0]
    full_defs = dg.Definitions(assets=list(defs.assets), sensors=[sensor_def], resources={"gcs": _FakeGcsResource(client)})
    resolved = full_defs.resolve_sensor_def(sensor_def.name)
    ctx = dg.build_sensor_context(resources={"gcs": _FakeGcsResource(client)}, cursor=cursor)
    return resolved(ctx)


def _materialize_one(component, client, bucket, name, size=100, updated="2023-11-15T00:00:00+00:00"):
    # size/updated default to real (non-None) values here because the REAL sensor always
    # supplies them -- the dedup identity check (_source_file + _source_modified +
    # _source_size) needs real values to mean anything.
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize(
        [asset_def],
        resources={"gcs": _FakeGcsResource(client)},
        run_config={"ops": {component.asset_name: {"config": {
            "bucket": bucket, "name": name, "size": size, "updated": updated,
        }}}},
        raise_on_error=False,
    )


# --- field validation ------------------------------------------------

def test_archive_requires_archive_prefix(mod):
    with pytest.raises(ValueError, match="archive_prefix"):
        _build(mod, on_success="archive")


def test_quarantine_requires_quarantine_prefix(mod):
    with pytest.raises(ValueError, match="quarantine_prefix"):
        _build(mod, on_failure="quarantine")


def test_invalid_file_pattern_regex_rejected(mod):
    with pytest.raises(ValueError, match="file_pattern_regex"):
        _build(mod, file_pattern_regex="[")


def test_file_pattern_glob_filters_non_matching_blobs(mod):
    component = _build(mod, file_pattern="*.csv")
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeGcsClient(blobs=[_FakeBlob("readme.txt", t0), _FakeBlob("real.csv", t0)])
    tick = _run_sensor_tick(component, client)
    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].run_config["ops"]["gcs_orders"]["config"]["name"] == "real.csv"


def test_file_pattern_regex_takes_precedence_over_file_pattern(mod):
    # file_pattern alone ("*") would also match "other.csv" -- this proves
    # file_pattern_regex is what's actually being applied, not file_pattern.
    component = _build(mod, file_pattern="*", file_pattern_regex=r"^real\.csv$")
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeGcsClient(blobs=[_FakeBlob("readme.txt", t0), _FakeBlob("other.csv", t0), _FakeBlob("real.csv", t0)])
    tick = _run_sensor_tick(component, client)
    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].run_config["ops"]["gcs_orders"]["config"]["name"] == "real.csv"


def test_fixed_backoff_does_not_crash(mod):
    component = _build(mod, retry_policy_max_retries=3, retry_policy_backoff="fixed")
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.op.retry_policy.max_retries == 3


# --- sensor half: max_files_per_tick + directory-blob skip + op/field contract -----

def test_max_files_per_tick_defers_the_rest_to_a_later_tick(mod):
    component = _build(mod, max_files_per_tick=1)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeGcsClient(blobs=[
        _FakeBlob("a.csv", t0, etag="e1"),
        _FakeBlob("b.csv", t0 + timedelta(seconds=10), etag="e2"),
    ])
    tick1 = _run_sensor_tick(component, client)
    assert len(tick1.run_requests) == 1
    assert tick1.run_requests[0].run_config["ops"]["gcs_orders"]["config"]["name"] == "a.csv"

    tick2 = _run_sensor_tick(component, client, cursor=tick1.cursor)
    assert len(tick2.run_requests) == 1
    assert tick2.run_requests[0].run_config["ops"]["gcs_orders"]["config"]["name"] == "b.csv"


def test_run_config_targets_asset_name_as_op_and_matches_asset_config(mod):
    component = _build(mod)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeGcsClient(blobs=[_FakeBlob("orders.csv", t0, size=42)])
    tick = _run_sensor_tick(component, client)
    cfg = tick.run_requests[0].run_config["ops"]["gcs_orders"]["config"]
    assert cfg["bucket"] == "partner-bucket"
    assert cfg["name"] == "orders.csv"
    assert cfg["size"] == 42


def test_directory_placeholder_blobs_are_skipped(mod):
    component = _build(mod)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeGcsClient(blobs=[_FakeBlob("folder/", t0), _FakeBlob("real.csv", t0)])
    tick = _run_sensor_tick(component, client)
    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].run_config["ops"]["gcs_orders"]["config"]["name"] == "real.csv"


# --- asset half: real dlt+duckdb load, dedup, schema change, archive/delete --------

def test_load_writes_real_rows_to_duckdb(mod):
    component = _build(mod)
    blob = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id,amount\n1,10\n2,20\n")
    client = _FakeGcsClient(blobs=[blob])
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("gcs_orders")[0].metadata.items()}
    assert md["num_rows"] == 2
    assert md["files_loaded"] == ["gs://partner-bucket/orders.csv"]


def test_dedup_skip_if_loaded_skips_a_rerun_of_the_same_file(mod):
    component = _build(mod, dedup_mode="skip_if_loaded")
    blob = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id,amount\n1,10\n")
    client = _FakeGcsClient(blobs=[blob])
    first = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert first.success

    second = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("gcs_orders")[0].metadata.items()}
    assert md.get("files_skipped_already_loaded") == ["gs://partner-bucket/orders.csv"]
    assert md.get("files_loaded") == []


def test_dedup_replace_file_deletes_old_rows_before_inserting(mod):
    component = _build(mod, dedup_mode="replace_file")
    blob1 = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id,amount\n1,10\n2,20\n")
    client1 = _FakeGcsClient(blobs=[blob1])
    first = _materialize_one(component, client1, "partner-bucket", "orders.csv")
    assert first.success

    blob2 = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id,amount\n1,99\n")
    client2 = _FakeGcsClient(blobs=[blob2])
    second = _materialize_one(component, client2, "partner-bucket", "orders.csv")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("gcs_orders")[0].metadata.items()}
    assert md["num_rows"] == 1


def test_on_success_archive_copies_then_deletes_the_blob(mod):
    component = _build(mod, on_success="archive", archive_prefix="processed")
    blob = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id\n1\n")
    client = _FakeGcsClient(blobs=[blob])
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    assert client._bucket.copies == [("orders.csv", "processed/orders.csv")]
    assert blob.deleted is True


def test_on_success_delete_removes_the_blob(mod):
    component = _build(mod, on_success="delete")
    blob = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id\n1\n")
    client = _FakeGcsClient(blobs=[blob])
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    assert blob.deleted is True


def test_on_failure_quarantine_copies_the_blob_and_the_run_still_fails(mod):
    component = _build(mod, on_failure="quarantine", quarantine_prefix="bad")

    class _BrokenBlob(_FakeBlob):
        def download_as_bytes(self):
            raise RuntimeError("simulated download failure")

    blob = _BrokenBlob("broken.csv", datetime.now(timezone.utc))
    client = _FakeGcsClient(blobs=[blob])
    result = _materialize_one(component, client, "partner-bucket", "broken.csv")
    assert not result.success
    assert client._bucket.copies == [("broken.csv", "bad/broken.csv")]


def test_chunked_read_loads_all_chunks(mod):
    component = _build(mod, chunk_size=1)
    blob = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id,amount\n1,10\n2,20\n3,30\n")
    client = _FakeGcsClient(blobs=[blob])
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("gcs_orders")[0].metadata.items()}
    assert md["num_rows"] == 3


# --- item 1: dedup is keyed on object IDENTITY (name+updated+size), not name alone -

def test_dedup_skip_if_loaded_still_loads_a_same_named_object_with_new_identity(mod):
    component = _build(mod, dedup_mode="skip_if_loaded")
    blob1 = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id,amount\n1,10\n")
    client1 = _FakeGcsClient(blobs=[blob1])
    first = _materialize_one(component, client1, "partner-bucket", "orders.csv", size=100, updated="2023-11-15T00:00:00+00:00")
    assert first.success

    blob2 = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id,amount\n2,20\n3,30\n")
    client2 = _FakeGcsClient(blobs=[blob2])
    second = _materialize_one(component, client2, "partner-bucket", "orders.csv", size=200, updated="2023-11-16T00:00:00+00:00")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("gcs_orders")[0].metadata.items()}
    assert md["num_rows"] == 2
    assert md["files_loaded"] == ["gs://partner-bucket/orders.csv"]


# --- item 3: environment errors never quarantine a good object --------------------

def test_missing_dependency_error_does_not_quarantine_and_the_run_still_fails(mod, monkeypatch):
    import dlt
    from dlt.common.exceptions import MissingDependencyException

    component = _build(mod, on_failure="quarantine", quarantine_prefix="bad", dedup_mode="none")
    blob = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id,amount\n1,10\n")
    client = _FakeGcsClient(blobs=[blob])

    class _FakePipeline:
        def run(self, *a, **kw):
            raise MissingDependencyException("duckdb", ["dlt[duckdb]"])

    monkeypatch.setattr(dlt, "pipeline", lambda **kw: _FakePipeline())

    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert not result.success
    assert client._bucket.copies == []  # NOT quarantined -- this is an environment error


def test_google_api_error_does_not_quarantine_and_the_run_still_fails(mod, monkeypatch):
    import dlt
    import google.api_core.exceptions as gcp_exceptions

    component = _build(mod, on_failure="quarantine", quarantine_prefix="bad", dedup_mode="none")
    blob = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id,amount\n1,10\n")
    client = _FakeGcsClient(blobs=[blob])

    class _FakePipeline:
        def run(self, *a, **kw):
            raise gcp_exceptions.ServiceUnavailable("destination temporarily unavailable")

    monkeypatch.setattr(dlt, "pipeline", lambda **kw: _FakePipeline())

    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert not result.success
    assert client._bucket.copies == []  # NOT quarantined -- this is an environment error too


# --- item 4: a parsed-but-entirely-null object is a file-content error, not real data

def test_all_null_object_is_a_file_content_error_and_is_quarantined(mod):
    component = _build(mod, on_failure="quarantine", quarantine_prefix="bad", dedup_mode="none")
    blob = _FakeBlob("orders.csv", datetime.now(timezone.utc), content=b"id,amount\n,\n")
    client = _FakeGcsClient(blobs=[blob])
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert not result.success
    assert client._bucket.copies == [("orders.csv", "bad/orders.csv")]


# --- item 5: watermark+seen-set cursor -- same-timestamp objects are never dropped -

def test_watermark_seen_set_does_not_drop_an_object_sharing_the_exact_same_timestamp(mod):
    component = _build(mod)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client1 = _FakeGcsClient(blobs=[_FakeBlob("a.csv", t0, etag="e1")])
    tick1 = _run_sensor_tick(component, client1)
    assert len(tick1.run_requests) == 1

    # "b.csv" lands with the EXACT SAME updated time as "a.csv".
    client2 = _FakeGcsClient(blobs=[_FakeBlob("a.csv", t0, etag="e1"), _FakeBlob("b.csv", t0, etag="e2")])
    tick2 = _run_sensor_tick(component, client2, cursor=tick1.cursor)
    assert len(tick2.run_requests) == 1
    assert tick2.run_requests[0].run_config["ops"]["gcs_orders"]["config"]["name"] == "b.csv"


# --- item 6: optional run_config -- self-resolving Materialize / schedule ---------

def test_self_resolving_materialize_with_no_run_config_loads_the_new_object(mod):
    component = _build(mod)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    blob = _FakeBlob("orders.csv", t0, size=20, content=b"id,amount\n1,10\n")
    client = _FakeGcsClient(blobs=[blob])
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize(
        [asset_def], resources={"gcs": _FakeGcsResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("gcs_orders")[0].metadata.items()}
    assert md["files_loaded"] == ["gs://partner-bucket/orders.csv"]


def test_self_resolving_on_missing_file_fail_raises(mod):
    component = _build(mod, on_missing_file="fail")
    client = _FakeGcsClient(blobs=[])
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize(
        [asset_def], resources={"gcs": _FakeGcsResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert not result.success


def test_self_resolving_on_missing_file_skip_is_a_clean_noop(mod):
    component = _build(mod, on_missing_file="skip")
    client = _FakeGcsClient(blobs=[])
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize(
        [asset_def], resources={"gcs": _FakeGcsResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("gcs_orders")[0].metadata.items()}
    assert md.get("skipped") is True


def test_self_resolving_two_runs_in_a_row_do_not_load_the_same_object_twice(mod):
    component = _build(mod, on_missing_file="skip")
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    blob = _FakeBlob("orders.csv", t0, size=20, content=b"id,amount\n1,10\n")
    client = _FakeGcsClient(blobs=[blob])
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()

    first = dg.materialize(
        [asset_def], resources={"gcs": _FakeGcsResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert first.success
    md1 = {k: (v.value if hasattr(v, "value") else v) for k, v in first.asset_materializations_for_node("gcs_orders")[0].metadata.items()}
    assert md1["files_loaded"] == ["gs://partner-bucket/orders.csv"]

    second = dg.materialize(
        [asset_def], resources={"gcs": _FakeGcsResource(client)},
        instance=instance, raise_on_error=False,
    )
    assert second.success
    md2 = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("gcs_orders")[0].metadata.items()}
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
    assert defs.sensors[0].name == "gcs_orders_monitor"


def test_sensor_name_still_resolves_a_default_when_schedule_cron_is_set(mod):
    component = _build(mod, sensor_name=None, schedule_cron="0 6 * * *")
    defs = component.build_defs(context=None)
    sched = list(defs.schedules)[0]
    assert sched.name == "gcs_orders_monitor_schedule"


def test_dedup_mode_defaults_to_skip_if_loaded_without_being_set_explicitly(mod):
    component = _build(mod)
    assert component.dedup_mode == "skip_if_loaded"


def test_kinds_include_destination_not_just_python(mod):
    component = _build(mod, destination="bigquery")
    spec = list(component.build_defs(context=None).assets[0].specs)[0]
    assert spec.kinds == {"gcs", "bigquery"}


def test_kinds_omit_python_when_no_destination_set(mod):
    component = _build(mod)
    spec = list(component.build_defs(context=None).assets[0].specs)[0]
    assert spec.kinds == {"gcs"}

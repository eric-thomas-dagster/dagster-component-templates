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


def _materialize_one(component, client, bucket, key, size=100, last_modified="2023-11-15T00:00:00+00:00"):
    # size/last_modified default to real (non-None) values here because the REAL sensor
    # always supplies them -- the dedup identity check (_source_file + _source_modified +
    # _source_size) needs real values to mean anything.
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize(
        [asset_def],
        resources={"s3": _FakeS3Resource(client)},
        run_config={"ops": {component.asset_name: {"config": {
            "bucket": bucket, "key": key, "size": size, "last_modified": last_modified,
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


def test_file_pattern_glob_filters_non_matching_keys(mod):
    component = _build(mod, file_pattern="*.csv")
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeS3Client(contents=[_obj("readme.txt", t0), _obj("real.csv", t0)])
    tick = _run_sensor_tick(component, client)
    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].run_config["ops"]["s3_orders"]["config"]["key"] == "real.csv"


def test_file_pattern_regex_takes_precedence_over_file_pattern(mod):
    # file_pattern alone ("*.csv") would also match "real.csv" -- this test proves
    # file_pattern_regex is what's actually being applied, not file_pattern, by using a
    # regex that's stricter than the glob would be.
    component = _build(mod, file_pattern="*", file_pattern_regex=r"^real\.csv$")
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeS3Client(contents=[_obj("readme.txt", t0), _obj("other.csv", t0), _obj("real.csv", t0)])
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
    assert md["files_loaded"] == ["s3://partner-bucket/orders.csv"]


def test_dedup_skip_if_loaded_skips_a_rerun_of_the_same_file(mod):
    component = _build(mod, dedup_mode="skip_if_loaded")
    client = _FakeS3Client(files={"orders.csv": "id,amount\n1,10\n"})
    first = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert first.success

    second = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("s3_orders")[0].metadata.items()}
    assert md.get("files_skipped_already_loaded") == ["s3://partner-bucket/orders.csv"]
    assert md.get("files_loaded") == []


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


# --- item 1: dedup is keyed on object IDENTITY (key+LastModified+size), not key alone

def test_dedup_skip_if_loaded_still_loads_a_same_named_object_with_new_identity(mod):
    component = _build(mod, dedup_mode="skip_if_loaded")
    client1 = _FakeS3Client(files={"orders.csv": "id,amount\n1,10\n"})
    first = _materialize_one(component, client1, "partner-bucket", "orders.csv", size=100, last_modified="2023-11-15T00:00:00+00:00")
    assert first.success

    client2 = _FakeS3Client(files={"orders.csv": "id,amount\n2,20\n3,30\n"})
    second = _materialize_one(component, client2, "partner-bucket", "orders.csv", size=200, last_modified="2023-11-16T00:00:00+00:00")
    assert second.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("s3_orders")[0].metadata.items()}
    assert md["num_rows"] == 2
    assert md["files_loaded"] == ["s3://partner-bucket/orders.csv"]


# --- item 3: environment errors never quarantine a good object --------------------

def test_missing_dependency_error_does_not_quarantine_and_the_run_still_fails(mod, monkeypatch):
    import dlt
    from dlt.common.exceptions import MissingDependencyException

    component = _build(mod, on_failure="quarantine", quarantine_prefix="bad", dedup_mode="none")
    client = _FakeS3Client(files={"orders.csv": "id,amount\n1,10\n"})

    class _FakePipeline:
        def run(self, *a, **kw):
            raise MissingDependencyException("duckdb", ["dlt[duckdb]"])

    monkeypatch.setattr(dlt, "pipeline", lambda **kw: _FakePipeline())

    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert not result.success
    assert client.copied == []  # NOT quarantined -- this is an environment error


def test_client_error_does_not_quarantine_and_the_run_still_fails(mod, monkeypatch):
    import dlt
    import botocore.exceptions

    component = _build(mod, on_failure="quarantine", quarantine_prefix="bad", dedup_mode="none")
    client = _FakeS3Client(files={"orders.csv": "id,amount\n1,10\n"})

    class _FakePipeline:
        def run(self, *a, **kw):
            raise botocore.exceptions.ClientError({"Error": {"Code": "AccessDenied", "Message": "denied"}}, "PutItem")

    monkeypatch.setattr(dlt, "pipeline", lambda **kw: _FakePipeline())

    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert not result.success
    assert client.copied == []  # NOT quarantined -- this is an environment error too


# --- item 4: a parsed-but-entirely-null object is a file-content error, not real data

def test_all_null_object_is_a_file_content_error_and_is_quarantined(mod):
    component = _build(mod, on_failure="quarantine", quarantine_prefix="bad", dedup_mode="none")
    client = _FakeS3Client(files={"orders.csv": "id,amount\n,\n"})
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert not result.success
    assert client.copied == [("orders.csv", "bad/orders.csv")]


# --- item 5: watermark+seen-set cursor -- same-timestamp objects are never dropped -

def test_watermark_seen_set_does_not_drop_an_object_sharing_the_exact_same_timestamp(mod):
    component = _build(mod)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client1 = _FakeS3Client(contents=[_obj("a.csv", t0, etag="e1")])
    tick1 = _run_sensor_tick(component, client1)
    assert len(tick1.run_requests) == 1

    # "b.csv" lands with the EXACT SAME LastModified as "a.csv".
    client2 = _FakeS3Client(contents=[_obj("a.csv", t0, etag="e1"), _obj("b.csv", t0, etag="e2")])
    tick2 = _run_sensor_tick(component, client2, cursor=tick1.cursor)
    assert len(tick2.run_requests) == 1
    assert tick2.run_requests[0].run_config["ops"]["s3_orders"]["config"]["key"] == "b.csv"


# --- item 6: optional run_config -- self-resolving Materialize / schedule ---------

def test_self_resolving_materialize_with_no_run_config_loads_the_new_object(mod):
    component = _build(mod)
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeS3Client(contents=[_obj("orders.csv", t0, size=20)], files={"orders.csv": "id,amount\n1,10\n"})
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize(
        [asset_def], resources={"s3": _FakeS3Resource(client)},
        instance=instance, raise_on_error=False,
    )
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("s3_orders")[0].metadata.items()}
    assert md["files_loaded"] == ["s3://partner-bucket/orders.csv"]


def test_self_resolving_on_missing_file_fail_raises(mod):
    component = _build(mod, on_missing_file="fail")
    client = _FakeS3Client(contents=[])
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize(
        [asset_def], resources={"s3": _FakeS3Resource(client)},
        instance=instance, raise_on_error=False,
    )
    assert not result.success


def test_self_resolving_on_missing_file_skip_is_a_clean_noop(mod):
    component = _build(mod, on_missing_file="skip")
    client = _FakeS3Client(contents=[])
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize(
        [asset_def], resources={"s3": _FakeS3Resource(client)},
        instance=instance, raise_on_error=False,
    )
    assert result.success
    md = {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node("s3_orders")[0].metadata.items()}
    assert md.get("skipped") is True


def test_self_resolving_two_runs_in_a_row_do_not_load_the_same_object_twice(mod):
    component = _build(mod, on_missing_file="skip")
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    client = _FakeS3Client(contents=[_obj("orders.csv", t0, size=20)], files={"orders.csv": "id,amount\n1,10\n"})
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()

    first = dg.materialize(
        [asset_def], resources={"s3": _FakeS3Resource(client)},
        instance=instance, raise_on_error=False,
    )
    assert first.success
    md1 = {k: (v.value if hasattr(v, "value") else v) for k, v in first.asset_materializations_for_node("s3_orders")[0].metadata.items()}
    assert md1["files_loaded"] == ["s3://partner-bucket/orders.csv"]

    second = dg.materialize(
        [asset_def], resources={"s3": _FakeS3Resource(client)},
        instance=instance, raise_on_error=False,
    )
    assert second.success
    md2 = {k: (v.value if hasattr(v, "value") else v) for k, v in second.asset_materializations_for_node("s3_orders")[0].metadata.items()}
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
    assert defs.sensors[0].name == "s3_orders_monitor"


def test_sensor_name_still_resolves_a_default_when_schedule_cron_is_set(mod):
    component = _build(mod, sensor_name=None, schedule_cron="0 6 * * *")
    defs = component.build_defs(context=None)
    sched = list(defs.schedules)[0]
    assert sched.name == "s3_orders_monitor_schedule"


def test_dedup_mode_defaults_to_skip_if_loaded_without_being_set_explicitly(mod):
    component = _build(mod)
    assert component.dedup_mode == "skip_if_loaded"


def test_kinds_include_destination_not_just_python(mod):
    component = _build(mod, destination="snowflake")
    spec = list(component.build_defs(context=None).assets[0].specs)[0]
    assert spec.kinds == {"s3", "snowflake"}


def test_kinds_omit_python_when_no_destination_set(mod):
    component = _build(mod)
    spec = list(component.build_defs(context=None).assets[0].specs)[0]
    assert spec.kinds == {"s3"}


def test_kinds_still_honor_user_supplied_kinds(mod):
    component = _build(mod, destination="bigquery", kinds=["custom"])
    spec = list(component.build_defs(context=None).assets[0].specs)[0]
    assert spec.kinds == {"s3", "bigquery", "custom"}



# --- shared dlt-ingestion contract fields (pool, write_disposition, row shaping, ...) ---

def _md(result, node):
    return {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node(node)[0].metadata.items()}


def test_contract_pool_tags_deps_and_freshness_reach_the_asset(mod):
    asset_def = _build(mod, pool="file_pool", asset_tags={"tier": "gold"}, deps=["raw/upstream"],
                       freshness_max_lag_minutes=60).build_defs(context=None).assets[0]
    assert asset_def.op.pool == "file_pool"
    key = asset_def.key
    assert asset_def.tags_by_key[key]["tier"] == "gold"
    assert dg.AssetKey(["raw", "upstream"]) in asset_def.asset_deps[key]
    spec = asset_def.specs_by_key[key]
    assert spec.freshness_policy is not None or getattr(spec, "legacy_freshness_policy", None) is not None
    plain = _build(mod).build_defs(context=None).assets[0]
    assert plain.op.pool is None


def test_contract_persist_only_default_returns_no_dataframe_and_false_returns_this_runs_rows(mod):
    client = _FakeS3Client(files={"a.csv": "id,amount,email\n1,10,1@x.com\n2,20,2@x.com\n"})
    default = (lambda c, cl: _materialize_one(c, cl, "partner-bucket", "a.csv"))(_build(mod), client)
    assert default.success
    import pandas as pd

    assert not isinstance(default.output_for_node("s3_orders"), pd.DataFrame)
    returned = (lambda c, cl: _materialize_one(c, cl, "partner-bucket", "a.csv"))(_build(mod, asset_name="s3_orders_two", persist_only=False), client)
    assert returned.success
    df = returned.output_for_node("s3_orders_two")
    assert sorted(df["id"].tolist()) == [1, 2]


def test_contract_write_disposition_replace_makes_the_table_the_latest_file(mod):
    # default: append -- a second file adds its rows
    appended = _build(mod, persist_only=False, dedup_mode="none")
    (lambda c, cl: _materialize_one(c, cl, "partner-bucket", "a.csv"))(appended, _FakeS3Client(files={"a.csv": "id,amount,email\n1,10,1@x.com\n2,20,2@x.com\n"}))
    second = (lambda c, cl: _materialize_one(c, cl, "partner-bucket", "b.csv"))(appended, _FakeS3Client(files={"b.csv": "id,amount,email\n3,30,3@x.com\n4,40,4@x.com\n5,50,5@x.com\n"}))
    assert second.success
    # replace: the second file replaces the table (read back only returns this run's file either way,
    # so count the destination table itself)
    replaced = _build(mod, asset_name="s3_orders_two", write_disposition="replace", chunk_size=1, dedup_mode="none")
    (lambda c, cl: _materialize_one(c, cl, "partner-bucket", "a.csv"))(replaced, _FakeS3Client(files={"a.csv": "id,amount,email\n1,10,1@x.com\n2,20,2@x.com\n"}))
    (lambda c, cl: _materialize_one(c, cl, "partner-bucket", "b.csv"))(replaced, _FakeS3Client(files={"b.csv": "id,amount,email\n3,30,3@x.com\n4,40,4@x.com\n5,50,5@x.com\n"}))
    import duckdb

    def count(pipeline_name):
        con = duckdb.connect(f"{pipeline_name}_pipeline.duckdb")
        try:
            return con.execute(f"SELECT COUNT(*) FROM {pipeline_name}.orders").fetchone()[0]
        finally:
            con.close()

    assert count("s3_orders") == 5  # 2 + 3 appended
    assert count("s3_orders_two") == 3  # all 3 chunks of the latest file, none of the first


def test_contract_exclude_hash_and_max_rows_shape_the_loaded_rows(mod):
    import hashlib

    component = _build(mod, persist_only=False, exclude_columns=["amount"], hash_columns=["email"],
                       hash_salt="pepper", max_rows_per_resource=2, chunk_size=1)
    result = (lambda c, cl: _materialize_one(c, cl, "partner-bucket", "b.csv"))(component, _FakeS3Client(files={"b.csv": "id,amount,email\n3,30,3@x.com\n4,40,4@x.com\n5,50,5@x.com\n"}))
    assert result.success
    df = result.output_for_node("s3_orders")
    assert "amount" not in df.columns
    assert len(df) == 2 and _md(result, "s3_orders")["num_rows"] == 2
    assert set(df["email"]) <= {hashlib.sha256(("%s@x.com" % i + "pepper").encode()).hexdigest() for i in (3, 4, 5)}


def test_contract_hash_columns_without_a_salt_fails_the_run(mod):
    result = (lambda c, cl: _materialize_one(c, cl, "partner-bucket", "b.csv"))(_build(mod, hash_columns=["email"]), _FakeS3Client(files={"b.csv": "id,amount,email\n3,30,3@x.com\n4,40,4@x.com\n5,50,5@x.com\n"}))
    assert not result.success


def test_contract_preview_and_column_lineage_metadata(mod):
    component = _build(mod, include_preview_metadata=True, preview_rows=1, deps=["raw/upstream"],
                       column_lineage={"amount": ["amount_src"]})
    result = (lambda c, cl: _materialize_one(c, cl, "partner-bucket", "a.csv"))(component, _FakeS3Client(files={"a.csv": "id,amount,email\n1,10,1@x.com\n2,20,2@x.com\n"}))
    assert result.success
    md = _md(result, "s3_orders")
    assert "preview" in md
    assert "dagster/column_lineage" in md
    plain = _md((lambda c, cl: _materialize_one(c, cl, "partner-bucket", "a.csv"))(_build(mod, asset_name="s3_orders_two"), _FakeS3Client(files={"a.csv": "id,amount,email\n1,10,1@x.com\n2,20,2@x.com\n"})), "s3_orders_two")
    assert "preview" not in plain and "dagster/column_lineage" not in plain

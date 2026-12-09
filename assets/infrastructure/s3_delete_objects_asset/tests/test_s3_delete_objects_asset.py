"""Real, committed tests for S3DeleteObjectsAssetComponent -- mocks only boto3.client."""
import datetime as _dt

import dagster as dg
import pytest

from .conftest import FakeS3Client


def _materialize(mod, monkeypatch, client, **attrs):
    import boto3
    monkeypatch.setattr(boto3, "client", lambda *a, **k: client)
    component = mod.S3DeleteObjectsAssetComponent(asset_name="t", bucket="my-bucket", **attrs)
    asset_def = component.build_defs(context=None).assets[0]
    return dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})


def test_pool_wires_through(mod, monkeypatch):
    import boto3
    monkeypatch.setattr(boto3, "client", lambda *a, **k: FakeS3Client())
    component = mod.S3DeleteObjectsAssetComponent(asset_name="t", bucket="my-bucket", keys=["a"], pool="s3_bots")
    asset_def = component.build_defs(context=None).assets[0]
    assert asset_def.op.pool == "s3_bots"


def test_retry_policy_wires_through(mod, monkeypatch):
    import boto3
    monkeypatch.setattr(boto3, "client", lambda *a, **k: FakeS3Client())
    component = mod.S3DeleteObjectsAssetComponent(
        asset_name="t", bucket="my-bucket", keys=["a"],
        retry_policy_max_retries=3, retry_policy_delay_seconds=2, retry_policy_backoff="linear",
    )
    asset_def = component.build_defs(context=None).assets[0]
    rp = asset_def.op.retry_policy
    assert rp is not None and rp.max_retries == 3 and rp.delay == 2


def test_timeout_seconds_fails_a_slow_delete(mod, monkeypatch):
    import time
    import boto3
    client = FakeS3Client(delay_seconds=1)
    monkeypatch.setattr(boto3, "client", lambda *a, **k: client)
    component = mod.S3DeleteObjectsAssetComponent(asset_name="t", bucket="my-bucket", keys=["a"], timeout_seconds=0.05)
    asset_def = component.build_defs(context=None).assets[0]
    start = time.monotonic()
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)
    assert not result.success
    assert time.monotonic() - start < 1


def test_deletes_a_static_key_list(mod, monkeypatch):
    client = FakeS3Client()
    result = _materialize(mod, monkeypatch, client, keys=["a.txt", "b.txt"])
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["deleted_count"].value == 2
    assert sorted(md["deleted_keys"].value) == ["a.txt", "b.txt"]
    assert client.delete_calls[0]["Objects"] == [{"Key": "a.txt"}, {"Key": "b.txt"}]


def test_chunks_at_1000_keys_per_call(mod, monkeypatch):
    client = FakeS3Client()
    keys = [f"k{i}" for i in range(2500)]
    result = _materialize(mod, monkeypatch, client, keys=keys)
    assert result.success
    assert len(client.delete_calls) == 3
    assert [len(c["Objects"]) for c in client.delete_calls] == [1000, 1000, 500]
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["deleted_count"].value == 2500


def test_errors_in_response_fail_the_asset(mod, monkeypatch):
    client = FakeS3Client(errors_on_chunk={0: {"b.txt"}})
    with pytest.raises(Exception):
        _materialize(mod, monkeypatch, client, keys=["a.txt", "b.txt"])


def test_keys_from_upstream_asset(mod, monkeypatch):
    @dg.asset(key=dg.AssetKey.from_user_string("key_source"))
    def key_source():
        return ["x.txt", "y.txt"]

    client = FakeS3Client()
    import boto3
    monkeypatch.setattr(boto3, "client", lambda *a, **k: client)
    component = mod.S3DeleteObjectsAssetComponent(asset_name="t", bucket="my-bucket", keys_asset_key="key_source")
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([key_source, asset_def], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert client.delete_calls[0]["Objects"] == [{"Key": "x.txt"}, {"Key": "y.txt"}]


def test_requires_exactly_one_of_keys_or_keys_asset_key(mod):
    with pytest.raises(Exception, match="exactly one"):
        mod.S3DeleteObjectsAssetComponent(asset_name="t", bucket="my-bucket")


def test_rejects_both_keys_and_keys_asset_key(mod):
    with pytest.raises(Exception, match="exactly one"):
        mod.S3DeleteObjectsAssetComponent(asset_name="t", bucket="my-bucket", keys=["a"], keys_asset_key="key_source")


def test_rejects_all_three_sources_set(mod):
    with pytest.raises(Exception, match="exactly one"):
        mod.S3DeleteObjectsAssetComponent(asset_name="t", bucket="my-bucket", keys=["a"], prefix="logs/")


def test_rejects_datetime_window_without_prefix(mod):
    with pytest.raises(Exception, match="only apply when `prefix` is set"):
        mod.S3DeleteObjectsAssetComponent(asset_name="t", bucket="my-bucket", keys=["a"], from_datetime="2024-01-01")


def test_prefix_deletes_every_object_under_it(mod, monkeypatch):
    objects = [
        {"Key": "logs/2024-01-01.txt", "LastModified": _dt.datetime(2024, 1, 1, tzinfo=_dt.timezone.utc)},
        {"Key": "logs/2024-01-02.txt", "LastModified": _dt.datetime(2024, 1, 2, tzinfo=_dt.timezone.utc)},
        {"Key": "logs/2024-01-03.txt", "LastModified": _dt.datetime(2024, 1, 3, tzinfo=_dt.timezone.utc)},
        {"Key": "other/unrelated.txt", "LastModified": _dt.datetime(2024, 1, 1, tzinfo=_dt.timezone.utc)},
    ]
    client = FakeS3Client(objects=objects)
    result = _materialize(mod, monkeypatch, client, prefix="logs/")
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert sorted(md["deleted_keys"].value) == ["logs/2024-01-01.txt", "logs/2024-01-02.txt", "logs/2024-01-03.txt"]


def test_prefix_with_datetime_window_narrows_selection(mod, monkeypatch):
    objects = [
        {"Key": "logs/2024-01-01.txt", "LastModified": _dt.datetime(2024, 1, 1, tzinfo=_dt.timezone.utc)},
        {"Key": "logs/2024-01-02.txt", "LastModified": _dt.datetime(2024, 1, 2, tzinfo=_dt.timezone.utc)},
        {"Key": "logs/2024-01-03.txt", "LastModified": _dt.datetime(2024, 1, 3, tzinfo=_dt.timezone.utc)},
    ]
    client = FakeS3Client(objects=objects)
    result = _materialize(
        mod, monkeypatch, client, prefix="logs/",
        from_datetime="2024-01-02T00:00:00", to_datetime="2024-01-02T23:59:59",
    )
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["deleted_keys"].value == ["logs/2024-01-02.txt"]


def test_prefix_listing_iterates_every_page(mod, monkeypatch):
    # FakeS3Client pages at 2 objects/page -- 5 objects proves pagination, not just page 1.
    objects = [
        {"Key": f"logs/{i}.txt", "LastModified": _dt.datetime(2024, 1, 1, tzinfo=_dt.timezone.utc)}
        for i in range(5)
    ]
    client = FakeS3Client(objects=objects)
    result = _materialize(mod, monkeypatch, client, prefix="logs/")
    assert result.success
    md = result.asset_materializations_for_node("t")[0].metadata
    assert md["deleted_count"].value == 5

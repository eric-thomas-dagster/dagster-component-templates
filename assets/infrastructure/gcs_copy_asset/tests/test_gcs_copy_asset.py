from unittest.mock import patch

import pytest

from .conftest import FakeBlob, FakeClient, materialize


def test_object_mode_gs_url_copies(mod):
    client = FakeClient()
    component = mod.GcsCopyAssetComponent(
        asset_name="copied",
        source_gs_url="gs://src-bucket/inbox/report.csv",
        dest_gs_url="gs://dst-bucket/archive/report.csv",
    )
    with patch("google.cloud.storage.Client", return_value=client):
        result = materialize(component)
    assert result.success
    src_bucket = client.buckets["src-bucket"]
    assert src_bucket.copy_calls == [("inbox/report.csv", "dst-bucket", "archive/report.csv")]


def test_object_mode_explicit_bucket_key_copies(mod):
    client = FakeClient()
    component = mod.GcsCopyAssetComponent(
        asset_name="copied",
        source_bucket="src-bucket",
        source_key="a.txt",
        dest_bucket="src-bucket",
        dest_key="b.txt",
    )
    with patch("google.cloud.storage.Client", return_value=client):
        materialize(component)
    assert client.buckets["src-bucket"].copy_calls == [("a.txt", "src-bucket", "b.txt")]


def test_object_mode_requires_exactly_one_source_shape(mod):
    with pytest.raises(ValueError, match="source_gs_url"):
        mod.GcsCopyAssetComponent(
            asset_name="x",
            source_gs_url="gs://b/k",
            source_bucket="b",
            source_key="k",
            dest_gs_url="gs://d/k",
        )


def test_object_mode_rejects_prefix_fields(mod):
    with pytest.raises(ValueError, match="only apply to mode=prefix"):
        mod.GcsCopyAssetComponent(
            asset_name="x",
            source_gs_url="gs://b/k",
            dest_gs_url="gs://d/k",
            source_prefix="x/",
        )


def test_prefix_mode_requires_bucket_fields(mod):
    with pytest.raises(ValueError, match="requires source_bucket and dest_bucket"):
        mod.GcsCopyAssetComponent(asset_name="x", mode="prefix", source_prefix="a/", dest_prefix="b/")


def test_prefix_mode_rejects_object_fields(mod):
    with pytest.raises(ValueError, match="only apply to mode=object"):
        mod.GcsCopyAssetComponent(
            asset_name="x", mode="prefix",
            source_bucket="b", dest_bucket="d",
            source_prefix="a/", dest_prefix="c/",
            source_key="k",
        )


def test_prefix_mode_copies_new_objects(mod):
    client = FakeClient()
    client._blobs_by_bucket["src-bucket"] = [FakeBlob("in/a.txt"), FakeBlob("in/b.txt")]
    client._blobs_by_bucket["dst-bucket"] = []
    component = mod.GcsCopyAssetComponent(
        asset_name="synced", mode="prefix",
        source_bucket="src-bucket", source_prefix="in/",
        dest_bucket="dst-bucket", dest_prefix="out/",
    )
    with patch("google.cloud.storage.Client", return_value=client):
        result = materialize(component)
    assert result.success
    src_bucket = client.buckets["src-bucket"]
    assert sorted(src_bucket.copy_calls) == [
        ("in/a.txt", "dst-bucket", "out/a.txt"),
        ("in/b.txt", "dst-bucket", "out/b.txt"),
    ]


def test_prefix_mode_skips_existing_when_allow_overwrite_false(mod):
    client = FakeClient()
    client._blobs_by_bucket["src-bucket"] = [FakeBlob("in/a.txt")]
    client._blobs_by_bucket["dst-bucket"] = [FakeBlob("out/a.txt")]
    component = mod.GcsCopyAssetComponent(
        asset_name="synced", mode="prefix",
        source_bucket="src-bucket", source_prefix="in/",
        dest_bucket="dst-bucket", dest_prefix="out/",
        allow_overwrite=False,
    )
    with patch("google.cloud.storage.Client", return_value=client):
        materialize(component)
    assert client.buckets["src-bucket"].copy_calls == []


def test_prefix_mode_skips_identical_when_overwrite_true(mod):
    client = FakeClient()
    client._blobs_by_bucket["src-bucket"] = [FakeBlob("in/a.txt", md5_hash="same", size=5)]
    client._blobs_by_bucket["dst-bucket"] = [FakeBlob("out/a.txt", md5_hash="same", size=5)]
    component = mod.GcsCopyAssetComponent(
        asset_name="synced", mode="prefix",
        source_bucket="src-bucket", source_prefix="in/",
        dest_bucket="dst-bucket", dest_prefix="out/",
        allow_overwrite=True,
    )
    with patch("google.cloud.storage.Client", return_value=client):
        materialize(component)
    assert client.buckets["src-bucket"].copy_calls == []


def test_prefix_mode_overwrites_when_different_and_allowed(mod):
    client = FakeClient()
    client._blobs_by_bucket["src-bucket"] = [FakeBlob("in/a.txt", md5_hash="new", size=9)]
    client._blobs_by_bucket["dst-bucket"] = [FakeBlob("out/a.txt", md5_hash="old", size=5)]
    component = mod.GcsCopyAssetComponent(
        asset_name="synced", mode="prefix",
        source_bucket="src-bucket", source_prefix="in/",
        dest_bucket="dst-bucket", dest_prefix="out/",
        allow_overwrite=True,
    )
    with patch("google.cloud.storage.Client", return_value=client):
        materialize(component)
    assert client.buckets["src-bucket"].copy_calls == [("in/a.txt", "dst-bucket", "out/a.txt")]


def test_prefix_mode_delete_extra_files(mod):
    client = FakeClient()
    client._blobs_by_bucket["src-bucket"] = [FakeBlob("in/a.txt")]
    extra = FakeBlob("out/stale.txt")
    client._blobs_by_bucket["dst-bucket"] = [extra]
    component = mod.GcsCopyAssetComponent(
        asset_name="synced", mode="prefix",
        source_bucket="src-bucket", source_prefix="in/",
        dest_bucket="dst-bucket", dest_prefix="out/",
        delete_extra_files=True,
    )
    with patch("google.cloud.storage.Client", return_value=client):
        result = materialize(component)
    assert result.success
    assert extra.deleted is True


def test_prefix_mode_no_delete_extra_files_by_default(mod):
    client = FakeClient()
    client._blobs_by_bucket["src-bucket"] = [FakeBlob("in/a.txt")]
    extra = FakeBlob("out/stale.txt")
    client._blobs_by_bucket["dst-bucket"] = [extra]
    component = mod.GcsCopyAssetComponent(
        asset_name="synced", mode="prefix",
        source_bucket="src-bucket", source_prefix="in/",
        dest_bucket="dst-bucket", dest_prefix="out/",
    )
    with patch("google.cloud.storage.Client", return_value=client):
        materialize(component)
    assert extra.deleted is False

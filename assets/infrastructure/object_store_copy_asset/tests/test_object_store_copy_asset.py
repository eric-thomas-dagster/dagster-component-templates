"""Real fsspec dispatch throughout -- a local path and fsspec's own in-process `memory://`
filesystem are BOTH real, registered fsspec filesystems (not mocks), so a local<->memory copy
exercises the real cross-scheme code path (distinct source/dest filesystem instances) with zero
network/cloud dependency. Nothing about fsspec's own url_to_fs/open dispatch is mocked anywhere
in this file."""
import fsspec
import pytest

from .conftest import materialize


def test_real_local_file_to_file_copy_end_to_end(mod, tmp_path):
    src = tmp_path / "source.txt"
    content = b"hello from the source file\n" * 100
    src.write_bytes(content)
    dst = tmp_path / "nested" / "dest.txt"

    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="copy_asset", source_url=str(src), dest_url=str(dst),
    )
    result = materialize(component)
    assert dst.read_bytes() == content
    mats = result.get_asset_materialization_events()
    md = mats[0].materialization.metadata
    assert md["bytes_copied"].value == len(content)
    assert md["source"].text == str(src)
    assert md["destination"].text == str(dst)


def test_cross_scheme_copy_local_to_memory_filesystem(mod, tmp_path):
    """memory:// is a REAL, separate fsspec filesystem from local disk -- this proves two
    genuinely different fsspec filesystem instances (not just two paths on the same one) are
    opened and streamed between correctly."""
    src = tmp_path / "source.bin"
    content = b"\x00\x01\x02cross-scheme-content" * 50
    src.write_bytes(content)
    mem_path = "/test-dest/object.bin"

    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="copy_asset", source_url=str(src), dest_url=f"memory://{mem_path}",
    )
    materialize(component)

    mem_fs = fsspec.filesystem("memory")
    assert mem_fs.cat(mem_path) == content
    mem_fs.rm(mem_path)


def test_streaming_copies_a_file_larger_than_chunk_size_correctly(mod, tmp_path):
    """chunk_size_bytes smaller than the real file size forces multiple read/write cycles through
    _copy_stream's loop -- proves chunking is correct, not just a single-shot read() that happens
    to grab everything at once."""
    src = tmp_path / "big.bin"
    content = bytes(range(256)) * 500  # 128,000 bytes
    src.write_bytes(content)
    dst = tmp_path / "big_copy.bin"

    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="copy_asset", source_url=str(src), dest_url=str(dst), chunk_size_bytes=37,  # deliberately not a clean divisor
    )
    materialize(component)
    assert dst.read_bytes() == content
    assert dst.stat().st_size == len(content)


def test_overwrite_false_fails_when_dest_already_exists(mod, tmp_path):
    src = tmp_path / "source.txt"
    src.write_bytes(b"new content")
    dst = tmp_path / "dest.txt"
    dst.write_bytes(b"pre-existing content, must not be touched")

    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="copy_asset", source_url=str(src), dest_url=str(dst), overwrite=False,
    )
    with pytest.raises(Exception, match="overwrite=false"):
        materialize(component)
    assert dst.read_bytes() == b"pre-existing content, must not be touched"


def test_overwrite_true_default_replaces_existing_dest(mod, tmp_path):
    src = tmp_path / "source.txt"
    src.write_bytes(b"new content")
    dst = tmp_path / "dest.txt"
    dst.write_bytes(b"stale content")

    component = mod.ObjectStoreCopyAssetComponent(asset_name="copy_asset", source_url=str(src), dest_url=str(dst))
    materialize(component)
    assert dst.read_bytes() == b"new content"


def test_unsupported_scheme_raises_a_clear_fsspec_error(mod, tmp_path):
    component = mod.ObjectStoreCopyAssetComponent(
        asset_name="copy_asset", source_url=str(tmp_path / "x.txt"), dest_url="not-a-real-protocol://bucket/key",
    )
    (tmp_path / "x.txt").write_bytes(b"x")
    with pytest.raises(Exception, match="not-a-real-protocol|not_a_real_protocol|known"):
        materialize(component)


def test_bare_region_name_is_mapped_into_client_kwargs_for_both_sides(mod):
    out = mod._fsspec_storage_options({"region_name": "us-east-1"})
    assert out == {"client_kwargs": {"region_name": "us-east-1"}}
    assert "region_name" not in out


def test_explicit_client_kwargs_region_name_is_not_overwritten_by_a_bare_one(mod):
    out = mod._fsspec_storage_options({"region_name": "us-east-1", "client_kwargs": {"region_name": "eu-west-1", "endpoint_url": "https://minio.local"}})
    assert out["client_kwargs"] == {"region_name": "eu-west-1", "endpoint_url": "https://minio.local"}


def test_no_storage_options_is_a_safe_no_op(mod):
    assert mod._fsspec_storage_options(None) == {}


def test_source_and_dest_url_are_required(mod):
    with pytest.raises(ValueError, match="source_url is required"):
        mod.ObjectStoreCopyAssetComponent(asset_name="a", source_url="", dest_url="s3://b/k")
    with pytest.raises(ValueError, match="dest_url is required"):
        mod.ObjectStoreCopyAssetComponent(asset_name="a", source_url="s3://b/k", dest_url="")


def test_default_description_names_source_and_dest(mod, tmp_path):
    src = tmp_path / "s.txt"
    src.write_bytes(b"x")
    dst = tmp_path / "d.txt"
    component = mod.ObjectStoreCopyAssetComponent(asset_name="copy_asset", source_url=str(src), dest_url=str(dst))
    asset_def = component.build_defs(context=None).assets[0]
    assert str(src) in asset_def.descriptions_by_key[asset_def.key]
    assert str(dst) in asset_def.descriptions_by_key[asset_def.key]

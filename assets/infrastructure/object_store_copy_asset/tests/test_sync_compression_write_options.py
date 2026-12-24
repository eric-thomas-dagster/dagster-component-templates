"""mode='sync' (skip identical, delete extra, overwrite=false keeps differing files), compression,
dest_write_options, and the single-object copy / local-file upload shapes."""
import bz2
import gzip

import fsspec
import pytest

from .conftest import materialize


@pytest.fixture()
def mem():
    fs = fsspec.filesystem("memory")
    for p in list(fs.store):
        fs.store.pop(p, None)
    fs.pseudo_dirs.clear()
    fs.pseudo_dirs.append("")
    fs.pipe("/src/a.csv", b"id\n1\n")
    fs.pipe("/src/b.csv", b"id\n2\n")
    fs.pipe("/src/sub/c.csv", b"id\n3\n")
    yield fs
    for p in list(fs.store):
        fs.store.pop(p, None)


def _md(result):
    return result.get_asset_materialization_events()[0].materialization.metadata


def test_default_mode_is_copy_and_new_fields_default_off(mod):
    c = mod.ObjectStoreCopyAssetComponent(asset_name="t", source_url="a", dest_url="b")
    assert c.mode == "copy" and c.delete_extra is True
    assert c.compression is None and c.dest_write_options is None


def test_sync_skips_identical_copies_changed_and_deletes_extra(mod, mem):
    mem.pipe("/dst/a.csv", b"id\n1\n")        # identical -> skipped
    mem.pipe("/dst/b.csv", b"id\nOLD\n")      # differs -> replaced
    mem.pipe("/dst/stale.csv", b"gone")       # no source -> deleted
    mem.pipe("/dst/keep.txt", b"not matched") # outside the pattern -> kept
    result = materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://src", dest_url="memory://dst", wildcard="*.csv", mode="sync",
    ))
    assert mem.cat("/dst/b.csv") == b"id\n2\n"
    assert not mem.exists("/dst/stale.csv")
    assert mem.exists("/dst/keep.txt")
    md = _md(result)
    assert md["files_copied"].value == 1
    assert md["files_skipped"].value == ["a.csv"]
    assert md["files_deleted"].value == ["stale.csv"]


def test_sync_delete_extra_false_is_additive(mod, mem):
    mem.pipe("/dst/stale.csv", b"gone")
    materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://src", dest_url="memory://dst", wildcard="*.csv",
        mode="sync", delete_extra=False,
    ))
    assert mem.exists("/dst/stale.csv") and mem.exists("/dst/a.csv")


def test_sync_overwrite_false_keeps_differing_file_without_failing(mod, mem):
    mem.pipe("/dst/b.csv", b"id\nOLD\n")
    result = materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://src", dest_url="memory://dst", wildcard="*.csv",
        mode="sync", overwrite=False, after_transfer="delete",
    ))
    assert mem.cat("/dst/b.csv") == b"id\nOLD\n"
    assert mem.cat("/dst/a.csv") == b"id\n1\n"
    # the kept file's source isn't at the destination, so after_transfer leaves it
    assert mem.exists("/src/b.csv") and not mem.exists("/src/a.csv")
    assert _md(result)["files_skipped"].value == ["b.csv"]


def test_sync_recursive(mod, mem):
    materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://src", dest_url="memory://dst", wildcard="*.csv",
        recursive=True, mode="sync",
    ))
    assert mem.cat("/dst/sub/c.csv") == b"id\n3\n"


def test_sync_dry_run_reports_without_changes(mod, mem):
    mem.pipe("/dst/a.csv", b"id\n1\n")
    mem.pipe("/dst/stale.csv", b"gone")
    before = {k: bytes(v.getbuffer()) for k, v in mem.store.items()}
    result = materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://src", dest_url="memory://dst", wildcard="*.csv",
        mode="sync", dry_run=True,
    ))
    assert {k: bytes(v.getbuffer()) for k, v in mem.store.items()} == before
    md = _md(result)
    assert md["files_to_copy"].value == 1 and md["files_to_skip"].value == 1
    assert md["files_to_delete"].value == ["stale.csv"]


def test_sync_single_object(mod, mem):
    mem.pipe("/dst/a.csv", b"id\n1\n")
    md = _md(materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://src/a.csv", dest_url="memory://dst/a.csv", mode="sync",
    )))
    assert md["sync_action"].value == "unchanged" and md["bytes_copied"].value == 0
    md = _md(materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://src/b.csv", dest_url="memory://dst/b.csv", mode="sync",
    )))
    assert md["sync_action"].value == "copy" and mem.cat("/dst/b.csv") == b"id\n2\n"


def test_md5_from_listing_is_used(mod):
    import base64
    import hashlib

    digest = hashlib.md5(b"x").digest()
    assert mod._md5_from_info({"md5Hash": base64.b64encode(digest).decode()}) == digest.hex()
    assert mod._md5_from_info({"ETag": f'"{digest.hex()}"'}) == digest.hex()
    assert mod._md5_from_info({"ETag": '"abc-2"'}) is None  # multipart ETag is not an MD5
    assert mod._md5_from_info({"content_settings": {"content_md5": digest}}) == digest.hex()


def test_sync_rejects_text_mode_and_compression(mod):
    with pytest.raises(Exception, match="sync"):
        mod.ObjectStoreCopyAssetComponent(asset_name="t", source_url="a", dest_url="b", mode="sync", text_mode=True)
    with pytest.raises(Exception, match="sync"):
        mod.ObjectStoreCopyAssetComponent(asset_name="t", source_url="a", dest_url="b", mode="sync", compression="gzip")


def test_compression_gzip_single_and_bz2_wildcard(mod, mem):
    materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://src/a.csv", dest_url="memory://dst/a.csv.gz", compression="gzip",
    ))
    assert gzip.decompress(mem.cat("/dst/a.csv.gz")) == b"id\n1\n"
    materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://src", dest_url="memory://z", wildcard="*.csv", compression="bz2",
    ))
    assert bz2.decompress(mem.cat("/z/b.csv")) == b"id\n2\n"


def test_dest_write_options_reach_open(mod, mem, monkeypatch):
    from fsspec.implementations.memory import MemoryFileSystem

    seen = []
    real_open = MemoryFileSystem.open

    def spy(self, path, mode="rb", **kwargs):
        if "w" in mode:
            seen.append(kwargs)
        return real_open(self, path, mode, **kwargs)

    monkeypatch.setattr(MemoryFileSystem, "open", spy)
    opts = {"acl": "bucket-owner-full-control", "ServerSideEncryption": "aws:kms"}
    materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://src/a.csv", dest_url="memory://dst/a.csv", dest_write_options=opts,
    ))
    assert any(all(k in kw and kw[k] == v for k, v in opts.items()) for kw in seen)


def test_local_file_upload_and_overwrite_false(mod, mem, tmp_path):
    local = tmp_path / "report.csv"
    local.write_bytes(b"id\n9\n")
    materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url=str(local), dest_url="memory://up/report.csv", overwrite=False,
    ))
    assert mem.cat("/up/report.csv") == b"id\n9\n"
    with pytest.raises(Exception, match="overwrite=false"):
        materialize(mod.ObjectStoreCopyAssetComponent(
            asset_name="t", source_url=str(local), dest_url="memory://up/report.csv", overwrite=False,
        ))

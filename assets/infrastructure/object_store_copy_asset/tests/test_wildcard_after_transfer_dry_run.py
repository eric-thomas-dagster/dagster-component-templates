"""wildcard (mget/mput), after_transfer delete/rename/archive and dry_run, against fsspec's in-process
memory:// filesystem as the SFTP/FTP stand-in (the component only talks to fsspec, so sftp:// and ftp://
go through the same code)."""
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
    fs.pipe("/outbox/a.csv", b"id\n1\n")
    fs.pipe("/outbox/b.csv", b"id\n2\n")
    fs.pipe("/outbox/c.txt", b"not me")
    yield fs
    for p in list(fs.store):
        fs.store.pop(p, None)


def _md(result):
    return result.get_asset_materialization_events()[0].materialization.metadata


def test_wildcard_matches_two_of_three(mod, mem):
    result = materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://outbox", dest_url="memory://inbox", wildcard="*.csv",
    ))
    assert sorted(mem.ls("/inbox", detail=False)) == ["/inbox/a.csv", "/inbox/b.csv"]
    assert mem.cat("/inbox/b.csv") == b"id\n2\n"
    md = _md(result)
    assert md["files_copied"].value == 2
    assert mem.exists("/outbox/a.csv")  # after_transfer defaults to none


def test_after_transfer_delete_removes_sources(mod, mem):
    materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://outbox", dest_url="memory://inbox", wildcard="*.csv", after_transfer="delete",
    ))
    assert not mem.exists("/outbox/a.csv") and not mem.exists("/outbox/b.csv")
    assert mem.exists("/outbox/c.txt")
    assert mem.exists("/inbox/a.csv") and mem.exists("/inbox/b.csv")


def test_after_transfer_rename_and_archive(mod, mem):
    materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://outbox", dest_url="memory://inbox", wildcard="a.csv", after_transfer="rename",
    ))
    assert mem.exists("/outbox/a.csv.done") and not mem.exists("/outbox/a.csv")
    materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://outbox", dest_url="memory://inbox", wildcard="b.csv",
        after_transfer="archive", archive_url="memory://outbox/archive",
    ))
    assert mem.exists("/outbox/archive/b.csv") and not mem.exists("/outbox/b.csv")


def test_dry_run_touches_nothing(mod, mem):
    before = dict(mem.store)
    result = materialize(mod.ObjectStoreCopyAssetComponent(
        asset_name="t", source_url="memory://outbox", dest_url="memory://inbox", wildcard="*.csv", after_transfer="delete", dry_run=True,
    ))
    assert set(mem.store) == set(before)
    md = _md(result)
    assert md["dry_run"].value is True and md["files_matched"].value == 2


def test_single_file_dry_run_and_after_transfer_delete(mod, mem):
    materialize(mod.ObjectStoreCopyAssetComponent(asset_name="t", source_url="memory://outbox/c.txt", dest_url="memory://inbox/c.txt", dry_run=True))
    assert not mem.exists("/inbox/c.txt")
    materialize(mod.ObjectStoreCopyAssetComponent(asset_name="t", source_url="memory://outbox/c.txt", dest_url="memory://inbox/c.txt", after_transfer="delete"))
    assert mem.cat("/inbox/c.txt") == b"not me" and not mem.exists("/outbox/c.txt")


def test_archive_requires_archive_url(mod):
    with pytest.raises(Exception, match="archive_url"):
        mod.ObjectStoreCopyAssetComponent(asset_name="t", source_url="a", dest_url="b", after_transfer="archive")

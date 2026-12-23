"""Deletes against fsspec's in-process memory:// filesystem and the local disk (real fsspec filesystems, no
mocks); Azure credentials are checked on the storage_options built, never against a live account."""
import os
import time

import dagster as dg
import fsspec
import pytest

from .conftest import materialize


@pytest.fixture()
def mem():
    fs = fsspec.filesystem("memory")
    for p in list(fs.store):
        fs.store.pop(p, None)
    fs.pipe("/stage/a.tmp", b"1")
    fs.pipe("/stage/sub/b.tmp", b"2")
    fs.pipe("/stage/keep.csv", b"3")
    yield fs
    for p in list(fs.store):
        fs.store.pop(p, None)


def _md(result):
    return result.get_asset_materialization_events()[0].materialization.metadata


def test_wildcard_recursive_deletes_two_of_three(mod, mem):
    result = materialize(mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://stage", wildcard="*.tmp", recursive=True))
    assert not mem.exists("/stage/a.tmp") and not mem.exists("/stage/sub/b.tmp")
    assert mem.exists("/stage/keep.csv")
    assert _md(result)["deleted_count"].value == 2


def test_not_recursive_only_deletes_top_level(mod, mem):
    materialize(mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://stage", wildcard="*.tmp"))
    assert not mem.exists("/stage/a.tmp") and mem.exists("/stage/sub/b.tmp")


def test_dry_run_deletes_none(mod, mem):
    before = set(mem.store)
    result = materialize(mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://stage", wildcard="*.tmp", recursive=True, dry_run=True))
    assert set(mem.store) == before
    md = _md(result)
    assert md["deleted_count"].value == 0 and md["would_delete_count"].value == 2


def test_single_file_path(mod, mem):
    materialize(mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://stage/keep.csv"))
    assert not mem.exists("/stage/keep.csv") and mem.exists("/stage/a.tmp")


def test_fail_if_missing(mod, mem):
    result = materialize(mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://nowhere", wildcard="*.tmp"))
    assert _md(result)["deleted_count"].value == 0
    component = mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://stage", wildcard="*.zip", fail_if_missing=True)
    with pytest.raises(dg.Failure, match="nothing to delete"):
        materialize(component)


def test_modified_before_keeps_recent_files(mod, tmp_path):
    old, new = tmp_path / "old.log", tmp_path / "new.log"
    old.write_text("o", encoding="utf-8")
    new.write_text("n", encoding="utf-8")
    t = time.time() - 3 * 86400
    os.utime(old, (t, t))
    cutoff = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time() - 86400))
    result = materialize(mod.FsspecDeleteAssetComponent(asset_name="d", path=str(tmp_path), wildcard="*.log", modified_before=cutoff))
    assert not old.exists() and new.exists()
    assert _md(result)["skipped_by_modified"].value == 1
    materialize(mod.FsspecDeleteAssetComponent(asset_name="d", path=str(tmp_path), wildcard="*.log", modified_after=cutoff))
    assert not new.exists()


def test_azure_storage_options(mod, monkeypatch):
    for k, v in {"ACCT": "a", "SAS": "?sig=x", "T": "t", "C": "c", "S": "s", "KEY": "k"}.items():
        monkeypatch.setenv(k, v)
    component = mod.FsspecDeleteAssetComponent(
        asset_name="d", path="abfss://c@a.dfs.core.windows.net/x", azure_account_name_env_var="ACCT",
        azure_account_key_env_var="KEY", azure_sas_token_env_var="SAS",
        azure_tenant_id_env_var="T", azure_client_id_env_var="C", azure_client_secret_env_var="S",
        storage_options={"region_name": "ignored-for-azure"},
    )
    opts = mod._storage_options(component, component.path)
    assert opts["account_name"] == "a" and opts["account_key"] == "k" and opts["sas_token"] == "sig=x"
    assert (opts["tenant_id"], opts["client_id"], opts["client_secret"]) == ("t", "c", "s")
    assert mod._storage_options(component, "memory://x") == {"client_kwargs": {"region_name": "ignored-for-azure"}}


def test_partial_service_principal_rejected(mod):
    with pytest.raises(Exception, match="service principal"):
        mod.FsspecDeleteAssetComponent(asset_name="d", path="x", azure_tenant_id_env_var="T")

"""S3 key/secret/session-token env vars (checked on the storage_options built, no live S3) and
remove_empty_folders / remove_root_folder_if_empty on the local disk."""
import dagster as dg
import pytest

from .conftest import materialize


def _md(result):
    return result.get_asset_materialization_events()[0].materialization.metadata


def test_s3_credential_env_vars(mod, monkeypatch):
    monkeypatch.setenv("AK", "akid")
    monkeypatch.setenv("SK", "secret")
    monkeypatch.setenv("ST", "tok")
    component = mod.FsspecDeleteAssetComponent(
        asset_name="d", path="s3://bucket/tmp", s3_access_key_id_env_var="AK",
        s3_secret_access_key_env_var="SK", s3_session_token_env_var="ST",
        storage_options={"region_name": "us-east-1"},
    )
    opts = mod._storage_options(component, component.path)
    assert (opts["key"], opts["secret"], opts["token"]) == ("akid", "secret", "tok")
    assert opts["client_kwargs"] == {"region_name": "us-east-1"}
    # Only applied to s3:// paths.
    assert "key" not in mod._storage_options(component, "abfss://c@a.dfs.core.windows.net/x")


def test_s3_env_vars_unset_means_ambient(mod):
    component = mod.FsspecDeleteAssetComponent(asset_name="d", path="s3://bucket/tmp")
    assert mod._storage_options(component, component.path) == {}


def test_s3_missing_env_var_is_a_clear_error(mod, monkeypatch):
    monkeypatch.delenv("NOT_SET_AK", raising=False)
    component = mod.FsspecDeleteAssetComponent(asset_name="d", path="s3://bucket/tmp", s3_access_key_id_env_var="NOT_SET_AK")
    with pytest.raises(KeyError, match="NOT_SET_AK"):
        mod._storage_options(component, component.path)


def _tree(tmp_path):
    root = tmp_path / "landing"
    (root / "a" / "deep").mkdir(parents=True)
    (root / "b").mkdir()
    (root / "already_empty").mkdir()
    (root / "a" / "deep" / "x.tmp").write_text("1", encoding="utf-8")
    (root / "a" / "y.tmp").write_text("2", encoding="utf-8")
    (root / "b" / "z.tmp").write_text("3", encoding="utf-8")
    (root / "b" / "keep.csv").write_text("4", encoding="utf-8")
    return root


def test_default_keeps_folders(mod, tmp_path):
    root = _tree(tmp_path)
    result = materialize(mod.FsspecDeleteAssetComponent(asset_name="d", path=str(root), wildcard="*.tmp", recursive=True))
    assert (root / "a" / "deep").is_dir() and (root / "b").is_dir()
    assert "folders_removed" not in _md(result)


def test_remove_empty_folders(mod, tmp_path):
    root = _tree(tmp_path)
    result = materialize(mod.FsspecDeleteAssetComponent(
        asset_name="d", path=str(root), wildcard="*.tmp", recursive=True, remove_empty_folders=True,
    ))
    assert not (root / "a").exists()            # emptied (with its emptied subfolder) -> removed
    assert (root / "b" / "keep.csv").exists()   # still holds a file -> kept
    assert (root / "already_empty").is_dir()    # held no deleted file -> kept
    assert root.is_dir()                        # root kept by default
    md = _md(result)
    assert md["folders_removed_count"].value == 2
    assert [p.rsplit("/", 1)[-1] for p in md["folders_removed"].value] == ["deep", "a"]


def test_remove_root_folder_if_empty(mod, tmp_path):
    root = tmp_path / "landing"
    (root / "sub").mkdir(parents=True)
    (root / "sub" / "x.tmp").write_text("1", encoding="utf-8")
    (root / "y.tmp").write_text("2", encoding="utf-8")
    materialize(mod.FsspecDeleteAssetComponent(
        asset_name="d", path=str(root), recursive=True, remove_empty_folders=True, remove_root_folder_if_empty=True,
    ))
    assert not root.exists()


def test_root_kept_when_something_is_left(mod, tmp_path):
    root = _tree(tmp_path)
    materialize(mod.FsspecDeleteAssetComponent(
        asset_name="d", path=str(root), wildcard="*.tmp", recursive=True,
        remove_empty_folders=True, remove_root_folder_if_empty=True,
    ))
    assert root.is_dir() and (root / "b" / "keep.csv").exists()


def test_dry_run_lists_folders_and_removes_nothing(mod, tmp_path):
    root = _tree(tmp_path)
    result = materialize(mod.FsspecDeleteAssetComponent(
        asset_name="d", path=str(root), wildcard="*.tmp", recursive=True, remove_empty_folders=True, dry_run=True,
    ))
    assert (root / "a" / "deep" / "x.tmp").exists()
    md = _md(result)
    assert md["folders_removed_count"].value == 0 and md["would_remove_folders_count"].value == 2


def test_root_flag_requires_remove_empty_folders(mod):
    with pytest.raises(Exception, match="requires remove_empty_folders"):
        mod.FsspecDeleteAssetComponent(asset_name="d", path="x", remove_root_folder_if_empty=True)


def test_memory_fs_remove_empty_folders(mod):
    import fsspec
    fs = fsspec.filesystem("memory")
    for p in list(fs.store):
        fs.store.pop(p, None)
    fs.pipe("/rm_stage/sub/a.tmp", b"1")
    fs.pipe("/rm_stage/keep.csv", b"2")
    materialize(mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://rm_stage", wildcard="*.tmp", recursive=True, remove_empty_folders=True))
    assert not fs.exists("/rm_stage/sub") and fs.exists("/rm_stage/keep.csv")
    for p in list(fs.store):
        fs.store.pop(p, None)

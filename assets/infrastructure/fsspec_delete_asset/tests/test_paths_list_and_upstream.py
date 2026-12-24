"""paths (explicit list) and paths_asset_key (list from an upstream asset: a list of strings or a
file_lister-style DataFrame), against fsspec's memory:// filesystem."""
import dagster as dg
import fsspec
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mem():
    fs = fsspec.filesystem("memory")
    for p in list(fs.store):
        fs.store.pop(p, None)
    fs.pipe("/bucket/logs/a.json", b"1")
    fs.pipe("/bucket/logs/b.json", b"2")
    fs.pipe("/bucket/logs/c.json", b"3")
    yield fs
    for p in list(fs.store):
        fs.store.pop(p, None)


@pytest.fixture()
def mod():
    return load_component_module()


def _run(component, upstream_value=None):
    assets = [component.build_defs(context=None).assets[0]]
    if component.paths_asset_key:
        @dg.asset(key=dg.AssetKey.from_user_string(component.paths_asset_key))
        def _upstream():
            return upstream_value
        assets.insert(0, _upstream)
    result = dg.materialize(assets, resources={"io_manager": dg.InMemoryIOManager()})
    events = [e for e in result.get_asset_materialization_events() if e.asset_key == dg.AssetKey.from_user_string(component.asset_name)]
    return events[0].materialization.metadata


def test_paths_relative_full_url_and_missing(mod, mem):
    md = _run(mod.FsspecDeleteAssetComponent(
        asset_name="d", path="memory://bucket",
        paths=["logs/a.json", "memory://bucket/logs/b.json", "logs/nope.json"],
    ))
    assert not mem.exists("/bucket/logs/a.json") and not mem.exists("/bucket/logs/b.json")
    assert mem.exists("/bucket/logs/c.json")
    assert md["deleted_count"].value == 2
    assert md["missing"].value == ["logs/nope.json"]
    assert md["listed_count"].value == 3


def test_paths_fail_if_missing(mod, mem):
    with pytest.raises(Exception, match="don't exist"):
        _run(mod.FsspecDeleteAssetComponent(
            asset_name="d", path="memory://bucket", paths=["logs/a.json", "logs/nope.json"], fail_if_missing=True,
        ))
    assert mem.exists("/bucket/logs/a.json")


def test_paths_asset_key_list(mod, mem):
    md = _run(
        mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://bucket/logs", paths_asset_key="listed"),
        upstream_value=["a.json", "c.json"],
    )
    assert not mem.exists("/bucket/logs/a.json") and not mem.exists("/bucket/logs/c.json")
    assert mem.exists("/bucket/logs/b.json")
    assert md["deleted_count"].value == 2


def test_paths_asset_key_dataframe_and_dry_run(mod, mem):
    frame = pd.DataFrame({"path": ["memory://bucket/logs/a.json", "memory://bucket/logs/b.json"], "size": [1, 1]})
    md = _run(
        mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://bucket", paths_asset_key="listed", dry_run=True),
        upstream_value=frame,
    )
    assert mem.exists("/bucket/logs/a.json") and md["would_delete_count"].value == 2
    _run(
        mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://bucket", paths_asset_key="listed"),
        upstream_value=frame,
    )
    assert not mem.exists("/bucket/logs/a.json") and mem.exists("/bucket/logs/c.json")


def test_paths_asset_key_custom_column_and_empty(mod, mem):
    frame = pd.DataFrame({"key": ["logs/b.json"]})
    _run(
        mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://bucket", paths_asset_key="listed", paths_column="key"),
        upstream_value=frame,
    )
    assert not mem.exists("/bucket/logs/b.json")
    md = _run(
        mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://bucket", paths_asset_key="listed"),
        upstream_value=[],
    )
    assert md["deleted_count"].value == 0


def test_paths_validation(mod):
    with pytest.raises(Exception, match="at most one"):
        mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://b", paths=["x"], paths_asset_key="k")
    with pytest.raises(Exception, match="wildcard"):
        mod.FsspecDeleteAssetComponent(asset_name="d", path="memory://b", paths=["x"], wildcard="*.json")


def test_listed_entries_shapes(mod):
    assert mod._listed_entries("a", "path") == ["a"]
    assert mod._listed_entries({"keys": ["a", "b"]}, "path") == ["a", "b"]
    assert mod._listed_entries(pd.DataFrame({"FullPath": ["x"]}), "path") == ["x"]
    assert mod._listed_entries(None, "path") == []

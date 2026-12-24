"""file_lister: prefix (object-store key-prefix listing) and include_folders (one level of subfolders)."""
import importlib.util
import pathlib

import dagster as dg
import fsspec
import pytest


def _mod():
    spec = importlib.util.spec_from_file_location("file_lister_comp_prefix", pathlib.Path(__file__).resolve().parent.parent / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _list(**kwargs):
    comp = _mod().FileListerComponent(asset_name="files", download=False, **kwargs)
    r = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    return r.output_for_node("files")


@pytest.fixture()
def mem():
    fs = fsspec.filesystem("memory")
    for p in list(fs.store):
        fs.store.pop(p, None)
    fs.pseudo_dirs.clear()
    fs.pseudo_dirs.append("")
    fs.pipe("/bkt/logs/2024-01.json", b"1")
    fs.pipe("/bkt/logs/2024-02.json", b"2")
    fs.pipe("/bkt/logs/2023-12.json", b"3")
    fs.pipe("/bkt/logs/2024-03/x.json", b"4")
    fs.pipe("/bkt/logs/2024-03/deep/y.json", b"5")
    fs.pipe("/bkt/top.txt", b"6")
    yield fs
    for p in list(fs.store):
        fs.store.pop(p, None)


def test_defaults_unchanged(mem):
    df = _list(path="memory://bkt/logs")
    assert list(df.columns) == ["path", "local_path", "filename", "size", "modified_at"]
    assert sorted(df["filename"]) == ["2023-12.json", "2024-01.json", "2024-02.json"]


def test_prefix_one_level_with_folders(mem):
    df = _list(path="memory://bkt", prefix="logs/2024-", include_folders=True)
    assert "is_folder" in df.columns
    files = df[~df["is_folder"]]
    folders = df[df["is_folder"]]
    assert sorted(files["filename"]) == ["2024-01.json", "2024-02.json"]
    assert list(folders["path"]) == ["memory:///bkt/logs/2024-03"]
    assert folders["size"].isna().all()


def test_prefix_one_level_files_only_by_default(mem):
    df = _list(path="memory://bkt", prefix="logs/2024-")
    assert "is_folder" not in df.columns
    assert sorted(df["filename"]) == ["2024-01.json", "2024-02.json"]


def test_prefix_recursive(mem):
    df = _list(path="memory://bkt", prefix="logs/2024-", recursive=True)
    assert sorted(df["filename"]) == ["2024-01.json", "2024-02.json", "x.json", "y.json"]


def test_prefix_missing_folder_lists_nothing(mem):
    assert len(_list(path="memory://bkt", prefix="nope/x")) == 0


def test_include_folders_on_plain_directory(mem):
    df = _list(path="memory://bkt", include_folders=True)
    assert sorted(df[df["is_folder"]]["filename"]) == ["logs"]
    assert list(df[~df["is_folder"]]["filename"]) == ["top.txt"]


def test_validation():
    mod = _mod()
    with pytest.raises(Exception, match="glob"):
        mod.FileListerComponent(asset_name="f", path="s3://b/*.csv", prefix="x")
    with pytest.raises(Exception, match="recursive"):
        mod.FileListerComponent(asset_name="f", path="s3://b", include_folders=True, recursive=True)

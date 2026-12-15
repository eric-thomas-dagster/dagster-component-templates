"""if_exists: overwrite (default) / fail / skip for file copies and moves (SSIS File System Task
OverwriteDestination). Real local files under tmp_path."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _materialize(component):
    asset_def = component.build_defs(None).assets[0]
    result = dg.materialize([asset_def])
    assert result.success
    return result.asset_materializations_for_node(asset_def.op.name)[0].metadata


def _fails(component, match):
    asset_def = component.build_defs(None).assets[0]
    with pytest.raises(Exception, match=match):
        dg.materialize([asset_def])


def _wildcard_setup(tmp_path):
    src = tmp_path / "in"
    src.mkdir()
    (src / "a.csv").write_bytes(b"new-a")
    (src / "b.csv").write_bytes(b"new-b")
    out = tmp_path / "out"
    out.mkdir()
    (out / "b.csv").write_bytes(b"old-b")
    return src, out


def test_default_is_overwrite_and_unchanged(mod, tmp_path):
    src, out = _wildcard_setup(tmp_path)
    comp = mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), wildcard="*.csv", sink_path=str(out))
    assert comp.if_exists == "overwrite"
    md = _materialize(comp)
    assert md["files_copied"].value == 2
    assert "if_exists" not in md and "skipped_existing" not in md
    assert (out / "a.csv").read_bytes() == b"new-a" and (out / "b.csv").read_bytes() == b"new-b"

    one = tmp_path / "one.bin"
    one.write_bytes(b"abc")
    dst = tmp_path / "dst.bin"
    dst.write_bytes(b"old")
    _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c1", source_path=str(one), sink_path=str(dst)))
    assert dst.read_bytes() == b"abc"


def test_fail_wildcard_copies_nothing(mod, tmp_path):
    src, out = _wildcard_setup(tmp_path)
    comp = mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), wildcard="*.csv", sink_path=str(out), if_exists="fail")
    _fails(comp, r"if_exists='fail'.*b\.csv")
    assert not (out / "a.csv").exists()  # checked every destination before copying any
    assert (out / "b.csv").read_bytes() == b"old-b"


def test_fail_single_file_copy_and_no_clash_copies(mod, tmp_path):
    one = tmp_path / "one.bin"
    one.write_bytes(b"abc")
    dst = tmp_path / "dst.bin"
    dst.write_bytes(b"old")
    _fails(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(one), sink_path=str(dst), if_exists="fail"), "dst.bin")
    assert dst.read_bytes() == b"old"
    fresh = tmp_path / "fresh.bin"
    _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(one), sink_path=str(fresh), if_exists="fail"))
    assert fresh.read_bytes() == b"abc"


def test_move_under_fail_keeps_source(mod, tmp_path):
    src, out = _wildcard_setup(tmp_path)
    comp = mod.CloudStorageCopyAssetComponent(asset_key="m", source_path=str(src), wildcard="*.csv", sink_path=str(out), copy_mode="move", if_exists="fail")
    _fails(comp, "already exists")
    assert (src / "a.csv").exists() and (src / "b.csv").exists()
    assert not (out / "a.csv").exists()

    one = tmp_path / "one.bin"
    one.write_bytes(b"abc")
    dst = tmp_path / "dst.bin"
    dst.write_bytes(b"old")
    _fails(mod.CloudStorageCopyAssetComponent(asset_key="m1", source_path=str(one), sink_path=str(dst), copy_mode="move", if_exists="fail"), "dst.bin")
    assert one.read_bytes() == b"abc" and dst.read_bytes() == b"old"


def test_skip_leaves_destination_unchanged(mod, tmp_path):
    src, out = _wildcard_setup(tmp_path)
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), wildcard="*.csv", sink_path=str(out), if_exists="skip"))
    assert (out / "b.csv").read_bytes() == b"old-b"
    assert (out / "a.csv").read_bytes() == b"new-a"
    assert md["files_copied"].value == 1 and md["files_skipped_existing"].value == 1
    assert md["skipped_existing"].value[0].endswith("b.csv")


def test_skip_move_keeps_skipped_source(mod, tmp_path):
    src, out = _wildcard_setup(tmp_path)
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="m", source_path=str(src), wildcard="*.csv", sink_path=str(out), copy_mode="move", if_exists="skip"))
    assert md["files_deleted"].value == 1
    assert not (src / "a.csv").exists() and (src / "b.csv").read_bytes() == b"new-b"
    assert (out / "b.csv").read_bytes() == b"old-b"

    one = tmp_path / "one.bin"
    one.write_bytes(b"abc")
    dst = tmp_path / "dst.bin"
    dst.write_bytes(b"old")
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="m1", source_path=str(one), sink_path=str(dst), copy_mode="move", if_exists="skip"))
    assert md["files_copied"].value == 0 and md["skipped_existing"].value == [str(dst)]
    assert one.exists() and dst.read_bytes() == b"old"


def test_dry_run_reports_without_failing(mod, tmp_path):
    src, out = _wildcard_setup(tmp_path)
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), wildcard="*.csv", sink_path=str(out), if_exists="fail", dry_run=True))
    assert md["would_fail"].value is True
    assert [p.replace("\\", "/").rsplit("/", 1)[-1] for p in md["would_fail_existing"].value] == ["b.csv"]
    assert not (out / "a.csv").exists() and (out / "b.csv").read_bytes() == b"old-b"
    md = _materialize(mod.CloudStorageCopyAssetComponent(asset_key="c", source_path=str(src), wildcard="*.csv", sink_path=str(out), if_exists="skip", dry_run=True))
    assert len(md["would_skip_existing"].value) == 1


def test_merge_and_dataframe_single_file(mod, tmp_path):
    src, out = _wildcard_setup(tmp_path)
    merged = tmp_path / "merged.csv"
    merged.write_bytes(b"old")
    _fails(mod.CloudStorageCopyAssetComponent(asset_key="g", source_path=str(src), wildcard="*.csv", sink_path=str(merged), copy_behavior="merge", if_exists="fail"), "merged.csv")
    assert merged.read_bytes() == b"old"

    csv = tmp_path / "rows.csv"
    pd.DataFrame({"id": [1, 2]}).to_csv(csv, index=False)
    pq = tmp_path / "rows.parquet"
    pq.write_bytes(b"old")
    _fails(mod.CloudStorageCopyAssetComponent(asset_key="d", source_path=str(csv), sink_path=str(pq), copy_mode="dataframe", sink_format="parquet", if_exists="fail"), "rows.parquet")
    assert pq.read_bytes() == b"old"


def test_validation(mod, tmp_path):
    with pytest.raises(ValueError, match="sink_path"):
        mod.CloudStorageCopyAssetComponent(asset_key="x", source_path="a.csv", copy_mode="dataframe", sink_table={"resource_key": "db", "table": "t"}, if_exists="fail")
    with pytest.raises(ValueError, match="file_operation"):
        mod.CloudStorageCopyAssetComponent(asset_key="x", source_path=str(tmp_path), file_operation="create_directory", if_exists="fail")
    with pytest.raises(ValueError, match="wildcard"):
        mod.CloudStorageCopyAssetComponent(asset_key="x", source_path=str(tmp_path), wildcard="*.csv", sink_path=str(tmp_path / "o"), copy_mode="dataframe", sink_format="parquet", if_exists="skip")

"""Tests for 2 gaps confirmed in a customer demo report
(component-feedback/2026-12-03-witron-odc-witool-site-kpis.md section 4,
`cloud_storage_copy_asset` subclassed for vision-image transfer):

  1. Path templating only replaced the WHOLE `{partition_key}` -- for a
     MultiPartitionsDefinition key like '2024-01-02|dc_01', a `<site>/<date>/`
     sink layout had no way to address each dimension separately.
  2. No post-copy integrity check -- the obvious one for a file transfer is
     "everything in the sender's manifest arrived with the same hash",
     blocking.

Real local files via fsspec's local backend (no mocking needed), same
convention as test_cloud_storage_copy_asset.py.
"""
import hashlib
import json

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _make_component(mod, **overrides):
    kwargs = dict(asset_key="copy/test_asset")
    kwargs.update(overrides)
    return mod.CloudStorageCopyAssetComponent(**kwargs)


def _materialize(component, resources=None, **kw):
    defs = component.build_defs(None)
    assets = list(defs.assets)
    checks = list(defs.asset_checks or [])
    return dg.materialize(assets + checks, resources=resources or {}, **kw), defs


# ── per-dimension path templating ────────────────────────────────────────

def test_multi_partition_dimensions_substituted_individually(mod, tmp_path):
    (tmp_path / "in").mkdir()
    src = tmp_path / "in" / "file.bin"
    src.write_bytes(b"payload")
    component = _make_component(
        mod,
        source_path=str(src),
        sink_path=str(tmp_path / "out" / "{site}" / "{date}" / "readings.bin"),
        partition_dimensions=[
            {"name": "date", "type": "daily", "start": "2024-01-01"},
            {"name": "site", "type": "static", "values": "dc_01,dc_02"},
        ],
    )
    result, defs = _materialize(
        component, partition_key=dg.MultiPartitionKey({"date": "2024-01-02", "site": "dc_01"}),
    )
    assert result.success
    sink = tmp_path / "out" / "dc_01" / "2024-01-02" / "readings.bin"
    assert sink.read_bytes() == b"payload"


def test_combined_partition_key_placeholder_still_works_unchanged(mod, tmp_path):
    """Single-axis partitioning: {partition_key} still substitutes the whole key, unchanged."""
    src = tmp_path / "in.bin"
    src.write_bytes(b"x")
    sink_template = str(tmp_path / "out" / "{partition_key}.bin")
    component = _make_component(
        mod, source_path=str(src), sink_path=sink_template,
        partition_type="daily", partition_start="2024-01-01",
    )
    result, _ = _materialize(component, partition_key="2024-01-05")
    assert result.success
    assert (tmp_path / "out" / "2024-01-05.bin").read_bytes() == b"x"


# ── verify_manifest ───────────────────────────────────────────────────────

def _md5(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


def test_verify_manifest_passes_when_hashes_match(mod, tmp_path):
    src = tmp_path / "in.bin"
    content = b"hello world"
    src.write_bytes(content)
    sink = tmp_path / "out.bin"
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps([{"file": "out.bin", "md5": _md5(content)}]), encoding="utf-8")

    component = _make_component(
        mod, source_path=str(src), sink_path=str(sink),
        verify_manifest={"path": str(manifest_path), "hash_field": "md5"},
    )
    result, defs = _materialize(component)
    assert result.success
    assert len(list(defs.asset_checks)) == 1
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 1
    assert evals[0].passed


def test_verify_manifest_fails_on_hash_mismatch(mod, tmp_path):
    src = tmp_path / "in.bin"
    src.write_bytes(b"hello world")
    sink = tmp_path / "out.bin"
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps([{"file": "out.bin", "md5": "deadbeef"}]), encoding="utf-8")

    component = _make_component(
        mod, source_path=str(src), sink_path=str(sink),
        verify_manifest={"path": str(manifest_path), "hash_field": "md5"},
    )
    result, _ = _materialize(component, raise_on_error=False)
    evals = result.get_asset_check_evaluations()
    assert not evals[0].passed
    assert evals[0].metadata["hash_mismatches"].value == ["out.bin"]


def test_verify_manifest_fails_when_a_manifest_file_is_missing(mod, tmp_path):
    src = tmp_path / "in.bin"
    src.write_bytes(b"hello world")
    sink = tmp_path / "out.bin"
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps([
        {"file": "out.bin", "md5": _md5(b"hello world")},
        {"file": "never_landed.bin", "md5": "whatever"},
    ]), encoding="utf-8")

    component = _make_component(
        mod, source_path=str(src), sink_path=str(sink),
        verify_manifest={"path": str(manifest_path), "hash_field": "md5"},
    )
    result, _ = _materialize(component, raise_on_error=False)
    evals = result.get_asset_check_evaluations()
    assert not evals[0].passed
    assert evals[0].metadata["missing_files"].value == ["never_landed.bin"]


def test_verify_manifest_with_wildcard_checks_every_copied_file(mod, tmp_path):
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "a.csv").write_bytes(b"aaa")
    (tmp_path / "in" / "b.csv").write_bytes(b"bbb")
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps([
        {"file": "a.csv", "md5": _md5(b"aaa")},
        {"file": "b.csv", "md5": _md5(b"bbb")},
    ]), encoding="utf-8")

    component = _make_component(
        mod, source_path=str(tmp_path / "in"), wildcard="*.csv", sink_path=str(tmp_path / "out"),
        verify_manifest={"path": str(manifest_path), "hash_field": "md5"},
    )
    result, _ = _materialize(component)
    assert result.success
    evals = result.get_asset_check_evaluations()
    assert evals[0].passed


def test_verify_manifest_requires_path_and_hash_field(mod, tmp_path):
    src = tmp_path / "in.bin"
    with pytest.raises(ValueError, match="requires 'path' and 'hash_field'"):
        _make_component(mod, source_path=str(src), sink_path=str(tmp_path / "out.bin"), verify_manifest={"path": "x"})


def test_verify_manifest_requires_sink_path_not_sink_table(mod, tmp_path):
    src = tmp_path / "in.csv"
    with pytest.raises(ValueError, match="requires sink_path"):
        _make_component(
            mod, source_path=str(src), copy_mode="dataframe",
            sink_table={"resource_key": "db", "table": "t"},
            verify_manifest={"path": "manifest.json", "hash_field": "md5"},
        )


def test_no_check_without_verify_manifest(mod, tmp_path):
    src = tmp_path / "in.bin"
    src.write_bytes(b"x")
    component = _make_component(mod, source_path=str(src), sink_path=str(tmp_path / "out.bin"))
    defs = component.build_defs(None)
    assert not defs.asset_checks

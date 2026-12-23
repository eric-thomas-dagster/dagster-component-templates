"""Tests for 2 gaps confirmed in a customer demo report
(component-feedback/2026-12-03-witron-odc-witool-site-kpis.md section 2):
filesystem_monitor could only launch runs (RunRequest) for new files -- there
was no way to RECORD a file another scheduler/process already wrote as an
already-materialized asset, without Dagster causing execution. And its
existing `partition_key_template` only produced a flat string, with no way
to build a MultiPartitionKey from named path segments (e.g. site/date).

Two additive fields:
  - `emit: materialization` (default stays `run_request`, unchanged
    behavior) -- emits an AssetMaterialization for `asset_key` instead of a
    RunRequest for `job_name`.
  - `partition_dimensions`: named regex groups in `file_pattern`, matched
    against the file's path relative to `directory_path` (so it can span
    subdirectory segments), combined into a MultiPartitionKey.
"""
import os
import time

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def instance():
    with dg.DagsterInstance.ephemeral() as inst:
        yield inst


def _touch(base_dir, relative_path, mtime):
    p = base_dir / relative_path
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("x", encoding="utf-8")
    os.utime(p, (mtime, mtime))
    return p


def _tick(sensor, instance, cursor=None):
    return sensor(dg.build_sensor_context(instance=instance, cursor=cursor))


# ── emit='materialization' ────────────────────────────────────────────────

def test_emit_materialization_requires_asset_key(mod, tmp_path):
    component = mod.FilesystemMonitorSensorComponent(
        sensor_name="watch", directory_path=str(tmp_path), emit="materialization",
    )
    with pytest.raises(ValueError, match="asset_key is required"):
        component.build_defs(None)


def test_emit_run_request_requires_job_name(mod, tmp_path):
    component = mod.FilesystemMonitorSensorComponent(
        sensor_name="watch", directory_path=str(tmp_path),
    )
    with pytest.raises(ValueError, match="job_name is required"):
        component.build_defs(None)


def test_emit_materialization_records_arrival_without_a_run_request(mod, tmp_path, instance):
    now = time.time()
    _touch(tmp_path, "export.csv", now - 100)
    component = mod.FilesystemMonitorSensorComponent(
        sensor_name="watch", directory_path=str(tmp_path),
        emit="materialization", asset_key="exports/daily_export",
    )
    sensor = list(component.build_defs(None).sensors)[0]
    result = _tick(sensor, instance)
    assert not result.run_requests
    assert len(result.asset_events) == 1
    event = result.asset_events[0]
    assert isinstance(event, dg.AssetMaterialization)
    assert event.asset_key == dg.AssetKey(["exports", "daily_export"])
    assert event.metadata["file_name"].value == "export.csv"


def test_emit_materialization_sensor_has_asset_selection_not_job_name(mod, tmp_path):
    component = mod.FilesystemMonitorSensorComponent(
        sensor_name="watch", directory_path=str(tmp_path),
        emit="materialization", asset_key="exports/daily_export",
    )
    sensor = list(component.build_defs(None).sensors)[0]
    assert sensor.asset_selection is not None
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="No job was provided"):
        _ = sensor.job_name


# ── partition_dimensions: MultiPartitionKey from named path segments ──────

def test_partition_dimensions_builds_a_multi_partition_key(mod, tmp_path, instance):
    now = time.time()
    _touch(tmp_path, "dc_01/2024-01-01/readings.csv", now - 100)
    component = mod.FilesystemMonitorSensorComponent(
        sensor_name="watch", directory_path=str(tmp_path), recursive=True,
        file_pattern=r"(?P<site>dc_\d+)/(?P<date>\d{4}-\d{2}-\d{2})/.*\.csv",
        partition_dimensions=["site", "date"],
        emit="materialization", asset_key="exports/readings",
    )
    sensor = list(component.build_defs(None).sensors)[0]
    result = _tick(sensor, instance)
    assert len(result.asset_events) == 1
    partition = result.asset_events[0].partition
    assert isinstance(partition, dg.MultiPartitionKey)
    assert partition.keys_by_dimension == {"site": "dc_01", "date": "2024-01-01"}


def test_partition_dimensions_matches_against_relative_path_not_basename(mod, tmp_path, instance):
    """The named groups (site/date) live in subdirectory segments -- a basename-only
    match (the pre-existing default) could never see them."""
    now = time.time()
    _touch(tmp_path, "dc_02/2024-02-01/readings.csv", now - 100)
    component = mod.FilesystemMonitorSensorComponent(
        sensor_name="watch", directory_path=str(tmp_path), recursive=True,
        file_pattern=r"(?P<site>dc_\d+)/(?P<date>\d{4}-\d{2}-\d{2})/readings\.csv$",
        partition_dimensions=["site", "date"],
        emit="materialization", asset_key="exports/readings",
    )
    sensor = list(component.build_defs(None).sensors)[0]
    result = _tick(sensor, instance)
    assert len(result.asset_events) == 1


def test_partition_dimensions_with_run_request_mode_still_launches_a_partitioned_run(mod, tmp_path, instance):
    now = time.time()
    _touch(tmp_path, "dc_01/2024-01-01/readings.csv", now - 100)
    component = mod.FilesystemMonitorSensorComponent(
        sensor_name="watch", directory_path=str(tmp_path), recursive=True,
        file_pattern=r"(?P<site>dc_\d+)/(?P<date>\d{4}-\d{2}-\d{2})/.*\.csv",
        partition_dimensions=["site", "date"],
        job_name="extract_job",
    )
    sensor = list(component.build_defs(None).sensors)[0]
    result = _tick(sensor, instance)
    assert len(result.run_requests) == 1
    rr = result.run_requests[0]
    assert isinstance(rr.partition_key, dg.MultiPartitionKey)
    assert rr.partition_key.keys_by_dimension == {"site": "dc_01", "date": "2024-01-01"}


def test_invalid_emit_value_rejected(mod, tmp_path):
    component = mod.FilesystemMonitorSensorComponent(
        sensor_name="watch", directory_path=str(tmp_path), emit="bogus", job_name="x",
    )
    with pytest.raises(ValueError, match="emit must be"):
        component.build_defs(None)

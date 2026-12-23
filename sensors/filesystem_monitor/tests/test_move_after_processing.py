"""FilesystemMonitorSensorComponent: move_after_processing / archive_directory.

Uses a real temp directory and real file moves (no mocked filesystem) to prove:
  - default (move_after_processing=False) behavior is unchanged -- file stays put.
  - a matching file is actually moved into archive_directory when enabled.
  - the move-before-fire ordering prevents double-processing on a simulated
    crash-and-retry (the file is gone from directory_path, so a re-run of the tick
    with the old, not-yet-persisted cursor finds nothing to fire again).
  - a move failure leaves the file in place and untouched by the cursor, so it is
    retried cleanly on the next tick instead of silently firing unarchived or being lost.
  - a filename collision in archive_directory is resolved by an mtime suffix, not an
    overwrite or a crash.
  - move_after_processing=True without archive_directory is a clear validation error.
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


@pytest.fixture()
def watch_dir(tmp_path):
    d = tmp_path / "watch"
    d.mkdir()
    return d


@pytest.fixture()
def archive_dir(tmp_path):
    return tmp_path / "archive"  # intentionally NOT pre-created -- sensor must create it


def _sensor(mod, watch_dir, **attrs):
    component = mod.FilesystemMonitorSensorComponent(
        sensor_name="watch", directory_path=str(watch_dir), job_name="extract_job", **attrs
    )
    return list(component.build_defs(None).sensors)[0]


def _touch(dir_path, name, mtime):
    p = dir_path / name
    p.write_text("x", encoding="utf-8")
    os.utime(p, (mtime, mtime))
    return p


def _tick(sensor, instance, cursor=None):
    return sensor(dg.build_sensor_context(instance=instance, cursor=cursor))


def test_default_behavior_unchanged_file_stays_in_watch_dir(mod, watch_dir, instance):
    _touch(watch_dir, "a.csv", time.time() - 100)
    result = _tick(_sensor(mod, watch_dir), instance)
    assert len(result.run_requests) == 1
    assert (watch_dir / "a.csv").exists()  # move_after_processing defaults to False


def test_move_after_processing_requires_archive_directory(mod, watch_dir):
    component = mod.FilesystemMonitorSensorComponent(
        sensor_name="watch", directory_path=str(watch_dir), job_name="j",
        move_after_processing=True,
    )
    with pytest.raises(ValueError, match="archive_directory"):
        component.build_defs(None)


def test_matching_file_is_moved_to_archive_directory_when_enabled(mod, watch_dir, archive_dir, instance):
    _touch(watch_dir, "a.csv", time.time() - 100)
    sensor = _sensor(mod, watch_dir, move_after_processing=True, archive_directory=str(archive_dir))
    result = _tick(sensor, instance)

    assert len(result.run_requests) == 1
    assert not (watch_dir / "a.csv").exists()
    assert (archive_dir / "a.csv").exists()
    assert (archive_dir / "a.csv").read_text(encoding="utf-8") == "x"
    # archive_directory is created automatically
    assert archive_dir.is_dir()


def test_archived_path_is_carried_on_the_run_request_tags(mod, watch_dir, archive_dir, instance):
    _touch(watch_dir, "a.csv", time.time() - 100)
    sensor = _sensor(mod, watch_dir, move_after_processing=True, archive_directory=str(archive_dir))
    result = _tick(sensor, instance)

    tags = result.run_requests[0].tags
    assert tags["dagster/filesystem_monitor_archived_path"] == str(archive_dir / "a.csv")


def test_crash_then_retry_does_not_double_fire(mod, watch_dir, archive_dir, instance):
    """Simulates a crash: the tick runs to completion (file archived, RunRequest built,
    cursor computed) but we discard that result and re-run the tick with the OLD cursor,
    exactly as if the SensorResult was never persisted. Because the file was already moved
    out of directory_path, the retry finds nothing new to fire -- no duplicate RunRequest."""
    _touch(watch_dir, "a.csv", time.time() - 100)
    sensor = _sensor(mod, watch_dir, move_after_processing=True, archive_directory=str(archive_dir))

    first = _tick(sensor, instance, cursor=None)
    assert len(first.run_requests) == 1
    assert not (watch_dir / "a.csv").exists()

    # "Crash": re-run with the SAME (old/None) cursor as if `first` was never committed.
    retry = _tick(sensor, instance, cursor=None)
    assert not retry.run_requests
    assert "No new files" in retry.skip_reason.skip_message


def test_move_failure_leaves_file_in_place_for_a_clean_retry(mod, watch_dir, archive_dir, instance, monkeypatch):
    _touch(watch_dir, "a.csv", time.time() - 100)
    sensor = _sensor(mod, watch_dir, move_after_processing=True, archive_directory=str(archive_dir))

    def _boom(*a, **k):
        raise OSError("disk full")

    monkeypatch.setattr(mod.shutil, "move", _boom)
    failed = _tick(sensor, instance)
    assert not failed.run_requests  # not fired for an unarchived file
    assert (watch_dir / "a.csv").exists()  # left in place, untouched
    assert not (archive_dir / "a.csv").exists()

    monkeypatch.undo()
    retried = _tick(sensor, instance, cursor=failed.cursor)
    assert len(retried.run_requests) == 1
    assert not (watch_dir / "a.csv").exists()
    assert (archive_dir / "a.csv").exists()


def test_filename_collision_is_suffixed_not_overwritten_or_errored(mod, watch_dir, archive_dir, instance):
    archive_dir.mkdir()
    (archive_dir / "a.csv").write_text("existing-from-a-previous-day", encoding="utf-8")

    mtime = time.time() - 100
    _touch(watch_dir, "a.csv", mtime)
    sensor = _sensor(mod, watch_dir, move_after_processing=True, archive_directory=str(archive_dir))
    result = _tick(sensor, instance)

    assert len(result.run_requests) == 1
    # Original archived file untouched.
    assert (archive_dir / "a.csv").read_text(encoding="utf-8") == "existing-from-a-previous-day"
    # New arrival archived under a suffixed name instead.
    siblings = {p.name for p in archive_dir.iterdir()}
    assert "a.csv" in siblings
    suffixed = [n for n in siblings if n != "a.csv"]
    assert len(suffixed) == 1
    assert suffixed[0].startswith("a_") and suffixed[0].endswith(".csv")
    assert (archive_dir / suffixed[0]).read_text(encoding="utf-8") == "x"


def test_move_after_processing_works_with_batch_into_one_run(mod, watch_dir, archive_dir, instance):
    now = time.time()
    _touch(watch_dir, "a.csv", now - 100)
    _touch(watch_dir, "b.csv", now - 99)
    sensor = _sensor(
        mod, watch_dir, move_after_processing=True, archive_directory=str(archive_dir), batch_into_one_run=True,
    )
    result = _tick(sensor, instance)

    assert len(result.run_requests) == 1
    assert result.run_requests[0].run_key.startswith("batch-")
    assert not (watch_dir / "a.csv").exists()
    assert not (watch_dir / "b.csv").exists()
    assert (archive_dir / "a.csv").exists()
    assert (archive_dir / "b.csv").exists()

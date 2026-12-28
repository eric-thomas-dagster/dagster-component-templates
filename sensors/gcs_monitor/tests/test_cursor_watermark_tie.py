"""GCSMonitorSensorComponent: a bare time watermark (`if updated <= cursor: skip`)
silently drops an object that shares the watermark's EXACT timestamp but arrives on a
LATER tick than the object that originally set the watermark -- e.g. two objects
uploaded in the same poll window, discovered one tick apart. Reproduces that failure
mode and confirms the identity-tracking fix (_parse_cursor/_serialize_cursor) closes it,
while objects strictly older than the watermark are still skipped as before.

Mocks google.cloud.storage only -- never the sensor's own cursor logic. This component
had no committed tests before this fix.
"""
import json
from datetime import datetime, timezone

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


class _FakeBlob:
    def __init__(self, name, *, updated, size=10, etag="e", content_type="text/csv"):
        self.name = name
        self.updated = updated
        self.size = size
        self.etag = etag
        self.content_type = content_type


class _FakeGCSClient:
    def __init__(self, blobs):
        self._blobs = blobs

    def bucket(self, name):
        return None

    def list_blobs(self, bucket_name, prefix=None):
        return list(self._blobs)


def _sensor(mod, monkeypatch, blobs):
    # Patch the attribute on the REAL (already-installed) google.cloud.storage module, not
    # sys.modules["google.cloud.storage"] itself: `from google.cloud import storage` (what
    # component.py does) resolves via the `google.cloud` namespace package's own cached
    # `storage` attribute once anything in the process has imported it for real -- which
    # happens well before this fixture runs when this file is collected alongside other
    # tests/ directories in the same pytest process (every real CI shard). Swapping the
    # sys.modules entry only fools a *fresh* `from google.cloud import storage` done before
    # that attribute gets cached, so it silently stopped working outside this file's own
    # isolated run. Matches sensors/s3_monitor/tests/test_cursor_watermark_tie.py's own
    # `monkeypatch.setattr(boto3, "client", ...)` pattern -- patch the real module's
    # attribute directly instead of trying to replace the whole module.
    from google.cloud import storage as real_storage_mod
    monkeypatch.setattr(real_storage_mod, "Client", lambda project=None: _FakeGCSClient(blobs))

    component = mod.GCSMonitorSensorComponent(
        sensor_name="watch", bucket_name="my-bucket", prefix="incoming/",
        job_name="ingest_job",
    )
    return list(component.build_defs(None).sensors)[0]


def _tick(sensor, instance, cursor=None):
    return sensor(dg.build_sensor_context(instance=instance, cursor=cursor))


def test_same_timestamp_object_on_a_later_tick_is_not_dropped(mod, instance, monkeypatch):
    t0 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)

    tick1 = _tick(_sensor(mod, monkeypatch, [_FakeBlob("incoming/a.csv", updated=t0, etag="ea")]), instance)
    assert len(tick1.run_requests) == 1

    blobs = [
        _FakeBlob("incoming/a.csv", updated=t0, etag="ea"),
        _FakeBlob("incoming/b.csv", updated=t0, etag="eb"),
    ]
    tick2 = _tick(_sensor(mod, monkeypatch, blobs), instance, cursor=tick1.cursor)
    assert len(tick2.run_requests) == 1, "b.csv (new identity, same timestamp as the watermark) must not be skipped"
    assert json.loads(tick2.run_requests[0].tags["sensor/event"])["name"] == "incoming/b.csv"

    tick3 = _tick(_sensor(mod, monkeypatch, blobs), instance, cursor=tick2.cursor)
    assert tick3.run_requests == []


def test_object_strictly_older_than_watermark_is_still_skipped(mod, instance, monkeypatch):
    t0 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)
    t_earlier = datetime(2026, 11, 25, 11, 0, 0, tzinfo=timezone.utc)

    tick1 = _tick(_sensor(mod, monkeypatch, [_FakeBlob("incoming/a.csv", updated=t0, etag="ea")]), instance)
    assert len(tick1.run_requests) == 1

    tick2 = _tick(
        _sensor(mod, monkeypatch, [_FakeBlob("incoming/old.csv", updated=t_earlier, etag="eo")]),
        instance, cursor=tick1.cursor,
    )
    assert tick2.run_requests == [], "an object older than the watermark must still be skipped"


def test_old_bare_string_cursor_upgrades_smoothly(mod, instance, monkeypatch):
    """A cursor stored by a sensor instance from before this fix is a bare ISO string,
    not the new JSON shape. The next tick must not error on it, and must treat it as the
    watermark with an empty seen-set."""
    t0 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)
    old_style_cursor = t0.isoformat()

    tick = _tick(
        _sensor(mod, monkeypatch, [_FakeBlob("incoming/new.csv", updated=datetime(2026, 11, 25, 13, 0, 0, tzinfo=timezone.utc), etag="en")]),
        instance, cursor=old_style_cursor,
    )
    assert len(tick.run_requests) == 1

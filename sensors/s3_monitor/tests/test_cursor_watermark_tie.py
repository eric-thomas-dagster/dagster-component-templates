"""S3MonitorSensorComponent: a bare time watermark (`if last_modified <= cursor: skip`)
silently drops an object that shares the watermark's EXACT timestamp but arrives on a
LATER tick than the object that originally set the watermark -- e.g. two objects
uploaded in the same poll window, discovered one tick apart. Reproduces that failure
mode and confirms the identity-tracking fix (_parse_cursor/_serialize_cursor) closes it,
while objects strictly older than the watermark are still skipped as before.

Mocks boto3 only -- never the sensor's own cursor logic.
"""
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


def _obj(key, *, modified, size=10, etag):
    return {"Key": key, "LastModified": modified, "Size": size, "ETag": f'"{etag}"'}


class _FakePaginator:
    def __init__(self, contents):
        self._contents = contents

    def paginate(self, Bucket, Prefix):
        return [{"Contents": self._contents}]


class _FakeS3Client:
    def __init__(self, contents):
        self._contents = contents

    def get_paginator(self, name):
        return _FakePaginator(self._contents)


def _sensor(mod, monkeypatch, contents):
    import boto3
    monkeypatch.setattr(boto3, "client", lambda *a, **k: _FakeS3Client(contents))
    component = mod.S3MonitorSensorComponent(
        sensor_name="watch", bucket_name="my-bucket", prefix="incoming/",
        job_name="ingest_job", op_name="ingest",
    )
    return list(component.build_defs(None).sensors)[0]


def _tick(sensor, instance, cursor=None):
    return sensor(dg.build_sensor_context(instance=instance, cursor=cursor))


def test_same_timestamp_object_on_a_later_tick_is_not_dropped(mod, instance, monkeypatch):
    t0 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)

    tick1 = _tick(_sensor(mod, monkeypatch, [_obj("incoming/a.csv", modified=t0, etag="ea")]), instance)
    assert len(tick1.run_requests) == 1

    # Tick 2: object A reappears in the listing (same key+etag+timestamp -- already
    # seen) alongside a brand-new object B sharing A's EXACT LastModified. A bare
    # "<= watermark" check would skip BOTH; the fix must only skip A.
    contents = [
        _obj("incoming/a.csv", modified=t0, etag="ea"),
        _obj("incoming/b.csv", modified=t0, etag="eb"),
    ]
    tick2 = _tick(_sensor(mod, monkeypatch, contents), instance, cursor=tick1.cursor)
    assert len(tick2.run_requests) == 1, "b.csv (new identity, same timestamp as the watermark) must not be skipped"
    assert tick2.run_requests[0].run_config["ops"]["ingest"]["config"]["key"] == "incoming/b.csv"

    # Tick 3: nothing new -- both a.csv and b.csv now correctly fall in the seen-set.
    tick3 = _tick(_sensor(mod, monkeypatch, contents), instance, cursor=tick2.cursor)
    assert tick3.run_requests == []


def test_object_strictly_older_than_watermark_is_still_skipped(mod, instance, monkeypatch):
    t0 = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)
    t_earlier = datetime(2026, 11, 25, 11, 0, 0, tzinfo=timezone.utc)

    tick1 = _tick(_sensor(mod, monkeypatch, [_obj("incoming/a.csv", modified=t0, etag="ea")]), instance)
    assert len(tick1.run_requests) == 1

    tick2 = _tick(
        _sensor(mod, monkeypatch, [_obj("incoming/old.csv", modified=t_earlier, etag="eo")]),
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
        _sensor(mod, monkeypatch, [_obj("incoming/new.csv", modified=datetime(2026, 11, 25, 13, 0, 0, tzinfo=timezone.utc), etag="en")]),
        instance, cursor=old_style_cursor,
    )
    assert len(tick.run_requests) == 1

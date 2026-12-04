"""Real, committed tests for 2 gaps confirmed in a customer demo report:

  1. `kinds` was hardcoded to {"kafka", "streaming"} in build_defs rather than
     being a configurable component field, unlike this component's own
     partition/sensor fields. Fixed with a `kinds` field (replaces, doesn't
     merge, same convention as sibling workspace components).
  2. The sensor only observed Kafka topic END OFFSETS -- "the offset exists"
     doesn't mean a downstream consumer reading a Kafka Connect S3 sink
     connector's output can see that day's data yet. Fixed with an optional
     `s3_sink` block: the sensor also checks whether an object under
     '{topics_dir}/{topic}/' has a LastModified after a given (time-window)
     partition's window end, confirming that partition once, cursored.

Only boto3's s3 client is mocked (the paid/external call); the Kafka offset
path isn't exercised here -- see test_multi_topic.py for that -- these tests
go through the resource-backed sensor path (no real Kafka connection needed)
so they isolate the S3-sink logic.
"""
import datetime
import importlib.util
import json
import pathlib
from unittest.mock import MagicMock

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("eka_s3_sink", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

ExternalKafkaAsset = _mod.ExternalKafkaAsset
KafkaS3SinkConfig = _mod.KafkaS3SinkConfig


class _NoopClient:
    """Resource-backed observe() client that reports nothing -- isolates the
    S3-sink check from the Kafka-offset observation path."""

    def observe(self, topic):
        return {"data_version": "irrelevant"}


def _fake_s3_client(objects):
    """objects: list of {"LastModified": datetime} dicts."""
    client = MagicMock()
    paginator = MagicMock()
    paginator.paginate.return_value = [{"Contents": objects}] if objects else [{"Contents": []}]
    client.get_paginator.return_value = paginator
    return client


# ── kinds: configurable, replaces the hardcoded default ──────────────────────

def test_kinds_defaults_to_kafka_streaming_when_unset():
    comp = ExternalKafkaAsset(asset_key="streaming/orders", bootstrap_servers="localhost:9092", topic="orders")
    spec = next(iter(comp.build_defs(None).assets))
    assert spec.kinds == {"kafka", "streaming"}


def test_kinds_override_replaces_the_default():
    comp = ExternalKafkaAsset(
        asset_key="streaming/orders", bootstrap_servers="localhost:9092", topic="orders",
        kinds=["custom", "vendor"],
    )
    spec = next(iter(comp.build_defs(None).assets))
    assert spec.kinds == {"custom", "vendor"}


# ── s3_sink: confirms a partition once a flush lands after its window end ──

def test_s3_sink_confirms_partition_once_flushed_after_window_end(monkeypatch):
    import boto3

    comp = ExternalKafkaAsset(
        asset_key="streaming/orders", bootstrap_servers="localhost:9092", topic="orders",
        partition_type="daily", partition_start="2024-01-01",
        create_observation_sensor=True, resource_key="kafka_client",
        s3_sink=KafkaS3SinkConfig(bucket="my-bucket", topics_dir="topics"),
    )
    defs = comp.build_defs(None)
    sensor_def = next(iter(defs.sensors))

    # A flush landed well after 2024-01-01's window closed (2024-01-02 00:00 UTC).
    fake_s3 = _fake_s3_client([{"LastModified": datetime.datetime(2024, 1, 2, 5, 0, tzinfo=datetime.timezone.utc)}])
    monkeypatch.setattr(boto3, "client", lambda *a, **k: fake_s3)

    context = dg.build_sensor_context(resources={"kafka_client": _NoopClient()})
    result = sensor_def(context)

    partitions = {e.partition for e in result.asset_events if e.partition}
    assert "2024-01-01" in partitions


def test_s3_sink_does_not_confirm_before_the_window_closes(monkeypatch):
    import boto3

    comp = ExternalKafkaAsset(
        asset_key="streaming/orders", bootstrap_servers="localhost:9092", topic="orders",
        partition_type="daily", partition_start="2024-01-01",
        create_observation_sensor=True, resource_key="kafka_client",
        s3_sink=KafkaS3SinkConfig(bucket="my-bucket", topics_dir="topics"),
    )
    defs = comp.build_defs(None)
    sensor_def = next(iter(defs.sensors))

    # Most recent flush is from mid-day on 2024-01-01 -- well before that day's window closes.
    fake_s3 = _fake_s3_client([{"LastModified": datetime.datetime(2024, 1, 1, 12, 0, tzinfo=datetime.timezone.utc)}])
    monkeypatch.setattr(boto3, "client", lambda *a, **k: fake_s3)

    context = dg.build_sensor_context(resources={"kafka_client": _NoopClient()})
    result = sensor_def(context)

    partitions = {e.partition for e in result.asset_events if e.partition}
    assert partitions == set()


def test_s3_sink_does_not_reconfirm_an_already_confirmed_partition(monkeypatch):
    import boto3

    comp = ExternalKafkaAsset(
        asset_key="streaming/orders", bootstrap_servers="localhost:9092", topic="orders",
        partition_type="daily", partition_start="2024-01-01",
        create_observation_sensor=True, resource_key="kafka_client",
        s3_sink=KafkaS3SinkConfig(bucket="my-bucket", topics_dir="topics"),
    )
    defs = comp.build_defs(None)
    sensor_def = next(iter(defs.sensors))

    fake_s3 = _fake_s3_client([{"LastModified": datetime.datetime(2024, 1, 2, 5, 0, tzinfo=datetime.timezone.utc)}])
    monkeypatch.setattr(boto3, "client", lambda *a, **k: fake_s3)

    context1 = dg.build_sensor_context(resources={"kafka_client": _NoopClient()})
    result1 = sensor_def(context1)
    assert "2024-01-01" in {e.partition for e in result1.asset_events if e.partition}

    context2 = dg.build_sensor_context(resources={"kafka_client": _NoopClient()}, cursor=result1.cursor)
    result2 = sensor_def(context2)
    assert "2024-01-01" not in {e.partition for e in (result2.asset_events or []) if e.partition}


def test_s3_sink_skipped_without_a_time_window_partitions_def(monkeypatch):
    import boto3

    comp = ExternalKafkaAsset(
        asset_key="streaming/orders", bootstrap_servers="localhost:9092", topic="orders",
        partition_type="static", partition_values="a,b,c",
        create_observation_sensor=True, resource_key="kafka_client",
        s3_sink=KafkaS3SinkConfig(bucket="my-bucket", topics_dir="topics"),
    )
    defs = comp.build_defs(None)
    sensor_def = next(iter(defs.sensors))

    client_calls = []
    monkeypatch.setattr(boto3, "client", lambda *a, **k: client_calls.append(1) or MagicMock())

    context = dg.build_sensor_context(resources={"kafka_client": _NoopClient()})
    sensor_def(context)
    assert client_calls == []  # static partitions_def has no window to compare against -- never calls S3


def test_s3_sink_not_configured_never_calls_boto3(monkeypatch):
    import boto3

    comp = ExternalKafkaAsset(
        asset_key="streaming/orders", bootstrap_servers="localhost:9092", topic="orders",
        partition_type="daily", partition_start="2024-01-01",
        create_observation_sensor=True, resource_key="kafka_client",
    )
    defs = comp.build_defs(None)
    sensor_def = next(iter(defs.sensors))

    client_calls = []
    monkeypatch.setattr(boto3, "client", lambda *a, **k: client_calls.append(1) or MagicMock())

    context = dg.build_sensor_context(resources={"kafka_client": _NoopClient()})
    sensor_def(context)
    assert client_calls == []

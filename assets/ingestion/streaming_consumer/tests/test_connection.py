"""The Kafka side of streaming_consumer: a shared connection, and not mistaking an unreachable Kafka for a quiet topic."""
import importlib.util
import logging
import pathlib
import sys
import types

import pytest

_spec = importlib.util.spec_from_file_location("streaming_consumer_component", pathlib.Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)
LOG = logging.getLogger(__name__)
QUEUE = {"kind": "kafka", "topic": "t", "group_id": "g"}
SHARED = types.SimpleNamespace(confluent_settings=lambda: {"bootstrap.servers": "shared:1", "sasl.password": "p"})


@pytest.fixture(autouse=True)
def consumer(monkeypatch):
    class Consumer:
        reachable = True

        def __init__(self, conf):
            self.conf = Consumer.conf = conf

        def subscribe(self, topics):
            pass

        def list_topics(self, topic, timeout):
            if not Consumer.reachable:
                raise Exception("Broker transport failure")

        def poll(self, timeout):
            self.conf["error_cb"](types.SimpleNamespace(str=lambda: "Invalid username or password"))

    monkeypatch.setitem(sys.modules, "confluent_kafka", types.SimpleNamespace(Consumer=Consumer))
    return Consumer


def test_shared_connection(consumer):
    mod._KafkaConsumer(QUEUE, LOG, SHARED)
    assert consumer.conf["bootstrap.servers"] == "shared:1" and consumer.conf["sasl.password"] == "p" and consumer.conf["group.id"] == "g"


def test_says_why_kafka_refused(consumer):
    consumer.reachable = False
    with pytest.raises(RuntimeError, match="Invalid username or password"):
        mod._KafkaConsumer({**QUEUE, "bootstrap_servers": "b:1"}, LOG)


def test_needs_an_address():
    with pytest.raises(ValueError, match="kafka_resource_key"):
        mod._KafkaConsumer(QUEUE, LOG)


def test_the_run_gets_both_connections():
    c = mod.StreamingConsumerComponent(asset_name="a", queue=QUEUE, kafka_resource_key="kafka", sink={"kind": "table", "table": "t", "resource_key": "db"})
    assert list(c.build_defs(None).assets)[0].required_resource_keys >= {"kafka", "db"}

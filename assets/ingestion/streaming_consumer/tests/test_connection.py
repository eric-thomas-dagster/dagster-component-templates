"""The Kafka side of streaming_consumer: a shared connection, and not mistaking an unreachable Kafka for a quiet topic."""
import contextlib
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


class FakeRedis:
    """Entries 1-0 and 2-0 were given to a run that died; 3-0 is new."""

    def __init__(self):
        self.waiting, self.new, self.acked, self.made = [b"1-0", b"2-0"], [b"3-0"], [], None

    def xgroup_create(self, stream, group, id, mkstream):
        self.made = id
        raise Exception("BUSYGROUP Consumer Group name already exists")

    def xreadgroup(self, group, name, streams, count, block):
        assert block > 0  # 0 waits forever
        (after,) = streams.values()
        if after == ">":
            found, self.new = self.new[:count], self.new[count:]
        else:
            found = [i for i in self.waiting if i.decode() > after][:count]
        return [(b"s", [(i, {b"city": "Köln".encode("utf-8")}) for i in found])] if found or after != ">" else []

    def xack(self, stream, group, *ids):
        self.acked += ids


def test_redis_stream_reads_what_a_dead_run_left_first():
    r = FakeRedis()
    c = mod._RedisStreamConsumer({"stream": "s", "group_id": "g", "auto_offset_reset": "earliest"}, LOG, types.SimpleNamespace(get_client=lambda: r))
    rows = c.poll_batch(10, 50)
    assert [x["_stream_id"] for x in rows] == ["1-0", "2-0", "3-0"] and rows[0]["city"] == "Köln" and r.made == "0"
    assert r.acked == []  # only once they are written
    c.commit()
    assert r.acked == ["1-0", "2-0", "3-0"] and c.checkpoint == {"s": "3-0"}


def test_redis_stream_needs_a_connection():
    with pytest.raises(ValueError, match="redis_resource_key"):
        mod._RedisStreamConsumer({"stream": "s", "group_id": "g"}, LOG)


@pytest.mark.parametrize("dedup", [None, ["id"]])
def test_messages_with_other_fields_fit_the_same_table(dedup):
    duckdb = pytest.importorskip("duckdb")
    pl = pytest.importorskip("polars")
    db = duckdb.connect()
    context = types.SimpleNamespace(log=LOG, resources=types.SimpleNamespace(db=types.SimpleNamespace(get_connection=lambda: contextlib.nullcontext(db))))
    sink = {"kind": "table", "table": "t", "resource_key": "db", **({"dedup_on": dedup} if dedup else {})}
    for batch in ([{"id": 1, "city": "a"}], [{"id": 2}], [{"price": 1.5, "id": 3}]):
        mod._write_sink(pl.DataFrame(batch), sink, context)
    assert db.execute("select id, city, price from t order by id").fetchall() == [(1, "a", None), (2, None, None), (3, None, 1.5)]

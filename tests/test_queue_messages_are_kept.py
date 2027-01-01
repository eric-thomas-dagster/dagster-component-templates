"""Queue-to-database components confirm messages only after saving them, and never loop on one they cannot read."""
import importlib.util
import json
import sys
import types
from pathlib import Path

import dagster as dg
import pandas as pd
import pytest
import sqlalchemy as sa

ROOT = Path(__file__).resolve().parents[1]


def _module(path):
    spec = importlib.util.spec_from_file_location(path.replace("/", "_"), ROOT / path / "component.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _materialize(path, cls, **attributes):
    component = getattr(_module(path), cls)(**attributes)
    defs = component.build_defs(types.SimpleNamespace(path=ROOT))
    return dg.materialize(list(defs.assets), raise_on_error=False)


@pytest.fixture
def queue(monkeypatch):
    """A RabbitMQ queue in memory."""
    state = types.SimpleNamespace(ready=[], held={}, dead=[], tag=0)

    class Channel:
        def basic_qos(self, **_):
            pass

        def basic_get(self, queue, auto_ack):
            if not state.ready:
                return None, None, None
            state.tag += 1
            state.held[state.tag] = state.ready.pop(0)
            return types.SimpleNamespace(delivery_tag=state.tag), None, state.held[state.tag]

        def basic_ack(self, delivery_tag):
            del state.held[delivery_tag]

        def basic_reject(self, delivery_tag, requeue):
            (state.ready if requeue else state.dead).append(state.held.pop(delivery_tag))

        basic_nack = basic_reject

    class Connection:
        def __init__(self, *_):
            pass

        def channel(self):
            return Channel()

        def close(self):
            state.ready[:0] = state.held.values()
            state.held.clear()

    monkeypatch.setitem(sys.modules, "pika", types.SimpleNamespace(BlockingConnection=Connection, URLParameters=lambda url: url))
    return state


def _rabbit(url):
    return _materialize("assets/ingestion/rabbitmq_to_database_asset", "RabbitMQToDatabaseAssetComponent",
                        asset_name="q", amqp_url="amqp://x", queue_name="orders", database_url=url, table_name="t")


def test_rabbitmq_gives_messages_back_when_saving_fails(queue, tmp_path):
    queue.ready = [json.dumps({"id": i, "more": {"a": i}}).encode() for i in range(3)]
    assert not _rabbit(f"sqlite:///{(tmp_path / 'no' / 'folder.db').as_posix()}").success
    assert len(queue.ready) == 3
    url = f"sqlite:///{(tmp_path / 'ok.db').as_posix()}"
    assert _rabbit(url).success
    assert pd.read_sql("select * from t", sa.create_engine(url))["id"].tolist() == [0, 1, 2] and not queue.ready


def test_rabbitmq_does_not_loop_on_an_unreadable_message(queue, tmp_path):
    queue.ready = [b"not json", b"5", b'{"id": 1}']
    result = _rabbit(f"sqlite:///{(tmp_path / 'ok.db').as_posix()}")
    assert result.success and queue.dead == [b"not json", b"5"] and not queue.ready
    assert result.asset_materializations_for_node("q")[0].metadata["messages_skipped"].value == 2


def test_upsert_into_a_table_without_a_unique_key(tmp_path):
    write = _module("assets/ingestion/sql_to_database_asset").write_or_upsert
    engine = sa.create_engine(f"sqlite:///{(tmp_path / 'x.db').as_posix()}")
    pd.DataFrame({"id": [1, 2], "city": ["a", "b"]}).to_sql("t", engine, index=False)
    for _ in range(2):
        write(pd.DataFrame({"id": [2, 3], "city": ["changed", "new"]}), "t", engine, None, "upsert", ["id"], 1000, "0123456789abcdef")
    got = pd.read_sql("select * from t order by id", engine)
    assert got["id"].tolist() == [1, 2, 3] and got["city"].tolist() == ["a", "changed", "new"]


def test_sql_server_merge_ends_with_a_semicolon():
    build = _module("assets/ingestion/sql_to_database_asset").build_dialect_upsert_sql
    assert build("mssql", None, "t", "s", ["id", "a"], ["id"]).endswith(";")
    assert not build("snowflake", None, "t", "s", ["id", "a"], ["id"]).endswith(";")

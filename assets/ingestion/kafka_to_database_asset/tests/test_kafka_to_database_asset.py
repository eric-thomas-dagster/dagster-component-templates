"""Real SQLite writes (no mocking of the DB layer -- sqlite3/sqlalchemy are real), with a fake
confluent_kafka module injected via sys.modules (the real package isn't installed in CI and a
real broker isn't needed to test the write/check/catalog-metadata logic under test here)."""
import json
import os
import sys
import types
from unittest.mock import MagicMock

import dagster as dg
import pytest
import sqlalchemy

from .conftest import load_component_module


class _FakeMessage:
    def __init__(self, value: dict | list):
        self._value = json.dumps(value).encode("utf-8")

    def value(self):
        return self._value

    def error(self):
        return None

    def partition(self):
        return 0


class _FakeKafkaError(Exception):
    _PARTITION_EOF = "PARTITION_EOF_SENTINEL"


class _FakeConsumer:
    """next_batch is set per-test on the CLASS before materializing -- a real instance attribute
    can't be injected ahead of construction since the component builds the Consumer itself."""
    next_batch: list = []
    unreachable = False

    def __init__(self, config):
        self.config = config
        self._messages = list(_FakeConsumer.next_batch)
        self._idx = 0
        _FakeConsumer.last = self
        self.commits = 0
        self.closed = False

    def list_topics(self, topic, timeout):
        if _FakeConsumer.unreachable:
            raise _FakeKafkaError("Broker transport failure")

    def subscribe(self, topics, on_assign=None):
        on_assign(self, [types.SimpleNamespace(partition=0)])

    def assign(self, partitions):
        pass

    def poll(self, timeout):
        if self._idx >= len(self._messages):
            return None
        msg = self._messages[self._idx]
        self._idx += 1
        return msg

    def commit(self, asynchronous=True):
        self.commits += 1

    def close(self):
        self.closed = True


@pytest.fixture(autouse=True)
def _fake_confluent_kafka(monkeypatch):
    fake_mod = types.ModuleType("confluent_kafka")
    fake_mod.Consumer = _FakeConsumer
    fake_mod.KafkaError = _FakeKafkaError
    fake_mod.TopicPartition = MagicMock()
    monkeypatch.setitem(sys.modules, "confluent_kafka", fake_mod)
    yield
    _FakeConsumer.next_batch = []
    _FakeConsumer.unreachable = False


@pytest.fixture()
def mod():
    return load_component_module()


def _component(mod, db_path, **overrides):
    env_var = "KAFKA_TO_DB_TEST_URL"
    os.environ[env_var] = f"sqlite:///{db_path}"
    kwargs = dict(
        asset_name="kafka_landing",
        topic="orders",
        table_name="orders",
        database_url_env_var=env_var,
        bootstrap_servers="localhost:9092",  # never actually dialed -- _FakeConsumer ignores it
    )
    kwargs.update(overrides)
    return mod.KafkaToDatabaseAssetComponent(**kwargs)


def test_owners_asset_tags_kinds_reach_the_real_asset_spec(mod, tmp_path):
    component = _component(
        mod, tmp_path / "db.sqlite",
        owners=["team:analytics"], asset_tags={"pii": "false"}, kinds=["kafka", "snowflake"],
    )
    defs = component.build_defs(None)
    spec = list(list(defs.assets)[0].specs)[0]
    assert spec.owners == ["team:analytics"]
    assert spec.tags.get("pii") == "false"
    assert spec.kinds == {"kafka", "snowflake"}


def test_kinds_defaults_to_kafka_sql_when_unset(mod, tmp_path):
    component = _component(mod, tmp_path / "db.sqlite")
    defs = component.build_defs(None)
    spec = list(list(defs.assets)[0].specs)[0]
    assert spec.kinds == {"kafka", "sql"}
    assert spec.owners == []


def test_replace_partition_false_duplicates_rows_on_rerun(mod, tmp_path):
    """Documents the existing, unchanged default behavior -- append with no replace_partition
    duplicates a partition's rows on a rerun."""
    db_path = tmp_path / "db.sqlite"
    component = _component(
        mod, db_path,
        table_name="orders_{partition_key}".replace("_{partition_key}", ""),  # plain name, no token
        partition_type="daily", partition_start="2024-01-01",
    )
    component.table_name = "orders"  # ensure no {partition_key} token -- shared table across partitions
    defs = component.build_defs(None)
    asset = list(defs.assets)[0]

    _FakeConsumer.next_batch = [_FakeMessage({"id": 1, "amount": 10.0})]
    dg.materialize([asset], partition_key="2024-01-01")
    _FakeConsumer.next_batch = [_FakeMessage({"id": 1, "amount": 10.0})]
    dg.materialize([asset], partition_key="2024-01-01")

    engine = sqlalchemy.create_engine(f"sqlite:///{db_path}")
    with engine.connect() as conn:
        count = conn.execute(sqlalchemy.text("SELECT COUNT(*) FROM orders")).scalar()
    assert count == 2  # duplicated, as documented


def test_replace_partition_true_does_not_duplicate_rows_on_rerun(mod, tmp_path):
    db_path = tmp_path / "db.sqlite"
    component = _component(
        mod, db_path,
        partition_type="daily", partition_start="2024-01-01",
        replace_partition=True,
    )
    component.table_name = "orders"
    defs = component.build_defs(None)
    asset = list(defs.assets)[0]

    _FakeConsumer.next_batch = [_FakeMessage({"id": 1, "amount": 10.0}), _FakeMessage({"id": 2, "amount": 20.0})]
    dg.materialize([asset], partition_key="2024-01-01")
    _FakeConsumer.next_batch = [_FakeMessage({"id": 3, "amount": 30.0})]
    dg.materialize([asset], partition_key="2024-01-01")

    engine = sqlalchemy.create_engine(f"sqlite:///{db_path}")
    with engine.connect() as conn:
        rows = conn.execute(sqlalchemy.text("SELECT id FROM orders")).fetchall()
    assert [r[0] for r in rows] == [3]  # the first batch's rows were replaced, not appended to


def test_replace_partition_leaves_other_partitions_alone(mod, tmp_path):
    db_path = tmp_path / "db.sqlite"
    component = _component(
        mod, db_path,
        partition_type="daily", partition_start="2024-01-01",
        replace_partition=True,
    )
    component.table_name = "orders"
    defs = component.build_defs(None)
    asset = list(defs.assets)[0]

    _FakeConsumer.next_batch = [_FakeMessage({"id": 1, "amount": 10.0})]
    dg.materialize([asset], partition_key="2024-01-01")
    _FakeConsumer.next_batch = [_FakeMessage({"id": 2, "amount": 20.0})]
    dg.materialize([asset], partition_key="2024-01-02")
    # re-run the FIRST partition -- the second partition's row must survive
    _FakeConsumer.next_batch = [_FakeMessage({"id": 1, "amount": 99.0})]
    dg.materialize([asset], partition_key="2024-01-01")

    engine = sqlalchemy.create_engine(f"sqlite:///{db_path}")
    with engine.connect() as conn:
        rows = conn.execute(sqlalchemy.text("SELECT id, amount FROM orders ORDER BY id")).fetchall()
    assert [tuple(r) for r in rows] == [(1, 99.0), (2, 20.0)]


def test_replace_partition_requires_a_partitioned_asset(mod, tmp_path):
    db_path = tmp_path / "db.sqlite"
    component = _component(mod, db_path, replace_partition=True)
    component.table_name = "orders"
    defs = component.build_defs(None)
    asset = list(defs.assets)[0]

    _FakeConsumer.next_batch = [_FakeMessage({"id": 1, "amount": 10.0})]
    with pytest.raises(Exception, match="replace_partition=True requires a partitioned asset"):
        dg.materialize([asset])


def test_asset_checks_pass_and_fail_against_real_landed_data(mod, tmp_path):
    """Both checks non-blocking here so the run completes and both evaluations can be inspected
    -- blocking enforcement itself is plain Dagster behavior (tested separately below), not
    something this component's own check-building logic needs to prove."""
    db_path = tmp_path / "db.sqlite"
    component = _component(
        mod, db_path,
        asset_checks=[
            {"name": "no_negative_amounts", "sql": "SELECT COUNT(*) FROM orders WHERE amount < 0", "blocking": False},
            {"name": "no_rows_at_all", "sql": "SELECT COUNT(*) FROM orders", "blocking": False},
        ],
    )
    component.table_name = "orders"
    defs = component.build_defs(None)
    asset = list(defs.assets)[0]
    checks = list(defs.asset_checks)
    assert len(checks) == 2

    _FakeConsumer.next_batch = [_FakeMessage({"id": 1, "amount": 10.0}), _FakeMessage({"id": 2, "amount": -5.0})]
    result = dg.materialize([asset, *checks])
    assert result.success

    check_results = {e.check_name: e for e in result.get_asset_check_evaluations()}
    assert check_results["no_negative_amounts"].passed is False  # a real negative amount landed
    assert check_results["no_rows_at_all"].passed is False  # 2 rows landed, count != 0 -> fails


def test_blocking_asset_check_failure_halts_the_run(mod, tmp_path):
    db_path = tmp_path / "db.sqlite"
    component = _component(
        mod, db_path,
        asset_checks=[{"name": "no_negative_amounts", "sql": "SELECT COUNT(*) FROM orders WHERE amount < 0", "blocking": True}],
    )
    component.table_name = "orders"
    defs = component.build_defs(None)
    asset = list(defs.assets)[0]
    checks = list(defs.asset_checks)

    _FakeConsumer.next_batch = [_FakeMessage({"id": 1, "amount": -5.0})]
    with pytest.raises(Exception, match="blocking asset check"):
        dg.materialize([asset, *checks])


def test_messages_are_confirmed_only_after_the_write(mod, tmp_path):
    _FakeConsumer.next_batch = [_FakeMessage({"id": 1})]
    asset = list(_component(mod, tmp_path / "no" / "such" / "db.sqlite").build_defs(None).assets)[0]
    assert not dg.materialize([asset], raise_on_error=False).success
    assert _FakeConsumer.last.commits == 0 and _FakeConsumer.last.closed  # the next run reads them again
    asset = list(_component(mod, tmp_path / "db.sqlite").build_defs(None).assets)[0]
    assert dg.materialize([asset]).success
    assert _FakeConsumer.last.commits == 1


def test_kafka_out_of_reach_is_not_an_empty_topic(mod, tmp_path):
    _FakeConsumer.unreachable = True
    asset = list(_component(mod, tmp_path / "db.sqlite").build_defs(None).assets)[0]
    with pytest.raises(Exception, match="Could not read from Kafka: Broker transport failure"):
        dg.materialize([asset])


def test_kafka_connection_next_to_a_database_and_nested_values(mod, tmp_path):
    class Kafka(dg.ConfigurableResource):
        def confluent_settings(self):
            return {"bootstrap.servers": "shared:9093", "security.protocol": "SASL_SSL", "sasl.password": "p", "ssl.ca.location": "ca.pem"}

    _FakeConsumer.next_batch = [_FakeMessage({"id": 1, "tags": ["ä"], "who": {"a": 1}})]
    db = tmp_path / "db.sqlite"
    asset = list(_component(mod, db, bootstrap_servers=None, kafka_resource_key="kafka").build_defs(None).assets)[0]
    assert dg.materialize([asset], resources={"kafka": Kafka()}).success
    used = _FakeConsumer.last.config
    assert (used["bootstrap.servers"], used["security.protocol"], used["ssl.ca.location"]) == ("shared:9093", "SASL_SSL", "ca.pem")
    assert used["group.id"] == "dagster-ingestion" and used["enable.auto.commit"] is False
    with sqlalchemy.create_engine(f"sqlite:///{db}").connect() as c:
        assert c.execute(sqlalchemy.text("select id, tags, who from orders")).fetchall() == [(1, '["ä"]', '{"a": 1}')]


class _At(_FakeMessage):
    """A message with its place in the topic."""

    def __init__(self, offset, value):
        self._offset, self._value = offset, value if isinstance(value, (bytes, type(None))) else json.dumps(value).encode("utf-8")

    def offset(self):
        return self._offset

    def key(self):
        return b"k"

    def timestamp(self):
        return 1, 1_700_000_000_000


def _load(tmp_path, monkeypatch, messages, **settings):
    url = f"sqlite:///{tmp_path / 'db.sqlite'}"
    monkeypatch.setenv("KAFKA_MORE_DB", url)
    _FakeConsumer.next_batch = messages
    component = load_component_module().KafkaToDatabaseAssetComponent(**{
        "asset_name": "a", "bootstrap_servers": "b:1", "topic": "t", "consumer_group": "g", "table_name": "rows", "database_url_env_var": "KAFKA_MORE_DB",
        "if_exists": "append", "max_messages": len(messages), **settings})
    result = dg.materialize(list(component.build_defs(None).assets), raise_on_error=False)
    engine = sqlalchemy.create_engine(url)

    def rows(table="rows"):
        with engine.connect() as c:
            return [dict(r._mapping) for r in c.execute(sqlalchemy.text(f"select * from {table}"))]
    return result, rows


def test_a_message_read_again_is_not_added_twice(tmp_path, monkeypatch):
    _load(tmp_path, monkeypatch, [_At(0, {"id": 1}), _At(1, {"id": 2})], include_message_info=True)
    result, rows = _load(tmp_path, monkeypatch, [_At(1, {"id": 2}), _At(2, {"id": 3})], include_message_info=True)
    assert result.success and [(r["id"], r["_offset"], r["_key"]) for r in rows()] == [(1, 0, "k"), (2, 1, "k"), (3, 2, "k")]


def test_message_info_needs_a_table_that_has_it(tmp_path, monkeypatch):
    _load(tmp_path, monkeypatch, [_At(0, {"id": 1})])
    result, rows = _load(tmp_path, monkeypatch, [_At(1, {"id": 2})], include_message_info=True)
    assert not result.success and len(rows()) == 1 and _FakeConsumer.last.commits == 0


def test_unreadable_messages_are_kept_with_the_reason(tmp_path, monkeypatch):
    result, rows = _load(tmp_path, monkeypatch, [_At(0, b"oops"), _At(1, None), _At(2, b"3"), _At(3, {"id": 1})], unreadable_table="bad")
    assert result.success and len(rows()) == 1 and _FakeConsumer.last.commits == 1
    assert [(r["_offset"], r["value"]) for r in rows("bad")] == [(0, "oops"), (2, "3")]
    assert all(r["reason"] for r in rows("bad"))


def test_json_with_a_schema_number_in_front(tmp_path, monkeypatch):
    result, rows = _load(tmp_path, monkeypatch, [_At(0, b"\x00\x00\x00\x00\x07" + b'{"id": 1}')])
    assert result.success and rows() == [{"id": 1}]


def test_text(tmp_path, monkeypatch):
    _, rows = _load(tmp_path, monkeypatch, [_At(0, "Köln".encode("utf-8"))], value_format="text")
    assert rows() == [{"value": "Köln"}]


def test_a_registry_that_is_down_fails_the_run_instead_of_skipping_messages(tmp_path, monkeypatch):
    mod = load_component_module()

    class Refused(Exception):
        http_status_code = 503

    class Unknown(Exception):
        http_status_code = 404
    assert mod._registry_trouble(Refused()) and mod._registry_trouble(ConnectionError()) and not mod._registry_trouble(Unknown()) and not mod._registry_trouble(ValueError("bad byte"))
    monkeypatch.setitem(_load.__globals__, "load_component_module", lambda: mod)

    def decode(value, topic):
        raise Refused("no answer")
    monkeypatch.setattr(mod, "_reader", lambda value_format, connection: decode)
    result, _ = _load(tmp_path, monkeypatch, [_At(0, {"id": 1})])
    assert not result.success and _FakeConsumer.last.commits == 0


def test_avro_needs_a_connection(tmp_path, monkeypatch):
    result, _ = _load(tmp_path, monkeypatch, [], value_format="avro", max_messages=1)
    assert not result.success


def test_few_enough_values_per_insert():
    import pandas as pd
    options = load_component_module()._table_write_options
    rows = lambda name, df: options(types.SimpleNamespace(dialect=types.SimpleNamespace(name=name)), df)["chunksize"]
    wide = pd.DataFrame({f"c{i}": [1] for i in range(100)})
    assert rows("postgresql", wide) == 300 and rows("mssql", wide) == 20 and rows("sqlite", wide[["c0"]]) == 1000

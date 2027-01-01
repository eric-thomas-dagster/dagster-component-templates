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

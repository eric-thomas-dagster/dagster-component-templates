"""Committed tests for CassandraReaderComponent's backfill_policy retrofit."""
import dagster as dg
import pytest

from .conftest import install_fake_cassandra, load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def fake(monkeypatch):
    return install_fake_cassandra(monkeypatch)


def _component(mod, **kw):
    return mod.CassandraReaderComponent(
        asset_name="from_cassandra",
        keyspace="shop",
        query="SELECT * FROM events WHERE d = '{partition_date}'",
        partition_type="daily",
        partition_start="2026-01-01",
        **kw,
    )


def test_single_run_backfill_policy_wired(mod, fake):
    asset = _component(mod, backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(mod, fake):
    asset = _component(
        mod, backfill_policy="multi_run", backfill_policy_max_partitions_per_run=4
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=4)


def test_partition_date_token_substituted_into_query(mod, fake):
    asset = _component(mod).build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    (cluster,) = fake.instances
    (session,) = cluster.sessions
    assert session.queries == ["SELECT * FROM events WHERE d = '2026-01-02'"]

"""Committed tests for Neo4jReaderComponent's backfill_policy retrofit."""
import dagster as dg

from .conftest import install_fake_neo4j, load_component_module

mod = load_component_module()
Neo4jReaderComponent = mod.Neo4jReaderComponent


def _component(**overrides):
    attrs = dict(asset_name="neo4j_docs", uri="bolt://localhost",
                 username="neo4j", password="test",
                 query="MATCH (n:Event) WHERE n.d = '{partition_date}' RETURN n",
                 partition_type="daily", partition_start="2026-01-01")
    attrs.update(overrides)
    return Neo4jReaderComponent(**attrs)


def test_single_run_backfill_policy_wired(monkeypatch):
    install_fake_neo4j(monkeypatch)
    asset = _component(backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(monkeypatch):
    install_fake_neo4j(monkeypatch)
    asset = _component(
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_cypher_query_partition_token_substituted(monkeypatch):
    fake = install_fake_neo4j(monkeypatch)
    asset = _component().build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    (driver,) = fake.instances
    assert driver.queries[0]["cypher"] == "MATCH (n:Event) WHERE n.d = '2026-01-02' RETURN n"

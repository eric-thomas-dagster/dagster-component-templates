"""Committed tests for CosmosdbReaderComponent's backfill_policy retrofit."""
import dagster as dg

from .conftest import install_fake_cosmos, load_component_module

mod = load_component_module()
CosmosdbReaderComponent = mod.CosmosdbReaderComponent


def _component(**overrides):
    attrs = dict(asset_name="cosmos_docs", endpoint_env_var="TEST_COSMOS_ENDPOINT",
                 key_env_var="TEST_COSMOS_KEY", database="shop", container="events",
                 query="SELECT * FROM c WHERE c.d = '{partition_date}'",
                 partition_type="daily", partition_start="2026-01-01")
    attrs.update(overrides)
    return CosmosdbReaderComponent(**attrs)


def test_single_run_backfill_policy_wired(monkeypatch):
    install_fake_cosmos(monkeypatch, items=[])
    monkeypatch.setenv("TEST_COSMOS_ENDPOINT", "https://x")
    monkeypatch.setenv("TEST_COSMOS_KEY", "k")
    asset = _component(backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(monkeypatch):
    install_fake_cosmos(monkeypatch, items=[])
    monkeypatch.setenv("TEST_COSMOS_ENDPOINT", "https://x")
    monkeypatch.setenv("TEST_COSMOS_KEY", "k")
    asset = _component(
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_query_partition_token_substituted(monkeypatch):
    fake = install_fake_cosmos(monkeypatch, items=[{"id": "1"}])
    monkeypatch.setenv("TEST_COSMOS_ENDPOINT", "https://x")
    monkeypatch.setenv("TEST_COSMOS_KEY", "k")
    asset = _component().build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    (client,) = fake.instances
    assert client.database._container.queries == ["SELECT * FROM c WHERE c.d = '2026-01-02'"]

"""Committed tests for PineconeReaderComponent's backfill_policy retrofit."""
import dagster as dg

from .conftest import install_fake_pinecone, load_component_module

mod = load_component_module()
PineconeReaderComponent = mod.PineconeReaderComponent


def _component(**overrides):
    attrs = dict(asset_name="pinecone_docs", index_name="events", api_key_env_var="TEST_PC_KEY",
                 query_vector=[0.1, 0.2], partition_type="daily", partition_start="2026-01-01")
    attrs.update(overrides)
    return PineconeReaderComponent(**attrs)


def test_single_run_backfill_policy_wired(monkeypatch):
    install_fake_pinecone(monkeypatch, matches=[])
    monkeypatch.setenv("TEST_PC_KEY", "k")
    asset = _component(backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(monkeypatch):
    install_fake_pinecone(monkeypatch, matches=[])
    monkeypatch.setenv("TEST_PC_KEY", "k")
    asset = _component(
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_filter_dict_partition_token_substituted(monkeypatch):
    install_fake_pinecone(monkeypatch, matches=[
        {"id": "1", "metadata": {"d": "2026-01-02"}},
        {"id": "2", "metadata": {"d": "2026-01-03"}},
    ])
    monkeypatch.setenv("TEST_PC_KEY", "k")
    comp = _component(filter={"d": "{partition_date}"})
    asset = comp.build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    df = result.output_for_node(asset.node_def.name)
    assert len(df) == 1

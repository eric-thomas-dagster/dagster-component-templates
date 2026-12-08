"""Committed tests for ChromadbReaderComponent's backfill_policy retrofit."""
import dagster as dg

from .conftest import FakeCollection, install_fake_chromadb, load_component_module

mod = load_component_module()
ChromadbReaderComponent = mod.ChromadbReaderComponent


def _component(**overrides):
    attrs = dict(asset_name="chroma_docs", collection_name="events",
                 partition_type="daily", partition_start="2026-01-01")
    attrs.update(overrides)
    return ChromadbReaderComponent(**attrs)


def test_single_run_backfill_policy_wired(monkeypatch):
    install_fake_chromadb(monkeypatch, docs=[])
    asset = _component(backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(monkeypatch):
    install_fake_chromadb(monkeypatch, docs=[])
    asset = _component(
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_where_dict_partition_token_substituted(monkeypatch):
    install_fake_chromadb(monkeypatch, docs=[
        {"id": "1", "document": "a", "metadata": {"d": "2026-01-02"}},
        {"id": "2", "document": "b", "metadata": {"d": "2026-01-03"}},
    ])
    comp = _component(where={"d": "{partition_date}"})
    asset = comp.build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    df = result.output_for_node(asset.node_def.name)
    assert len(df) == 1

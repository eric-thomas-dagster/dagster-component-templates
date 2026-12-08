"""Committed tests for ElasticsearchReaderComponent's backfill_policy retrofit."""
import dagster as dg

from .conftest import install_fake_elasticsearch, load_component_module

mod = load_component_module()
ElasticsearchReaderComponent = mod.ElasticsearchReaderComponent


def _component(**overrides):
    attrs = dict(asset_name="es_docs", index_name="events", host="http://localhost:9200",
                 partition_type="daily", partition_start="2026-01-01")
    attrs.update(overrides)
    return ElasticsearchReaderComponent(**attrs)


def test_single_run_backfill_policy_wired(monkeypatch):
    install_fake_elasticsearch(monkeypatch)
    asset = _component(backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(monkeypatch):
    install_fake_elasticsearch(monkeypatch)
    asset = _component(
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_search_text_partition_token_substituted(monkeypatch):
    fake = install_fake_elasticsearch(monkeypatch, hits=[
        {"_id": "1", "_source": {"title": "order 2026-01-02 shipped"}},
        {"_id": "2", "_source": {"title": "order 2026-01-03 shipped"}},
    ])
    comp = _component(search_text="{partition_date}")
    asset = comp.build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    df = result.output_for_node(asset.node_def.name)
    assert len(df) == 1

"""Committed tests for CouchdbReaderComponent's backfill_policy retrofit."""
import dagster as dg

from .conftest import install_fake_requests_post, load_component_module

mod = load_component_module()
CouchdbReaderComponent = mod.CouchdbReaderComponent


def _component(**overrides):
    attrs = dict(asset_name="couch_docs", url_env_var="TEST_COUCH_URL", database="events",
                 partition_type="daily", partition_start="2026-01-01")
    attrs.update(overrides)
    return CouchdbReaderComponent(**attrs)


def test_single_run_backfill_policy_wired(monkeypatch):
    install_fake_requests_post(monkeypatch, docs=[])
    monkeypatch.setenv("TEST_COUCH_URL", "http://localhost:5984")
    asset = _component(backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(monkeypatch):
    install_fake_requests_post(monkeypatch, docs=[])
    monkeypatch.setenv("TEST_COUCH_URL", "http://localhost:5984")
    asset = _component(
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_selector_dict_partition_token_substituted(monkeypatch):
    calls = install_fake_requests_post(monkeypatch, docs=[
        {"d": "2026-01-02", "v": 1}, {"d": "2026-01-03", "v": 2},
    ])
    monkeypatch.setenv("TEST_COUCH_URL", "http://localhost:5984")
    comp = _component(selector={"d": "{partition_date}"})
    asset = comp.build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    df = result.output_for_node(asset.node_def.name)
    assert len(df) == 1
    assert calls[-1]["selector"] == {"d": "2026-01-02"}

"""Committed tests for PgvectorReaderComponent's backfill_policy retrofit."""
import dagster as dg
import pandas as pd

from .conftest import install_fake_openai, install_fake_read_sql, load_component_module

mod = load_component_module()
PgvectorReaderComponent = mod.PgvectorReaderComponent


def _component(**overrides):
    attrs = dict(asset_name="pgvector_docs", database_url_env_var="TEST_PG_URL",
                 table_name="events", embedding_column="embedding",
                 api_key_env_var="TEST_OPENAI_KEY",
                 partition_type="daily", partition_start="2026-01-01")
    attrs.update(overrides)
    return PgvectorReaderComponent(**attrs)


def test_single_run_backfill_policy_wired(monkeypatch):
    install_fake_openai(monkeypatch)
    install_fake_read_sql(monkeypatch, pd.DataFrame())
    monkeypatch.setenv("TEST_PG_URL", "sqlite://")
    asset = _component(backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(monkeypatch):
    install_fake_openai(monkeypatch)
    install_fake_read_sql(monkeypatch, pd.DataFrame())
    monkeypatch.setenv("TEST_PG_URL", "sqlite://")
    asset = _component(
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_query_text_partition_token_substituted(monkeypatch):
    fake_openai = install_fake_openai(monkeypatch)
    install_fake_read_sql(monkeypatch, pd.DataFrame({"id": [1]}))
    monkeypatch.setenv("TEST_PG_URL", "sqlite://")
    comp = _component(query_text="events on {partition_date}")
    asset = comp.build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    (client,) = fake_openai.instances
    assert client.embeddings.calls[0]["input"] == "events on 2026-01-02"

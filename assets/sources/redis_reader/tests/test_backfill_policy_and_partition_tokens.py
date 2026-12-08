"""Committed tests for RedisReaderComponent's backfill_policy retrofit."""
import dagster as dg

from .conftest import install_fake_redis, load_component_module

mod = load_component_module()
RedisReaderComponent = mod.RedisReaderComponent


def _component(**overrides):
    attrs = dict(asset_name="redis_docs", host_env_var="TEST_REDIS_HOST", key_pattern="session:*",
                 data_type="hash", partition_type="daily", partition_start="2026-01-01")
    attrs.update(overrides)
    return RedisReaderComponent(**attrs)


def test_single_run_backfill_policy_wired(monkeypatch):
    install_fake_redis(monkeypatch)
    monkeypatch.setenv("TEST_REDIS_HOST", "localhost")
    asset = _component(backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(monkeypatch):
    install_fake_redis(monkeypatch)
    monkeypatch.setenv("TEST_REDIS_HOST", "localhost")
    asset = _component(
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_key_pattern_partition_token_substituted(monkeypatch):
    fake = install_fake_redis(monkeypatch)
    monkeypatch.setenv("TEST_REDIS_HOST", "localhost")
    fake.store[b"session:2026-01-02:1"] = {"type": "hash", "value": {b"user_id": b"1"}}
    fake.store[b"session:2026-01-03:1"] = {"type": "hash", "value": {b"user_id": b"2"}}

    comp = _component(key_pattern="session:{partition_date}:*")
    asset = comp.build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    df = result.output_for_node(asset.node_def.name)
    assert len(df) == 1

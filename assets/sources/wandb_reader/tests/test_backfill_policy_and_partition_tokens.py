"""Committed tests for WandbReaderComponent's backfill_policy retrofit."""
import dagster as dg

from .conftest import FakeRun, install_fake_wandb, load_component_module

mod = load_component_module()
WandbReaderComponent = mod.WandbReaderComponent


def _component(**overrides):
    attrs = dict(asset_name="wandb_runs", project="my-project", api_key_env_var="TEST_WANDB_KEY",
                 partition_type="daily", partition_start="2026-01-01")
    attrs.update(overrides)
    return WandbReaderComponent(**attrs)


def test_single_run_backfill_policy_wired(monkeypatch):
    install_fake_wandb(monkeypatch, runs_by_project={})
    monkeypatch.setenv("TEST_WANDB_KEY", "k")
    asset = _component(backfill_policy="single_run").build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.single_run()


def test_multi_run_backfill_policy_wired(monkeypatch):
    install_fake_wandb(monkeypatch, runs_by_project={})
    monkeypatch.setenv("TEST_WANDB_KEY", "k")
    asset = _component(
        backfill_policy="multi_run", backfill_policy_max_partitions_per_run=2
    ).build_defs(None).assets[0]
    assert asset.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=2)


def test_filters_dict_partition_token_substituted(monkeypatch):
    install_fake_wandb(monkeypatch, runs_by_project={
        "my-project": [
            FakeRun("1", "run1", "finished", "2026-01-02T00:00:00", {"d": "2026-01-02"}, {}),
            FakeRun("2", "run2", "finished", "2026-01-03T00:00:00", {"d": "2026-01-03"}, {}),
        ]
    })
    monkeypatch.setenv("TEST_WANDB_KEY", "k")
    comp = _component(filters={"d": "{partition_date}"})
    asset = comp.build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key="2026-01-02")
    assert result.success
    df = result.output_for_node(asset.node_def.name)
    assert len(df) == 1

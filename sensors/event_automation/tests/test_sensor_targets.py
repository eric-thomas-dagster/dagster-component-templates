"""Every RunRequest-producing action (materialize / launch_job) needs the sensor to declare a target,
or Dagster refuses the request at tick time ("RunRequest for a sensor lacking a specified target")
even though the definitions load. These run the real evaluate_tick, which applies that check."""
import logging

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


@dg.asset
def a():
    return 1


@dg.asset
def b():
    return 2


@dg.op
def _work():
    return None


@dg.job(name="j")
def j():
    _work()


def _sensors(then, when=None):
    comp = mod.EventAutomationComponent(name="ea1", when=when or [{"type": "asset_materialized", "asset_keys": ["a"]}], then=then)
    return list(comp.build_defs(None).sensors)


def _tick_asset_materialized(then):
    (sensor,) = _sensors(then)
    defs = dg.Definitions(assets=[a, b], jobs=[j], sensors=[sensor])
    instance = dg.DagsterInstance.ephemeral()
    dg.materialize([a], instance=instance)
    repo_sensor = defs.get_repository_def().get_sensor_def(sensor.name)
    ctx = dg.build_multi_asset_sensor_context(monitored_assets=[dg.AssetKey("a")], instance=instance, definitions=defs)
    return repo_sensor.evaluate_tick(ctx)


def test_launch_job_is_accepted():
    result = _tick_asset_materialized([{"type": "launch_job", "job_name": "j"}])
    [rr] = result.run_requests
    assert rr.job_name == "j"


def test_materialize_is_accepted():
    result = _tick_asset_materialized([{"type": "materialize", "asset_keys": ["b"]}])
    [rr] = result.run_requests
    assert rr.asset_selection == [dg.AssetKey("b")]


def test_plain_sensor_targets():
    (mat,) = _sensors([{"type": "materialize", "asset_keys": ["b"]}], when=[{"type": "schedule", "cron": "* * * * *"}])
    assert mat.asset_selection is not None
    (job,) = _sensors([{"type": "launch_job", "job_name": "j"}], when=[{"type": "schedule", "cron": "* * * * *"}])
    assert [t.job_name for t in job.targets] == ["j"]
    (side_effect_only,) = _sensors([{"type": "log", "message": "hi"}], when=[{"type": "schedule", "cron": "* * * * *"}])
    assert side_effect_only.targets == [] and side_effect_only.asset_selection is None


def test_schedule_trigger_materialize_accepted_by_evaluate_tick():
    (sensor,) = _sensors([{"type": "materialize", "asset_keys": ["b"]}], when=[{"type": "schedule", "cron": "* * * * *"}])
    defs = dg.Definitions(assets=[a, b], sensors=[sensor])
    repo = defs.get_repository_def()
    result = repo.get_sensor_def(sensor.name).evaluate_tick(
        dg.build_sensor_context(instance=dg.DagsterInstance.ephemeral(), repository_def=repo)
    )
    for rr in result.run_requests:  # a schedule trigger may or may not be due on this tick
        assert rr.asset_selection == [dg.AssetKey("b")]


def test_run_status_trigger_materialize_gets_an_asset_job():
    (sensor,) = _sensors([{"type": "materialize", "asset_keys": ["b"]}], when=[{"type": "run_status", "status": "SUCCESS"}])
    assert [t.job_name for t in sensor.targets] == ["ea1__run_status_0__materialize"]
    defs = dg.Definitions(assets=[a, b], sensors=[sensor])
    assert defs.get_repository_def().get_sensor_def(sensor.name)  # loads


def test_mixed_job_and_materialize_warns(caplog):
    with caplog.at_level(logging.WARNING):
        (sensor,) = _sensors(
            [{"type": "launch_job", "job_name": "j"}, {"type": "materialize", "asset_keys": ["b"]}],
            when=[{"type": "schedule", "cron": "* * * * *"}],
        )
    assert sensor.targets == []
    assert "Split these actions" in caplog.text

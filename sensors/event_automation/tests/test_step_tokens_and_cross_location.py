"""CM16 / CM17a / DBT7 / DBT5: step and run template tokens ({asset_key}, {step_key},
{partition_key}, {logical_date}), step_error asset_keys (matched through the run's execution
plan, so a renamed op still matches), monitor_all_code_locations, launch_job if_running."""
import logging

import dagster as dg
import pytest

from .conftest import load_component_module

comp_mod = load_component_module()

_DAILY = dg.DailyPartitionsDefinition(start_date="2026-01-01")


@dg.multi_asset(outs={"fin_eod": dg.AssetOut()}, name="_wait_until_fin_eod", partitions_def=_DAILY)
def _renamed_op():
    raise RuntimeError("file never arrived")


@dg.asset(name="plain", partitions_def=_DAILY)
def _plain():
    raise RuntimeError("boom")


TEMPLATE = "{asset_key}|{step_key}|{partition_key}|{logical_date}|{job_name}"


def _fail(instance, assets, partition, tags=None):
    dg.materialize(assets, instance=instance, partition_key=partition, tags=tags or {}, raise_on_error=False)


def _evaluate(instance, trigger):
    action = comp_mod.MaterializeAction(asset_keys=["alert"], partition_key=TEMPLATE)
    sensor = comp_mod._build_step_error_sensor("t", trigger, [action], dg.DefaultSensorStatus.STOPPED)
    res = sensor._evaluation_fn(dg.build_sensor_context(instance=instance))
    if not isinstance(res, dg.SensorResult):
        res = next(iter(res), None) if hasattr(res, "__iter__") else res
    return [rr.partition_key for rr in getattr(res, "run_requests", None) or []]


def test_step_error_asset_keys_match_a_renamed_op_and_fill_tokens():
    with dg.instance_for_test() as inst:
        _fail(inst, [_renamed_op], "2026-03-15", tags={"logical_date": "2026-03-16T06:00:00+00:00"})
        (rendered,) = _evaluate(inst, comp_mod.StepErrorTrigger(asset_keys=["fin_eod"]))
    asset_key, step_key, partition, logical, job = rendered.split("|")
    assert asset_key == "fin_eod"
    assert step_key == "_wait_until_fin_eod"
    assert partition == "2026-03-15"
    assert logical == "2026-03-16"   # the run's logical_date tag wins over the partition
    assert job == "__ephemeral_asset_job__"  # dg.materialize's job


def test_step_error_asset_keys_skip_other_assets():
    with dg.instance_for_test() as inst:
        _fail(inst, [_plain], "2026-03-15")
        assert _evaluate(inst, comp_mod.StepErrorTrigger(asset_keys=["fin_eod"])) == []


def test_logical_date_falls_back_to_the_partition_and_asset_key_is_real():
    with dg.instance_for_test() as inst:
        _fail(inst, [_plain], "2026-03-15")
        (rendered,) = _evaluate(inst, comp_mod.StepErrorTrigger())
    assert rendered.split("|")[:4] == ["plain", "plain", "2026-03-15", "2026-03-15"]


def test_run_logical_date_sources():
    class R:
        def __init__(self, tags):
            self.tags, self.job_name = tags, "j"

    assert comp_mod._run_logical_date(R({"dagster/scheduled_execution_time": "2026-03-16T06:00:00+00:00"})) == "2026-03-16"
    assert comp_mod._run_logical_date(R({"dagster/partition": "emea|2026-03-14"})) == "2026-03-14"
    assert comp_mod._run_logical_date(R({"dagster/partition": "emea"})) == ""
    assert comp_mod._run_tokens(R({"dagster/partition": "2026-03-14"})) == {
        "job_name": "j", "partition_key": "2026-03-14", "logical_date": "2026-03-14"}


# ---- DBT7: other code locations ----
def test_monitor_all_code_locations_passed_to_run_status_sensor():
    trig = comp_mod.RunStatusTrigger(status="SUCCESS", job_name="upstream_job", monitor_all_code_locations=True)
    assert comp_mod._monitor_kwargs(trig) == {"monitor_all_code_locations": True}
    sensor = comp_mod._build_run_status_sensor(
        "x", trig, [comp_mod.LogAction(message="hi")], dg.DefaultSensorStatus.STOPPED)
    assert isinstance(sensor, dg.RunStatusSensorDefinition)
    # a launch_job polls run records instead (run_status_sensor can't target a job by name)
    poll = comp_mod._build_run_status_sensor(
        "x", trig, [comp_mod.LaunchJobAction(job_name="downstream")], dg.DefaultSensorStatus.STOPPED)
    assert [t.job_name for t in poll.targets] == ["downstream"]
    dur = comp_mod.RunDurationTrigger(max_duration_seconds=5, monitor_all_code_locations=True)
    comp_mod._build_run_duration_sensor("d", dur, [], dg.DefaultSensorStatus.STOPPED)


def test_cross_location_monitored_job_kwargs():
    trig = comp_mod.RunStatusTrigger(status="SUCCESS", monitored_jobs=[{"location": "proj_b", "job": "j2010"}])
    (sel,) = comp_mod._monitor_kwargs(trig)["monitored_jobs"]
    assert (sel.location_name, sel.job_name) == ("proj_b", "j2010")


def test_monitor_all_is_exclusive_with_monitored_locations():
    with pytest.raises(Exception, match="monitor_all_code_locations"):
        comp_mod.RunStatusTrigger(status="SUCCESS", monitor_all_code_locations=True, monitored_locations=["a"])


# ---- DBT5: launch_job if_running ----
def test_launch_job_if_running():
    from dagster._core.test_utils import create_run_for_test

    log = logging.getLogger("t")
    tokens = comp_mod._default_tokens("run_success", run_id="r1")
    allow = comp_mod.LaunchJobAction(job_name="nightly")
    skip = comp_mod.LaunchJobAction(job_name="nightly", if_running="skip")
    queue = comp_mod.LaunchJobAction(job_name="nightly", if_running="queue")
    with dg.instance_for_test() as inst:
        assert comp_mod._execute_action(skip, tokens, log, instance=inst) is not None
        create_run_for_test(inst, job_name="nightly", status=dg.DagsterRunStatus.STARTED)
        assert comp_mod._execute_action(skip, tokens, log, instance=inst) is None
        assert comp_mod._execute_action(allow, tokens, log, instance=inst) is not None
        rr = comp_mod._execute_action(queue, tokens, log, instance=inst)
    assert rr.tags[comp_mod.IF_RUNNING_TAG_KEY] == "nightly"
    assert comp_mod.LaunchJobAction(job_name="x").if_running == "allow"


def test_polling_sensor_location_scope():
    class Origin:
        def __init__(self, loc):
            self.location_name = loc

    class Run:
        def __init__(self, loc, job="j"):
            self.remote_job_origin, self.job_name = Origin(loc), job

    class Ctx:
        code_location_origin = Origin("own")

    own = comp_mod.RunStatusTrigger(status="SUCCESS")
    assert comp_mod._run_in_watched_locations(Run("own"), own, Ctx())
    assert not comp_mod._run_in_watched_locations(Run("other"), own, Ctx())
    every = comp_mod.RunStatusTrigger(status="SUCCESS", monitor_all_code_locations=True)
    assert comp_mod._run_in_watched_locations(Run("other"), every, Ctx())
    named = comp_mod.RunStatusTrigger(status="SUCCESS", monitored_locations=["b"], monitored_jobs=[{"location": "c", "job": "j2"}])
    assert comp_mod._run_in_watched_locations(Run("b"), named, Ctx())
    assert comp_mod._run_in_watched_locations(Run("c", "j2"), named, Ctx())
    assert not comp_mod._run_in_watched_locations(Run("c", "j"), named, Ctx())
    assert not comp_mod._run_in_watched_locations(Run("own"), named, Ctx())

"""Run job B after job A: a run_status / run_duration trigger with a launch_job action whose job is
defined elsewhere in the code location (here define_asset_job, the way an asset_job component
defines it). Dagster's run_status_sensor only takes job definitions, so these triggers build a plain
sensor that targets the job by name and polls run records; before, every RunRequest was refused
("RunRequest for a sensor lacking a specified target")."""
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


job_a = dg.define_asset_job("job_a", selection=["a"])
job_b = dg.define_asset_job("job_b", selection=["b"])


def _component(job_name="job_b", when=None, then=None):
    return mod.EventAutomationComponent(
        name="b_after_a",
        when=when or [{"type": "run_status", "status": "SUCCESS", "job_name": "job_a"}],
        then=then or [{"type": "launch_job", "job_name": job_name}],
    )


def _defs(component):
    # with_definition_metadata_update is what the components loader applies to every component's
    # defs; it rebuilds each sensor, so the by-name target must survive it.
    sensor_defs = component.build_defs(None).with_definition_metadata_update(lambda md: {**md, "origin": "test"})
    return dg.Definitions(assets=[a, b], jobs=[job_a, job_b], sensors=list(sensor_defs.sensors))


def _tick_after(defs, sensor_name, job_to_run):
    """Start the sensor's cursor, run `job_to_run`, tick again; return the second tick."""
    repo = defs.get_repository_def()
    sensor = repo.get_sensor_def(sensor_name)
    with dg.instance_for_test() as instance:
        first = sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo))
        assert list(first.run_requests or []) == []  # first tick only starts the cursor
        assert repo.get_job(job_to_run).execute_in_process(instance=instance).success
        second = sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo, cursor=first.cursor))
        third = sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo, cursor=second.cursor))
    return second, third


def test_run_status_launch_job_targets_job_by_name():
    defs = _defs(_component())
    sensor = defs.get_repository_def().get_sensor_def("b_after_a__run_status_0")
    assert [t.job_name for t in sensor.targets] == ["job_b"]
    assert sensor.minimum_interval_seconds == mod.RUN_POLL_INTERVAL_SECONDS
    assert sensor.metadata["origin"].value == "test"


def test_job_a_success_yields_run_request_for_job_b():
    second, third = _tick_after(_defs(_component()), "b_after_a__run_status_0", "job_a")
    [rr] = second.run_requests
    assert rr.job_name == "job_b"
    assert rr.run_key.endswith("-job_b")
    assert list(third.run_requests or []) == []  # the cursor moved on: no second launch


def test_other_job_success_launches_nothing():
    second, _ = _tick_after(_defs(_component()), "b_after_a__run_status_0", "job_b")
    assert list(second.run_requests or []) == []


def test_failure_status_does_not_fire_on_success():
    comp = _component(when=[{"type": "run_status", "status": "FAILURE", "job_name": "job_a"}])
    second, _ = _tick_after(_defs(comp), "b_after_a__run_status_0", "job_a")
    assert list(second.run_requests or []) == []


def test_run_duration_launch_job():
    fires = _component(when=[{"type": "run_duration", "max_duration_seconds": 0, "job_name": "job_a"}])
    defs = _defs(fires)
    (sensor,) = defs.get_repository_def().sensor_defs
    assert [t.job_name for t in sensor.targets] == ["job_b"]
    second, _ = _tick_after(defs, sensor.name, "job_a")
    assert [rr.job_name for rr in second.run_requests] == ["job_b"]

    quiet = _component(when=[{"type": "run_duration", "max_duration_seconds": 3600, "job_name": "job_a"}])
    second, _ = _tick_after(_defs(quiet), sensor.name, "job_a")
    assert list(second.run_requests or []) == []


def test_non_launch_actions_keep_run_status_sensor():
    comp = _component(then=[{"type": "log", "message": "hi"}])
    (sensor,) = comp.build_defs(None).sensors
    assert isinstance(sensor, dg.RunStatusSensorDefinition)


def test_unknown_job_name_fails_when_definitions_load():
    with pytest.raises(dg.DagsterInvalidDefinitionError, match='targets job "no_such_job" which was not found'):
        _defs(_component(job_name="no_such_job")).get_repository_def()


def test_run_finishing_in_the_cursor_second_is_not_missed():
    """Run update times can be stored to the whole second while the cursor keeps a fraction (the first
    tick stores time.time()), and updated_after is strict: a job_a run that finished later in the same
    second as the cursor must still launch job_b, exactly once."""
    import json

    defs = _defs(_component())
    repo = defs.get_repository_def()
    sensor = repo.get_sensor_def("b_after_a__run_status_0")
    with dg.instance_for_test() as instance:
        assert repo.get_job("job_a").execute_in_process(instance=instance).success
        [record] = instance.get_run_records(filters=dg.RunsFilter(job_name="job_a"))
        stored = record.update_timestamp.timestamp()
        # the cursor is a little after the run's stored update time, as when both fall in one second
        cursor = json.dumps({"ts": stored + 0.5, "ids": []})
        tick = sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo, cursor=cursor))
        again = sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo, cursor=tick.cursor))
    [rr] = tick.run_requests
    assert rr.job_name == "job_b"
    assert list(again.run_requests or []) == []  # remembered in the cursor: not launched twice

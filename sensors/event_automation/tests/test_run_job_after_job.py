"""Run job B after job A: a run_status trigger with a launch_job action whose job is defined
elsewhere in the code location (here define_asset_job, the way an asset_job component defines it).
Dagster's run_status_sensor only takes job definitions, so the sensor targets the job by name; before
this, every RunRequest was refused ("RunRequest for a sensor lacking a specified target")."""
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


def _component(job_name="job_b", when=None):
    return mod.EventAutomationComponent(
        name="b_after_a",
        when=when or [{"type": "run_status", "status": "SUCCESS", "job_name": "job_a"}],
        then=[{"type": "launch_job", "job_name": job_name}],
    )


def _defs(component):
    # with_definition_metadata_update is what the components loader applies to every component's
    # defs; it rebuilds each sensor, so the by-name target must survive it.
    sensor_defs = component.build_defs(None).with_definition_metadata_update(lambda md: {**md, "origin": "test"})
    return dg.Definitions(assets=[a, b], jobs=[job_a, job_b], sensors=list(sensor_defs.sensors))


def test_run_status_launch_job_targets_job_by_name():
    defs = _defs(_component())
    sensor = defs.get_repository_def().get_sensor_def("b_after_a__run_status_0")
    assert [t.job_name for t in sensor.targets] == ["job_b"]
    assert isinstance(sensor, dg.RunStatusSensorDefinition)
    assert sensor.metadata["origin"].value == "test"


def test_job_a_success_yields_run_request_for_job_b():
    defs = _defs(_component())
    repo = defs.get_repository_def()
    sensor = repo.get_sensor_def("b_after_a__run_status_0")
    with dg.instance_for_test() as instance:
        # first tick only records the cursor; a run status sensor ignores runs before it started
        cursor = sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo)).cursor
        assert repo.get_job("job_a").execute_in_process(instance=instance).success
        data = sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo, cursor=cursor))
    assert [rr.job_name for rr in data.run_requests] == ["job_b"]


def test_other_job_success_launches_nothing():
    defs = _defs(_component())
    repo = defs.get_repository_def()
    sensor = repo.get_sensor_def("b_after_a__run_status_0")
    with dg.instance_for_test() as instance:
        cursor = sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo)).cursor
        assert repo.get_job("job_b").execute_in_process(instance=instance).success
        data = sensor.evaluate_tick(dg.build_sensor_context(instance=instance, repository_def=repo, cursor=cursor))
    assert list(data.run_requests or []) == []


def test_run_duration_launch_job_targets_job_by_name():
    comp = _component(when=[{"type": "run_duration", "max_duration_seconds": 60, "job_name": "job_a"}])
    defs = _defs(comp)
    (sensor,) = defs.get_repository_def().sensor_defs
    assert [t.job_name for t in sensor.targets] == ["job_b"]


def test_unknown_job_name_fails_when_definitions_load():
    with pytest.raises(dg.DagsterInvalidDefinitionError, match='targets job "no_such_job" which was not found'):
        _defs(_component(job_name="no_such_job")).get_repository_def()

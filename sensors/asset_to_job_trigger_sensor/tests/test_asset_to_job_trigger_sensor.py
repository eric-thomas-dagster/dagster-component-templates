import importlib.util
import pathlib

import dagster as dg
import pytest


def _load_component_module():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "asset_to_job_trigger_sensor_component", here / "component.py"
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mod = _load_component_module()
AssetToJobTriggerSensorComponent = mod.AssetToJobTriggerSensorComponent


def _component(**overrides):
    attrs = dict(
        sensor_name="test_trigger_sensor",
        monitored_selection=["upstream/a"],
        job_name="downstream_job",
    )
    attrs.update(overrides)
    return AssetToJobTriggerSensorComponent(**attrs)


def test_explicit_list_selection_builds_a_real_sensor():
    comp = _component()
    defs = comp.build_defs(context=None)
    (sensor,) = defs.sensors
    assert sensor.name == "test_trigger_sensor"


def test_selection_dsl_resolves_against_real_sibling_assets():
    """Exercises the real AssetSelection.from_string() path (group:), not
    just the explicit-list fast path -- against a real dg.Definitions
    object, the same resolution build_defs() uses."""

    @dg.asset(group_name="electricera_snowpipes")
    def site_details_pipe():
        ...

    @dg.asset(group_name="other")
    def unrelated():
        ...

    sibling_defs = dg.Definitions(assets=[site_details_pipe, unrelated])
    discovered_keys = [
        key.to_user_string() for a in sibling_defs.assets for key in a.keys
    ]

    matched = mod._resolve_selection("group:electricera_snowpipes", discovered_keys, sibling_defs)
    assert matched == ["site_details_pipe"]


def test_empty_match_raises_clear_error():
    comp = _component(monitored_selection="tag:nope=nope")
    with pytest.raises(ValueError, match="matched no assets"):
        comp.build_defs(context=None)


def test_invalid_default_status_raises():
    comp = _component(default_status="bogus")
    with pytest.raises(ValueError, match="default_status"):
        comp.build_defs(context=None)


def test_sensor_fires_run_request_when_monitored_asset_materializes():
    @dg.asset(key=dg.AssetKey(["upstream", "a"]))
    def upstream_a():
        ...

    @dg.job(name="downstream_job")
    def downstream_job():
        ...

    comp = _component(monitored_selection=["upstream/a"], job_name="downstream_job", default_status="running")
    defs = comp.build_defs(context=None)
    (sensor,) = defs.sensors

    full_defs = dg.Definitions(assets=[upstream_a], jobs=[downstream_job], sensors=[sensor])
    instance = dg.DagsterInstance.ephemeral()
    monitored = dg.AssetSelection.assets(dg.AssetKey(["upstream", "a"]))

    # No materialization yet -- sensor should find nothing to fire on.
    context = dg.build_multi_asset_sensor_context(
        monitored_assets=monitored, instance=instance, definitions=full_defs,
    )
    run_requests = list(sensor(context))
    assert run_requests == []

    # Materialize the monitored asset for real, then re-evaluate.
    dg.materialize([upstream_a], instance=instance)
    context = dg.build_multi_asset_sensor_context(
        monitored_assets=monitored, instance=instance, definitions=full_defs,
    )
    run_requests = list(sensor(context))
    assert len(run_requests) == 1
    assert run_requests[0].job_name == "downstream_job"


class _ExplosiveLoadContext:
    """A ComponentLoadContext stand-in whose build_defs() always raises -- proves sibling-asset
    discovery is skipped entirely (not just tolerated) when monitored_selection is already an
    explicit key list, matching real-world reports of a 'Could not discover sibling assets
    (RecursionError)' warning firing even when discovery was never actually needed."""

    class _FakePath:
        @property
        def parent(self):
            return "fake_parent"

    path = _FakePath()

    def build_defs(self, path):
        raise RecursionError("sibling-asset discovery must not be attempted for an explicit monitored_selection list")


def test_explicit_list_selection_skips_sibling_discovery():
    comp = _component()
    defs = comp.build_defs(context=_ExplosiveLoadContext())
    assert defs.sensors


# ---- the sensor targets its job (Dagster accepts the RunRequest at tick time) ----

def _two_asset_setup(**overrides):
    @dg.asset(key=dg.AssetKey(["upstream", "a"]))
    def upstream_a():
        return 1

    @dg.asset(key=dg.AssetKey(["upstream", "b"]))
    def upstream_b():
        return 2

    @dg.op
    def do_work():
        return None

    # The job lives elsewhere in the same Definitions -- the sensor only knows its name.
    @dg.job(name="downstream_job")
    def downstream_job():
        do_work()

    comp = _component(monitored_selection=["upstream/a", "upstream/b"], **overrides)
    (sensor,) = comp.build_defs(context=None).sensors
    defs = dg.Definitions(assets=[upstream_a, upstream_b], jobs=[downstream_job], sensors=[sensor])
    return defs, upstream_a, upstream_b


def _tick(defs, instance, cursor=None):
    """Evaluate the sensor the way the sensor daemon does (evaluate_tick resolves RunRequests
    against the sensor's targets -- calling the sensor directly skips that check)."""
    sensor = defs.get_repository_def().get_sensor_def("test_trigger_sensor")
    ctx = dg.build_multi_asset_sensor_context(
        monitored_assets=[dg.AssetKey(["upstream", "a"]), dg.AssetKey(["upstream", "b"])],
        instance=instance, definitions=defs, cursor=cursor,
    )
    return sensor.evaluate_tick(ctx)


def test_sensor_declares_its_job_as_target():
    comp = _component()
    (sensor,) = comp.build_defs(context=None).sensors
    assert [t.job_name for t in sensor.targets] == ["downstream_job"]


def test_evaluate_tick_accepts_run_request_for_job_defined_elsewhere():
    defs, upstream_a, _ = _two_asset_setup()
    instance = dg.DagsterInstance.ephemeral()
    assert _tick(defs, instance).run_requests == []
    dg.materialize([upstream_a], instance=instance)
    result = _tick(defs, instance)  # raised "lacking a specified target" before the fix
    assert len(result.run_requests) == 1
    assert result.run_requests[0].job_name == "downstream_job"
    # The job really resolves and runs.
    job = defs.get_job_def("downstream_job")
    assert job.execute_in_process(instance=instance).success


def test_require_all_false_fires_on_any_asset():
    defs, upstream_a, _ = _two_asset_setup()
    instance = dg.DagsterInstance.ephemeral()
    dg.materialize([upstream_a], instance=instance)
    assert len(_tick(defs, instance).run_requests) == 1


def test_require_all_waits_for_every_asset():
    defs, upstream_a, upstream_b = _two_asset_setup(require_all=True)
    instance = dg.DagsterInstance.ephemeral()

    dg.materialize([upstream_a], instance=instance)
    first = _tick(defs, instance)
    assert first.run_requests == []
    assert "waiting on upstream/b" in (first.skip_message or "")

    dg.materialize([upstream_b], instance=instance)
    second = _tick(defs, instance, cursor=first.cursor)
    assert len(second.run_requests) == 1
    assert second.run_requests[0].job_name == "downstream_job"

    # Cursors advanced: one more materialization of only one asset doesn't fire again.
    dg.materialize([upstream_a], instance=instance)
    third = _tick(defs, instance, cursor=second.cursor)
    assert third.run_requests == []

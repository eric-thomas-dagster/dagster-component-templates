"""Submit -> collector sensor -> collect, run for real against a local Dagster instance.

The external system is an in-memory fake (jobs finish after N polls); everything on the Dagster
side -- the asset, the sensor, observations, run tags, automation evaluation -- is real.
"""
import time

import dagster as dg
import pytest

from .conftest import Harness, load_component_module, make_fake_backend

mod = load_component_module()


@pytest.fixture
def fake(monkeypatch):
    backend_cls, jobs = make_fake_backend(mod)
    monkeypatch.setitem(mod._BACKENDS, "dbt_cloud", backend_cls)
    return backend_cls, jobs


def _harness(instance, **attrs):
    return Harness(mod, instance, **{"asset_name": "orders", "backend": "dbt_cloud", "dbt_cloud": {}, **attrs})


def test_submit_run_ends_without_materializing_then_collect_materializes(instance, fake):
    _, jobs = fake
    h = _harness(instance)
    submit = h.run(tags={"team": "data"})
    assert submit.success
    assert len(jobs) == 1 and h.materializations() == []

    assert h.tick() == []  # still running
    [request] = h.tick()
    assert request.tags["deferred/phase"] == "collect"
    assert request.tags["team"] == "data", "user tags carry over to the collect run"

    collect = h.collect(request)
    assert collect.success
    [mat] = h.materializations()
    assert mat.run_id == collect.run_id
    assert mat.asset_materialization.metadata["job_id"].value == "job-1"
    assert h.tick() == []


def test_failed_job_fails_the_collect_run_and_does_not_block_resubmission(instance, fake):
    backend_cls, jobs = fake
    backend_cls.polls_to_finish, backend_cls.outcome = 1, mod.FAILED
    h = _harness(instance)
    h.run()
    [request] = h.tick()
    assert not h.collect(request).success
    assert h.materializations() == []
    h.run()
    assert len(jobs) == 2


def test_second_request_while_running_is_skipped(instance, fake):
    backend_cls, jobs = fake
    backend_cls.polls_to_finish = 10
    h = _harness(instance)
    h.run()
    assert h.run().success
    assert len(jobs) == 1


def test_finished_job_whose_collect_run_never_started_does_not_block(instance, fake):
    backend_cls, jobs = fake
    backend_cls.polls_to_finish = 1
    h = _harness(instance)
    h.run()
    assert h.tick()  # collect requested, but never launched
    h.run()
    assert len(jobs) == 2


def test_partitions_are_collected_separately_with_partition_tokens(instance, fake):
    backend_cls, jobs = fake
    backend_cls.polls_to_finish = 1
    h = _harness(instance, partition_type="daily", partition_start="2026-12-01")
    h.run(partition_key="2026-12-01")
    h.run(partition_key="2026-12-02")
    assert jobs["job-1"]["tokens"]["partition_date"] == "2026-12-01"
    requests = h.tick()
    assert sorted(r.partition_key for r in requests) == ["2026-12-01", "2026-12-02"]
    for request in requests:
        assert h.collect(request).success
    assert len(h.materializations("2026-12-01")) == 1
    assert len(h.materializations("2026-12-02")) == 1


def test_timeout_cancels_the_job_and_fails(instance, fake, monkeypatch):
    backend_cls, jobs = fake
    backend_cls.polls_to_finish = 100
    h = _harness(instance, timeout_seconds=60)
    h.run()
    real_time = time.time
    monkeypatch.setattr(mod.time, "time", lambda: real_time() + 120)
    [request] = h.tick()
    assert request.tags["deferred/state"] == mod.TIMED_OUT
    assert not h.collect(request).success
    assert jobs["job-1"]["canceled"]


def test_backfill_runs_wait_in_process_and_the_sensor_ignores_them(instance, fake):
    backend_cls, _ = fake
    backend_cls.polls_to_finish = 3
    h = _harness(instance, wait_poll_interval_seconds=0)
    result = h.run(tags={"dagster/backfill": "abc"})
    assert result.success
    [mat] = h.materializations()
    assert mat.run_id == result.run_id
    assert h.tick() == []


def test_poll_outage_keeps_jobs_pending(instance, fake):
    backend_cls, _ = fake
    backend_cls.polls_to_finish = 1
    h = _harness(instance)
    h.run()
    original = backend_cls.poll
    backend_cls.poll = lambda self, handle: (_ for _ in ()).throw(RuntimeError("api down"))
    assert h.tick() == []
    backend_cls.poll = original
    [request] = h.tick()
    assert request.tags["deferred/handle"] == '{"job_id": "job-1"}'


def test_submit_does_not_trigger_downstream_automation(instance, fake):
    backend_cls, _ = fake
    backend_cls.polls_to_finish = 10
    h = _harness(instance)

    @dg.asset(deps=[h.key], automation_condition=dg.AutomationCondition.eager())
    def downstream(): ...

    h.run()
    obs = instance.fetch_observations(h.key, limit=1).records
    assert mod.HANDLE_KEY in obs[0].asset_observation.metadata
    result = dg.evaluate_automation_conditions(defs=dg.Definitions(assets=[h.asset, downstream]), instance=instance)
    assert result.total_requested == 0


def test_unset_credential_env_vars_do_not_break_load():
    component = mod.DeferredExternalJobComponent(
        asset_name="x", backend="databricks",
        databricks={"host": "https://dbc", "token_env_var": "NOT_SET_ANYWHERE", "job_id": 1},
    )
    assert component.build_defs(None).get_repository_def().assets_defs_by_key

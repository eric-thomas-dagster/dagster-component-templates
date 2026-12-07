"""Tests for existing_job_name: let a CronScheduleComponent target a job DEFINED
ELSEWHERE (e.g. by an AssetJobComponent instance) by its bare name string, instead of
this component building its own job over an asset selection.

Why this exists: two component instances that both build a job over the same asset
selection (two cron_schedule instances, or cron_schedule + asset_job) collide on the
job's name. The fix is Dagster's own by-name job reference: `ScheduleDefinition(job_name=...)`,
which Dagster resolves against the repository's ACTUAL job definitions at tick-evaluation
time -- confirmed live via `ScheduleDefinition._target.job_name` plus the real
`repository_def.get_job(job_name)` lookup inside `ScheduleDefinition.evaluate_tick`
(dagster._core.definitions.schedule_definition) -- not a new job object built here.
"""
import importlib.util
import pathlib

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("cron_schedule_component_existing_job", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

CronScheduleComponent = _mod.CronScheduleComponent

_ASSET_JOB_PY = _HERE.parent / "asset_job" / "component.py"
_aj_spec = importlib.util.spec_from_file_location("asset_job_component_for_cron_test", _ASSET_JOB_PY)
assert _aj_spec is not None and _aj_spec.loader is not None
_aj_mod = importlib.util.module_from_spec(_aj_spec)
_aj_spec.loader.exec_module(_aj_mod)

AssetJobComponent = _aj_mod.AssetJobComponent


def _comp(**kw):
    kw.setdefault("schedule_name", "s")
    return CronScheduleComponent(**kw)


@pytest.fixture
def two_assets():
    @dg.asset(name="orders")
    def orders():
        return 1

    @dg.asset(name="returns")
    def returns():
        return 2

    return orders, returns


# ---- mutual-exclusivity validation ----

def test_existing_job_name_rejects_asset_keys():
    with pytest.raises(ValueError, match="asset_keys/asset_check_keys"):
        _comp(existing_job_name="external_job", asset_keys=["orders"])


def test_existing_job_name_rejects_asset_check_keys():
    with pytest.raises(ValueError, match="asset_keys/asset_check_keys"):
        _comp(existing_job_name="external_job", asset_check_keys=["orders:row_count_check"])


def test_existing_job_name_rejects_job_name():
    with pytest.raises(ValueError, match="existing_job_name and job_name are mutually exclusive"):
        _comp(existing_job_name="external_job", job_name="my_own_job", cron_expression="0 9 * * *")


def test_existing_job_name_rejects_cadence_once():
    with pytest.raises(ValueError, match="cadence='once'"):
        _comp(existing_job_name="external_job", cadence="once")


def test_existing_job_name_rejects_partition_type():
    with pytest.raises(ValueError, match="partition_type/partition_dimensions"):
        _comp(existing_job_name="external_job", partition_type="daily", partition_start="2026-01-01")


def test_existing_job_name_requires_cron_expression():
    comp = _comp(existing_job_name="external_job")
    with pytest.raises(ValueError, match="cron_expression is required"):
        comp.build_defs(None)


# ---- existing_job_name mode: builds no job, references by name ----

def test_existing_job_name_builds_no_job():
    comp = _comp(existing_job_name="external_job", cron_expression="0 9 * * *")
    defs = comp.build_defs(None)
    assert list(defs.jobs) == []
    sched = list(defs.schedules)[0]
    assert sched.job_name == "external_job"


def test_existing_job_name_fires_the_externally_defined_job(two_assets):
    """Construct the job in ONE place (AssetJobComponent, selecting `returns`) and the
    schedule in ANOTHER (CronScheduleComponent, no asset_keys of its own), referencing
    it purely by name. Confirm the merged Definitions resolves the schedule to the
    actual externally-defined job -- not some job this component built -- and that a
    real tick evaluation fires a run request that resolves to it."""
    orders, returns = two_assets

    other_job = AssetJobComponent(job_name="external_job", asset_keys=["returns"]).build_defs(None)
    job = list(other_job.jobs)[0]
    assert job.name == "external_job"

    sched_defs = _comp(existing_job_name="external_job", cron_expression="0 9 * * *").build_defs(None)
    assert list(sched_defs.jobs) == []
    sched = list(sched_defs.schedules)[0]

    full_defs = dg.Definitions(assets=[orders, returns], jobs=[job], schedules=[sched])
    repo_def = full_defs.get_repository_def()

    # Resolved at repository (Definitions-merge) load time against the job ACTUALLY
    # defined by the other component instance -- confirms no name collision / no
    # shadow job built by the schedule itself.
    resolved_job = repo_def.get_job("external_job")
    assert resolved_job.name == "external_job"
    assert {k.to_user_string() for k in resolved_job.asset_layer.asset_graph.get_all_asset_keys()} == {"returns"}

    with dg.instance_for_test() as instance:
        ctx = dg.build_schedule_context(instance=instance, repository_def=repo_def)
        data = sched.evaluate_tick(ctx)
        assert len(data.run_requests) == 1

        # Execute the RESOLVED job (the real artifact of "which job fires") directly --
        # `job` itself is an UnresolvedAssetJobDefinition and can't run standalone.
        out = resolved_job.execute_in_process(instance=instance)
        assert out.success
        assert out.asset_materializations_for_node("returns")


# ---- existing asset_keys / asset_check_keys mode: unchanged (no regression) ----

def test_asset_keys_mode_still_builds_its_own_job(two_assets):
    orders, _returns = two_assets
    comp = _comp(cron_expression="0 9 * * *", asset_keys=["orders"])
    defs = comp.build_defs(None)
    jobs = list(defs.jobs)
    assert len(jobs) == 1
    assert jobs[0].name == "s_job"
    sched = list(defs.schedules)[0]
    assert sched.job_name == "s_job"

    full_defs = dg.Definitions(assets=[orders], jobs=jobs, schedules=[sched])
    with dg.instance_for_test() as instance:
        ctx = dg.build_schedule_context(instance=instance, repository_def=full_defs.get_repository_def())
        data = sched.evaluate_tick(ctx)
        assert len(data.run_requests) == 1


def test_asset_check_keys_mode_still_works_unchanged():
    comp = _comp(cron_expression="0 9 * * *", asset_check_keys=["orders:row_count_check"])
    defs = comp.build_defs(None)
    jobs = list(defs.jobs)
    assert len(jobs) == 1
    sched = list(defs.schedules)[0]
    assert sched.job_name == jobs[0].name

"""AF19 / CM5 / CM21 / DBT5: the partition comes from the tick (not the wall clock), start_date /
only_on_dates gates, restricted-day crons with daily partitions, and if_running."""
import datetime
import importlib.util
import pathlib

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("cron_schedule_component_tick", _HERE / "component.py")
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
CronScheduleComponent = _mod.CronScheduleComponent

UTC = datetime.timezone.utc


def _comp(**kw):
    kw.setdefault("schedule_name", "s")
    kw.setdefault("asset_keys", ["orders"])
    return CronScheduleComponent(**kw)


def _tick(comp, when, instance, extra_jobs=()):
    defs = comp.build_defs(None)
    sched = list(defs.schedules)[0]
    pd = None
    if comp.partition_type:
        pd = _mod._build_partitions_def(
            comp.partition_type, comp.partition_start, None, None, None,
            cron_schedule=comp.partition_cron_schedule, end_offset=comp.partition_end_offset,
        )

    @dg.asset(name="orders", partitions_def=pd)
    def orders():
        return 1

    repo = dg.Definitions(assets=[orders], jobs=[*defs.jobs, *extra_jobs], schedules=[sched]).get_repository_def()
    return sched.evaluate_tick(dg.build_schedule_context(
        instance=instance, scheduled_execution_time=when, repository_def=repo))


# ---- AF19: partition from the tick ----
def test_daily_partition_comes_from_a_past_tick_not_the_wall_clock():
    comp = _comp(cron_expression="0 18 * * *", partition_type="daily", partition_start="2026-01-01",
                 add_logical_date_tag=True)
    with dg.instance_for_test() as inst:
        data = _tick(comp, datetime.datetime(2026, 3, 10, 18, tzinfo=UTC), inst)
    rr = data.run_requests[0]
    assert rr.partition_key == "2026-03-09"
    assert rr.tags["logical_date"].startswith("2026-03-09")


def test_cron_partition_type_uses_the_tick():
    comp = _comp(cron_expression="0 18 * * 1-5", partition_type="cron", partition_start="2026-01-01",
                 partition_cron_schedule="0 0 * * 1-5")
    with dg.instance_for_test() as inst:
        # Tuesday 2026-03-10 18:00 -> last completed weekday window started Monday 03-09
        data = _tick(comp, datetime.datetime(2026, 3, 10, 18, tzinfo=UTC), inst)
    assert data.run_requests[0].partition_key == "2026-03-09"


def test_tick_before_the_first_partition_is_skipped():
    comp = _comp(cron_expression="0 18 * * *", partition_type="daily", partition_start="2026-01-01",
                 add_logical_date_tag=True)
    with dg.instance_for_test() as inst:
        data = _tick(comp, datetime.datetime(2025, 12, 1, 18, tzinfo=UTC), inst)
    assert data.run_requests == []


# ---- CM21: restricted-day crons with daily partitions ----
def test_weekday_cron_with_daily_partitions_targets_the_tick():
    comp = _comp(cron_expression="0 6 * * 1-5", partition_type="daily", partition_start="2026-01-01")
    with dg.instance_for_test() as inst:
        data = _tick(comp, datetime.datetime(2026, 3, 9, 6, tzinfo=UTC), inst)  # Monday
    assert data.run_requests[0].partition_key == "2026-03-08"  # last completed day as of the tick


def test_weekday_cron_with_end_offset_1_targets_the_ticks_own_day():
    comp = _comp(cron_expression="0 6 * * 1-5", partition_type="daily", partition_start="2026-01-01",
                 partition_end_offset=1)
    with dg.instance_for_test() as inst:
        data = _tick(comp, datetime.datetime(2026, 3, 9, 6, tzinfo=UTC), inst)
    assert data.run_requests[0].partition_key == "2026-03-09"


def test_month_day_cron_with_daily_partitions_builds_a_plain_cron_schedule():
    comp = _comp(cron_expression="30 2 1,15 * *", partition_type="daily", partition_start="2026-01-01")
    sched = list(comp.build_defs(None).schedules)[0]
    assert sched.cron_schedule == "30 2 1,15 * *"


def test_daily_partitions_still_reject_more_than_once_a_day():
    with pytest.raises(Exception, match="once per day"):
        _comp(cron_expression="*/5 6 * * *", partition_type="daily", partition_start="2026-01-01").build_defs(None)


# ---- CM5: start_date / only_on_dates ----
def test_start_date_skips_earlier_ticks():
    comp = _comp(cron_expression="0 9 * * *", start_date="2026-03-01")
    with dg.instance_for_test() as inst:
        before = _tick(comp, datetime.datetime(2026, 2, 28, 9, tzinfo=UTC), inst)
        after = _tick(comp, datetime.datetime(2026, 3, 1, 9, tzinfo=UTC), inst)
    assert before.run_requests == [] and "start_date" in before.skip_message
    assert len(after.run_requests) == 1


def test_only_on_dates_runs_only_on_listed_dates():
    comp = _comp(cron_expression="0 9 * * *", only_on_dates="2026-03-02, 2026-03-16")
    with dg.instance_for_test() as inst:
        hit = _tick(comp, datetime.datetime(2026, 3, 16, 9, tzinfo=UTC), inst)
        miss = _tick(comp, datetime.datetime(2026, 3, 3, 9, tzinfo=UTC), inst)
    assert len(hit.run_requests) == 1
    assert miss.run_requests == [] and "only_on_dates" in miss.skip_message


def test_only_on_dates_with_partitions():
    comp = _comp(cron_expression="0 9 * * *", partition_type="daily", partition_start="2026-01-01",
                 only_on_dates=["2026-03-16"])
    with dg.instance_for_test() as inst:
        assert _tick(comp, datetime.datetime(2026, 3, 16, 9, tzinfo=UTC), inst).run_requests[0].partition_key == "2026-03-15"
        assert _tick(comp, datetime.datetime(2026, 3, 17, 9, tzinfo=UTC), inst).run_requests == []


def test_skip_dates_runs_on_every_other_date():
    comp = _comp(cron_expression="0 9 * * *", skip_dates="2026-03-16, 2026-12-25")
    with dg.instance_for_test() as inst:
        skipped = _tick(comp, datetime.datetime(2026, 3, 16, 9, tzinfo=UTC), inst)
        other = _tick(comp, datetime.datetime(2026, 3, 17, 9, tzinfo=UTC), inst)
    assert skipped.run_requests == [] and "skip_dates" in skipped.skip_message
    assert len(other.run_requests) == 1


def test_bad_skip_date_rejected():
    with pytest.raises(Exception, match="skip_dates"):
        _comp(cron_expression="0 9 * * *", skip_dates=["25/12/2026"])


def test_bad_only_on_date_rejected():
    with pytest.raises(Exception, match="only_on_dates"):
        _comp(cron_expression="0 9 * * *", only_on_dates=["03/16/2026"])


# ---- DBT5: if_running ----
def test_if_running_skip_skips_while_the_job_has_an_active_run():
    from dagster._core.test_utils import create_run_for_test
    comp = _comp(cron_expression="0 9 * * *", if_running="skip")
    when = datetime.datetime(2026, 3, 16, 9, tzinfo=UTC)
    with dg.instance_for_test() as inst:
        assert len(_tick(comp, when, inst).run_requests) == 1
        create_run_for_test(inst, job_name="s_job", status=dg.DagsterRunStatus.SUCCESS)
        assert len(_tick(comp, when, inst).run_requests) == 1  # finished runs don't count
        create_run_for_test(inst, job_name="other_job", status=dg.DagsterRunStatus.STARTED)
        assert len(_tick(comp, when, inst).run_requests) == 1  # another job's run doesn't count
        create_run_for_test(inst, job_name="s_job", status=dg.DagsterRunStatus.STARTED)
        data = _tick(comp, when, inst)
    assert data.run_requests == [] and "if_running" in data.skip_message


def test_if_running_skip_with_existing_job_name():
    from dagster._core.test_utils import create_run_for_test
    comp = CronScheduleComponent(schedule_name="s", cron_expression="0 9 * * *",
                                 existing_job_name="nightly", if_running="skip")
    with dg.instance_for_test() as inst:
        create_run_for_test(inst, job_name="nightly", status=dg.DagsterRunStatus.STARTED)
        nightly = dg.define_asset_job("nightly", selection=["orders"])
        assert _tick(comp, datetime.datetime(2026, 3, 16, 9, tzinfo=UTC), inst, [nightly]).run_requests == []


def test_if_running_queue_tags_runs_with_the_job():
    comp = _comp(cron_expression="0 9 * * *", if_running="queue", tags={"team": "x"})
    sched = list(comp.build_defs(None).schedules)[0]
    assert sched.tags[_mod.IF_RUNNING_TAG_KEY] == "s_job"
    assert sched.tags["team"] == "x"
    comp2 = _comp(cron_expression="0 9 * * *", if_running="queue", add_logical_date_tag=True)
    with dg.instance_for_test() as inst:
        rr = _tick(comp2, datetime.datetime(2026, 3, 16, 9, tzinfo=UTC), inst).run_requests[0]
    assert rr.tags[_mod.IF_RUNNING_TAG_KEY] == "s_job"


def test_if_running_default_allow_and_bad_value():
    assert _comp(cron_expression="0 9 * * *").if_running == "allow"
    with pytest.raises(Exception, match="if_running"):
        _comp(cron_expression="0 9 * * *", if_running="wait")

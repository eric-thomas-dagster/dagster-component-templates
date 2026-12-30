"""CronScheduleComponent: holiday-aware calendar_condition (holidays / holiday_calendar), the
widened calendar_condition vocabulary (business_day, day_of_month:N, weekdays, ...), and the
run_config field. Same evaluate_tick pattern as test_calendar_condition.py."""
import datetime
import importlib.util
import pathlib
import sys

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("cron_schedule_component_holidays", _HERE / "component.py")
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

CronScheduleComponent = _mod.CronScheduleComponent
_matches = _mod._calendar_condition_matches


def _comp(**kw):
    kw.setdefault("schedule_name", "s")
    kw.setdefault("asset_keys", ["orders"])
    return CronScheduleComponent(**kw)


@pytest.fixture
def asset_def():
    @dg.asset(name="orders")
    def orders():
        return 1
    return orders


def _tick(comp, asset_def, when):
    defs = comp.build_defs(None)
    sched = list(defs.schedules)[0]
    job = list(defs.jobs)[0]
    dg.Definitions(assets=[asset_def], jobs=[job], schedules=[sched])
    with dg.instance_for_test() as instance:
        ctx = dg.build_schedule_context(instance=instance, scheduled_execution_time=when)
        return sched.evaluate_tick(ctx)


def _utc(y, m, d, hh=23):
    return datetime.datetime(y, m, d, hh, tzinfo=datetime.timezone.utc)


# ---- acceptance: last_business_day_of_month + holidays ["2026-12-31"] ----
def test_evaluate_tick_last_business_day_with_holiday(asset_def):
    comp = _comp(
        cron_expression="0 23 26-31 * *", calendar_condition="last_business_day_of_month",
        holidays=["2026-12-31"],
    )
    fired = _tick(comp, asset_def, _utc(2026, 12, 30))
    assert len(fired.run_requests) == 1
    skipped = _tick(comp, asset_def, _utc(2026, 12, 31))
    assert skipped.run_requests == []
    assert "calendar_condition" in skipped.skip_message


def test_without_holidays_behaviour_is_unchanged(asset_def):
    comp = _comp(cron_expression="0 23 26-31 * *", calendar_condition="last_business_day_of_month")
    assert len(_tick(comp, asset_def, _utc(2026, 12, 31)).run_requests) == 1
    assert _tick(comp, asset_def, _utc(2026, 12, 30)).run_requests == []


# ---- widened vocabulary ----
def test_vocabulary_unit():
    d = datetime.date
    assert _matches("day_of_month:-2", d(2026, 2, 27)) is True
    assert _matches("day_of_month:-2", d(2026, 2, 28)) is False
    assert _matches("day_of_month:15", d(2026, 3, 15)) is True
    assert _matches("business_day", d(2026, 12, 14)) is True  # Monday
    assert _matches("business_day", d(2026, 12, 13)) is False  # Sunday
    assert _matches("business_day", d(2026, 12, 24), {"2026-12-24"}) is False
    assert _matches("mon", d(2026, 12, 14)) is True
    assert _matches("Friday", d(2026, 12, 18)) is True
    assert _matches("weekend", d(2026, 12, 19)) is True
    assert _matches("month_start", d(2026, 12, 1)) is True
    assert _matches("month_end", d(2026, 2, 28)) is True
    assert _matches("holiday", d(2026, 12, 24), {"2026-12-24"}) is True
    # first business day skips a holiday on the 1st
    assert _matches("first_business_day_of_month", d(2026, 1, 1)) is True
    assert _matches("first_business_day_of_month", d(2026, 1, 1), {"2026-01-01"}) is False
    assert _matches("first_business_day", d(2026, 1, 2), {"2026-01-01"}) is True


def test_business_day_condition_skips_holiday_ticks(asset_def):
    comp = _comp(cron_expression="0 9 * * *", calendar_condition="business_day", holidays=["2026-12-24"])
    assert _tick(comp, asset_def, _utc(2026, 12, 24, 9)).run_requests == []
    assert len(_tick(comp, asset_def, _utc(2026, 12, 23, 9)).run_requests) == 1


def test_unknown_condition_lists_vocabulary():
    with pytest.raises(ValueError, match="day_of_month:N"):
        _comp(cron_expression="0 9 * * *", calendar_condition="month_ending")
    with pytest.raises(ValueError, match="day_of_month:N needs"):
        _comp(cron_expression="0 9 * * *", calendar_condition="day_of_month:0")


def test_holidays_require_calendar_condition():
    with pytest.raises(ValueError, match="only affect calendar_condition"):
        _comp(cron_expression="0 9 * * *", holidays=["2026-12-24"])


def test_bad_holiday_date():
    with pytest.raises(ValueError, match="ISO"):
        _comp(cron_expression="0 9 * * *", calendar_condition="business_day", holidays=["24.12.2026"])


def test_holiday_condition_needs_a_source():
    with pytest.raises(ValueError, match="needs holidays"):
        _comp(cron_expression="0 9 * * *", calendar_condition="holiday")


def test_holiday_calendar(asset_def):
    pytest.importorskip("holidays")
    comp = _comp(cron_expression="0 9 * * *", calendar_condition="business_day", holiday_calendar="DE-BY")
    assert _tick(comp, asset_def, _utc(2026, 1, 6, 9)).run_requests == []  # Epiphany (Bavaria)
    assert len(_tick(comp, asset_def, _utc(2026, 1, 7, 9)).run_requests) == 1
    with pytest.raises(ValueError, match="unknown country"):
        _comp(cron_expression="0 9 * * *", calendar_condition="business_day", holiday_calendar="XX")


def test_holiday_calendar_without_package(monkeypatch):
    monkeypatch.setitem(sys.modules, "holidays", None)
    with pytest.raises(ValueError, match="pip install holidays"):
        _comp(cron_expression="0 9 * * *", calendar_condition="business_day", holiday_calendar="DE")
    # at tick time a broken calendar falls back to the explicit dates
    assert _mod._holiday_set(datetime.date(2026, 12, 1), ["2026-12-24"], "DE") == {"2026-12-24"}


# ---- run_config ----
_RC = {"ops": {"orders": {"config": {"mode": "full"}}}}


def test_run_config_on_plain_schedule(asset_def):
    comp = _comp(cron_expression="0 2 * * *", run_config=_RC)
    data = _tick(comp, asset_def, _utc(2026, 12, 14, 2))
    assert data.run_requests[0].run_config == _RC


def test_run_config_on_advanced_schedule(asset_def):
    comp = _comp(cron_expression="0 23 26-31 * *", calendar_condition="last_business_day_of_month", run_config=_RC)
    data = _tick(comp, asset_def, _utc(2026, 12, 31))
    assert data.run_requests[0].run_config == _RC


def test_run_config_unset_is_empty(asset_def):
    data = _tick(_comp(cron_expression="0 2 * * *"), asset_def, _utc(2026, 12, 14, 2))
    assert data.run_requests[0].run_config == {}


def test_run_config_on_once_sensor():
    comp = _comp(cadence="once", run_config=_RC)
    sensor = list(comp.build_defs(None).sensors)[0]
    with dg.instance_for_test() as instance:
        result = sensor.evaluate_tick(dg.build_sensor_context(instance=instance))
    assert result.run_requests[0].run_config == _RC


def test_run_config_partitioned_requires_cron():
    comp = _comp(partition_type="daily", partition_start="2020-01-01", run_config=_RC)
    with pytest.raises(ValueError, match="run_config"):
        comp.build_defs(None)
    defs = _comp(partition_type="daily", partition_start="2020-01-01", cron_expression="0 1 * * *", run_config=_RC).build_defs(None)
    assert list(defs.schedules)[0].cron_schedule == "0 1 * * *"


# ---- move_to_business_day ----
def _days(cond, move, year, holidays=()):
    day, out = datetime.date(year, 1, 1), []
    while day.year == year:
        if _mod._calendar_day_matches(cond, day, set(holidays), move):
            out.append(day.isoformat())
        day += datetime.timedelta(days=1)
    return out


def test_move_to_the_next_business_day():
    got = _days("day_of_month:15", "next", 2026, ["2026-05-15"])
    assert got == ["2026-01-15", "2026-02-16", "2026-03-16", "2026-04-15", "2026-05-18", "2026-06-15",
                   "2026-07-15", "2026-08-17", "2026-09-15", "2026-10-15", "2026-11-16", "2026-12-15"]


def test_move_to_the_previous_business_day_and_across_a_month():
    assert _days("day_of_month:15", "previous", 2026)[1:3] == ["2026-02-13", "2026-03-13"]
    ends = _days("month_end", "next", 2026)
    assert "2026-03-02" in ends and "2026-02-28" not in ends  # Saturday 28 February


def test_move_a_weekday_past_a_holiday():
    mondays = _days("mon", "next", 2026, ["2026-05-25"])
    assert "2026-05-25" not in mondays and "2026-05-26" in mondays and len(mondays) == 52


def test_move_gates_the_schedule(asset_def):
    comp = _comp(cron_expression="0 2 * * *", calendar_condition="day_of_month:15", move_to_business_day="next")
    ran = [d for d in range(13, 19) if _tick(comp, asset_def, datetime.datetime(2026, 8, d, 2, tzinfo=datetime.timezone.utc)).run_requests]
    assert ran == [17]


@pytest.mark.parametrize("kw", [
    {"move_to_business_day": "next"},
    {"move_to_business_day": "later", "calendar_condition": "day_of_month:15"},
    {"move_to_business_day": "next", "calendar_condition": "first_business_day"},
])
def test_move_is_checked_at_load(kw):
    with pytest.raises(ValueError, match="move_to_business_day"):
        _comp(cron_expression="0 2 * * *", **kw)

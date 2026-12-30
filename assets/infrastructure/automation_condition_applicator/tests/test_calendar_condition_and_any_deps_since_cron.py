"""CM6: calendar_condition / holidays on cron-tick rules, and the any_deps_updated_since_cron
rule shape (OR of dependencies since the cron tick). CM20: if_not_applied and the
definitions.py check that keeps the .apply(defs) flavor from a false warning."""
import datetime
import importlib.util
import logging
import pathlib

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("aca_calendar", _HERE / "component.py")
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

apply_rules = _mod.apply_rules
UTC = datetime.timezone.utc


def _t(day, hour):
    return datetime.datetime(2026, 3, day, hour, tzinfo=UTC)


# ---- the gate looks at the date of the cron's latest tick ----
def test_gate_uses_the_latest_tick_date():
    gate = _mod._CalendarGate("business_day", "0 6 * * *")
    assert gate.matches_at(_t(13, 7)) is True     # Fri tick
    assert gate.matches_at(_t(14, 7)) is False    # Sat tick
    assert gate.matches_at(_t(16, 3)) is False    # Mon before the tick: latest tick is Sunday's
    assert gate.matches_at(_t(16, 7)) is True     # Mon tick


def test_gate_honours_holidays():
    gate = _mod._CalendarGate("business_day", "0 6 * * *", holidays=["2026-03-16"])
    assert gate.matches_at(_t(16, 7)) is False
    assert gate.matches_at(_t(17, 7)) is True


def test_gate_timezone():
    # 2026-03-14 02:00 UTC is still Friday 2026-03-13 in New York
    gate = _mod._CalendarGate("fri", "0 21 * * *", cron_timezone="America/New_York")
    assert gate.matches_at(datetime.datetime(2026, 3, 14, 2, tzinfo=UTC)) is True


def _gated_defs(rule):
    @dg.asset
    def report():
        return 1

    return apply_rules(dg.Definitions(assets=[report]), [{"selection": "*", **rule}])


def _evaluate(defs, times):
    instance = dg.DagsterInstance.ephemeral()
    cursor, counts = None, []
    for when in times:
        res = dg.evaluate_automation_conditions(defs=defs, instance=instance, evaluation_time=when, cursor=cursor)
        cursor = res.cursor
        counts.append(res.get_num_requested(dg.AssetKey("report")))
    return counts


def test_cron_rule_with_calendar_condition_skips_non_matching_tick_days():
    defs = _gated_defs({"cron": "0 6 * * *", "calendar_condition": "business_day"})
    # Fri 05:00 (baseline), Sat 07:00 (Sat tick: gated out), Mon 07:00 (Mon tick: runs)
    assert _evaluate(defs, [_t(13, 5), _t(14, 7), _t(16, 7)]) == [0, 0, 1]


def test_cron_rule_without_calendar_condition_runs_on_saturday():
    defs = _gated_defs({"cron": "0 6 * * *"})
    assert _evaluate(defs, [_t(13, 5), _t(14, 7)]) == [0, 1]


def test_gated_assets_get_a_code_server_sensor():
    defs = _gated_defs({"cron": "0 6 * * *", "calendar_condition": "month_end"})
    (sensor,) = [s for s in defs.sensors if s.name == _mod.CALENDAR_SENSOR_NAME]
    assert isinstance(sensor, dg.AutomationConditionSensorDefinition)
    assert sensor.sensor_type.name == "AUTOMATION"
    assert sensor._use_user_code_server is True
    defs.get_repository_def()  # loads


def test_no_sensor_without_calendar_rules():
    defs = _gated_defs({"cron": "0 6 * * *"})
    assert not [s for s in (defs.sensors or []) if s.name == _mod.CALENDAR_SENSOR_NAME]


def test_calendar_condition_on_a_non_cron_rule_errors():
    with pytest.raises(ValueError, match="cron tick"):
        _gated_defs({"preset": "eager", "calendar_condition": "business_day"})


def test_bad_calendar_condition_errors():
    with pytest.raises(ValueError, match="calendar_condition"):
        _gated_defs({"cron": "0 6 * * *", "calendar_condition": "payday"})


def test_holidays_without_calendar_condition_errors():
    with pytest.raises(ValueError, match="holidays"):
        _gated_defs({"cron": "0 6 * * *", "holidays": ["2026-03-16"]})


# ---- any_deps_updated_since_cron ----
def test_any_deps_updated_since_cron_fires_once_when_any_dep_updates():
    @dg.asset
    def a():
        return 1

    @dg.asset
    def b():
        return 1

    @dg.asset(deps=[a, b])
    def c():
        return 1

    defs = apply_rules(dg.Definitions(assets=[a, b, c]),
                       [{"selection": "key:c", "any_deps_updated_since_cron": "0 6 * * *"}])
    instance = dg.DagsterInstance.ephemeral()
    key = dg.AssetKey("c")

    def ev(when, cursor):
        r = dg.evaluate_automation_conditions(defs=defs, instance=instance, evaluation_time=when, cursor=cursor)
        return r.get_num_requested(key), r.cursor

    n0, cur = ev(_t(13, 5), None)
    n1, cur = ev(_t(13, 7), cur)            # tick passed, nothing updated yet
    dg.materialize([a], instance=instance)  # only ONE of the two deps
    n2, cur = ev(_t(13, 8), cur)
    n3, cur = ev(_t(13, 9), cur)            # already handled this tick
    dg.materialize([b], instance=instance)
    n4, cur = ev(_t(13, 10), cur)           # same tick: still handled
    assert (n0, n1, n2, n3, n4) == (0, 0, 1, 0, 0)


def test_all_deps_variant_waits_for_every_dep_for_contrast():
    @dg.asset
    def a():
        return 1

    @dg.asset
    def b():
        return 1

    @dg.asset(deps=[a, b])
    def c():
        return 1

    defs = apply_rules(dg.Definitions(assets=[a, b, c]),
                       [{"selection": "key:c", "all_deps_updated_since_cron": "0 6 * * *"}])
    instance = dg.DagsterInstance.ephemeral()
    r = dg.evaluate_automation_conditions(defs=defs, instance=instance, evaluation_time=_t(13, 5))
    dg.materialize([a], instance=instance)
    r = dg.evaluate_automation_conditions(defs=defs, instance=instance, evaluation_time=_t(13, 8), cursor=r.cursor)
    assert r.get_num_requested(dg.AssetKey("c")) == 0


# ---- CM20: if_not_applied / definitions.py check ----
class _Ctx:
    def __init__(self, path):
        self.path = path


def _comp(**kw):
    return _mod.AutomationConditionApplicatorComponent(rules=[{"selection": "*", "preset": "eager"}], **kw)


def test_if_not_applied_error_fails_the_load(tmp_path):
    with pytest.raises(ValueError, match="if_not_applied"):
        _comp(if_not_applied="error").build_defs(_Ctx(tmp_path))


def test_apply_flavor_in_definitions_py_is_not_warned(tmp_path, caplog):
    (tmp_path / "definitions.py").write_text(
        "defs = applicator.apply(dg.load_from_defs_folder(path_within_project=p))\n", encoding="utf-8")
    comp_dir = tmp_path / "defs" / "automation"
    comp_dir.mkdir(parents=True)
    with caplog.at_level(logging.WARNING):
        _comp(if_not_applied="error").build_defs(_Ctx(comp_dir))  # no raise
    assert not any("does nothing by itself" in r.getMessage() for r in caplog.records)


def test_plain_autoloader_definitions_py_still_warns(tmp_path, caplog):
    (tmp_path / "definitions.py").write_text(
        "import dagster as dg\ndefs = dg.load_from_defs_folder(path_within_project=p)\n", encoding="utf-8")
    comp_dir = tmp_path / "defs" / "automation"
    comp_dir.mkdir(parents=True)
    with caplog.at_level(logging.WARNING):
        _comp().build_defs(_Ctx(comp_dir))
    assert any("does nothing by itself" in r.getMessage() for r in caplog.records)


def test_if_not_applied_ignore_is_quiet(caplog):
    with caplog.at_level(logging.WARNING):
        _comp(if_not_applied="ignore").build_defs(None)
    assert not any("does nothing by itself" in r.getMessage() for r in caplog.records)


# ---- move_to_business_day, and the calendar sensor's status ----
def _gated(name, **rule):
    @dg.asset(name=name)
    def _a():
        return 1
    return _a, {"name": name, "selection": f'key:"{name}"', "cron": "0 2 * * *", **rule}


def test_a_rule_moves_the_day():
    gate = _mod._calendar_gate_for_rule(_gated("a", calendar_condition="day_of_month:15", move_to_business_day="next")[1])
    utc = datetime.timezone.utc
    assert [d for d in range(13, 19) if gate.matches_at(datetime.datetime(2026, 8, d, 3, tzinfo=utc))] == [17]
    with pytest.raises(ValueError, match="move_to_business_day"):
        _mod._calendar_gate_for_rule(_gated("a", move_to_business_day="next")[1])


def test_calendar_sensor_status_and_two_rule_files():
    a, rule_a = _gated("a", calendar_condition="mon")
    b, rule_b = _gated("b", calendar_condition="tue")
    defs = _mod.apply_rules(dg.Definitions(assets=[a, b]), [rule_a], calendar_sensor_default_status="STOPPED")
    defs = _mod.apply_rules(defs, [rule_b])
    sensors = [s for s in defs.sensors if s.name == _mod.CALENDAR_SENSOR_NAME]
    assert len(sensors) == 1 and sensors[0].default_status == dg.DefaultSensorStatus.STOPPED
    keys = sensors[0].asset_selection.resolve(defs.resolve_asset_graph())
    assert keys == {dg.AssetKey("a"), dg.AssetKey("b")}
    only_a = _mod.apply_rules(dg.Definitions(assets=[a]), [rule_a])
    assert next(s for s in only_a.sensors if s.name == _mod.CALENDAR_SENSOR_NAME).default_status == dg.DefaultSensorStatus.RUNNING
    with pytest.raises(ValueError, match="calendar_sensor_default_status"):
        _mod.apply_rules(dg.Definitions(assets=[a]), [rule_a], calendar_sensor_default_status="off")

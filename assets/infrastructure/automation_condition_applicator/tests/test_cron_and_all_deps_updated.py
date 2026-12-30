"""cron_and_all_deps_updated: a cron tick AND an update of every dependency since the last run, in either order."""
import datetime
import importlib.util
import pathlib
from zoneinfo import ZoneInfo

import dagster as dg
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("aca_cron_and_deps", _HERE / "component.py")
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
TZ = ZoneInfo("Europe/Brussels")


def _defs(deps):
    @dg.asset(key="archive", deps=deps)
    def archive():
        return 1

    return _mod.apply_rules(
        dg.Definitions(assets=[archive, *[dg.AssetSpec(d) for d in deps]]),
        [{"name": "r", "selection": "key:archive", "cron_and_all_deps_updated": "0 23 * * *", "cron_timezone": "Europe/Brussels"}],
    )


def _simulate(deps, events, times):
    defs, instance, cursor, fired = _defs(deps), dg.DagsterInstance.ephemeral(), None, []
    for t in times:
        if t in events:
            instance.report_runless_asset_event(dg.AssetMaterialization(events[t]))
        day, hour, minute = t
        result = dg.evaluate_automation_conditions(
            defs=defs, instance=instance, cursor=cursor,
            evaluation_time=datetime.datetime(2027, 3, day, hour, minute, tzinfo=TZ))
        cursor = result.cursor
        if result.total_requested:
            fired.append(t)
            instance.report_runless_asset_event(dg.AssetMaterialization("archive"))
    return fired


def test_an_early_update_waits_for_the_tick_and_is_used_once():
    times = [(1, 9, 0), (1, 10, 0), (1, 10, 1), (1, 22, 59), (1, 23, 1), (1, 23, 2), (2, 23, 1), (2, 23, 2)]
    assert _simulate(["done"], {(1, 10, 0): "done"}, times) == [(1, 23, 1)]


def test_a_late_update_runs_when_it_arrives():
    times = [(1, 9, 0), (1, 23, 1), (1, 23, 30), (1, 23, 31), (2, 22, 0), (2, 23, 1)]
    assert _simulate(["done"], {(1, 23, 30): "done"}, times) == [(1, 23, 30)]


def test_every_dependency_is_needed():
    times = [(1, 9, 0), (1, 10, 0), (1, 23, 1), (1, 23, 40), (1, 23, 41)]
    assert _simulate(["a", "b"], {(1, 10, 0): "a", (1, 23, 40): "b"}, times) == [(1, 23, 40)]


def test_needs_a_dependency():
    with pytest.raises(ValueError, match="at least one upstream dependency"):
        _defs([])

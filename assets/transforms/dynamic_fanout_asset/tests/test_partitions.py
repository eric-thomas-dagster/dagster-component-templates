"""Each partition's run fans out over its own items."""
import importlib.util
import sys
import types
from pathlib import Path

import dagster as dg
import pytest

spec = importlib.util.spec_from_file_location("fanout_partitions", Path(__file__).resolve().parents[1] / "component.py")
mod = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = mod
spec.loader.exec_module(mod)
DAILY = {"partition_type": "daily", "partition_start": "2026-01-01"}


@pytest.fixture
def got(monkeypatch):
    seen = []
    code = types.ModuleType("day_code")
    code.find = lambda folder, upstream=None: seen.append(("find", folder, upstream)) or ["a", "b"]
    code.work = lambda item, day: seen.append(("work", item, day)) or f"{day}/{item}"
    monkeypatch.setitem(sys.modules, "day_code", code)
    return seen


def _run(key, others=(), **settings):
    made = mod.DynamicFanoutAssetComponent(asset_name="fan", **settings).build_defs(None)
    with dg.instance_for_test() as instance:
        result = dg.materialize([*others, *made.assets], partition_key=key, instance=instance)
        assert result.success
        return result.output_for_node("fan")


def test_the_functions_get_the_day(got):
    value = _run("2026-01-05", discover_callable_path="day_code:find", discover_kwargs={"folder": "in/{partition_key}"},
                 process_callable_path="day_code:work", process_kwargs={"day": "{partition_date}"}, **DAILY)
    assert value == ["2026-01-05/a", "2026-01-05/b"]
    assert got[0] == ("find", "in/2026-01-05", None)


def test_an_upstream_of_the_same_days_gives_that_days_value(got):
    @dg.asset(partitions_def=dg.DailyPartitionsDefinition("2026-01-01"))
    def files(context):
        return context.partition_key + "!"

    _run("2026-01-05", [files], upstream_asset_key="files", discover_callable_path="day_code:find", discover_kwargs={"folder": "x"},
         process_callable_path="day_code:work", process_kwargs={"day": "d"}, **DAILY)
    assert got[0] == ("find", "x", "2026-01-05!")


def test_a_literal_list_and_a_command(tmp_path):
    value = _run("north", items_from=["{partition_key}-1", "{partition_key}-2"], process_command='echo "$ITEM $PART {partition_key}"',
                 process_env={"PART": "{partition_key}"}, partition_type="static", partition_values="north,south")
    assert value == ["north-1 north north", "north-2 north north"]


def test_without_partitions_braces_stay(got):
    assert _run(None, items_from=["a"], process_callable_path="day_code:work", process_kwargs={"day": "{partition_key}"}) == ["{partition_key}/a"]

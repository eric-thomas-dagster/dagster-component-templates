"""Run keys name the consumed materializations; `condition` gives Airflow-style mixed any/all."""
import importlib.util
import pathlib

import dagster as dg
import pytest


def _load_component_module():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location(
        "asset_to_job_trigger_sensor_component_runkey", here / "component.py"
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mod = _load_component_module()
KEYS = ["up/a", "up/b", "up/c"]


def _setup(**overrides):
    assets = {}
    for k in KEYS:
        @dg.asset(key=dg.AssetKey(k.split("/")), name=None)
        def _a():
            return 1
        assets[k] = _a

    @dg.op
    def do_work():
        return None

    @dg.job(name="downstream_job")
    def downstream_job():
        do_work()

    attrs = dict(sensor_name="cond_sensor", monitored_selection=list(KEYS), job_name="downstream_job")
    attrs.update(overrides)
    (sensor,) = mod.AssetToJobTriggerSensorComponent(**attrs).build_defs(context=None).sensors
    defs = dg.Definitions(assets=list(assets.values()), jobs=[downstream_job], sensors=[sensor])
    return defs, assets


def _tick(defs, instance, cursor=None):
    sensor = defs.get_repository_def().get_sensor_def("cond_sensor")
    ctx = dg.build_multi_asset_sensor_context(
        monitored_assets=[dg.AssetKey(k.split("/")) for k in KEYS],
        instance=instance, definitions=defs, cursor=cursor,
    )
    return sensor.evaluate_tick(ctx)


def _mat(assets, instance, *keys):
    dg.materialize([assets[k] for k in keys], instance=instance)


# ---- run_key ----

def test_first_run_key_is_not_none_based():
    defs, assets = _setup()
    instance = dg.DagsterInstance.ephemeral()
    _mat(assets, instance, "up/a")
    (rr,) = _tick(defs, instance).run_requests
    assert rr.run_key != "cond_sensor_None"
    assert "None" not in rr.run_key


def test_run_key_differs_after_cursor_reset():
    """A reset cursor (or a recreated sensor with the same name) must not reuse the first key --
    Dagster drops a RunRequest whose run_key it has already seen."""
    defs, assets = _setup()
    instance = dg.DagsterInstance.ephemeral()
    _mat(assets, instance, "up/a")
    first = _tick(defs, instance)
    _mat(assets, instance, "up/a")
    after_reset = _tick(defs, instance, cursor=None)
    assert len(first.run_requests) == len(after_reset.run_requests) == 1
    assert first.run_requests[0].run_key != after_reset.run_requests[0].run_key


def test_run_keys_unique_across_consecutive_ticks():
    defs, assets = _setup()
    instance = dg.DagsterInstance.ephemeral()
    cursor, keys = None, []
    for _ in range(3):
        _mat(assets, instance, "up/b")
        result = _tick(defs, instance, cursor=cursor)
        cursor = result.cursor
        keys.append(result.run_requests[0].run_key)
    assert len(set(keys)) == 3


# ---- condition ----

def test_condition_waits_then_fires_and_consumes_everything():
    defs, assets = _setup(condition="(up/a & up/b) | up/c")
    instance = dg.DagsterInstance.ephemeral()

    _mat(assets, instance, "up/a")
    first = _tick(defs, instance)
    assert first.run_requests == []
    assert "not met" in (first.skip_message or "")

    # b arrives later: a is still remembered, so (a & b) is true.
    _mat(assets, instance, "up/b")
    second = _tick(defs, instance, cursor=first.cursor)
    assert len(second.run_requests) == 1
    assert second.run_requests[0].job_name == "downstream_job"

    # Everything was consumed: a alone does not fire again.
    _mat(assets, instance, "up/a")
    third = _tick(defs, instance, cursor=second.cursor)
    assert third.run_requests == []

    # c alone satisfies the right side; the queued a is consumed with it.
    _mat(assets, instance, "up/c")
    fourth = _tick(defs, instance, cursor=third.cursor)
    assert len(fourth.run_requests) == 1
    _mat(assets, instance, "up/b")
    fifth = _tick(defs, instance, cursor=fourth.cursor)
    assert fifth.run_requests == []


def test_condition_or_fires_on_single_asset():
    defs, assets = _setup(condition="up/a | up/b")
    instance = dg.DagsterInstance.ephemeral()
    _mat(assets, instance, "up/b")
    assert len(_tick(defs, instance).run_requests) == 1


def test_and_binds_tighter_than_or():
    tree = mod._parse_condition("a | b & c")
    assert mod._eval_condition(tree, {"a"})
    assert not mod._eval_condition(tree, {"b"})
    assert mod._eval_condition(tree, {"b", "c"})
    tree = mod._parse_condition("(a | b) & c")
    assert not mod._eval_condition(tree, {"a"})
    assert mod._eval_condition(tree, {"a", "c"})


@pytest.mark.parametrize("bad", ["", "up/a &", "(up/a | up/b", "up/a up/b", "& up/a", "up/a | )"])
def test_bad_condition_syntax_rejected_at_load(bad):
    with pytest.raises(ValueError, match="cond_sensor.*condition"):
        _setup(condition=bad)


def test_condition_name_not_monitored_rejected():
    with pytest.raises(ValueError, match="up/zzz"):
        _setup(condition="up/a & up/zzz")


def test_condition_and_require_all_are_exclusive():
    with pytest.raises(ValueError, match="either condition or require_all"):
        _setup(condition="up/a & up/b", require_all=True)


def test_run_request_tags_the_materializations_it_consumes():
    """The `trigger/asset_events` tag (also written as `airflow/triggering_asset_events`) lets the run read the events that triggered it (task_graph_job's
    triggering_asset_events)."""
    import json

    defs, assets = _setup()
    instance = dg.DagsterInstance.ephemeral()
    _mat(assets, instance, "up/a", "up/b")
    (rr,) = _tick(defs, instance).run_requests
    tagged = json.loads(rr.tags[mod.TRIGGERING_EVENTS_TAG])
    assert mod.TRIGGERING_EVENTS_TAG == "trigger/asset_events"
    assert rr.tags["airflow/triggering_asset_events"] == rr.tags["trigger/asset_events"]
    assert sorted(tagged) == ["up/a", "up/b"]
    latest = {k: instance.get_latest_materialization_event(dg.AssetKey(k.split("/"))) for k in tagged}
    for k, ids in tagged.items():
        recs = instance.fetch_materializations(dg.AssetKey(k.split("/")), limit=1).records
        assert ids == [recs[0].storage_id] and latest[k] is not None

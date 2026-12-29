"""step_execution: asset_per_step: every top-level step is an asset, with real step-to-step lineage."""
import importlib

import dagster as dg
import pytest

from .test_pipeline_step_visibility import CLASSES, JOB, ORDERS, STEPS, TOTALS, _build, _md, _path, _rows, engine  # noqa: F401 - engine is a fixture

APART = {"step_execution": "asset_per_step"}


def _graph(defs):
    """{asset: the assets it depends on}"""
    graph = dg.Definitions(assets=defs.assets, resources={"io_manager": dg.InMemoryIOManager()}).resolve_asset_graph()
    return {k.to_user_string(): {p.to_user_string() for p in graph.get(k).parent_keys} for k in graph.get_all_asset_keys()}


def _run(defs, instance=None, io=None, select=None, **kw):
    return dg.materialize(defs.assets, instance=instance, selection=select, resources={"io_manager": io or dg.InMemoryIOManager()}, **kw)


def _key(*path):
    return dg.AssetSelection.assets(dg.AssetKey(list(path)))


def test_the_asset_graph_is_the_flow(engine):
    steps = [{"id": "orders", "source": ORDERS},
             {"id": "big", "source": {"kind": "ref", "ref": "orders"}, "operations": [{"op": "filter", "predicate": "amount > 5"}]},
             {"id": "small", "source": {"kind": "ref", "ref": "orders"}, "operations": [{"op": "filter", "predicate": "amount <= 5"}]},
             {"id": "both", "source": {"kind": "ref", "ref": "big"}, "operations": [{"op": "union", "other": {"ref": "small"}}]}]
    defs = _build(engine, steps=steps, **APART)
    assert _graph(defs) == {"p_steps/orders": set(), "p_steps/big": {"p_steps/orders"}, "p_steps/small": {"p_steps/orders"}, "p_steps/both": {"p_steps/big", "p_steps/small"}, "p": {"p_steps/both"}}
    result = _run(defs)
    assert sorted(r["id"] for r in _rows(result.asset_value(dg.AssetKey("p")))) == [1, 2, 3]
    assert _rows(result.asset_value(dg.AssetKey(["p_steps", "big"])))[0]["id"] == 1


def test_each_step_has_its_preview_and_rows(engine):
    result = _run(_build(engine, steps=STEPS, step_previews=True, **APART))
    assert _rows(result.asset_value(dg.AssetKey("p"))) == TOTALS
    md = _md(result, engine, "p_steps/orders")
    assert md["dagster/row_count"] == 2 and "| Drop free orders | 2 |" in md["step_preview"]
    assert _md(result, engine)["steps_succeeded"] == 2


def test_one_step_runs_from_what_the_others_stored(engine, tmp_path):
    steps = [{"name": "minimum", "op": "set_variable", "variable": "low", "value": 5},
             {"id": "orders", "source": ORDERS},
             {"id": "big", "source": {"kind": "ref", "ref": "orders"}, "operations": [{"op": "filter", "predicate": "amount > @{variables('low')}"}]}]
    kw = dict(steps=steps, variables={"low": 0}, outputs={"low": "@variables('low')", "n": "@activity('orders').output.rowCount"}, **APART)
    defs, io = _build(engine, **kw), dg.FilesystemIOManager(base_dir=str(tmp_path))
    assert _graph(defs)["p_steps/big"] == {"p_steps/minimum", "p_steps/orders"}
    with dg.DagsterInstance.ephemeral() as instance:
        _run(defs, instance, io)
        again = _run(defs, instance, io, _key("p_steps", "big"))
        assert [e.asset_key.to_user_string() for e in again.get_asset_materialization_events()] == ["p_steps/big"]
        assert _rows(again.asset_value(dg.AssetKey(["p_steps", "big"]))) == [{"id": 1, "region": "a", "amount": 10}]
        last = _run(defs, instance, io, _key("p"))
        assert _md(last, engine)["outputs"] == {"low": 5, "n": 3}


def test_a_step_without_its_inputs_says_what_to_run(engine):
    steps = [{"name": "minimum", "op": "set_variable", "variable": "low", "value": 5},
             {"id": "orders", "source": ORDERS, "operations": [{"op": "filter", "predicate": "amount > @{variables('low')}"}]}]
    result = _run(_build(engine, steps=steps, variables={"low": 0}, **APART), select=_key("p_steps", "orders"), raise_on_error=False)
    failure = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    assert "materialize p_steps/minimum first" in str(failure.step_failure_data)


def test_a_write_step_is_the_asset_it_writes(engine, tmp_path):
    out = tmp_path / "totals.csv"
    steps = [*STEPS, {"name": "save", "op": "write", "input": "totals", "path": str(out), "format": "csv", "asset_key": "totals_file"}]
    defs = _build(engine, steps=steps, **APART)
    graph = _graph(defs)
    assert graph["totals_file"] == {"p_steps/totals"} and "p_steps/save" not in graph and graph["p"] == {"p_steps/totals", "totals_file"}
    result = _run(defs)
    assert out.exists() and _md(result, engine, "totals_file")["rows_written"] == 2


def test_partitions(engine, tmp_path):
    steps = [{"id": "orders", "source": ORDERS, "operations": [{"op": "filter", "predicate": "region = '@{pipeline().partitionKey}'"}]},
             {"id": "kept", "source": {"kind": "ref", "ref": "orders"}}]
    kw = dict(steps=steps, partition_type="static", partition_values="a,b", parameters={"x": 1}, **APART)
    defs, io = _build(engine, **kw), dg.FilesystemIOManager(base_dir=str(tmp_path))
    with dg.DagsterInstance.ephemeral() as instance:
        for key, ids in (("a", [1, 3]), ("b", [2])):
            result = _run(defs, instance, io, partition_key=key)
            assert [r["id"] for r in _rows(result.asset_value(dg.AssetKey("p")))] == ids
        again = _run(defs, instance, io, _key("p_steps", "kept"), partition_key="a")
        assert [r["id"] for r in _rows(again.asset_value(dg.AssetKey(["p_steps", "kept"])))] == [1, 3]
    with pytest.raises(ValueError, match="stores every step's data per partition"):
        _build(engine, **kw, backfill_policy="single_run")


def test_an_io_manager_for_tables_gets_frames_and_their_type(engine):
    seen = {}

    class Tables(dg.IOManager):
        def handle_output(self, context, obj):
            seen[context.asset_key.to_user_string()] = (type(obj).__name__, context.dagster_type.typing_type)
            self.__dict__.setdefault("kept", {})[context.asset_key] = obj

        def load_input(self, context):
            assert context.dagster_type.typing_type.__name__ == "DataFrame"
            return self.kept[context.asset_key]

    steps = [{"name": "note", "op": "set_variable", "variable": "v", "value": 1}, *STEPS]
    _run(_build(engine, steps=steps, variables={"v": 0}, **APART), io=Tables())
    assert set(seen) == {"p_steps/orders", "p_steps/totals", "p"}                # a step without data stores nothing
    assert {k: v[0] for k, v in seen.items()} == dict.fromkeys(seen, "DataFrame")
    assert seen["p_steps/orders"][1].__name__ == "DataFrame"


def test_a_step_that_runs_after_a_failure_is_refused(engine):
    steps = [{"name": "a", "op": "fail", "message": "no"}, {"name": "b", "op": "fail", "message": "x", "depends_on": {"a": "Failed"}}]
    with pytest.raises(ValueError, match="asset_per_step"):
        _build(engine, steps=steps, **APART)


def test_nothing_after_a_failed_step_materializes(engine):
    steps = [{"id": "orders", "source": ORDERS}, {"id": "bad", "source": {"kind": "ref", "ref": "orders"}, "operations": [{"op": "filter", "predicate": "nope > 1"}]}]
    result = _run(_build(engine, steps=steps, **APART), raise_on_error=False)
    assert not result.success
    assert [e.asset_key.to_user_string() for e in result.get_asset_materialization_events()] == ["p_steps/orders"]


def test_steps_in_their_own_processes(engine, tmp_path, monkeypatch):
    name = f"apart_job_{engine[0]}"
    text = JOB.replace("op_per_step", "asset_per_step").replace("in_process_executor", "multiprocess_executor")
    (tmp_path / f"{name}.py").write_text(text.format(path=str(_path(engine[0])), cls=CLASSES[engine[0]], steps=STEPS), encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.chdir(tmp_path)                             # the child processes import the module from there
    with dg.instance_for_test(temp_dir=str(tmp_path)) as instance:
        with dg.execute_job(dg.reconstructable(importlib.import_module(name).job), instance=instance) as result:
            assert result.success
            assert _md(result, engine)["datasets"] == {"orders": 2, "totals": 2}

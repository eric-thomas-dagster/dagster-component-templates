"""step_previews and step_execution: op_per_step, in pandas_pipeline and polars_pipeline."""
import importlib
import importlib.util
import json
import pathlib
import sqlite3

import dagster as dg
import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
CLASSES = {"pandas": "PandasPipelineComponent", "polars": "PolarsPipelineComponent"}


def _path(engine):
    return ROOT / "assets" / "transforms" / f"{engine}_pipeline" / "component.py"


@pytest.fixture(params=["pandas", "polars"], scope="module")
def engine(request):
    pytest.importorskip(request.param)
    spec = importlib.util.spec_from_file_location(f"{request.param}_pipeline_visibility", _path(request.param))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return request.param, getattr(module, CLASSES[request.param])


def _build(engine, **kw):
    return engine[1](asset_name="p", **kw).build_defs(context=None)


def _run(engine, run_config=None, raise_on_error=True, partition_key=None, resources=None, **kw):
    return dg.materialize(_build(engine, **kw).assets, run_config=run_config, raise_on_error=raise_on_error, partition_key=partition_key,
                          resources={"io_manager": dg.InMemoryIOManager(), **(resources or {})})


def _rows(frame):
    return frame.to_dicts() if hasattr(frame, "to_dicts") else json.loads(frame.to_json(orient="records"))


def _md(result, engine, key="p"):
    m = next(e.materialization for e in result.get_asset_materialization_events() if e.materialization.asset_key.to_user_string() == key)
    return {k.removeprefix(f"{engine[0]}/"): getattr(v, "value", v) for k, v in m.metadata.items()}


def _ops(result):
    return {e.step_key for e in result.all_events if e.event_type_value == "STEP_SUCCESS"}


ORDERS = {"kind": "inline", "rows": [{"id": 1, "region": "a", "amount": 10}, {"id": 2, "region": "b", "amount": 5}, {"id": 3, "region": "a", "amount": 0}]}
STEPS = [
    {"id": "orders", "source": ORDERS, "operations": [{"op": "filter", "predicate": "amount > 0", "label": "Drop free orders"}]},
    {"id": "totals", "source": {"kind": "ref", "ref": "orders"},
     "operations": [{"op": "sql", "sql": "SELECT region, sum(amount) AS total FROM self GROUP BY region ORDER BY region"}]},
]
TOTALS = [{"region": "a", "total": 10}, {"region": "b", "total": 5}]


LAZY = ["transforms/warehouse", "transforms/pyspark", "transforms/snowpark", "data-warehouse/snowflake", "data-warehouse/databricks"]
SHARED = {
    "step previews": ["transforms/pandas", "transforms/polars", *LAZY, "analytics/ml"],
    "op per step": ["transforms/pandas", "transforms/polars", *LAZY],
    "one op run": LAZY,
}


@pytest.mark.parametrize("block", SHARED)
def test_the_shared_blocks_are_identical(block):
    found = {}
    for name in SHARED[block]:
        text = (ROOT / "assets" / f"{name}_pipeline" / "component.py").read_text(encoding="utf-8")
        found[name] = text[text.index(f"# BEGIN {block}"):text.index(f"# END {block}")]
    assert len(set(found.values())) == 1, sorted(found)


@pytest.mark.parametrize("extra", [{}, {"parameters": {"x": 1}}], ids=["plain", "pipeline"])
def test_previews_show_every_operation(engine, extra):
    assert "step_previews" not in _md(_run(engine, steps=STEPS, **extra), engine)
    result = _run(engine, steps=STEPS, step_previews=True, step_preview_rows=1, **extra)
    text = _md(result, engine)["step_previews"]
    assert "**orders**: 2 rows, 3 columns" in text
    assert "| source | 3 |" in text and "| Drop free orders | 2 |" in text
    assert "added total; removed id, amount" in text
    assert "| 1 | a | 10 |" in text and "| 2 | b | 5 |" not in text
    assert _rows(result.output_for_node("p")) == TOTALS


def test_previews_without_sample_rows(engine):
    text = _md(_run(engine, steps=STEPS, step_previews=True, step_preview_rows=0), engine)["step_previews"]
    assert "**totals**: 2 rows, 2 columns" in text and "| 1 | a | 10 |" not in text


def test_previews_are_kept_when_a_later_step_fails(engine):
    steps = STEPS + [{"name": "bad", "op": "fail", "message": "stop"}]
    result = _run(engine, steps=steps, step_previews=True, raise_on_error=False)
    failure = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE").step_failure_data.user_failure_data
    assert "**totals**: 2 rows" in failure.metadata[f"{engine[0]}/step_previews"].value


def test_op_per_step_gives_the_same_asset(engine):
    result = _run(engine, steps=STEPS, step_execution="op_per_step", step_previews=True)
    assert _ops(result) == {"p.orders", "p.totals", "p.result"}
    assert _rows(result.output_for_node("p")) == TOTALS
    md = _md(result, engine)
    assert "**orders**: 2 rows" in md["step_previews"] and "| totals |" in md["step_log"]
    assert md["datasets"] == {"orders": 2, "totals": 2} and md["steps_succeeded"] == 2
    assert len(list(result.get_asset_materialization_events())) == 1


def test_independent_steps_have_no_link_between_them(engine):
    steps = [STEPS[0], {"id": "other", "source": {"kind": "inline", "rows": [{"id": 9}]}}, STEPS[1]]
    graph = next(iter(_build(engine, steps=steps, step_execution="op_per_step").assets)).node_def
    by_alias = {node.alias: {d.node for d in deps.values()} for node, deps in graph.dependencies.items()}
    assert by_alias["other"] == set() and by_alias["totals"] == {"orders"}


JOB = """
import importlib.util
import dagster as dg

def job():
    spec = importlib.util.spec_from_file_location("pipeline_component_rerun", {path!r})
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assets = getattr(module, {cls!r})(asset_name="p", steps={steps!r}, step_execution="op_per_step").build_defs(context=None).assets
    return dg.Definitions(assets=assets, jobs=[dg.define_asset_job("j", executor_def=dg.in_process_executor)]).resolve_job_def("j")
"""


def test_a_failed_run_continues_from_the_failed_step(engine, tmp_path, monkeypatch):
    late = tmp_path / "late.csv"
    steps = [STEPS[0], {"id": "late", "source": {"kind": "file", "path": late.as_posix(), "format": "csv"}},
             {"id": "both", "source": {"kind": "ref", "ref": "orders"}, "operations": [{"op": "sql", "sql": "SELECT o.id, l.note FROM orders o JOIN late l ON o.id = l.id"}]}]
    name = f"rerun_job_{engine[0]}"
    (tmp_path / f"{name}.py").write_text(JOB.format(path=str(_path(engine[0])), cls=CLASSES[engine[0]], steps=steps), encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    job = dg.reconstructable(importlib.import_module(name).job)
    with dg.instance_for_test(temp_dir=str(tmp_path)) as instance:
        first = dg.execute_job(job, instance=instance)
        assert not first.success and _ops(first) == {"p.orders"}
        late.write_text("id,note\n1,x\n", encoding="utf-8")
        with dg.execute_job(job, instance=instance, reexecution_options=dg.ReexecutionOptions.from_failure(first.run_id, instance)) as again:
            assert again.success and _ops(again) == {"p.late", "p.both", "p.result"}        # p.orders is not run again
            assert _md(again, engine)["datasets"] == {"orders": 2, "late": 1, "both": 1}


def test_retries_are_dagster_retries(engine, tmp_path):
    counter = tmp_path / "n.txt"
    mod = tmp_path / "flaky_step_mod.py"
    mod.write_text("import pathlib\n\ndef go(path):\n    p = pathlib.Path(path)\n    n = int(p.read_text(encoding='utf-8')) + 1 if p.exists() else 1\n    p.write_text(str(n), encoding='utf-8')\n"
                   "    if n < 3:\n        raise RuntimeError('not yet')\n    return {'n': n}\n", encoding="utf-8")
    import sys
    sys.path.insert(0, str(tmp_path))
    try:
        step = {"name": "flaky", "op": "call_python", "function": "flaky_step_mod:go", "kwargs": {"path": str(counter)}, "retry": 2, "retry_interval_seconds": 0}
        result = _run(engine, steps=[step], step_execution="op_per_step", outputs={"n": "@activity('flaky').output.n"})
        assert sum(e.event_type_value == "STEP_UP_FOR_RETRY" for e in result.all_events) == 2
        assert _md(result, engine)["outputs"] == {"n": 3}
        counter.unlink()
        result = _run(engine, steps=[{**step, "retry": 1}], step_execution="op_per_step", raise_on_error=False)
        assert not result.success and counter.read_text(encoding="utf-8") == "2"
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("flaky_step_mod", None)


def test_a_fail_step_is_not_retried(engine):
    result = _run(engine, steps=[{"name": "x", "op": "fail", "message": "wrong data", "retry": 3}], step_execution="op_per_step", raise_on_error=False)
    assert not result.success
    assert not any(e.event_type_value == "STEP_UP_FOR_RETRY" for e in result.all_events)


def test_variables_parameters_and_written_assets(engine, tmp_path, monkeypatch):
    db = tmp_path / "t.db"
    url = f"sqlite:///{db.as_posix()}"
    monkeypatch.setenv("VIS_DB_URL", url)

    @dg.resource
    def warehouse():
        import sqlalchemy

        class Warehouse:
            def get_engine(self):
                return sqlalchemy.create_engine(url)
        return Warehouse()

    steps = [
        {"name": "n", "op": "set_variable", "variable": "low", "value": "@pipeline().parameters.minimum"},
        {"id": "kept", "source": ORDERS, "operations": [{"op": "filter", "predicate": "amount >= @{variables('low')}"}]},
        {"name": "save", "op": "write", "input": "kept", "kind": "table", "resource_key": "warehouse", "table": "kept", "if_exists": "replace", "asset_key": "db/kept"},
        {"id": "back", "source": {"kind": "sql", "query": "SELECT count(*) AS n FROM kept", "url_env_var": "VIS_DB_URL"}},
    ]
    kw = dict(steps=steps, step_execution="op_per_step", parameters={"minimum": 1}, variables={"low": 0}, outputs={"low": "@variables('low')"})
    result = _run(engine, run_config={"ops": {"p": {"config": {"minimum": 6}}}}, resources={"warehouse": warehouse}, **kw)
    with sqlite3.connect(db) as con:
        assert con.execute("SELECT id FROM kept").fetchall() == [(1,)]
    assert _rows(result.output_for_node("p", "result")) == [{"n": 1}]          # read after the write, though no step names it
    assert _md(result, engine)["outputs"] == {"low": 6}
    assert _md(result, engine, "db/kept")["rows_written"] == 1


def test_a_condition_other_than_succeeded_is_refused(engine):
    steps = [STEPS[0], {"name": "alarm", "op": "fail", "message": "x", "depends_on": {"orders": "Failed"}}]
    with pytest.raises(ValueError, match="single_op"):
        _build(engine, steps=steps, step_execution="op_per_step")


def test_partitions_and_upstream_assets(engine):
    @dg.asset(partitions_def=dg.StaticPartitionsDefinition(["a", "b"]))
    def src():
        import pandas as pd
        return pd.DataFrame(ORDERS["rows"])

    steps = [{"id": "mine", "source": {"kind": "upstream_asset", "upstream_asset_key": "src"},
              "operations": [{"op": "filter", "predicate": "region = '@{pipeline().partitionKey}'"}]}]
    defs = _build(engine, steps=steps, step_execution="op_per_step", partition_type="static", partition_values="a,b")
    result = dg.materialize([src, *defs.assets], partition_key="b", resources={"io_manager": dg.InMemoryIOManager()})
    assert [r["id"] for r in _rows(result.output_for_node("p"))] == [2]


@pytest.mark.parametrize("execution", ["single_op", "op_per_step"])
def test_the_readme_loop_example(engine, tmp_path, monkeypatch, execution):
    import yaml
    text = (_path(engine[0]).parent / "README.md").read_text(encoding="utf-8")
    doc = yaml.safe_load(text.split("### Repeat until done")[1].split("```yaml")[1].split("```")[0])
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "top_parts.csv").write_text("part,level\nbike,0\n", encoding="utf-8")
    (tmp_path / "data" / "parts.csv").write_text("parent,part\nbike,wheel\nbike,frame\nwheel,spoke\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    result = _run(engine, step_execution=execution, **doc)
    rows = _rows(result.output_for_node("p") if execution == "single_op" else result.asset_value("p"))
    assert sorted((r["level"], r["part"]) for r in rows) == [(0, "bike"), (1, "frame"), (1, "wheel"), (2, "spoke")]


def test_a_step_with_an_empty_source_says_so(engine):
    with pytest.raises(ValueError, match="source needs a `kind`"):
        _build(engine, steps=[{"id": "a", "source": {}, "operations": []}], parameters={"x": 1})


def test_a_later_step_sees_the_replaced_dataset(engine):
    steps = [{"id": "d", "source": {"kind": "inline", "rows": [{"n": 1}]}},
             {"name": "maybe", "op": "if", "condition": "@equals(1, 1)", "if_true": [
                 {"id": "d2", "as": "d", "source": {"kind": "inline", "rows": [{"n": 2}]}}]},
             {"id": "last", "source": {"kind": "ref", "ref": "d"}}]
    for execution in ("single_op", "op_per_step"):
        result = _run(engine, steps=steps, step_execution=execution, parameters={"x": 1})
        assert _rows(result.asset_value("p")) == [{"n": 2}]

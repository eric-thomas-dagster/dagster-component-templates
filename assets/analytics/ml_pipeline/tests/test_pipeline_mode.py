"""ml_pipeline pipeline mode: the ML steps run through the shared pipeline interpreter, so ADF-style control flow and
run-config parameters wrap them: a quality gate on evaluate's metrics, one model per segment in a foreach, data steps,
lookups and writes. The classic step list (no parameters / control steps) is untouched and still the default."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module

pytest.importorskip("sklearn")


@pytest.fixture(scope="module")
def mod():
    return load_component_module()


def _frame():
    rows = []
    for i in range(120):
        seg = "A" if i % 2 else "B"
        x1, x2 = (i % 10) / 10.0, ((i * 7) % 13) / 13.0
        y = int(x1 + (0.3 if seg == "A" else -0.1) > 0.55)
        rows.append({"segment": seg, "x1": x1, "x2": x2, "y": y})
    return pd.DataFrame(rows)


def _c(mod, **attrs):
    base = dict(asset_name_prefix="m", source={"kind": "dataframe", "dataframe": _frame()}, target_column="y", feature_columns=["x1", "x2"])
    return mod.MLPipelineComponent(**{**base, **attrs})


def run(c, config=None, **kw):
    defs = c.build_defs(None)
    return dg.materialize(defs.assets, resources={"io_manager": dg.InMemoryIOManager()},
                          run_config={"ops": {"m_pipeline": {"config": config}}} if config else None, **kw)


def md(result, key="m_pipeline"):
    for ev in result.get_asset_materialization_events():
        if ev.materialization.asset_key.to_user_string() == key:
            return {k.split("/", 1)[-1]: getattr(v, "value", v) for k, v in ev.materialization.metadata.items()}
    raise AssertionError(key)


GATED = [
    {"id": "split", "op": "split", "test_size": 0.25, "random_state": 0},
    {"id": "model", "op": "train", "model_type": "decision_tree", "task_type": "classification", "params": {"max_depth": 3}},
    {"id": "preds", "op": "predict", "model": "model", "input": "split"},
    {"id": "test_rows", "op": "filter", "source": "preds", "predicate": "split == 'test'"},
    {"id": "eval", "op": "evaluate", "model": "model", "input": "test_rows"},
    {"name": "gate", "op": "if", "depends_on": "eval", "condition": "@greaterOrEquals(activity('eval').output.accuracy, pipeline().parameters.min_accuracy)",
     "if_true": [{"name": "publish", "op": "write", "input": "preds", "path": "@pipeline().parameters.out", "asset_key": "scored"},
                 {"name": "ok", "op": "set_variable", "variable": "verdict", "value": "published", "depends_on": "publish"}],
     "if_false": [{"name": "hold", "op": "set_variable", "variable": "verdict", "value": "held back"}]},
]


def test_quality_gate_on_evaluate_metrics(mod, tmp_path):
    out = str(tmp_path / "scored.csv")
    c = _c(mod, parameters={"min_accuracy": 0.5, "out": out}, variables={"verdict": ""}, steps=GATED,
           pipeline_outputs={"accuracy": "@activity('eval').output.accuracy"}, outputs={"assets": ["eval", "model"]})
    result = run(c)
    m = md(result)
    assert m["variables"] == {"verdict": "published"}
    acc = m["outputs"]["accuracy"]
    assert 0.5 <= acc <= 1.0 and m["step_metrics"]["eval"]["accuracy"] == acc
    assert len(pd.read_csv(out)) == 120 and md(result, "scored")["rows_written"] == 120
    assert set(result.output_for_node("m_pipeline", "m_eval").metric) >= {"accuracy", "f1"}
    assert type(result.output_for_node("m_pipeline", "m_model")).__name__ == "DecisionTreeClassifier"
    held = run(c, {"min_accuracy": 1.01, "out": out})          # same pipeline, stricter launch: held back
    assert md(held)["variables"] == {"verdict": "held back"}


def test_one_model_per_segment_in_a_parallel_foreach(mod):
    c = _c(mod, parameters={"segments": {"type": "array", "default": ["A", "B"]}}, variables={"scores": []}, steps=[
        {"name": "each", "op": "foreach", "items": "@pipeline().parameters.segments", "batch_count": 2, "steps": [
            {"id": "seg_rows", "op": "filter", "source": "source", "predicate": "segment == @{item()}"},
            {"id": "seg_model", "op": "train", "model_type": "logistic_regression", "task_type": "classification"},
            {"id": "seg_eval", "op": "evaluate", "model": "seg_model", "input": "seg_rows"},
            {"name": "keep", "op": "append_variable", "variable": "scores", "depends_on": "seg_eval",
             "value": "@concat(item(), ':', string(activity('seg_rows').output.rowCount), ':', activity('seg_model').output.modelClass)"}]}])
    m = md(run(c))
    assert sorted(m["variables"]["scores"]) == ["A:60:LogisticRegression", "B:60:LogisticRegression"]
    assert {"each[0]/seg_eval", "each[1]/seg_eval"} <= set(m["step_metrics"])


def test_run_config_values_are_python_literals_in_pandas_expressions(mod):
    c = _c(mod, parameters={"seg": "A"}, steps=[
        {"id": "rows", "op": "filter", "predicate": "segment == @{pipeline().parameters.seg}"},
        {"name": "n", "op": "lookup", "input": "rows", "first_row_only": False, "max_rows": 1000, "depends_on": "rows"}],
        pipeline_outputs={"n": "@activity('n').output.count"})
    assert md(run(c))["outputs"] == {"n": 60}
    assert mod._py_literal("O'Brien") == '"O\'Brien"' and mod._py_literal(["a", 1, None, True]) == "['a', 1, None, True]"
    hostile = "A' or segment == segment or '"
    assert md(run(c, {"seg": hostile}))["outputs"] == {"n": 0}    # compared as one string: matches nothing


def test_data_steps_adf_filter_and_child_pipeline(mod, tmp_path):
    extra = tmp_path / "extra.csv"
    pd.DataFrame({"segment": ["A", "B"], "weight": [2.0, 3.0]}).to_csv(extra, index=False)
    c = _c(mod, variables={"big": [], "w": 0}, pipelines={"weights": {"parameters": {"seg": "A"}, "steps": [
            {"id": "w", "source": {"kind": "file", "path": str(extra)}},
            {"id": "mine", "op": "filter", "source": "w", "predicate": "segment == @{pipeline().parameters.seg}", "depends_on": "w"},
            {"name": "first", "op": "lookup", "input": "mine", "depends_on": "mine"}],
            "outputs": {"weight": "@activity('first').output.firstRow.weight"}}}, steps=[
        {"name": "keep_big", "op": "filter", "items": "@createArray(1, 5, 9)", "condition": "@greater(item(), 4)"},
        {"name": "save", "op": "set_variable", "variable": "big", "value": "@activity('keep_big').output.value", "depends_on": "keep_big"},
        {"name": "child", "op": "execute_pipeline", "pipeline": "weights", "parameters": {"seg": "B"}},
        {"name": "w", "op": "set_variable", "variable": "w", "value": "@activity('child').output.pipelineReturnValue.weight", "depends_on": "child"}])
    assert md(run(c))["variables"] == {"big": [5, 9], "w": 3.0}


def test_classic_mode_is_unchanged_and_pipeline_mode_validates(mod):
    classic = _c(mod, steps=[{"id": "model", "op": "train", "model_type": "decision_tree", "task_type": "classification"},
                             {"id": "imp", "op": "importance", "model": "model"}], outputs={"assets": ["imp"]})
    assert not classic._engine_mode()
    assert {k.to_user_string() for k in classic.build_defs(None).assets[0].keys} == {"m_imp"}
    with pytest.raises(ValueError, match="required"):
        mod.MLPipelineComponent(asset_name_prefix="m", steps=[{"id": "x", "op": "scale"}]).build_defs(None)
    with pytest.raises(ValueError, match="not top-level"):
        _c(mod, parameters={"p": 1}, outputs={"assets": ["inner"]}, steps=[
            {"name": "each", "op": "foreach", "items": "@createArray(1)", "steps": [{"id": "inner", "op": "scale"}]}]).build_defs(None)
    with pytest.raises(ValueError, match="table_sinks"):
        _c(mod, parameters={"p": 1}, outputs={"table_sinks": [{"from": "x"}]}, steps=[{"id": "x", "op": "scale"}]).build_defs(None)
    with pytest.raises(ValueError, match="unknown op"):
        _c(mod, parameters={"p": 1}, steps=[{"id": "x", "op": "nope"}]).build_defs(None)
    asset = _c(mod, parameters={"min_accuracy": 0.5, "out": "x.csv"}, variables={"verdict": ""}, steps=GATED).build_defs(None).assets[0]
    assert {k.to_user_string() for k in asset.keys} == {"m_pipeline", "scored"}
    assert set(asset.op.config_schema.config_type.fields) == {"min_accuracy", "out"}


def test_a_failed_step_fails_the_asset_with_the_step_log(mod):
    c = _c(mod, parameters={"p": 1}, steps=[{"id": "bad", "op": "predict", "model": "no_such_model"}])
    result = run(c, raise_on_error=False)
    assert not result.success
    ev = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    log = ev.step_failure_data.user_failure_data.metadata["ml/step_log"].value
    assert "bad" in log and "no_such_model" in log

"""Control flow, run config and ADF's dependency/failure semantics, run through dg.materialize (no mocks)."""
import dagster as dg
import pytest

from .pipeline_helpers import example_doc, failure_metadata, metadata, run

pytestmark = pytest.mark.usefixtures("local_session")      # Snowpark local testing; no Snowflake account



def _component(mod, **attrs):
    return mod.SnowparkPipelineComponent(asset_name="p", connection={"local_testing": True}, **attrs)


def test_microsoft_filter_foreach_sample_defaults(mod):
    doc = example_doc("filter_foreach")
    result = run(mod.SnowparkPipelineComponent(**{**doc["attributes"], "connection": {"local_testing": True}}))
    md = metadata(result)
    # Filter keeps 4, 5, 6; the ForEach (batch_count 1) sets test to each in turn, so it ends at "6".
    assert md["variables"] == {"test": "6"}
    assert md["outputs"] == {"kept": 3, "last_value": "6"}
    assert md["parameters"] == {"inputs": [1, 2, 3, 4, 5, 6]}
    assert md["steps_succeeded"] == 5 and md["steps_failed"] == 0


def test_microsoft_sample_takes_inputs_from_run_config(mod):
    doc = example_doc("filter_foreach")
    result = run(mod.SnowparkPipelineComponent(**{**doc["attributes"], "connection": {"local_testing": True}}),
                 run_config={"ops": {"filter_foreach_sample": {"config": {"inputs": [10, 2, 7]}}}})
    assert metadata(result)["outputs"] == {"kept": 2, "last_value": "7"}


def test_required_parameter_without_default_must_be_given(mod):
    c = _component(mod, parameters={"name": {"type": "string"}}, variables={"v": ""},
                   steps=[{"name": "s", "op": "set_variable", "variable": "v", "value": "hi @{pipeline().parameters.name}"}])
    with pytest.raises(dg.DagsterInvalidConfigError):
        run(c)
    assert metadata(run(c, {"ops": {"p": {"config": {"name": "bob"}}}}))["variables"] == {"v": "hi bob"}


def test_empty_array_default(mod):
    c = _component(mod, parameters={"xs": {"type": "array", "default": []}}, variables={"n": 0},
                   steps=[{"name": "s", "op": "set_variable", "variable": "n", "value": "@length(pipeline().parameters.xs)"}])
    assert metadata(run(c))["variables"] == {"n": 0}


def test_parallel_foreach_runs_every_item(mod):
    c = _component(mod, variables={"seen": []}, steps=[
        {"name": "loop", "op": "foreach", "items": "@range(0, 25)", "batch_count": 8,
         "steps": [{"name": "add", "op": "append_variable", "variable": "seen", "value": "@mul(item(), 2)"}]}])
    assert sorted(metadata(run(c))["variables"]["seen"]) == [i * 2 for i in range(25)]


def test_failed_handler_is_a_try_catch(mod):
    """ADF leaf rule: a step whose only follower runs Upon Failure -> the pipeline succeeds."""
    c = _component(mod, variables={"caught": ""}, steps=[
        {"name": "boom", "op": "fail", "message": "bad input", "error_code": "E42"},
        {"name": "catch", "op": "set_variable", "variable": "caught", "value": "@activity('boom').error.message", "depends_on": {"boom": "Failed"}},
    ])
    md = metadata(run(c))
    assert md["variables"] == {"caught": "E42: bad input"}
    assert md["steps_failed"] == 1


def test_failure_with_skipped_success_branch_fails_the_pipeline(mod):
    c = _component(mod, variables={"v": ""}, steps=[
        {"name": "boom", "op": "fail", "message": "no"},
        {"name": "on_ok", "op": "set_variable", "variable": "v", "value": "ok", "depends_on": "boom"},
        {"name": "on_fail", "op": "set_variable", "variable": "v", "value": "handled", "depends_on": {"boom": "Failed"}},
    ])
    result = run(c, raise_on_error=False)
    assert not result.success
    md = failure_metadata(result)
    assert md["variables"] == {"v": "handled"} and md["steps_skipped"] == 1


def test_completed_and_skipped_conditions(mod):
    c = _component(mod, variables={"log": []}, steps=[
        {"name": "a", "op": "fail", "message": "x"},
        {"name": "b", "op": "append_variable", "variable": "log", "value": "b", "depends_on": "a"},                         # skipped
        {"name": "c", "op": "append_variable", "variable": "log", "value": "c", "depends_on": {"a": "Completed"}},         # runs
        {"name": "d", "op": "append_variable", "variable": "log", "value": "d", "depends_on": {"b": "Skipped"}},           # runs
        {"name": "e", "op": "append_variable", "variable": "log", "value": "e", "depends_on": {"a": ["Succeeded", "Failed"]}},
    ])
    # every leaf (c, d, e) succeeded -- b is not a leaf because d depends on it -- so the handled failure passes
    assert metadata(run(c))["variables"] == {"log": ["c", "d", "e"]}


def test_if_switch_until_wait(mod):
    c = _component(mod, parameters={"mode": "fast"}, variables={"path": [], "n": 0}, steps=[
        {"name": "check", "op": "if", "condition": "@equals(pipeline().parameters.mode, 'fast')",
         "if_true": [{"name": "t", "op": "append_variable", "variable": "path", "value": "true-branch"}],
         "if_false": [{"name": "f", "op": "append_variable", "variable": "path", "value": "false-branch"}]},
        {"name": "route", "op": "switch", "expression": "@pipeline().parameters.mode", "depends_on": "check",
         "cases": [{"value": "slow", "steps": [{"name": "s1", "op": "append_variable", "variable": "path", "value": "slow"}]},
                   {"value": "fast", "steps": [{"name": "s2", "op": "append_variable", "variable": "path", "value": "fast"}]}],
         "default": [{"name": "s3", "op": "append_variable", "variable": "path", "value": "default"}]},
        {"name": "count", "op": "until", "condition": "@greaterOrEquals(variables('n'), 3)", "depends_on": "route",
         "steps": [{"name": "inc", "op": "set_variable", "variable": "n", "value": "@add(variables('n'), 1)"},
                   {"name": "pause", "op": "wait", "seconds": 0, "depends_on": "inc"}]},
    ])
    md = metadata(run(c))
    assert md["variables"] == {"path": ["true-branch", "fast"], "n": 3}
    md = metadata(run(c, {"ops": {"p": {"config": {"mode": "other"}}}}))
    assert md["variables"]["path"] == ["false-branch", "default"]


def test_switch_cases_as_mapping_and_yaml_on_key(mod):
    c = _component(mod, variables={"v": ""}, steps=[
        {"name": "sw", "op": "switch", True: "@string(add(1, 1))",
         "cases": {"2": [{"name": "two", "op": "set_variable", "variable": "v", "value": "two"}]}}])
    assert metadata(run(c))["variables"] == {"v": "two"}


def test_until_gives_up_after_max_iterations(mod):
    c = _component(mod, variables={"n": 0}, steps=[
        {"name": "loop", "op": "until", "condition": "@false", "max_iterations": 4,
         "steps": [{"name": "inc", "op": "set_variable", "variable": "n", "value": "@add(variables('n'), 1)"}]}])
    result = run(c, raise_on_error=False)
    assert not result.success and failure_metadata(result)["variables"] == {"n": 4}


def test_step_retry(mod, local_session):
    # a lookup of a table that does not exist yet fails; retried once, then fails the run
    c = _component(mod, variables={"v": ""}, steps=[
        {"name": "look", "op": "lookup", "source": {"kind": "table", "table": "FLAG"}, "retry": 1, "retry_interval_seconds": 0},
        {"name": "set", "op": "set_variable", "variable": "v", "value": "@string(activity('look').output.firstRow.A)", "depends_on": "look"}])
    result = run(c, raise_on_error=False)
    assert not result.success
    assert [r for r in failure_metadata(result)["step_log"].splitlines() if "| look |" in r][0].count("Failed") == 1
    local_session.create_dataframe([[7]], schema=["A"]).write.save_as_table("FLAG", mode="overwrite")
    assert metadata(run(c))["variables"] == {"v": "7"}


def test_expression_functions(mod):
    c = _component(mod, variables={"out": {}}, steps=[{"name": "s", "op": "set_variable", "variable": "out", "value": {
        "concat": "@concat('a', string(1), 'b')", "if": "@if(empty(createArray()), 'empty', activity('nope').output)",
        "json": "@json('{\"k\": [1, 2]}').k[1]", "split": "@split('a,b,c', ',')", "union": "@union(createArray(1, 2), createArray(2, 3))",
        "date": "@formatDateTime('2026-03-05T10:20:30Z', 'yyyy-MM-dd')", "add_days": "@addDays('2026-03-05', 30, 'yyyyMMdd')",
        "coalesce": "@coalesce(null, 'x')", "optional": "@json('{}')?.missing", "interp": "n=@{add(1, 2)} ok=@{true}",
        "escaped": "@@not-an-expression", "div": "@div(7, 2)",
    }}])
    out = metadata(run(c))["variables"]["out"]
    assert out == {"concat": "a1b", "if": "empty", "json": 2, "split": ["a", "b", "c"], "union": [1, 2, 3], "date": "2026-03-05",
                   "add_days": "20260404", "coalesce": "x", "optional": None, "interp": "n=3 ok=true", "escaped": "@not-an-expression", "div": 3}

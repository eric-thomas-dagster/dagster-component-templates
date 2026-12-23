"""What the ADF converter needs to emit one defs.yaml per pipeline: inactive activities, ExecutePipeline, activity
timeouts, global parameters, and data steps that call existing registry components and resources."""
import pathlib

import dagster as dg
import pandas as pd
import pytest

from .pipeline_helpers import failure_metadata, metadata, run

REPO = pathlib.Path(__file__).resolve().parents[4]

pytestmark = pytest.mark.usefixtures("local_session")      # Snowpark local testing; no Snowflake account



def _c(mod, **attrs):
    return mod.SnowparkPipelineComponent(asset_name="p", connection={"local_testing": True}, **attrs)


@pytest.mark.parametrize("mark,succeeds,log", [
    ("Succeeded", True, ["after-ok"]),
    ("Skipped", True, ["after-skip"]),
    ("Failed", False, ["after-fail"]),      # the handler ran, but the skipped {Copy: Succeeded} leaf points back at Copy
])
def test_inactive_step_takes_its_mark(mod, mark, succeeds, log):
    c = _c(mod, variables={"log": []}, steps=[
        {"name": "Copy", "op": "fail", "message": "never runs", "state": "Inactive", "on_inactive_mark_as": mark},
        {"name": "ok", "op": "append_variable", "variable": "log", "value": "after-ok", "depends_on": {"Copy": "Succeeded"}},
        {"name": "skip", "op": "append_variable", "variable": "log", "value": "after-skip", "depends_on": {"Copy": "Skipped"}},
        {"name": "fail", "op": "append_variable", "variable": "log", "value": "after-fail", "depends_on": {"Copy": "Failed"}},
    ])
    result = run(c, raise_on_error=False)
    md = metadata(result) if result.success else failure_metadata(result)
    assert result.success is succeeds and md["variables"] == {"log": log}
    assert f"{mark} (inactive)" in md["step_log"]


def test_inactive_marked_failed_as_a_leaf_fails_the_pipeline(mod):
    c = _c(mod, steps=[{"name": "Copy", "op": "wait", "seconds": 0, "state": "Inactive", "on_inactive_mark_as": "Failed"}])
    result = run(c, raise_on_error=False)
    assert not result.success


def test_execute_pipeline_parameters_return_value_and_lineage(mod):
    c = _c(mod, parameters={"n": 3}, variables={"got": None, "caller": ""}, global_parameters={"env": "dev"}, pipelines={
        "child": {
            "parameters": {"count": {"type": "int"}, "prefix": {"type": "string", "default": "x"}},
            "variables": {"acc": []},
            "steps": [{"name": "loop", "op": "foreach", "items": "@range(0, pipeline().parameters.count)", "sequential": True,
                       "steps": [{"name": "add", "op": "append_variable", "variable": "acc", "value": "@{pipeline().parameters.prefix}@{item()}"}]}],
            "outputs": {"items": "@variables('acc')", "by": "@pipeline().TriggeredByPipelineName",
                        "env": "@pipeline().globalParameters.env"},
        }}, steps=[
        {"name": "Run child", "op": "execute_pipeline", "pipeline": "child", "parameters": {"count": "@pipeline().parameters.n", "PREFIX": "r"}},
        {"name": "keep", "op": "set_variable", "variable": "got", "value": "@activity('Run child').output.pipelineReturnValue",
         "depends_on": "Run child"},
    ])
    md = metadata(run(c))
    assert md["variables"]["got"] == {"items": ["r0", "r1", "r2"], "by": "p", "env": "dev"}
    assert "Run child>loop[2]/add" in md["step_log"]                 # the child's steps are in the same step log


def test_execute_pipeline_failure_and_missing_parameter(mod):
    child = {"steps": [{"name": "boom", "op": "fail", "message": "child broke", "error_code": "E1"}]}
    c = _c(mod, variables={"err": ""}, pipelines={"child": child, "needs": {"parameters": {"x": {"type": "string"}}, "steps": [
        {"name": "w", "op": "wait", "seconds": 0}]}}, steps=[
        {"name": "call", "op": "execute_pipeline", "pipeline": "child"},
        {"name": "catch", "op": "set_variable", "variable": "err", "value": "@activity('call').error.message", "depends_on": {"call": "Failed"}},
        {"name": "call2", "op": "execute_pipeline", "pipeline": "needs", "depends_on": {"catch": "Succeeded"}},
    ])
    result = run(c, raise_on_error=False)
    md = failure_metadata(result)
    assert md["variables"]["err"] == "E1: pipeline child failed: E1: child broke"
    assert "parameter 'x' is required" in md["step_log"]


@pytest.mark.parametrize("pipelines,steps,match", [
    ({}, [{"name": "c", "op": "execute_pipeline", "pipeline": "nope"}], "not under pipelines"),
    ({"a": {"steps": [{"name": "x", "op": "execute_pipeline", "pipeline": "b"}]},
      "b": {"steps": [{"name": "y", "op": "execute_pipeline", "pipeline": "a"}]}},
     [{"name": "c", "op": "execute_pipeline", "pipeline": "a"}], "cycle"),
    ({}, [{"name": "c", "op": "wait", "seconds": 0, "state": "Disabled"}], "state must be"),
    ({}, [{"name": "c", "op": "wait", "seconds": 0, "state": "Inactive", "on_inactive_mark_as": "Done"}], "on_inactive_mark_as"),
])
def test_converter_shapes_rejected_at_load(mod, pipelines, steps, match):
    with pytest.raises(ValueError, match=match):
        _c(mod, pipelines=pipelines, steps=steps).build_defs(None)


def test_step_names_may_repeat_across_pipelines(mod):
    _c(mod, pipelines={"child": {"steps": [{"name": "Wait1", "op": "wait", "seconds": 0}]}},
       steps=[{"name": "Wait1", "op": "execute_pipeline", "pipeline": "child"}]).build_defs(None)


def test_step_timeout(mod):
    c = _c(mod, variables={"why": ""}, steps=[
        {"name": "slow", "op": "wait", "seconds": 5, "timeout_seconds": 0.2},
        {"name": "catch", "op": "set_variable", "variable": "why", "value": "@activity('slow').error.message", "depends_on": {"slow": "Failed"}}])
    assert metadata(run(c))["variables"] == {"why": "ActivityTimeout: step timed out after 0.2s"}


class Warehouse(dg.ConfigurableResource):
    region: str = "EU"

    def query(self, sql: str):
        return pd.DataFrame({"region": [self.region, "US"], "n": [2, 3]})

    def row_count(self, table: str, scale: int = 1) -> int:
        return 41 * scale + 1


def test_call_resource_frame_and_scalar(mod):
    c = _c(mod, variables={"n": 0}, sinks=[{"from": "q", "kind": "none"}], steps=[
        {"name": "q", "op": "call_resource", "resource_key": "wh", "method": "query", "args": ["select 1"]},
        {"name": "count", "op": "call_resource", "resource_key": "wh", "method": "row_count", "kwargs": {"table": "t", "scale": 1}},
        {"name": "set", "op": "set_variable", "variable": "n", "value": "@activity('count').output.value", "depends_on": "count"}])
    result = run(c, resources={"wh": Warehouse()})
    assert metadata(result)["variables"] == {"n": 42}
    assert result.output_for_node("p", "result").n.sum() == 5


def test_invoke_registry_component_on_a_dataset(mod, tmp_path, monkeypatch, local_session):
    monkeypatch.syspath_prepend(str(REPO))                          # dagster_community_components from this checkout
    local_session.create_dataframe(pd.DataFrame({"name": ["a", "b", "c"], "age": [10, 30, 50]})).write.save_as_table("PEOPLE", mode="overwrite")
    c = _c(mod, parameters={"min_age": 18}, sinks=[{"from": "adults", "kind": "none"}], steps=[
        {"id": "people", "source": {"kind": "table", "table": "PEOPLE"}},
        {"name": "adults", "op": "invoke_component", "depends_on": "people", "input": "people",
         "component_type": "dagster_community_components.FilterComponent",
         "attributes": {"condition": "age > @{pipeline().parameters.min_age}"}, "asset_key": "adult_people"},
        {"name": "n", "op": "lookup", "input": "adults", "first_row_only": False, "depends_on": "adults"}])
    result = run(c)
    assert run_names(result.output_for_node("p", "result")) == ["b", "c"]
    assert "adults" in metadata(result, "p")["datasets"]      # Snowpark datasets stay lazy: names only
    assert metadata(result, "adult_people")["rows_written"] == 2       # the invoked component's result is its own asset


def run_names(df):
    return sorted(df["name"].tolist())


def test_more_adf_date_functions(mod):
    c = _c(mod, variables={"out": {}}, steps=[{"name": "s", "op": "set_variable", "variable": "out", "value": {
        "month": "@addToTime('2026-01-31T00:00:00Z', 1, 'Month', 'yyyy-MM-dd')",
        "back": "@subtractFromTime('2026-03-01', 1, 'Day', 'yyyy-MM-dd')",
        "som": "@startOfMonth('2026-03-17T10:00:00Z', 'yyyy-MM-dd')", "doy": "@dayOfYear('2026-02-01')",
        "ticks": "@ticks('0001-01-02T00:00:00Z')", "trig": "@empty(trigger().startTime)",
    }}])
    assert metadata(run(c))["variables"]["out"] == {"month": "2026-02-28", "back": "2026-02-28", "som": "2026-03-01", "doy": 32,
                                                    "ticks": 864000000000, "trig": False}


def test_call_python_for_activities_without_a_step(mod, tmp_path, monkeypatch):
    (tmp_path / "adf_steps_demo.py").write_text(
        "import pandas as pd\n"
        "def web(url, context=None):\n"
        "    return {'statusCode': 200, 'url': url, 'pipeline': context['pipeline'], 'n': context['parameters']['n']}\n"
        "def frame(rows):\n"
        "    return pd.DataFrame({'i': list(range(rows))})\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    c = _c(mod, parameters={"n": 2}, variables={"code": 0}, sinks=[{"from": "f", "kind": "none"}], steps=[
        {"name": "Web1", "op": "call_python", "function": "adf_steps_demo:web", "kwargs": {"url": "https://x/@{pipeline().parameters.n}"},
         "pass_context": True},
        {"name": "set", "op": "set_variable", "variable": "code", "value": "@activity('Web1').output.statusCode", "depends_on": "Web1"},
        {"name": "f", "op": "call_python", "function": "adf_steps_demo.frame", "args": ["@pipeline().parameters.n"]}])
    result = run(c)
    assert metadata(result)["variables"] == {"code": 200}
    assert len(result.output_for_node("p", "result")) == 2

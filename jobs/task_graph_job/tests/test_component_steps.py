"""Component steps: an asset component run as a step of the job."""
import importlib.util
import sys
import types
from pathlib import Path
from typing import Optional

import dagster as dg
import pytest

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("task_graph_component_steps", HERE.parent / "component.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

RAN = []


class Mail(dg.ConfigurableResource):
    sender: str = "a@example.com"


class Load(dg.Component, dg.Model, dg.Resolvable):
    """Stands for an asset component: templated settings, a connection, metadata, an optional result."""
    asset_name: str
    path: str = ""
    times: int = 1
    answer: Optional[list] = None
    resource_key: Optional[str] = None
    fail: bool = False
    closed: bool = False
    timeout_seconds: Optional[int] = None

    def build_defs(self, context):
        me = self

        @dg.asset(key=me.asset_name, output_required=False, required_resource_keys={me.resource_key} if me.resource_key else None)
        def load(context: dg.AssetExecutionContext):
            sender = getattr(context.resources, me.resource_key).sender if me.resource_key else None
            day = context.partition_key if context.has_partition_key else None
            RAN.append((me.asset_name, me.path, day, sender, me.timeout_seconds, context.asset_key.to_user_string()))
            if me.fail:
                raise RuntimeError("no")
            if me.closed:
                return
            context.add_output_metadata({"seen": 1})
            md = {"rows": 3} if me.answer is None else {"return_value": dg.MetadataValue.json(me.answer)}
            yield dg.MaterializeResult(metadata=md)

        return dg.Definitions(assets=[load])


class Reads(dg.Component, dg.Model, dg.Resolvable):
    """An asset component with `deps`, and optionally one that reads another asset's value."""
    asset_name: str
    deps: Optional[list] = None
    reads: bool = False

    def build_defs(self, context):
        me = self
        if me.reads:
            @dg.asset(key=me.asset_name, deps=[dg.AssetKey.from_user_string(d) for d in me.deps or []], ins={"upstream": dg.AssetIn(key="orders")})
            def load(context: dg.AssetExecutionContext, upstream):
                RAN.append((me.asset_name, upstream))
        else:
            @dg.asset(key=me.asset_name, deps=[dg.AssetKey.from_user_string(d) for d in me.deps or []])
            def load(context: dg.AssetExecutionContext):
                RAN.append((me.asset_name, None))
        return dg.Definitions(assets=[load])


class Two(dg.Component, dg.Model, dg.Resolvable):
    def build_defs(self, context):
        return dg.Definitions(assets=[dg.AssetsDefinition.from_op(dg.op(name=n)(lambda: 1)) for n in ("a", "b")])


def told(loaded=None):
    RAN.append(("told", {"loaded": loaded}))


@pytest.fixture(autouse=True)
def module(monkeypatch):
    fake = types.ModuleType("stand_in_components")
    fake.Load, fake.Two, fake.Reads, fake.told = Load, Two, Reads, told
    monkeypatch.setitem(sys.modules, "stand_in_components", fake)
    RAN.clear()


def _job(steps, **more):
    defs = mod.TaskGraphJobComponent(job_name="nightly", steps=steps, **more).build_defs(None)
    return dg.Definitions.merge(defs, dg.Definitions(resources={"mail": Mail()})).resolve_job_def("nightly")


LOAD = "stand_in_components.Load"


def _execute(job) -> bool:
    """With the job's own executor, which execute_in_process leaves out."""
    from dagster._core.definitions.job_base import InMemoryJob
    from dagster._core.execution.api import create_execution_plan, execute_run

    config = {"execution": {"config": {"in_process": {}}}}
    with dg.DagsterInstance.ephemeral() as instance:
        plan = create_execution_plan(InMemoryJob(job), config)
        run = instance.create_run_for_job(job_def=job, run_config=config, execution_plan=plan)
        return execute_run(InMemoryJob(job), run, instance).success


def test_value_connection_partition_and_limit():
    job = _job([
        {"id": "load", "component": LOAD, "render_template": True, "attributes": {"path": "s3://b/{{ ds }}/{{ params.region }}", "resource_key": "mail"},
         "execution_timeout_seconds": 60, "pool": "loads"},
        {"id": "tell", "callable_path": "stand_in_components:told", "inputs": {"loaded": "load"}},
    ], partition_type="daily", partition_start="2026-01-01", params={"region": "eu"})
    assert job.nodes[0].definition.pool == "loads" or job.nodes[1].definition.pool == "loads"
    assert job.execute_in_process(partition_key="2026-01-05").success
    assert RAN == [("load", "s3://b/2026-01-05/eu", "2026-01-05", "a@example.com", 60, "load"), ("told", {"loaded": {"rows": 3, "seen": 1}})]


def test_one_run_of_the_component_for_each_item():
    job = _job([
        {"id": "find", "component": LOAD, "attributes": {"answer": ["x", "y"]}},
        {"id": "load", "component": LOAD, "depends_on": ["find"], "expand": {"path": "find"}},
    ])
    assert job.execute_in_process().success
    assert sorted(r[1] for r in RAN if r[0] == "load") == ["x", "y"]


def test_deps_of_the_component_do_not_stop_the_step():
    job = _job([{"id": "wait", "component": "stand_in_components.Reads", "attributes": {"deps": ["raw/orders", "raw/customers"]}}])
    assert job.execute_in_process().success
    assert RAN == [("wait", None)]


def test_a_component_that_reads_a_value_gets_the_steps_or_says_what_is_missing():
    reads = {"id": "sum", "component": "stand_in_components.Reads", "attributes": {"reads": True, "deps": ["raw/orders"]}}
    job = _job([{"id": "find", "component": LOAD, "attributes": {"answer": [1, 2]}}, {**reads, "inputs": {"upstream": "find"}}])
    assert job.execute_in_process().success
    assert RAN[-1] == ("sum", [1, 2])
    with pytest.raises(dg.Failure, match="reads .'upstream'.: name the step"):
        _job([reads]).execute_in_process()


def test_failure_and_no_result():
    job = _job([
        {"id": "bad", "component": LOAD, "attributes": {"fail": True}},
        {"id": "after", "callable_path": "stand_in_components:told", "depends_on": ["bad"], "trigger_rule": "all_done"},
        {"id": "never", "callable_path": "stand_in_components:told", "depends_on": ["bad"]},
    ])
    assert not _execute(job)
    assert [r[0] for r in RAN] == ["bad", "told"]
    RAN.clear()
    job = _job([
        {"id": "closed", "component": LOAD, "attributes": {"closed": True}},
        {"id": "never", "callable_path": "stand_in_components:told", "depends_on": ["closed"]},
    ])
    assert job.execute_in_process().success
    assert [r[0] for r in RAN] == ["closed"]


@pytest.mark.parametrize("step, says", [
    ({"component": LOAD, "attributes": {"times": "many"}}, "times"),
    ({"component": "stand_in_components.Missing"}, "can't be loaded"),
    ({"component": "stand_in_components.Two"}, "exactly one asset"),
    ({"component": LOAD, "command": "true"}, "belongs|don't apply|component"),
    ({"command": "true", "attributes": {}}, "belong to component steps"),
])
def test_wrong_settings_show_when_the_project_loads(step, says):
    with pytest.raises(Exception, match=says):
        _job([{"id": "s", **step}])

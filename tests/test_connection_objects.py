"""A Python function gets the connection itself: `s3.get_client()` works as it does in an asset with a typed parameter."""
import importlib.util
import sys
import types
from pathlib import Path

import dagster as dg
import pytest

ROOT = Path(__file__).resolve().parents[1]
PLACES = ["assets/infrastructure/python_callable_asset", "jobs/python_callable_job", "jobs/task_graph_job", "assets/transforms/dynamic_fanout_asset"]


class Bucket(dg.ConfigurableResource, dg.IAttachDifferentObjectToOpContext):
    """Like Dagster's S3Resource: `context.resources` carries its client instead of itself."""

    region: str = "here"

    def get_client(self):
        return f"client in {self.region}"

    def get_object_to_set_on_execution_context(self):
        return self.get_client()


def _component(folder):
    spec = importlib.util.spec_from_file_location("conn_" + folder.split("/")[-1], ROOT / folder / "component.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return next(c for n, c in vars(mod).items() if isinstance(c, type) and c.__module__ == mod.__name__ and n.endswith("Component"))


@pytest.fixture
def seen(monkeypatch):
    got = []
    code = types.ModuleType("conn_code")
    code.use = lambda s3, plain: got.append((s3.get_client(), plain))
    monkeypatch.setitem(sys.modules, "conn_code", code)
    return got


def test_copies_are_identical():
    blocks = set()
    for folder in PLACES:
        text = (ROOT / folder / "component.py").read_text(encoding="utf-8")
        blocks.add(text[text.index("# BEGIN connection object"):text.index("# END connection object")])
    assert len(blocks) == 1


@pytest.mark.parametrize("folder", PLACES[:3])
def test_the_function_gets_the_connection_itself(folder, seen):
    step = {"callable_path": "conn_code:use", "resources": {"s3": "lake", "plain": "plain"}}
    settings = {"assets/infrastructure/python_callable_asset": {"asset_key": "a", **step},
                "jobs/python_callable_job": {"job_name": "j", **step},
                "jobs/task_graph_job": {"job_name": "j", "steps": [{"id": "use", "type": "python", **step}]}}[folder]
    defs = dg.Definitions.merge(_component(folder)(**settings).build_defs(None), dg.Definitions(resources={"lake": Bucket(region=dg.EnvVar("CONN_REGION")), "plain": "x"}))
    import os

    os.environ["CONN_REGION"] = "there"
    try:
        if folder.startswith("assets"):
            job = defs.resolve_implicit_global_asset_job_def()
        else:
            job = defs.resolve_job_def("j")
        assert job.execute_in_process().success
    finally:
        del os.environ["CONN_REGION"]
    assert seen == [("client in there", "x")]


def test_each_fan_out_function_gets_the_connections_it_asks_for(monkeypatch):
    got = []
    code = types.ModuleType("fan_code")
    code.find = lambda s3: got.append(("find", s3.get_client())) or [1, 2]
    code.work = lambda item, plain: got.append(("work", item, plain)) or item
    code.end = lambda results: sum(results)
    monkeypatch.setitem(sys.modules, "fan_code", code)
    made = _component(PLACES[3])(asset_name="fan", discover_callable_path="fan_code:find", process_callable_path="fan_code:work",
                                 collect_callable_path="fan_code:end", resources={"s3": "lake", "plain": "plain"}).build_defs(None)
    defs = dg.Definitions.merge(made, dg.Definitions(resources={"lake": Bucket(), "plain": "x"}))
    result = defs.resolve_implicit_global_asset_job_def().execute_in_process()
    assert result.success and result.output_for_node("fan") == 3
    assert sorted(got, key=str) == [("find", "client in here"), ("work", 1, "x"), ("work", 2, "x")]

"""op_name: the job's single op keeps a chosen name (e.g. the Airflow task id)."""
import importlib.util
import pathlib
import sys
import types

import dagster as dg
import pytest
from pydantic import ValidationError


def _load():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("python_callable_job_component", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mod = _load()
CALLS = []


@pytest.fixture(autouse=True)
def _callable_module():
    m = types.ModuleType("pcj_test_callables")
    m.run = lambda **kw: CALLS.append(kw) or "done"
    sys.modules["pcj_test_callables"] = m
    CALLS.clear()
    yield
    sys.modules.pop("pcj_test_callables", None)


def _job(**overrides):
    attrs = dict(job_name="nightly_cleanup", callable_path="pcj_test_callables:run", kwargs={"n": 1})
    attrs.update(overrides)
    (job,) = mod.PythonCallableJobComponent(**attrs).build_defs(None).jobs
    return job


def test_default_op_name_unchanged():
    job = _job()
    assert [n.name for n in job.graph.nodes] == ["nightly_cleanup_op"]


def test_op_name_used_and_job_runs():
    job = _job(op_name="extract_orders")
    assert [n.name for n in job.graph.nodes] == ["extract_orders"]
    result = job.execute_in_process()
    assert result.success
    assert [e.step_key for e in result.get_step_success_events()] == ["extract_orders"]
    assert CALLS == [{"n": 1}]


@pytest.mark.parametrize("bad", ["extract-orders", "group.task", "has space", ""])
def test_invalid_op_name_rejected(bad):
    with pytest.raises(ValidationError, match="not a valid Dagster name"):
        mod.PythonCallableJobComponent(job_name="j", callable_path="pcj_test_callables:run", op_name=bad)

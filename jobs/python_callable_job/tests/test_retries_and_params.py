"""Retries (Airflow retries / retry_delay / retry_exponential_backoff) and params overridable per
run (Airflow params / dag_run.conf)."""
import importlib.util
import pathlib
import sys
import types

import dagster as dg
import pytest
from pydantic import ValidationError


def _load():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("python_callable_job_component_retries", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mod = _load()
CALLS = []
STATE = {"fail_times": 0}


@pytest.fixture(autouse=True)
def _callable_module():
    m = types.ModuleType("pcj_retry_callables")

    def flaky(**kw):
        CALLS.append(kw)
        if len(CALLS) <= STATE["fail_times"]:
            raise RuntimeError("transient")
        return "ok"

    def with_params(n, params=None):
        CALLS.append({"n": n, "params": params})

    def no_params(n):
        CALLS.append({"n": n})

    m.flaky, m.with_params, m.no_params = flaky, with_params, no_params
    sys.modules["pcj_retry_callables"] = m
    CALLS.clear()
    STATE["fail_times"] = 0
    yield
    sys.modules.pop("pcj_retry_callables", None)


def _job(**overrides):
    attrs = dict(job_name="nightly", callable_path="pcj_retry_callables:flaky")
    attrs.update(overrides)
    (job,) = mod.PythonCallableJobComponent(**attrs).build_defs(None).jobs
    return job


def _op(job):
    (node,) = job.graph.nodes
    return node.definition


# ---- retries ----

def test_no_retry_policy_by_default():
    assert _op(_job()).retry_policy is None


@pytest.mark.parametrize("name,expected", [
    ("fixed", None), ("linear", dg.Backoff.LINEAR), ("exponential", dg.Backoff.EXPONENTIAL),
    ("Exponential", dg.Backoff.EXPONENTIAL),
])
def test_retry_policy_built(name, expected):
    rp = _op(_job(retry_policy_max_retries=3, retry_policy_delay_seconds=30, retry_policy_backoff=name)).retry_policy
    assert rp.max_retries == 3 and rp.delay == 30 and rp.backoff == expected and rp.jitter is None


def test_retry_jitter():
    rp = _op(_job(retry_policy_max_retries=1, retry_policy_jitter="plus_minus")).retry_policy
    assert rp.jitter == dg.Jitter.PLUS_MINUS and rp.delay == 1


@pytest.mark.parametrize("field,bad", [("retry_policy_backoff", "quadratic"), ("retry_policy_jitter", "some")])
def test_unknown_retry_values_rejected(field, bad):
    with pytest.raises(ValidationError, match=field):
        mod.PythonCallableJobComponent(job_name="j", callable_path="pcj_retry_callables:flaky", **{field: bad})


def test_failing_callable_is_retried_until_it_succeeds():
    STATE["fail_times"] = 2
    job = _job(retry_policy_max_retries=2, retry_policy_delay_seconds=0)
    result = job.execute_in_process(instance=dg.DagsterInstance.ephemeral())
    assert result.success
    assert len(CALLS) == 3


def test_retries_exhausted_fails():
    STATE["fail_times"] = 5
    job = _job(retry_policy_max_retries=1, retry_policy_delay_seconds=0)
    result = job.execute_in_process(instance=dg.DagsterInstance.ephemeral(), raise_on_error=False)
    assert not result.success
    assert len(CALLS) == 2


# ---- params ----

def test_params_default_passed_to_callable():
    job = _job(callable_path="pcj_retry_callables:with_params", kwargs={"n": 1}, params={"env": "dev", "limit": 10})
    assert job.execute_in_process().success
    assert CALLS == [{"n": 1, "params": {"env": "dev", "limit": 10}}]


def test_run_config_overrides_params_key_by_key():
    job = _job(callable_path="pcj_retry_callables:with_params", kwargs={"n": 1},
               params={"env": "dev", "limit": 10}, op_name="extract")
    result = job.execute_in_process(run_config={"ops": {"extract": {"config": {"params": {"env": "prod", "new": True}}}}})
    assert result.success
    assert CALLS == [{"n": 1, "params": {"env": "prod", "limit": 10, "new": True}}]


def test_run_params_without_defaults():
    job = _job(callable_path="pcj_retry_callables:with_params", kwargs={"n": 2})
    assert job.execute_in_process(run_config={"ops": {"nightly_op": {"config": {"params": {"x": 1}}}}}).success
    assert CALLS == [{"n": 2, "params": {"x": 1}}]


def test_no_params_means_no_params_kwarg():
    job = _job(callable_path="pcj_retry_callables:no_params", kwargs={"n": 3})
    assert job.execute_in_process().success
    assert CALLS == [{"n": 3}]


def test_var_kwargs_callable_receives_params():
    job = _job(params={"a": 1})
    assert job.execute_in_process().success
    assert CALLS == [{"params": {"a": 1}}]


def test_params_for_callable_without_params_argument_fails_clearly():
    job = _job(callable_path="pcj_retry_callables:no_params", kwargs={"n": 3}, params={"a": 1})
    result = job.execute_in_process(raise_on_error=False)
    assert not result.success
    (failure,) = result.get_step_failure_events()
    assert "takes no `params` argument" in failure.step_failure_data.error.message

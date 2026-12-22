"""retry_backoff on dynamic_fanout_job: exponential (default) / linear / fixed (constant delay,
backoff=None); anything else is rejected at load time."""
import importlib.util
import pathlib
import sys
import types

import dagster as dg
import pytest
from pydantic import ValidationError


def _load():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("dynamic_fanout_job_component", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mod = _load()
ATTEMPTS = {}


@pytest.fixture(autouse=True)
def _callables():
    m = types.ModuleType("dfj_test_callables")
    m.discover = lambda: [1, 2]

    def flaky(item):
        ATTEMPTS[item] = ATTEMPTS.get(item, 0) + 1
        if ATTEMPTS[item] == 1:
            raise RuntimeError("transient")
        return item * 2

    m.flaky = flaky
    sys.modules["dfj_test_callables"] = m
    ATTEMPTS.clear()
    yield
    sys.modules.pop("dfj_test_callables", None)


def _component(**overrides):
    attrs = dict(
        job_name="fan", discover_callable_path="dfj_test_callables:discover",
        process_callable_path="dfj_test_callables:flaky", retry_max_retries=2, retry_delay_seconds=5,
    )
    attrs.update(overrides)
    return mod.DynamicFanoutJobComponent(**attrs)


def _process_policy(component):
    (job,) = component.build_defs(None).jobs
    return job.graph.node_named("fan_process").definition.retry_policy


@pytest.mark.parametrize(
    "value, backoff, delays",
    [
        ("exponential", dg.Backoff.EXPONENTIAL, [5, 15, 35]),
        ("linear", dg.Backoff.LINEAR, [5, 10, 15]),
        ("fixed", None, [5, 5, 5]),
    ],
)
def test_retry_policy_produced(value, backoff, delays):
    policy = _process_policy(_component(retry_backoff=value))
    assert policy.max_retries == 2 and policy.delay == 5
    assert policy.backoff is backoff
    assert [policy.calculate_delay(n) for n in (1, 2, 3)] == delays


def test_default_stays_exponential():
    assert _process_policy(_component()).backoff is dg.Backoff.EXPONENTIAL


@pytest.mark.parametrize("bad", ["constant", "LINEARR"])
def test_unknown_backoff_rejected(bad):
    with pytest.raises(ValidationError, match="retry_backoff must be one of"):
        _component(retry_backoff=bad)


def test_fixed_backoff_retries_for_real():
    (job,) = _component(retry_backoff="fixed", retry_max_retries=1, retry_delay_seconds=None).build_defs(None).jobs
    assert job.execute_in_process().success
    assert ATTEMPTS == {1: 2, 2: 2}

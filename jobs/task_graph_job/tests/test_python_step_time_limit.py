"""A Python step has a time limit too, and still sees its step's context."""
import sys
import time
import types

import dagster as dg
import pytest

from ..component import TaskGraphJobComponent


@pytest.fixture
def code(monkeypatch):
    made = types.ModuleType("limited_code")
    made.slow = lambda: time.sleep(3)
    made.quick = lambda: dg.OpExecutionContext.get().run_id and "done"
    made.broken = lambda: 1 / 0
    monkeypatch.setitem(sys.modules, "limited_code", made)


def _run(step, **more):
    job = TaskGraphJobComponent(job_name="limits", steps=[{"id": "a", "callable_path": f"limited_code:{step}", "execution_timeout_seconds": 0.5, **more}])
    return job.build_defs(None).resolve_job_def("limits").execute_in_process(raise_on_error=False)


def _error(result):
    event = next(e for e in result.all_events if e.is_step_failure)
    return str(event.event_specific_data.error)+str(event.event_specific_data.user_failure_data)


def test_a_slow_function_fails_the_step(code):
    started = time.monotonic()
    result = _run("slow")
    assert not result.success and "Exceeded timeout_seconds=0.5" in _error(result)
    assert time.monotonic() - started < 3


def test_a_quick_function_goes_on_and_has_its_context(code):
    result = _run("quick")
    assert result.success and result.output_for_node("a") == "done"


def test_its_own_error_is_kept(code):
    assert "ZeroDivisionError" in _error(_run("broken"))

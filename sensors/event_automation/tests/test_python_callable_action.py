"""Tests for EventAutomationComponent's `python_callable` action -- the Airflow
on_success_callback/on_failure_callback equivalent (addendum section C3 of the migration-skills
converter audit pasted into this session). Same conventions as test_log_command_and_on_load.py:
_execute_action tested directly with a MagicMock logger, callable resolved via a real dotted
'module.path:function_name' string against a real importable module-level function -- never
mocked, matching this repo's discipline for callable_path-based fields (see
wait_until_asset/tests/test_wait_until_asset.py). The fixture writes to a file named by an env
var rather than in-memory module state, since `importlib.import_module`'s absolute dotted path
and this test file's own relative import are not guaranteed to land on the same module object."""
import json
import os
from unittest.mock import MagicMock

import pytest

from .conftest import load_component_module

comp_mod = load_component_module()

FIXTURES_PATH = "sensors.event_automation.tests.fixture_callables"


def test_python_callable_action_is_called_with_the_token_context(tmp_path):
    out = tmp_path / "calls.jsonl"
    os.environ["TEST_RECORD_CONTEXT_PATH"] = str(out)
    try:
        action = comp_mod.PythonCallableAction(callable_path=f"{FIXTURES_PATH}:record_context")
        tokens = {"event_type": "run_status", "run_id": "abc123", "job_name": "my_job", "status": "SUCCESS"}
        result = comp_mod._execute_action(action, tokens, MagicMock())
        assert result is None
        lines = out.read_text(encoding="utf-8").splitlines()
        assert len(lines) == 1
        assert json.loads(lines[0]) == tokens
    finally:
        os.environ.pop("TEST_RECORD_CONTEXT_PATH", None)


def test_python_callable_action_exception_logs_a_warning_by_default():
    action = comp_mod.PythonCallableAction(callable_path=f"{FIXTURES_PATH}:always_raises")
    logger = MagicMock()
    comp_mod._execute_action(action, {}, logger)
    logger.warning.assert_called_once()
    assert "boom" in logger.warning.call_args[0][0]


def test_python_callable_action_fail_on_exception_raises():
    action = comp_mod.PythonCallableAction(callable_path=f"{FIXTURES_PATH}:always_raises", fail_on_exception=True)
    with pytest.raises(RuntimeError, match="boom"):
        comp_mod._execute_action(action, {}, MagicMock())


def test_python_callable_action_rejects_malformed_callable_path():
    action = comp_mod.PythonCallableAction(callable_path="not_a_valid_path")
    with pytest.raises(ValueError, match="callable_path must be"):
        comp_mod._execute_action(action, {}, MagicMock())

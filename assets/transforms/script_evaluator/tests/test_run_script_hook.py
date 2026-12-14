"""SL5: the public run_script_hook() -- an op can run a ScriptHook script and get the error documents as data."""
import importlib.util
import os
import sys

import pandas as pd
import pytest

from .test_script_hook_mode import JS_HOOK, PY_HOOK, RECORDS

_COMPONENT_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "component.py")


@pytest.fixture(scope="module")
def mod():
    spec = importlib.util.spec_from_file_location("script_evaluator_run_hook_test", _COMPONENT_PATH)
    m = importlib.util.module_from_spec(spec)
    sys.modules["script_evaluator_run_hook_test"] = m
    spec.loader.exec_module(m)
    return m


class _Log:
    def __init__(self):
        self.lines = []

    def info(self, msg):
        self.lines.append(("info", msg))

    def warning(self, msg):
        self.lines.append(("warning", msg))


@pytest.mark.parametrize("language", ["python", "jython"])
def test_python_hook_returns_output_and_error_docs(mod, language):
    log = _Log()
    out, errs = mod.run_script_hook(language, PY_HOOK, RECORDS, log=log)
    assert out == [{"id": 1, "total": 6}, {"id": 3, "total": 4}]
    assert errs == [{"reason": "negative qty"}]
    assert log.lines[0] == ("info", "script: Executing Transform Script")
    assert ("info", "script: Finished: 3 docs") in log.lines


def test_accepts_a_dataframe_and_user_params(mod):
    script = (
        "class H(object):\n"
        "    def execute(self):\n"
        "        while input.hasNext():\n"
        "            d = input.next()\n"
        "            d.put('tag', userParams.get('tag'))\n"
        "            output.write(d, d)\n"
        "hook = H()\n"
    )
    out, errs = mod.run_script_hook("python", script, pd.DataFrame({"a": [1, 2]}), {"tag": "x"})
    assert out == [{"a": 1, "tag": "x"}, {"a": 2, "tag": "x"}] and errs == []


def test_script_exception_becomes_an_error_doc_or_raises(mod):
    bad = "class H(object):\n    def execute(self):\n        raise ValueError('boom')\nhook = H()\n"
    out, errs = mod.run_script_hook("python", bad, [{"a": 1}])
    assert out == [] and errs == [{"error": "ValueError: boom"}]
    with pytest.raises(RuntimeError, match="boom"):
        mod.run_script_hook("python", bad, [{"a": 1}], on_script_error="fail")


def test_bad_language(mod):
    with pytest.raises(ValueError, match="language"):
        mod.run_script_hook("groovy", "x", [])


def test_javascript_hook(mod):
    pytest.importorskip("quickjs")
    out, errs = mod.run_script_hook("javascript", JS_HOOK, RECORDS)
    assert out == [{"id": 1, "total": 6}, {"id": 3, "total": 4}]
    assert errs == [{"reason": "negative qty"}]


def test_static_method_on_the_component(mod):
    assert mod.ScriptEvaluatorComponent.run_script_hook is mod.run_script_hook
    assert "run_script_hook" not in mod.ScriptEvaluatorComponent.model_fields

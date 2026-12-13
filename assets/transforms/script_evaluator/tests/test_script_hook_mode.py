"""mode: script_hook -- SnapLogic Script Snap scripts run unchanged (real subprocess / real QuickJS)."""
import importlib.util
import os
import sys

import dagster as dg
import pandas as pd
import pytest

_COMPONENT_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "component.py")


@pytest.fixture(scope="module")
def mod():
    spec = importlib.util.spec_from_file_location("script_evaluator_hook_test", _COMPONENT_PATH)
    m = importlib.util.module_from_spec(spec)
    sys.modules["script_evaluator_hook_test"] = m
    spec.loader.exec_module(m)
    return m


PY_HOOK = '''
from com.snaplogic.scripting.language import ScriptHook
from java.util import HashMap

class TransformScript(ScriptHook):
    def __init__(self, input, output, error, log):
        self.input = input
        self.output = output
        self.error = error
        self.log = log

    def execute(self):
        self.log.info("Executing Transform Script")
        while self.input.hasNext():
            in_doc = self.input.next()
            if in_doc.get("qty") < 0:
                err = HashMap()
                err.put("reason", "negative qty")
                self.error.write(in_doc, err)
                continue
            out_doc = HashMap()
            out_doc.put("id", in_doc.get("id"))
            out_doc.put("total", in_doc.get("price") * in_doc.get("qty"))
            self.output.write(in_doc, out_doc)
        self.log.info("Finished: {} docs", 3)

hook = TransformScript(input, output, error, log)
'''

JS_HOOK = '''
importPackage(com.snaplogic.scripting.language);
importPackage(java.util);
var impl = {
    input: input, output: output, error: error, log: log,
    execute: function () {
        this.log.info("Executing Transform Script");
        while (this.input.hasNext()) {
            var doc = this.input.next();
            if (doc.qty < 0) { var e = new java.util.HashMap(); e.put("reason", "negative qty"); this.error.write(doc, e); continue; }
            var out = new java.util.HashMap();
            out.put("id", doc.id);
            out.put("total", doc.price * doc.qty);
            this.output.write(doc, out);
        }
    }
};
var hook = new com.snaplogic.scripting.language.ScriptHook(impl);
'''

RECORDS = [{"id": 1, "price": 2, "qty": 3}, {"id": 2, "price": 5, "qty": -1}, {"id": 3, "price": 1, "qty": 4}]


def _check(r):
    assert r["records"] == [{"id": 1, "total": 6}, {"id": 3, "total": 4}]
    (err,) = r["errors"]
    assert err["index"] == 1 and err["document"] == {"reason": "negative qty"}
    assert r["logs"][0] == {"level": "info", "message": "Executing Transform Script"}


def test_python_script_hook(mod):
    r = mod._execute_isolated("jython", None, PY_HOOK, None, RECORDS, {}, {}, "script_hook", "fail", 30, 64_000_000)
    _check(r)
    assert r["logs"][-1]["message"] == "Finished: 3 docs"


def test_javascript_script_hook(mod):
    pytest.importorskip("quickjs")
    _check(mod._execute_isolated("javascript", None, JS_HOOK, None, RECORDS, {}, {}, "script_hook", "fail", 30, 64_000_000))


def test_missing_hook_is_an_error(mod):
    r = mod._execute_isolated("jython", None, "x = 1", None, RECORDS, {}, {}, "script_hook", "record_error", 30, 64_000_000)
    assert r["records"] == [] and "must assign `hook`" in r["errors"][0]["message"]
    with pytest.raises(RuntimeError, match="hook"):
        mod._execute_isolated("jython", None, "x = 1", None, RECORDS, {}, {}, "script_hook", "fail", 30, 64_000_000)


def test_component_materializes_in_script_hook_mode(mod):
    @dg.asset(name="raw")
    def raw() -> pd.DataFrame:
        return pd.DataFrame(RECORDS)

    comp = mod.ScriptEvaluatorComponent(asset_name="out", upstream_asset_key="raw", language="jython",
                                        mode="script_hook", script=PY_HOOK)
    res = dg.materialize([raw, *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    assert res.output_for_node("out").to_dict("list") == {"id": [1, 3], "total": [6, 4]}
    with pytest.raises(ValueError, match="script_hook"):
        mod.ScriptEvaluatorComponent(asset_name="o", language="groovy", mode="script_hook", script="x").build_defs(None)

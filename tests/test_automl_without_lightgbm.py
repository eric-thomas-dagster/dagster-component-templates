"""Slim containers have no OpenMP library, which LightGBM needs. A prediction is made without it then."""
import builtins
import importlib.util
import logging
import sys
import types
from pathlib import Path

import pytest

PATH = Path(__file__).parent.parent / "assets/analytics/automl_asset/component.py"


@pytest.fixture
def step():
    spec = importlib.util.spec_from_file_location("automl_asset_under_test", PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


CONTEXT = types.SimpleNamespace(log=logging.getLogger("test"))


def test_the_other_estimators_are_used_when_lightgbm_cant_be_loaded(step, monkeypatch):
    real = builtins.__import__

    def importing(name, *a, **k):
        if name == "lightgbm":
            raise OSError("libgomp.so.1: cannot open shared object file: No such file or directory")
        return real(name, *a, **k)
    monkeypatch.setitem(sys.modules, "lightgbm", types.ModuleType("lightgbm"))
    monkeypatch.setattr(builtins, "__import__", importing)
    assert "lgbm" not in step._usable_estimators(None, CONTEXT)
    assert sys.modules["lightgbm"] is None
    assert step._usable_estimators(["lgbm", "rf"], CONTEXT) == ["rf"]
    with pytest.raises(RuntimeError, match="lgbm only.*libgomp"):
        step._usable_estimators(["lgbm"], CONTEXT)


def test_nothing_changes_where_it_loads(step, monkeypatch):
    monkeypatch.setitem(sys.modules, "lightgbm", types.ModuleType("lightgbm"))
    assert step._usable_estimators(None, CONTEXT) is None
    assert step._usable_estimators(["lgbm"], CONTEXT) == ["lgbm"]

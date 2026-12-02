"""Shared test helpers for VerticaResource. Mocks only the vertica_python
connection boundary -- never a live Vertica server."""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType
from typing import Any, Dict, List, Optional

import pytest


def load_component_module() -> ModuleType:
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("vertica_resource_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


class FakeCursor:
    def __init__(self, rows: Optional[List[Any]], raise_on_fetch: bool = False):
        self._rows = rows
        self._raise_on_fetch = raise_on_fetch
        self.executed: List[str] = []

    def execute(self, query: str):
        self.executed.append(query)

    def fetchall(self):
        if self._raise_on_fetch:
            raise Exception("no result set for this statement (e.g. DDL)")
        return self._rows or []


class FakeConnection:
    def __init__(self, options: Dict[str, Any], rows: Optional[List[Any]], raise_on_fetch: bool):
        self.options = options
        self.closed = False
        self._cursor = FakeCursor(rows, raise_on_fetch)

    def cursor(self):
        return self._cursor

    def close(self):
        self.closed = True


def install_fake_vertica_python(monkeypatch, *, rows=None, raise_on_fetch=False, captured_options=None):
    """Installs a fake `vertica_python` module in sys.modules so
    `component.py`'s `import vertica_python` (inside _connect) resolves to it,
    without requiring the real package or a live server."""
    calls: Dict[str, Any] = {"connections": []}

    def fake_connect(**options):
        if captured_options is not None:
            captured_options.update(options)
        calls["connections"].append(options)
        return FakeConnection(options, rows, raise_on_fetch)

    fake_mod = types.ModuleType("vertica_python")
    fake_mod.connect = fake_connect
    monkeypatch.setitem(sys.modules, "vertica_python", fake_mod)
    return calls

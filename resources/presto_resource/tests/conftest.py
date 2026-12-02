"""Shared test helpers for PrestoResource. Mocks only the prestodb.dbapi/prestodb.auth
boundary -- never a live Presto server."""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType
from typing import Any, Dict, List

import pytest


class FakeCursor:
    def __init__(self, query_responses: Dict[str, List[list]], calls: List[str]):
        self.query_responses = query_responses
        self.calls = calls
        self._last_rows: List[list] = []

    def execute(self, query):
        self.calls.append(query)
        self._last_rows = self.query_responses.get(query, [])

    def fetchall(self):
        return self._last_rows


class FakeConnection:
    def __init__(self, query_responses: Dict[str, List[list]], connect_kwargs: Dict[str, Any]):
        self.query_responses = query_responses
        self.connect_kwargs = connect_kwargs
        self.calls: List[str] = []
        self.closed = False

    def cursor(self):
        return FakeCursor(self.query_responses, self.calls)

    def close(self):
        self.closed = True


def install_fake_prestodb(monkeypatch, query_responses: Dict[str, List[list]]):
    """Installs a fake `prestodb` package in sys.modules with `dbapi.connect` and
    `auth.BasicAuthentication` stubs. Returns a dict the test can inspect afterward:
    {"connections": [FakeConnection, ...], "auth_calls": [(user, password), ...]}."""
    state: Dict[str, Any] = {"connections": [], "auth_calls": []}

    fake_prestodb = types.ModuleType("prestodb")
    fake_dbapi = types.ModuleType("prestodb.dbapi")
    fake_auth = types.ModuleType("prestodb.auth")

    def fake_connect(**kwargs):
        conn = FakeConnection(query_responses, kwargs)
        state["connections"].append(conn)
        return conn

    class FakeBasicAuthentication:
        def __init__(self, user, password):
            state["auth_calls"].append((user, password))
            self.user = user
            self.password = password

    fake_dbapi.connect = fake_connect
    fake_auth.BasicAuthentication = FakeBasicAuthentication
    fake_prestodb.dbapi = fake_dbapi
    fake_prestodb.auth = fake_auth

    monkeypatch.setitem(sys.modules, "prestodb", fake_prestodb)
    monkeypatch.setitem(sys.modules, "prestodb.dbapi", fake_dbapi)
    monkeypatch.setitem(sys.modules, "prestodb.auth", fake_auth)
    return state


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    component_py = here / "component.py"
    spec = importlib.util.spec_from_file_location("presto_resource_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()

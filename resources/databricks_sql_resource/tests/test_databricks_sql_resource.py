"""Tests for DatabricksSqlResource: the external boundary (`databricks.sql.connect`) is faked; hostname handling and execute() are real."""
import importlib.util
import sys
import types
from pathlib import Path

import pytest

_spec = importlib.util.spec_from_file_location("_dbsql_component", Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


class _Cursor:
    def __init__(self, log):
        self.log, self.description, self._rows = log, None, []

    def execute(self, stmt):
        self.log.append(stmt)
        if stmt.lower().startswith("select"):
            self.description, self._rows = [("c",)], [(len(self.log),)]
        else:
            self.description, self._rows = None, []

    def fetchall(self):
        return self._rows

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _Conn:
    def __init__(self, log):
        self.log = log

    def cursor(self):
        return _Cursor(self.log)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


@pytest.fixture
def fake_connect(monkeypatch):
    calls, log = [], []
    sql_mod = types.ModuleType("databricks.sql")
    sql_mod.connect = lambda **kw: (calls.append(kw), _Conn(log))[1]
    pkg = types.ModuleType("databricks")
    pkg.sql = sql_mod
    monkeypatch.setitem(sys.modules, "databricks", pkg)
    monkeypatch.setitem(sys.modules, "databricks.sql", sql_mod)
    return calls, log


@pytest.mark.parametrize("value", ["dbc-1.cloud.databricks.com", "https://dbc-1.cloud.databricks.com", "https://dbc-1.cloud.databricks.com/", "HTTPS://dbc-1.cloud.databricks.com/?o=1"])
def test_workspace_url_or_hostname_connects_with_the_bare_hostname(fake_connect, value):
    calls, _ = fake_connect
    mod.DatabricksSqlResource(server_hostname=value, http_path="/sql/1.0/warehouses/a", access_token="t").get_connection()
    assert calls[0]["server_hostname"] == "dbc-1.cloud.databricks.com"


def test_execute_runs_statements_in_order_and_returns_the_last_rows(fake_connect):
    _, log = fake_connect
    r = mod.DatabricksSqlResource(server_hostname="h", http_path="p", access_token="t", catalog="main", schema_name="gold")
    assert r.execute(["CREATE TABLE x (a INT)", "SELECT 1"]) == [(2,)]
    assert log == ["CREATE TABLE x (a INT)", "SELECT 1"]


def test_execute_return_last_false_gives_one_entry_per_statement(fake_connect):
    r = mod.DatabricksSqlResource(server_hostname="h", http_path="p", access_token="t")
    assert r.execute(["DELETE FROM x", "SELECT 1"], return_last=False) == [None, [(2,)]]


def test_execute_accepts_a_single_string(fake_connect):
    r = mod.DatabricksSqlResource(server_hostname="h", http_path="p", access_token="t")
    assert r.execute("SELECT 1") == [(1,)]

"""execute_query(fetch_results=True, fetch_dicts=True) returns dicts; empty -> []."""
import contextlib

import pytest

from .conftest import load_component_module

mod = load_component_module()


class _Cursor:
    def __init__(self, rows, description):
        self._rows = rows
        self.description = description
        self.rowcount = len(rows) if description is not None else -1
        self.calls = []

    def execute(self, query, params=None):
        self.calls.append((query, params))

    def fetchall(self):
        return list(self._rows)


class _Client:
    def __init__(self, cursor):
        self.cursor = cursor
        self.cursor_factories = []

    @contextlib.contextmanager
    def _get_conn(self):
        yield object()

    @contextlib.contextmanager
    def _get_cursor(self, conn, cursor_factory=None):
        self.cursor_factories.append(cursor_factory)
        yield self.cursor


def _resource(monkeypatch, client):
    pytest.importorskip("dagster_aws")
    from dagster_aws.redshift import RedshiftClientResource
    monkeypatch.setattr(RedshiftClientResource, "get_client", lambda self: client)
    comp = mod.RedshiftResourceComponent(host="h", database="d", user="u", password_env_var="PW")
    return comp.build_defs(None).resources["redshift_resource"]


def test_fetch_dicts_returns_dicts(monkeypatch):
    client = _Client(_Cursor([(1, "a"), (2, "b")], [("id",), ("name",)]))
    r = _resource(monkeypatch, client)
    assert r.execute_query("SELECT id, name FROM t", fetch_results=True, fetch_dicts=True) == [
        {"id": 1, "name": "a"}, {"id": 2, "name": "b"},
    ]
    # default unchanged: tuples
    assert r.execute_query("SELECT id, name FROM t", fetch_results=True) == [(1, "a"), (2, "b")]


def test_fetch_dicts_empty_is_list(monkeypatch):
    r = _resource(monkeypatch, _Client(_Cursor([], [("id",)])))
    assert r.execute_query("SELECT id FROM t WHERE 1=0", fetch_results=True, fetch_dicts=True) == []
    assert r.execute_query("SELECT id FROM t WHERE 1=0", fetch_results=True) is None  # unchanged
    r2 = _resource(monkeypatch, _Client(_Cursor([], None)))
    assert r2.execute_query("UPDATE t SET x=1", fetch_results=True, fetch_dicts=True) == []


def test_cursor_factory_passed_through(monkeypatch):
    client = _Client(_Cursor([{"id": 1}], [("id",)]))
    r = _resource(monkeypatch, client)
    sentinel = object()
    assert r.execute_query("SELECT 1", fetch_results=True, fetch_dicts=True, cursor_factory=sentinel) == [{"id": 1}]
    assert client.cursor_factories == [sentinel]

"""no_parameters: a statement with no params reaches the DBAPI cursor as cursor.execute(sql),
so a pyformat-style driver doesn't read a literal '%' as a placeholder. A fake DBAPI layer over
sqlite3 rejects a lone '%' whenever a parameter collection (even an empty one) is passed --
exactly how psycopg2 behaves."""
import re
import sqlite3

import pytest
from sqlalchemy import create_engine

from .conftest import load_component_module

_SENTINEL = object()
_LONE_PERCENT = re.compile(r"%(?![%(sd])")


class _PyformatLikeCursor(sqlite3.Cursor):
    def execute(self, sql, params=_SENTINEL):
        if params is _SENTINEL:
            return super().execute(sql)
        if _LONE_PERCENT.search(sql):
            raise IndexError("tuple index out of range")  # psycopg2's error for a lone %
        return super().execute(sql, params)


class _PyformatLikeConnection(sqlite3.Connection):
    def cursor(self, factory=_PyformatLikeCursor):
        return super().cursor(factory)


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def engine(tmp_path):
    path = tmp_path / "p.db"
    return create_engine("sqlite://", creator=lambda: sqlite3.connect(path, factory=_PyformatLikeConnection))


def _resource(mod, monkeypatch, engine, **kw):
    monkeypatch.setattr(mod.SQLUrlResource, "get_engine", lambda self: engine)
    return mod.SQLUrlResource(connection_url="sqlite://", **kw)


def test_lone_percent_fails_without_no_parameters(mod, monkeypatch, engine):
    r = _resource(mod, monkeypatch, engine)
    with pytest.raises(Exception, match="tuple index"):
        r.execute("SELECT 'a%' AS v")


def test_lone_percent_succeeds_with_no_parameters(mod, monkeypatch, engine):
    r = _resource(mod, monkeypatch, engine, no_parameters=True)
    assert r.execute("SELECT 'a%' AS v") == [{"v": "a%"}]
    assert r.get_records("SELECT 'b%' AS v") == [("b%",)]
    assert r.execute_many(["SELECT 'c%' AS v"]) == [[{"v": "c%"}]]


def test_params_still_bound_with_no_parameters(mod, monkeypatch, engine):
    r = _resource(mod, monkeypatch, engine, no_parameters=True)
    assert r.execute("SELECT :x AS v", {"x": 5}) == [{"v": 5}]


def test_component_passes_no_parameters(mod):
    comp = mod.SQLUrlResourceComponent(connection_url="sqlite://", no_parameters=True)
    assert comp.build_defs(None).resources["sql_url_resource"].no_parameters is True
    assert mod.SQLUrlResourceComponent(connection_url="sqlite://").build_defs(None).resources["sql_url_resource"].no_parameters is False

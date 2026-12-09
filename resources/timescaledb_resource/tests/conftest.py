"""Shared test helpers for TimescaleDBResource. Mocks only the SQLAlchemy engine/connection
boundary -- never a live TimescaleDB/Postgres server."""
import importlib.util
import pathlib
from types import ModuleType
from typing import Any, List, Optional

import pytest


def load_component_module() -> ModuleType:
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("timescaledb_resource_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


class FakeResult:
    def __init__(self, row: Optional[Any] = None):
        self._row = row

    def first(self):
        return self._row


class FakeConnection:
    def __init__(self, executed: List[str], matview_exists: bool):
        self._executed = executed
        self._matview_exists = matview_exists

    def execute(self, clause, params=None):
        sql = str(clause)
        self._executed.append(sql)
        if "pg_matviews" in sql:
            return FakeResult(row=(1,) if self._matview_exists else None)
        return FakeResult()


class FakeBeginCtx:
    def __init__(self, conn: FakeConnection):
        self._conn = conn

    def __enter__(self):
        return self._conn

    def __exit__(self, *exc):
        return False


class FakeEngine:
    def __init__(self, executed: List[str], matview_exists: bool):
        self._executed = executed
        self._matview_exists = matview_exists

    def begin(self):
        return FakeBeginCtx(FakeConnection(self._executed, self._matview_exists))


def install_fake_sqlalchemy(monkeypatch, *, matview_exists: bool = False):
    """Patches `sqlalchemy.create_engine` (resolved lazily inside `get_engine()`) to return a
    fake engine recording every executed SQL string, without a real DB connection."""
    import sqlalchemy

    executed: List[str] = []
    monkeypatch.setattr(sqlalchemy, "create_engine", lambda *a, **k: FakeEngine(executed, matview_exists))
    return executed

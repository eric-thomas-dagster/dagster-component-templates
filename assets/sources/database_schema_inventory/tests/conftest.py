"""Shared test helpers for DatabaseSchemaInventoryComponent's 'timescaledb' dialect. No pre-existing
tests existed for this component -- these focus narrowly on the new dialect (real TimescaleDB/Postgres
functions like hypertable_size()/json_build_object() can't run locally, so the SQLAlchemy engine and
pandas.read_sql are faked; the SQL text itself is asserted against, never executed for real)."""
import importlib.util
import pathlib
from types import ModuleType

import pandas as pd
import pytest


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("database_schema_inventory_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


class FakeConnection:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, *a, **k):
        raise AssertionError("probe query should not run outside the db2 auto-detect path")


class FakeEngine:
    def connect(self):
        return FakeConnection()


def install_fakes(monkeypatch, *, read_sql_by_marker, url_marker="postgresql"):
    """Patches sqlalchemy.create_engine (no real connection) and pandas.read_sql to dispatch a
    canned DataFrame by a recognizable substring in the executed SQL text, recording every
    executed SQL string for assertions.

    create_engine is intercepted only for URLs containing `url_marker` -- Dagster's OWN
    ephemeral run storage also calls the real sqlalchemy.create_engine (for its in-memory sqlite
    run-storage connection) during dg.materialize(), and a blanket patch would break that too."""
    import sqlalchemy

    executed = []
    _real_create_engine = sqlalchemy.create_engine

    def fake_create_engine(url, *a, **k):
        if url_marker in url:
            return FakeEngine()
        return _real_create_engine(url, *a, **k)

    monkeypatch.setattr(sqlalchemy, "create_engine", fake_create_engine)

    _real_read_sql = pd.read_sql

    def fake_read_sql(clause, conn):
        if not isinstance(conn, FakeConnection):
            return _real_read_sql(clause, conn)
        sql = str(clause)
        executed.append(sql)
        for marker, df in read_sql_by_marker.items():
            if marker in sql:
                return df.copy()
        return pd.DataFrame([["x", "s", "n", None, None]])

    monkeypatch.setattr(pd, "read_sql", fake_read_sql)
    return executed

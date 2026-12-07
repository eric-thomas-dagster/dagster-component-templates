"""SQLMonitorSensorComponent: connection_string_env_var / resource_key mutual exclusivity,
and the where_clause field that narrows the native-SQLAlchemy polling query.

Feedback from a customer migrating a hand-rolled database sensor: their old sensor took
connection_string/table_name/timestamp_column/query_condition/batch_size. This component
already had a resource_key dual-input path (matching the established .poll()/.observe()
resource-contract convention used elsewhere, e.g. sql_observation_sensor) but
connection_string_env_var was mandatory even when resource_key was set, and there was no
query_condition/where equivalent. This file covers the two additions:
  - connection_string_env_var is now Optional, and a model_validator enforces exactly one
    of connection_string_env_var / resource_key is set.
  - where_clause: a static, operator-written SQL fragment ANDed into the watermark query
    (native SQLAlchemy path only -- the resource path delegates filtering to the resource's
    own .poll() implementation).
"""
import sqlite3

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def instance():
    with dg.DagsterInstance.ephemeral() as inst:
        yield inst


@pytest.fixture()
def sqlite_db(tmp_path, monkeypatch):
    """A real sqlite file with an `events` table, exercised through the native
    SQLAlchemy path via connection_string_env_var."""
    db_path = tmp_path / "events.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE events (id INTEGER PRIMARY KEY, updated_at TEXT, status TEXT)"
    )
    conn.commit()
    conn.close()
    monkeypatch.setenv("TEST_DATABASE_URL", f"sqlite:///{db_path}")
    return db_path


def _insert(db_path, rows):
    conn = sqlite3.connect(str(db_path))
    conn.executemany(
        "INSERT INTO events (id, updated_at, status) VALUES (?, ?, ?)", rows
    )
    conn.commit()
    conn.close()


class FakeSqliteBackedResource:
    """A resource whose .poll() is itself backed by a real local sqlite database --
    exercises the resource_key path end-to-end (not just a plain in-memory fake)."""

    def __init__(self, db_path):
        self._db_path = db_path

    def poll(self, table_name, cursor):
        conn = sqlite3.connect(str(self._db_path))
        if cursor is None:
            row = conn.execute(f"SELECT MAX(updated_at) FROM {table_name}").fetchone()
            conn.close()
            return []
        rows = conn.execute(
            f"SELECT id, updated_at, status FROM {table_name} WHERE updated_at > ? ORDER BY updated_at ASC",
            (cursor,),
        ).fetchall()
        conn.close()
        return [
            {"id": r[0], "ts": r[1], "source": table_name, "payload": {"status": r[2]}}
            for r in rows
        ]


# ---- mutual exclusivity ----

def test_both_connection_string_and_resource_key_raises(mod):
    with pytest.raises(ValueError, match="exactly one of"):
        mod.SQLMonitorSensorComponent(
            sensor_name="s", table_name="t", watermark_column="updated_at", job_name="j",
            connection_string_env_var="X", resource_key="db",
        )


def test_neither_connection_string_nor_resource_key_raises(mod):
    with pytest.raises(ValueError, match="exactly one of"):
        mod.SQLMonitorSensorComponent(
            sensor_name="s", table_name="t", watermark_column="updated_at", job_name="j",
        )


def test_connection_string_env_var_alone_is_valid(mod):
    mod.SQLMonitorSensorComponent(
        sensor_name="s", table_name="t", watermark_column="updated_at", job_name="j",
        connection_string_env_var="X",
    )


def test_resource_key_alone_is_valid(mod):
    mod.SQLMonitorSensorComponent(
        sensor_name="s", table_name="t", watermark_column="updated_at", job_name="j",
        resource_key="db",
    )


# ---- connection_string_env_var path still works unchanged ----

def test_connection_string_env_var_path_detects_new_rows(mod, instance, sqlite_db):
    _insert(sqlite_db, [(1, "2024-01-01T00:00:00", "active")])

    comp = mod.SQLMonitorSensorComponent(
        sensor_name="watch", table_name="events", watermark_column="updated_at",
        id_column="id", job_name="process_job", connection_string_env_var="TEST_DATABASE_URL",
    )
    sensor = list(comp.build_defs(None).sensors)[0]

    # First tick: establishes the baseline watermark, no run requests yet.
    first = sensor(dg.build_sensor_context(instance=instance, cursor=None))
    assert first.cursor == "2024-01-01T00:00:00"
    assert not first.run_requests

    # New row lands after the baseline.
    _insert(sqlite_db, [(2, "2024-01-02T00:00:00", "active")])
    second = sensor(dg.build_sensor_context(instance=instance, cursor=first.cursor))
    assert len(second.run_requests) == 1
    config = second.run_requests[0].run_config["ops"]["config"]["config"]
    assert config["row_id"] == "2"


# ---- resource_key path works ----

def test_resource_key_path_detects_new_rows(mod, instance, sqlite_db):
    _insert(sqlite_db, [(1, "2024-01-01T00:00:00", "active")])
    resource = FakeSqliteBackedResource(sqlite_db)

    comp = mod.SQLMonitorSensorComponent(
        sensor_name="watch", table_name="events", watermark_column="updated_at",
        id_column="id", job_name="process_job", resource_key="db",
    )
    sensor = list(comp.build_defs(None).sensors)[0]

    _insert(sqlite_db, [(2, "2024-01-02T00:00:00", "active")])
    result = sensor(dg.build_sensor_context(
        instance=instance, resources={"db": resource}, cursor="2024-01-01T00:00:00",
    ))
    assert len(result.run_requests) == 1
    config = result.run_requests[0].run_config["ops"]["config"]["config"]
    assert config["row_id"] == "2"


# ---- where_clause narrows the polled rows (native SQLAlchemy path only) ----

def test_where_clause_excludes_non_matching_rows(mod, instance, sqlite_db):
    _insert(sqlite_db, [(1, "2024-01-01T00:00:00", "active")])

    comp = mod.SQLMonitorSensorComponent(
        sensor_name="watch", table_name="events", watermark_column="updated_at",
        id_column="id", job_name="process_job", connection_string_env_var="TEST_DATABASE_URL",
        where_clause="status = 'active'",
    )
    sensor = list(comp.build_defs(None).sensors)[0]

    baseline = sensor(dg.build_sensor_context(instance=instance, cursor=None))
    assert baseline.cursor == "2024-01-01T00:00:00"

    # id=2 fails the where_clause and must not fire a RunRequest; id=3 passes and must.
    _insert(sqlite_db, [
        (2, "2024-01-02T00:00:00", "cancelled"),
        (3, "2024-01-03T00:00:00", "active"),
    ])
    result = sensor(dg.build_sensor_context(instance=instance, cursor=baseline.cursor))

    assert len(result.run_requests) == 1
    config = result.run_requests[0].run_config["ops"]["config"]["config"]
    assert config["row_id"] == "3"
    assert result.cursor == "2024-01-03T00:00:00"


def test_no_where_clause_includes_all_rows(mod, instance, sqlite_db):
    """Control case: without where_clause, both the matching and non-matching row fire."""
    _insert(sqlite_db, [(1, "2024-01-01T00:00:00", "active")])

    comp = mod.SQLMonitorSensorComponent(
        sensor_name="watch", table_name="events", watermark_column="updated_at",
        id_column="id", job_name="process_job", connection_string_env_var="TEST_DATABASE_URL",
    )
    sensor = list(comp.build_defs(None).sensors)[0]

    baseline = sensor(dg.build_sensor_context(instance=instance, cursor=None))

    _insert(sqlite_db, [
        (2, "2024-01-02T00:00:00", "cancelled"),
        (3, "2024-01-03T00:00:00", "active"),
    ])
    result = sensor(dg.build_sensor_context(instance=instance, cursor=baseline.cursor))

    row_ids = {
        rr.run_config["ops"]["config"]["config"]["row_id"] for rr in result.run_requests
    }
    assert row_ids == {"2", "3"}

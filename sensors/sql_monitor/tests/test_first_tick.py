"""First-tick behaviour: process_existing_on_start, and an empty table on the first tick
(its first rows must be processed, not swallowed by a re-initialized watermark)."""
import json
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
def db(tmp_path, monkeypatch):
    path = tmp_path / "events.db"
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, updated_at TEXT, status TEXT)")
    conn.commit()
    conn.close()
    monkeypatch.setenv("TEST_DATABASE_URL", f"sqlite:///{path}")
    return path


def _insert(path, rows):
    conn = sqlite3.connect(str(path))
    conn.executemany("INSERT INTO events (id, updated_at, status) VALUES (?, ?, ?)", rows)
    conn.commit()
    conn.close()


def _sensor(mod, **kw):
    comp = mod.SQLMonitorSensorComponent(
        sensor_name="watch", table_name="events", watermark_column="updated_at", id_column="id",
        job_name="process_job", connection_string_env_var="TEST_DATABASE_URL", **kw,
    )
    return list(comp.build_defs(None).sensors)[0]


def _ids(result):
    return [json.loads(r.tags["sensor/event"])["row_id"] for r in (result.run_requests or [])]


def test_default_first_tick_skips_existing_rows(mod, instance, db):
    _insert(db, [(1, "2024-01-01", "a")])
    s = _sensor(mod)
    first = s(dg.build_sensor_context(instance=instance, cursor=None))
    assert not first.run_requests and first.cursor == "2024-01-01"


def test_empty_table_first_tick_then_first_rows_are_processed(mod, instance, db):
    s = _sensor(mod)
    first = s(dg.build_sensor_context(instance=instance, cursor=None))
    assert not first.run_requests and first.cursor == mod._START_CURSOR
    # still empty: stays at the start cursor
    second = s(dg.build_sensor_context(instance=instance, cursor=first.cursor))
    assert second.cursor == mod._START_CURSOR
    _insert(db, [(1, "2024-01-01", "a"), (2, "2024-01-02", "a")])
    third = s(dg.build_sensor_context(instance=instance, cursor=second.cursor))
    assert _ids(third) == ["1", "2"] and third.cursor == "2024-01-02"


def test_process_existing_on_start_batches_from_oldest(mod, instance, db):
    _insert(db, [(1, "2024-01-01", "a"), (2, "2024-01-02", "x"), (3, "2024-01-03", "a")])
    s = _sensor(mod, process_existing_on_start=True, batch_size=2)
    first = s(dg.build_sensor_context(instance=instance, cursor=None))
    assert _ids(first) == ["1", "2"] and first.cursor == "2024-01-02"
    second = s(dg.build_sensor_context(instance=instance, cursor=first.cursor))
    assert _ids(second) == ["3"]


def test_process_existing_on_start_with_where_clause(mod, instance, db):
    _insert(db, [(1, "2024-01-01", "a"), (2, "2024-01-02", "x")])
    s = _sensor(mod, process_existing_on_start=True, where_clause="status = 'a'")
    assert _ids(s(dg.build_sensor_context(instance=instance, cursor=None))) == ["1"]


def test_process_existing_on_start_empty_table(mod, instance, db):
    s = _sensor(mod, process_existing_on_start=True)
    first = s(dg.build_sensor_context(instance=instance, cursor=None))
    assert not first.run_requests and first.cursor == mod._START_CURSOR


def test_prune_state_accepts_fsspec_url(mod):
    pytest.importorskip("fsspec")
    from datetime import datetime, timedelta, timezone

    url = "memory://sql_monitor_test/state.json"
    t0 = datetime(2024, 1, 1, tzinfo=timezone.utc)
    stale, state = mod._prune_stale_dynamic_partitions(url, 7, t0, ["a"])
    assert stale == [] and set(state) == {"a"}
    mod._write_prune_state(url, state)
    assert mod._read_prune_state(url) == state
    stale, state = mod._prune_stale_dynamic_partitions(url, 7, t0 + timedelta(days=8), ["b"])
    assert stale == ["a"] and set(state) == {"b"}

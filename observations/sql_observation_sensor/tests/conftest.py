"""Test helpers for SqlObservationSensorComponent: loads component.py via importlib; the native
SQLAlchemy path runs against a real local SQLite file (no mocking of the DB layer at all)."""
import importlib.util
from pathlib import Path
from types import ModuleType


def load_component_module() -> ModuleType:
    here = Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("sql_observation_sensor_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def make_db(path, rows):
    """rows: list of (id, event_date) tuples -> a real SQLite file with one `events` table."""
    import sqlite3

    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE events (id INTEGER, event_date TEXT)")
    conn.executemany("INSERT INTO events (id, event_date) VALUES (?, ?)", rows)
    conn.commit()
    conn.close()

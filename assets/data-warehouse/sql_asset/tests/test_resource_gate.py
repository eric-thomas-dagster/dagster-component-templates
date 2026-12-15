"""resource_gate: the step holds counters / locks of a resource_gate_resource while the SQL runs.
A recording fake gate checks what is asked and that the SQL runs inside the hold; one test uses the
real resource_gate_resource (SQLite) to show a second holder is refused while the step runs."""
import contextlib
import importlib.util
import pathlib
import sqlite3

import dagster as dg
import pytest

from .conftest import load_component_module

ROOT = pathlib.Path(__file__).resolve().parents[4]


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def db(tmp_path, monkeypatch):
    path = tmp_path / "w.db"
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE t (v INTEGER)")
    c.commit()
    c.close()
    monkeypatch.setenv("GATE_SQL_URL", f"sqlite:///{path}")
    return path


class RecordingGate:
    def __init__(self):
        self.events = []

    @contextlib.contextmanager
    def acquire(self, holder, counters=None, locks=None, timeout_seconds=None, log=None):
        self.events.append(("acquire", holder, counters, locks, timeout_seconds))
        yield "h1"
        self.events.append(("release",))


def _comp(mod, **kw):
    return mod.SqlAssetComponent(asset_key="load", connection_string_env_var="GATE_SQL_URL", sql="INSERT INTO t VALUES (1)", **kw)


def test_the_sql_runs_inside_the_hold(mod, db):
    gate = RecordingGate()
    comp = _comp(mod, resource_gate={"counters": {"db_connections": 3}, "locks": {"gl": "exclusive"}, "timeout_seconds": 60})
    (asset_def,) = comp.build_defs(None).assets
    assert "resource_gate" in asset_def.required_resource_keys
    assert dg.materialize([asset_def], resources={"resource_gate": gate}).success
    (kind, holder, counters, locks, timeout), release = gate.events
    assert kind == "acquire" and release == ("release",)
    assert counters == {"db_connections": 3} and locks == {"gl": "exclusive"} and timeout == 60
    assert holder.endswith(":load")
    assert sqlite3.connect(db).execute("SELECT COUNT(*) FROM t").fetchone()[0] == 1


def test_custom_resource_key_and_no_gate_by_default(mod, db):
    gate = RecordingGate()
    (asset_def,) = _comp(mod, resource_gate={"resource_key": "gate2", "locks": {"x": "shared"}}).build_defs(None).assets
    assert dg.materialize([asset_def], resources={"gate2": gate}).success and gate.events
    (plain,) = _comp(mod).build_defs(None).assets
    assert "resource_gate" not in plain.required_resource_keys


def test_dry_run_takes_nothing(mod, db):
    (asset_def,) = _comp(mod, dry_run=True, resource_gate={"counters": {"c": 1}}).build_defs(None).assets
    assert "resource_gate" not in asset_def.required_resource_keys
    assert dg.materialize([asset_def]).success


def test_bad_shapes_fail_at_load(mod):
    for spec, msg in [
        ({}, "needs counters and/or locks"),
        ({"counters": {"c": 0}}, "integer >= 1"),
        ({"locks": {"l": "read"}}, "'shared' or 'exclusive'"),
        ({"locks": {"l": "shared"}, "wait": 1}, "unknown key"),
    ]:
        with pytest.raises(Exception, match=msg):
            _comp(mod, resource_gate=spec)


def test_real_gate_refuses_a_second_holder_while_the_step_runs(mod, db, tmp_path):
    spec = importlib.util.spec_from_file_location("rg", ROOT / "resources" / "resource_gate_resource" / "component.py")
    rg = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rg)
    gate = rg.ResourceGateResource(database_url=f"sqlite:///{(tmp_path / 'gate.db').as_posix()}", counters={"db": 2}, poll_interval_seconds=0.01)
    seen = {}
    real_acquire = gate.acquire

    @contextlib.contextmanager
    def acquire(*a, **k):
        with real_acquire(*a, **k) as h:
            seen["other"] = gate.try_acquire("other", counters={"db": 1})[0]
            yield h

    w = type("GateProbe", (), {"acquire": staticmethod(acquire)})()
    (asset_def,) = _comp(mod, resource_gate={"counters": {"db": 2}}).build_defs(None).assets
    assert dg.materialize([asset_def], resources={"resource_gate": w}).success
    assert seen["other"] is None  # all 2 units were held by the step
    assert gate.usage()["db"]["units"] == 0  # released afterwards

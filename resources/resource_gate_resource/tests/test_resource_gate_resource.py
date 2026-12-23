"""resource_gate_resource against a real SQLite file (the SQL is the same through SQLAlchemy for
Postgres / MySQL, which use SELECT ... FOR UPDATE on the mutex row instead of BEGIN IMMEDIATE;
those were not run here)."""
import subprocess
import sys
import textwrap
import threading
import time

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def gate(mod, tmp_path):
    return mod.ResourceGateResource(
        database_url=f"sqlite:///{(tmp_path / 'gate.db').as_posix()}",
        counters={"db": 5, "tape": 1}, poll_interval_seconds=0.01, lease_seconds=60,
    )


def test_counter_units_add_up_to_the_capacity(gate):
    a, _ = gate.try_acquire("a", counters={"db": 3})
    b, _ = gate.try_acquire("b", counters={"db": 2})
    c, reason = gate.try_acquire("c", counters={"db": 1})
    assert a and b and c is None and "5/5 in use" in reason
    gate.release(a)
    assert gate.try_acquire("c", counters={"db": 3})[0]


def test_shared_locks_coexist_and_exclusive_waits_for_all(gate):
    s1, _ = gate.try_acquire("r1", locks={"ledger": "shared"})
    s2, _ = gate.try_acquire("r2", locks={"ledger": "shared"})
    assert s1 and s2
    assert gate.try_acquire("w", locks={"ledger": "exclusive"})[0] is None
    gate.release(s1)
    gate.release(s2)
    w, _ = gate.try_acquire("w", locks={"ledger": "exclusive"})
    assert w
    assert gate.try_acquire("r3", locks={"ledger": "shared"})[0] is None


def test_several_resources_are_all_or_nothing(gate):
    t, _ = gate.try_acquire("t", counters={"tape": 1})
    got, _ = gate.try_acquire("x", counters={"db": 2, "tape": 1}, locks={"ledger": "shared"})
    assert got is None
    usage = gate.usage()
    assert usage["db"]["units"] == 0 and "ledger" not in usage  # nothing partially taken
    gate.release(t)
    assert gate.try_acquire("x", counters={"db": 2, "tape": 1}, locks={"ledger": "shared"})[0]


def test_acquire_waits_then_releases(gate):
    order = []

    def second():
        with gate.acquire("second", counters={"tape": 1}):
            order.append("second")

    with gate.acquire("first", counters={"tape": 1}):
        t = threading.Thread(target=second)
        t.start()
        time.sleep(0.2)
        order.append("first-done")
    t.join(5)
    assert order == ["first-done", "second"]
    assert gate.usage()["tape"]["units"] == 0


def test_acquire_times_out(mod, gate):
    gate.try_acquire("holder", counters={"tape": 1})
    with pytest.raises(mod.ResourceGateTimeout, match="tape"):
        with gate.acquire("late", counters={"tape": 1}, timeout_seconds=0.1):
            pass


def test_expired_hold_of_a_crashed_process_is_freed(mod, tmp_path):
    url = f"sqlite:///{(tmp_path / 'gate.db').as_posix()}"
    short = mod.ResourceGateResource(database_url=url, counters={"tape": 1}, lease_seconds=0, poll_interval_seconds=0.01)
    assert short.try_acquire("crashed", counters={"tape": 1})[0]  # never released, never renewed
    time.sleep(0.05)
    assert short.try_acquire("next", counters={"tape": 1})[0]


def test_heartbeat_keeps_a_long_hold_alive(mod, tmp_path):
    url = f"sqlite:///{(tmp_path / 'gate.db').as_posix()}"
    g = mod.ResourceGateResource(database_url=url, counters={"tape": 1}, lease_seconds=1, poll_interval_seconds=0.01)
    with g.acquire("long", counters={"tape": 1}):
        time.sleep(1.5)  # past one lease: only the renewals keep it held
        assert g.try_acquire("other", counters={"tape": 1})[0] is None


def test_unknown_counter_bad_mode_and_impossible_units_fail_fast(gate):
    with pytest.raises(ValueError, match="not declared"):
        gate.try_acquire("x", counters={"nope": 1})
    with pytest.raises(ValueError, match="'shared' or 'exclusive'"):
        gate.try_acquire("x", locks={"l": "read"})
    with pytest.raises(ValueError, match="could never be granted"):
        gate.try_acquire("x", counters={"tape": 2})


def test_two_processes_never_exceed_the_capacity(tmp_path):
    """Separate OS processes on one SQLite file: the peak of concurrent holders stays at the capacity."""
    db = (tmp_path / "gate.db").as_posix()
    log = tmp_path / "log.txt"
    component = (load_component_module.__globals__["_HERE"] / "component.py").as_posix()
    script = textwrap.dedent(f"""
        import importlib.util, sys, time
        spec = importlib.util.spec_from_file_location("g", {component!r})
        m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
        g = m.ResourceGateResource(database_url="sqlite:///{db}", counters={{"slot": 2}}, poll_interval_seconds=0.01)
        for _ in range(3):
            with g.acquire(sys.argv[1], counters={{"slot": 1}}):
                with open({str(log)!r}, "a") as f: f.write(f"+ {{time.monotonic()}}\\n")
                time.sleep(0.05)
                with open({str(log)!r}, "a") as f: f.write(f"- {{time.monotonic()}}\\n")
    """)
    procs = [subprocess.Popen([sys.executable, "-c", script, f"p{i}"]) for i in range(4)]
    assert all(p.wait(60) == 0 for p in procs)
    level = peak = 0
    for line in log.read_text(encoding="utf-8").splitlines():
        level += 1 if line.startswith("+") else -1
        peak = max(peak, level)
    assert peak == 2


def test_component_registers_the_resource(mod, tmp_path):
    comp = mod.ResourceGateResourceComponent(resource_key="gate", database_url=f"sqlite:///{(tmp_path / 'g.db').as_posix()}", counters={"db": 3})
    res = comp.build_defs(None).resources["gate"]
    assert isinstance(res, mod.ResourceGateResource) and res.counters == {"db": 3}
    with pytest.raises(Exception, match="capacity must be >= 1"):
        mod.ResourceGateResourceComponent(counters={"db": 0})


def test_database_url_env_var(mod, monkeypatch, tmp_path):
    monkeypatch.setenv("GATE_URL", f"sqlite:///{(tmp_path / 'env.db').as_posix()}")
    g = mod.ResourceGateResource(database_url_env_var="GATE_URL", counters={"x": 1})
    assert g.try_acquire("a", counters={"x": 1})[0]
    assert (tmp_path / "env.db").exists()
    monkeypatch.delenv("GATE_URL")
    with pytest.raises(ValueError, match="GATE_URL"):
        g.try_acquire("a", counters={"x": 1})


def test_usable_from_an_asset(mod, tmp_path):
    gate = mod.ResourceGateResource(database_url=f"sqlite:///{(tmp_path / 'g.db').as_posix()}", counters={"db": 2})

    @dg.asset(required_resource_keys={"gate"})
    def step(context):
        with context.resources.gate.acquire(context.run.run_id, counters={"db": 2}, log=context.log):
            assert context.resources.gate.usage()["db"]["units"] == 2

    assert dg.materialize([step], resources={"gate": gate}).success
    assert gate.usage()["db"]["units"] == 0

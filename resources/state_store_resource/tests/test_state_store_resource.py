import errno
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from .conftest import load_component_module


def _resource(tmp_path, **kw):
    mod = load_component_module()
    storage_uri = kw.pop("storage_uri", None) or str(tmp_path / "state.json")
    return mod.StateStoreResource(storage_uri=storage_uri, **kw)


def test_get_returns_default_when_key_absent(tmp_path):
    r = _resource(tmp_path)
    assert r.get("missing") is None
    assert r.get("missing", default="fallback") == "fallback"


def test_set_then_get_round_trips(tmp_path):
    r = _resource(tmp_path)
    r.set("k", {"a": 1, "b": [1, 2, 3]})
    assert r.get("k") == {"a": 1, "b": [1, 2, 3]}


def test_delete_removes_key_and_is_noop_if_absent(tmp_path):
    r = _resource(tmp_path)
    r.set("k", "v")
    r.delete("k")
    assert r.get("k") is None
    # deleting again must not raise
    r.delete("k")


def test_clear_all_removes_every_key_and_returns_count(tmp_path):
    r = _resource(tmp_path)
    r.set("a", 1)
    r.set("b", 2)
    n = r.clear()
    assert n == 2
    assert r.get("a") is None
    assert r.get("b") is None


def test_clear_prefix_removes_only_matching_keys(tmp_path):
    r = _resource(tmp_path)
    r.set("run1:a", 1)
    r.set("run1:b", 2)
    r.set("run2:a", 3)
    n = r.clear(prefix="run1:")
    assert n == 2
    assert r.get("run1:a") is None
    assert r.get("run1:b") is None
    assert r.get("run2:a") == 3


def test_list_empty_store_returns_empty_list(tmp_path):
    r = _resource(tmp_path)
    assert r.list() == []
    assert r.list(prefix="anything:") == []


def test_list_prefix_returns_only_matching_keys(tmp_path):
    r = _resource(tmp_path)
    r.set("run1:a", 1)
    r.set("run1:b", 2)
    r.set("run2:a", 3)
    assert sorted(r.list(prefix="run1:")) == ["run1:a", "run1:b"]
    assert r.list(prefix="run2:") == ["run2:a"]
    assert sorted(r.list()) == ["run1:a", "run1:b", "run2:a"]
    assert r.list(prefix="nope:") == []


def test_list_includes_ttl_expired_keys(tmp_path):
    """list() does not apply TTL filtering -- only get() does."""
    r = _resource(tmp_path)
    r.set("k", "v", ttl_seconds=0.01)
    time.sleep(0.05)
    assert r.get("k") is None
    assert r.list() == ["k"]


def test_ttl_expiry_treats_entry_as_absent_after_ttl(tmp_path):
    r = _resource(tmp_path)
    r.set("k", "v", ttl_seconds=0.05)
    assert r.get("k") == "v"
    time.sleep(0.1)
    assert r.get("k") is None


def test_no_ttl_never_expires(tmp_path):
    r = _resource(tmp_path)
    r.set("k", "v")
    time.sleep(0.05)
    assert r.get("k") == "v"


def test_persistence_survives_a_fresh_resource_instance(tmp_path):
    """Simulates a retry: a brand-new StateStoreResource object (as a fresh run
    attempt would construct) pointed at the same storage_uri must see prior state."""
    storage_uri = str(tmp_path / "state.json")
    r1 = _resource(tmp_path, storage_uri=storage_uri)
    r1.set("progress", 42)

    r2 = _resource(tmp_path, storage_uri=storage_uri)
    assert r2.get("progress") == 42


def test_an_operation_waits_while_another_one_holds_the_lock(tmp_path):
    r, order = _resource(tmp_path), []
    writer = threading.Thread(target=lambda: (_resource(tmp_path).set("k", "v"), order.append("written")))

    def held():
        writer.start()
        writer.join(0.5)
        order.append("released")
        return r._read_all()
    assert r._with_lock(held) == {}
    writer.join(30)
    assert order == ["released", "written"] and r.get("k") == "v"


def test_processes_writing_at_once_lose_no_update(tmp_path):
    code = (
        "import importlib.util, sys\n"
        "spec = importlib.util.spec_from_file_location('ss', sys.argv[1])\n"
        "m = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(m)\n"
        "r = m.StateStoreResource(storage_uri=sys.argv[2])\n"
        "print('ready', flush=True)\n"
        "sys.stdin.readline()\n"
        "for i in range(40):\n"
        "    r.set(f'{sys.argv[3]}:{i}', i)\n"
    )
    component_py = str(Path(__file__).resolve().parent.parent / "component.py")
    procs = [subprocess.Popen([sys.executable, "-c", code, component_py, str(tmp_path / "state.json"), name],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, encoding="utf-8") for name in "ab"]
    for p in procs:
        assert p.stdout.readline().strip() == "ready"
    for p in procs:                                           # both are loaded: go at the same time
        p.stdin.write("go\n")
        p.stdin.flush()
    for p in procs:
        p.communicate(timeout=60)
        assert p.returncode == 0
    assert sorted(_resource(tmp_path).list()) == sorted(f"{name}:{i}" for name in "ab" for i in range(40))


def test_file_uri_locks_next_to_the_file(tmp_path):
    r = _resource(tmp_path, storage_uri=(tmp_path / "sub" / "state.json").as_uri())
    r.set("k", "v")
    assert r.get("k") == "v"
    assert sorted(f.name for f in (tmp_path / "sub").iterdir()) == ["state.json", "state.json.lock"]


def test_without_fcntl_the_lock_goes_through_msvcrt(tmp_path, monkeypatch):
    calls, answers = [], [OSError(errno.EACCES, "busy"), OSError(errno.EACCES, "busy"), None, None, OSError(errno.EBADF, "broken")]

    def locking(fd, mode, nbytes):
        calls.append((mode, nbytes))
        answer = answers.pop(0)
        if answer:
            raise answer
    monkeypatch.setitem(sys.modules, "fcntl", None)          # `import fcntl` now raises ImportError
    monkeypatch.setitem(sys.modules, "msvcrt", SimpleNamespace(LK_UNLCK=0, LK_NBLCK=2, locking=locking))
    r = _resource(tmp_path)
    r.set("k", "v")
    assert calls == [(2, 1)] * 3 + [(0, 1)]                  # busy twice, locked, unlocked
    with pytest.raises(OSError, match="broken"):             # not a busy lock: don't wait forever
        r.get("k")


def test_component_registers_resource(tmp_path):
    mod = load_component_module()
    storage_uri = str(tmp_path / "state.json")
    component = mod.StateStoreResourceComponent(storage_uri=storage_uri)
    defs = component.build_defs(context=None)
    resource = defs.resources["state_store_resource"]
    assert isinstance(resource, mod.StateStoreResource)
    assert resource.storage_uri == storage_uri


def test_component_custom_resource_key(tmp_path):
    mod = load_component_module()
    storage_uri = str(tmp_path / "state.json")
    component = mod.StateStoreResourceComponent(resource_key="my_state", storage_uri=storage_uri)
    defs = component.build_defs(context=None)
    assert "my_state" in defs.resources

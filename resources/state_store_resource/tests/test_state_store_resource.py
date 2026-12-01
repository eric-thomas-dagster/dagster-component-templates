import time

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


def test_file_backend_uses_flock_for_concurrent_safety(tmp_path, monkeypatch):
    r = _resource(tmp_path)
    calls = []
    import fcntl
    real_flock = fcntl.flock

    def spy_flock(fd, op):
        calls.append(op)
        return real_flock(fd, op)

    monkeypatch.setattr(fcntl, "flock", spy_flock)
    r.set("k", "v")
    assert fcntl.LOCK_EX in calls
    assert fcntl.LOCK_UN in calls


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

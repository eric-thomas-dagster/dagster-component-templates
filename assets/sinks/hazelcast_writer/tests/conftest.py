"""Test helpers for HazelcastWriterComponent.

Loads component.py directly via importlib so tests don't require the parent package to
be pip-installed. Only the external service (hazelcast client) is faked (hazelcast isn't
installed in this dev environment); everything the component itself owns -- resource_key
dispatch, row/column write modes, TTL fallback to per-row put() -- runs for real under
dg.materialize().
"""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("hazelcast_writer_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Future:
    def __init__(self, value):
        self._value = value

    def result(self):
        return self._value


class FakeMap:
    store = {}  # name -> {key: value}
    put_all_calls = []
    put_calls = []  # (key, value, ttl)

    def __init__(self, name):
        self.name = name
        FakeMap.store.setdefault(name, {})

    def put_all(self, data):
        FakeMap.put_all_calls.append(dict(data))
        FakeMap.store[self.name].update(data)
        return _Future(None)

    def put(self, key, value, ttl=None):
        FakeMap.put_calls.append((key, value, ttl))
        FakeMap.store[self.name][key] = value
        return _Future(value)


class FakeHazelcastClient:
    constructed = []

    def __init__(self, **kwargs):
        self.cfg = kwargs
        FakeHazelcastClient.constructed.append(self)

    def get_map(self, name):
        return FakeMap(name)

    def shutdown(self):
        pass


def install_fake_hazelcast(monkeypatch):
    """Inject a fake `hazelcast` module (restored by monkeypatch)."""
    FakeMap.store = {}
    FakeMap.put_all_calls = []
    FakeMap.put_calls = []
    FakeHazelcastClient.constructed = []

    hz_mod = types.ModuleType("hazelcast")
    hz_mod.HazelcastClient = FakeHazelcastClient
    monkeypatch.setitem(sys.modules, "hazelcast", hz_mod)
    return FakeHazelcastClient


class FakeHazelcastResource:
    """Stands in for the registered HazelcastResource (exposes .get_client())."""

    def __init__(self, client):
        self._client = client

    def get_client(self):
        return self._client

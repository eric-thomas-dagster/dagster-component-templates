"""Test helpers for HazelcastReaderComponent.

Loads component.py directly via importlib so tests don't require the parent package to
be pip-installed. Only the external service (hazelcast client + predicate module) is
faked (hazelcast isn't installed in this dev environment); everything the component itself
owns -- resource_key dispatch, glob->LIKE translation, metadata -- runs for real under
dg.materialize().
"""
import fnmatch
import importlib.util
import pathlib
import sys
import types
from types import ModuleType

import dagster as dg


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("hazelcast_reader_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Future:
    def __init__(self, value):
        self._value = value

    def result(self):
        return self._value


class _LikePredicate:
    def __init__(self, attribute, pattern):
        self.attribute = attribute
        self.pattern = pattern

    def matches(self, key):
        # Translate the SQL LIKE pattern back to a glob for FakeMap's own matching
        # (round-tripping the same % -> * / _ -> ? the component already did, in
        # reverse, is overkill for a test double -- just re-derive a glob here).
        glob = self.pattern.replace("%", "*").replace("_", "?")
        return fnmatch.fnmatch(key, glob)


class FakeMap:
    store = {}  # name -> {key: value}
    shutdown_called = []

    def __init__(self, name):
        self.name = name
        FakeMap.store.setdefault(name, {})

    def entry_set(self, predicate=None):
        data = FakeMap.store[self.name]
        if predicate is None:
            return _Future(list(data.items()))
        return _Future([(k, v) for k, v in data.items() if predicate.matches(k)])

    def put_all(self, data):
        FakeMap.store[self.name].update(data)
        return _Future(None)

    def put(self, key, value, ttl=None):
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
        FakeMap.shutdown_called.append(self)


def install_fake_hazelcast(monkeypatch):
    """Inject fake `hazelcast` and `hazelcast.predicate` modules (restored by monkeypatch)."""
    FakeMap.store = {}
    FakeMap.shutdown_called = []
    FakeHazelcastClient.constructed = []

    hz_mod = types.ModuleType("hazelcast")
    hz_mod.HazelcastClient = FakeHazelcastClient
    predicate_mod = types.ModuleType("hazelcast.predicate")
    predicate_mod.like = lambda attribute, pattern: _LikePredicate(attribute, pattern)
    hz_mod.predicate = predicate_mod

    monkeypatch.setitem(sys.modules, "hazelcast", hz_mod)
    monkeypatch.setitem(sys.modules, "hazelcast.predicate", predicate_mod)
    return FakeHazelcastClient


class FakeHazelcastResource:
    """Stands in for the registered HazelcastResource (exposes .get_client())."""

    def __init__(self, client):
        self._client = client

    def get_client(self):
        return self._client

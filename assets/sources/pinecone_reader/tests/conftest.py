"""Test helpers for PineconeReaderComponent.

Loads component.py directly via importlib so tests don't require the parent package to
be pip-installed. Only the `pinecone` module is faked.
"""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("pinecone_reader_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Match:
    def __init__(self, id_, score, metadata):
        self.id, self.score, self.metadata = id_, score, metadata


class FakeIndex:
    def __init__(self, matches):
        self._matches = matches
        self.query_calls = []

    def query(self, vector, top_k, namespace=None, filter=None, include_values=None, include_metadata=None):
        self.query_calls.append({"filter": filter})
        matched = [
            m for m in self._matches
            if not filter or all(m.metadata.get(k) == v for k, v in filter.items())
        ]
        return types.SimpleNamespace(matches=matched[:top_k])


class FakePinecone:
    instances = []
    index: FakeIndex = None

    def __init__(self, api_key=None):
        self.api_key = api_key
        FakePinecone.instances.append(self)

    def Index(self, name):
        return FakePinecone.index


def install_fake_pinecone(monkeypatch, matches):
    FakePinecone.instances = []
    FakePinecone.index = FakeIndex([_Match(m["id"], 1.0, m["metadata"]) for m in matches])
    mod = types.ModuleType("pinecone")
    mod.Pinecone = FakePinecone
    monkeypatch.setitem(sys.modules, "pinecone", mod)
    return FakePinecone

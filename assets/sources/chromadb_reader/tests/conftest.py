"""Test helpers for ChromadbReaderComponent.

Loads component.py directly via importlib so tests don't require the parent package to
be pip-installed. Only the external `chromadb` module is faked; everything the
component itself owns (query construction, row flattening, metadata) runs for real
under dg.materialize(). No tests/ directory existed for this component before this
retrofit.
"""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("chromadb_reader_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeCollection:
    def __init__(self, docs):
        self.docs = docs  # [{"id":..., "document":..., "metadata":..., "where_match": dict}]
        self.query_calls = []

    def query(self, query_texts=None, query_embeddings=None, n_results=10, where=None, include=None):
        self.query_calls.append({"where": where})
        matched = [d for d in self.docs if not where or all(d["metadata"].get(k) == v for k, v in where.items())]
        ids = [d["id"] for d in matched][:n_results]
        docs_ = [d["document"] for d in matched][:n_results]
        metas = [d["metadata"] for d in matched][:n_results]
        dists = [0.0 for _ in matched][:n_results]
        return {"ids": [ids], "documents": [docs_], "metadatas": [metas], "distances": [dists]}


class FakeChromaClient:
    instances = []
    collections: dict = {}

    def __init__(self, path=None):
        self.path = path
        FakeChromaClient.instances.append(self)

    def get_collection(self, name):
        return FakeChromaClient.collections[name]


def install_fake_chromadb(monkeypatch, docs):
    """Inject a fake `chromadb` exposing Client/PersistentClient returning a single
    preseeded collection named 'events'."""
    FakeChromaClient.instances = []
    FakeChromaClient.collections = {"events": FakeCollection(docs)}
    mod = types.ModuleType("chromadb")
    mod.Client = lambda: FakeChromaClient()
    mod.PersistentClient = lambda path=None: FakeChromaClient(path=path)
    monkeypatch.setitem(sys.modules, "chromadb", mod)
    return FakeChromaClient

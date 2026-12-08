"""Test helpers for CosmosdbReaderComponent.

Loads component.py directly via importlib so tests don't require the parent package to
be pip-installed. Only the external `azure.cosmos` module is faked.
"""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("cosmosdb_reader_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeContainerClient:
    def __init__(self, items):
        self.items = items
        self.queries = []

    def query_items(self, query, enable_cross_partition_query=None, **kwargs):
        self.queries.append(query)
        return iter(self.items)


class FakeDatabaseClient:
    def __init__(self, container):
        self._container = container

    def get_container_client(self, name):
        return self._container


class FakeCosmosClient:
    instances = []

    def __init__(self, endpoint, key):
        self.endpoint, self.key = endpoint, key
        self.database = FakeDatabaseClient(FakeCosmosClient.container)
        FakeCosmosClient.instances.append(self)

    def get_database_client(self, name):
        return self.database


def install_fake_cosmos(monkeypatch, items):
    FakeCosmosClient.instances = []
    FakeCosmosClient.container = FakeContainerClient(items)
    cosmos_mod = types.ModuleType("azure.cosmos")
    cosmos_mod.CosmosClient = FakeCosmosClient
    azure_mod = types.ModuleType("azure")
    azure_mod.cosmos = cosmos_mod
    monkeypatch.setitem(sys.modules, "azure", azure_mod)
    monkeypatch.setitem(sys.modules, "azure.cosmos", cosmos_mod)
    return FakeCosmosClient

"""Loads component.py directly via importlib so tests don't need the parent package installed.
`azure.cosmos` is replaced with an in-memory fake (see `fake_cosmos`) -- no real Cosmos DB calls."""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType

import pytest


def load_component_module() -> ModuleType:
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("cosmosdb_resource_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeCosmosClient:
    instances: list = []

    def __init__(self, endpoint, credential=None):
        self.endpoint = endpoint
        self.credential = credential
        self.closed = 0
        FakeCosmosClient.instances.append(self)

    def get_database_client(self, name):
        return types.SimpleNamespace(client=self, name=name)

    def close(self):
        self.closed += 1


@pytest.fixture()
def fake_cosmos(monkeypatch):
    FakeCosmosClient.instances = []
    fake = types.ModuleType("azure.cosmos")
    fake.CosmosClient = FakeCosmosClient
    monkeypatch.setitem(sys.modules, "azure.cosmos", fake)
    return FakeCosmosClient


@pytest.fixture()
def mod(fake_cosmos):
    return load_component_module()

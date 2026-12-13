"""pymongo is imported on first use, not at module load."""
import builtins
import sys
import types

import pytest

from .conftest import load_component_module


def _block_pymongo(monkeypatch):
    monkeypatch.delitem(sys.modules, "pymongo", raising=False)
    real_import = builtins.__import__

    def fake_import(name, *a, **k):
        if name == "pymongo" or name.startswith("pymongo."):
            raise ImportError("No module named 'pymongo'")
        return real_import(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", fake_import)


def test_loads_and_builds_without_pymongo_first_use_raises(monkeypatch):
    _block_pymongo(monkeypatch)
    mod = load_component_module()
    res = mod.MongoDBResourceComponent(connection_string="mongodb://h:27017", database="db").build_defs(None).resources[
        "mongodb_resource"]
    assert res.database == "db"
    with pytest.raises(ImportError, match="pip install pymongo"):
        res.get_client()


def test_get_client_builds_a_mongo_client(monkeypatch):
    calls = []
    fake = types.ModuleType("pymongo")
    fake.MongoClient = lambda *a, **k: calls.append((a, k)) or "client"
    monkeypatch.setitem(sys.modules, "pymongo", fake)
    mod = load_component_module()
    res = mod.MongoDBResourceComponent(connection_string="mongodb://h:27017", tls=True).build_defs(None).resources[
        "mongodb_resource"]
    assert res.get_client() == "client"
    assert calls == [(("mongodb://h:27017",), {"tls": True})]

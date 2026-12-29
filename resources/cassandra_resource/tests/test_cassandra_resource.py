"""The resource loads without a usable driver and connects through it."""
import importlib.util
import pathlib
import sys
import types


def _module():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("cassandra_resource_component", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_loads_without_the_driver_and_connects_with_it(monkeypatch):
    monkeypatch.setitem(sys.modules, "cassandra", None)
    mod = _module()
    defs = mod.CassandraResourceComponent(hosts="one, two", keyspace="shop", username="me").build_defs(None)
    resource = defs.resources["cassandra_resource"]

    seen = {}

    class Cluster:
        def __init__(self, **kwargs):
            seen.update(kwargs)

        def connect(self, keyspace):
            return f"session on {keyspace}"

    pkg, auth, cluster = types.ModuleType("cassandra"), types.ModuleType("cassandra.auth"), types.ModuleType("cassandra.cluster")
    auth.PlainTextAuthProvider = lambda username, password: (username, password)
    cluster.Cluster = Cluster
    for name, module in (("cassandra", pkg), ("cassandra.auth", auth), ("cassandra.cluster", cluster)):
        monkeypatch.setitem(sys.modules, name, module)
    assert resource.get_session() == "session on shop"
    assert seen["contact_points"] == ["one", "two"] and seen["auth_provider"] == ("me", "")

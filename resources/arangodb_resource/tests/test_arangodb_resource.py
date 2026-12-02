"""ArangoDBResourceComponent: mocks arango.ArangoClient entirely -- no real server.

Real end-to-end validation (a real collection, a real INSERT, a real FOR...RETURN query
against a self-hosted ArangoDB container) was done manually, outside this committed suite.
"""
import sys
import types
from unittest.mock import MagicMock

import dagster as dg


def install_fake_arango(monkeypatch, db_factory):
    fake_mod = types.ModuleType("arango")

    class FakeArangoClient:
        def __init__(self, hosts=None, request_timeout=None, **kwargs):
            self.hosts = hosts
            self.request_timeout = request_timeout

        def db(self, name, username=None, password=None, **kwargs):
            return db_factory(name, username, password)

    fake_mod.ArangoClient = FakeArangoClient
    monkeypatch.setitem(sys.modules, "arango", fake_mod)
    return fake_mod


def test_execute_aql_returns_a_list_of_documents(mod, monkeypatch):
    fake_cursor = iter([{"_key": "1", "name": "Ada"}, {"_key": "2", "name": "Grace"}])
    fake_aql = MagicMock()
    fake_aql.execute.return_value = fake_cursor
    fake_db = MagicMock(aql=fake_aql)
    install_fake_arango(monkeypatch, lambda name, u, p: fake_db)

    resource = mod.ArangoDBResource(hosts="http://localhost:8529", database="_system", username="root")
    result = resource.execute_aql("FOR doc IN people RETURN doc")

    assert result == [{"_key": "1", "name": "Ada"}, {"_key": "2", "name": "Grace"}]


def test_execute_aql_passes_bind_vars_through(mod, monkeypatch):
    fake_aql = MagicMock()
    fake_aql.execute.return_value = iter([])
    fake_db = MagicMock(aql=fake_aql)
    install_fake_arango(monkeypatch, lambda name, u, p: fake_db)

    resource = mod.ArangoDBResource(hosts="http://localhost:8529", database="_system", username="root")
    resource.execute_aql("FOR p IN people FILTER p.age > @min_age RETURN p", bind_vars={"min_age": 18})

    fake_aql.execute.assert_called_once_with(
        "FOR p IN people FILTER p.age > @min_age RETURN p", bind_vars={"min_age": 18}
    )


def test_db_connection_uses_configured_database_username_password(mod, monkeypatch):
    seen = {}

    def db_factory(name, username, password):
        seen["name"], seen["username"], seen["password"] = name, username, password
        return MagicMock(aql=MagicMock(execute=MagicMock(return_value=iter([]))))

    install_fake_arango(monkeypatch, db_factory)

    resource = mod.ArangoDBResource(hosts="http://localhost:8529", database="mydb", username="alice", password="secret")
    resource.execute_aql("RETURN 1")

    assert seen == {"name": "mydb", "username": "alice", "password": "secret"}


def test_no_password_defaults_to_empty_string(mod, monkeypatch):
    seen = {}

    def db_factory(name, username, password):
        seen["password"] = password
        return MagicMock(aql=MagicMock(execute=MagicMock(return_value=iter([]))))

    install_fake_arango(monkeypatch, db_factory)

    resource = mod.ArangoDBResource(hosts="http://localhost:8529", database="_system", username="root")
    resource.execute_aql("RETURN 1")

    assert seen["password"] == ""


def test_component_build_defs_registers_resource_under_resource_key(mod):
    component = mod.ArangoDBResourceComponent(
        resource_key="my_arango",
        hosts="http://localhost:8529",
        database="_system",
        username="root",
    )
    defs = component.build_defs(context=None)
    assert "my_arango" in defs.resources
    assert isinstance(defs.resources["my_arango"], mod.ArangoDBResource)


def test_password_env_var_resolves_via_envvar(mod, monkeypatch):
    monkeypatch.setenv("ARANGODB_TEST_PASSWORD", "env-secret")
    component = mod.ArangoDBResourceComponent(
        resource_key="arangodb_resource",
        hosts="http://localhost:8529",
        database="_system",
        username="root",
        password_env_var="ARANGODB_TEST_PASSWORD",
    )
    defs = component.build_defs(context=None)
    resource = defs.resources["arangodb_resource"]
    assert isinstance(resource.password, dg.EnvVar)
    assert resource.password.get_value() == "env-secret"


def test_get_form_config_returns_a_label():
    import importlib.util
    import pathlib

    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("arangodb_resource_component", component_py)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    form_config = mod.ArangoDBResourceComponent.get_form_config()
    assert form_config.label == "ArangoDB Resource"

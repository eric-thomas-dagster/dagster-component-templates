"""PrestoResourceComponent: mocks only prestodb.dbapi.connect/prestodb.auth (the real server
boundary), never the resource's own logic."""
import dagster as dg

from .conftest import install_fake_prestodb


def test_execute_query_returns_rows(mod, monkeypatch):
    state = install_fake_prestodb(monkeypatch, query_responses={"SELECT 1": [[1]]})
    resource = mod.PrestoResource(host="presto.example.com", port=8080, user="dagster", catalog="system")
    rows = resource.execute_query("SELECT 1")
    assert rows == [[1]]
    assert state["connections"][0].calls == ["SELECT 1"]


def test_connect_kwargs_pass_real_fields_including_source(mod, monkeypatch):
    state = install_fake_prestodb(monkeypatch, query_responses={})
    resource = mod.PrestoResource(
        host="presto.example.com", port=8443, user="alice", catalog="hive",
        schema_name="default", source="my-custom-source",
    )
    resource.execute_query("SELECT 1")
    kwargs = state["connections"][0].connect_kwargs
    assert kwargs["host"] == "presto.example.com"
    assert kwargs["port"] == 8443
    assert kwargs["user"] == "alice"
    assert kwargs["catalog"] == "hive"
    assert kwargs["schema"] == "default"
    assert kwargs["source"] == "my-custom-source"


def test_no_password_means_no_auth_kwarg_object(mod, monkeypatch):
    state = install_fake_prestodb(monkeypatch, query_responses={})
    resource = mod.PrestoResource(host="presto.example.com")
    resource.execute_query("SELECT 1")
    assert state["connections"][0].connect_kwargs["auth"] is None
    assert state["auth_calls"] == []


def test_password_set_builds_basic_authentication(mod, monkeypatch):
    state = install_fake_prestodb(monkeypatch, query_responses={})
    resource = mod.PrestoResource(host="presto.example.com", user="alice", password="secret")
    resource.execute_query("SELECT 1")
    assert state["auth_calls"] == [("alice", "secret")]


def test_connection_is_closed_after_use(mod, monkeypatch):
    state = install_fake_prestodb(monkeypatch, query_responses={})
    resource = mod.PrestoResource(host="presto.example.com")
    resource.execute_query("SELECT 1")
    assert state["connections"][0].closed is True


def test_component_build_defs_registers_resource_under_resource_key(mod, monkeypatch):
    install_fake_prestodb(monkeypatch, query_responses={})
    component = mod.PrestoResourceComponent(resource_key="my_presto", host="presto.example.com")
    defs = component.build_defs(context=None)
    assert "my_presto" in defs.resources
    assert isinstance(defs.resources["my_presto"], mod.PrestoResource)


def test_component_password_env_var_resolves_via_env_var(mod, monkeypatch):
    monkeypatch.setenv("PRESTO_PASSWORD", "env-secret")
    install_fake_prestodb(monkeypatch, query_responses={})
    component = mod.PrestoResourceComponent(host="presto.example.com", password_env_var="PRESTO_PASSWORD")
    defs = component.build_defs(context=None)
    resource = defs.resources["presto_resource"]
    assert resource.password.get_value() == "env-secret"


def test_get_form_config_returns_label():
    import importlib.util
    import pathlib
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("presto_resource_component_fc", component_py)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    form_config = mod.PrestoResourceComponent.get_form_config()
    assert form_config.label == "Presto Resource"

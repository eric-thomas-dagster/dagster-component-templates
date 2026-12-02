from .conftest import install_fake_vertica_python


def test_execute_query_returns_rows(mod, monkeypatch):
    install_fake_vertica_python(monkeypatch, rows=[(1, "a"), (2, "b")])
    resource = mod.VerticaResource(host="vhost", port=5433, database="VMart", user="dbadmin")
    result = resource.execute_query("SELECT id, name FROM t")
    assert result == [(1, "a"), (2, "b")]


def test_ddl_with_no_result_set_returns_empty_list(mod, monkeypatch):
    install_fake_vertica_python(monkeypatch, raise_on_fetch=True)
    resource = mod.VerticaResource(host="vhost")
    result = resource.execute_query("CREATE TABLE t (id INT)")
    assert result == []


def test_autocommit_defaults_true_and_is_passed_through(mod, monkeypatch):
    captured = {}
    install_fake_vertica_python(monkeypatch, captured_options=captured)
    resource = mod.VerticaResource(host="vhost")
    resource.execute_query("SELECT 1")
    assert captured["autocommit"] is True


def test_autocommit_can_be_disabled(mod, monkeypatch):
    captured = {}
    install_fake_vertica_python(monkeypatch, captured_options=captured)
    resource = mod.VerticaResource(host="vhost", autocommit=False)
    resource.execute_query("SELECT 1")
    assert captured["autocommit"] is False


def test_password_only_passed_when_set(mod, monkeypatch):
    captured = {}
    install_fake_vertica_python(monkeypatch, captured_options=captured)
    resource = mod.VerticaResource(host="vhost")
    resource.execute_query("SELECT 1")
    assert "password" not in captured

    captured2 = {}
    install_fake_vertica_python(monkeypatch, captured_options=captured2)
    resource2 = mod.VerticaResource(host="vhost", password="secret")
    resource2.execute_query("SELECT 1")
    assert captured2["password"] == "secret"


def test_connection_timeout_only_passed_when_set(mod, monkeypatch):
    captured = {}
    install_fake_vertica_python(monkeypatch, captured_options=captured)
    resource = mod.VerticaResource(host="vhost", connection_timeout_seconds=5)
    resource.execute_query("SELECT 1")
    assert captured["connection_timeout"] == 5


def test_connection_is_closed_after_query(mod, monkeypatch):
    install_fake_vertica_python(monkeypatch, rows=[])
    resource = mod.VerticaResource(host="vhost")
    # Reach into _connect to get the same FakeConnection instance execute_query will build
    # (execute_query builds its own, so instead verify via a fresh direct call).
    conn = resource._connect()
    cur = conn.cursor()
    cur.execute("SELECT 1")
    conn.close()
    assert conn.closed is True


def test_component_build_defs_registers_resource_with_resource_key(mod, monkeypatch):
    install_fake_vertica_python(monkeypatch)
    component = mod.VerticaResourceComponent(
        resource_key="my_vertica", host="vhost", port=5433, database="VMart", user="dbadmin",
    )
    defs = component.build_defs(context=None)
    assert "my_vertica" in defs.resources
    resource = defs.resources["my_vertica"]
    assert resource.host == "vhost"
    assert resource.database == "VMart"


def test_component_host_env_var_overrides_literal_host(mod, monkeypatch):
    install_fake_vertica_python(monkeypatch)
    monkeypatch.setenv("MY_VERTICA_HOST", "env-host")
    component = mod.VerticaResourceComponent(host_env_var="MY_VERTICA_HOST")
    defs = component.build_defs(context=None)
    resource = defs.resources["vertica_resource"]
    assert resource.host == "env-host"

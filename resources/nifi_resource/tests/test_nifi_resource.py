from unittest.mock import MagicMock

import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _fake_requests(monkeypatch, mod, *, token="fake.jwt.token", status_json=None, put_json=None):
    fake_requests = MagicMock()

    fake_token_resp = MagicMock()
    fake_token_resp.text = token
    fake_token_resp.raise_for_status = MagicMock()
    fake_requests.post.return_value = fake_token_resp

    fake_get_resp = MagicMock()
    fake_get_resp.json.return_value = status_json or {"processGroupStatus": {"id": "root-id", "name": "NiFi Flow"}}
    fake_get_resp.raise_for_status = MagicMock()
    fake_requests.get.return_value = fake_get_resp

    fake_put_resp = MagicMock()
    fake_put_resp.json.return_value = put_json or {"id": "root", "state": "RUNNING"}
    fake_put_resp.raise_for_status = MagicMock()
    fake_requests.put.return_value = fake_put_resp

    import sys
    monkeypatch.setitem(sys.modules, "requests", fake_requests)
    return fake_requests


def test_get_process_group_status_uses_root_alias_when_unset(mod, monkeypatch):
    monkeypatch.setenv("NIFI_PW", "secret")
    fake = _fake_requests(monkeypatch, mod)
    r = mod.NiFiResource(base_url="https://nifi.example.com", username="admin", password_env_var="NIFI_PW")

    result = r.get_process_group_status()

    assert result["processGroupStatus"]["name"] == "NiFi Flow"
    fake.get.assert_called_once()
    assert fake.get.call_args[0][0] == "https://nifi.example.com/nifi-api/flow/process-groups/root/status"
    assert fake.get.call_args[1]["headers"]["Authorization"] == "Bearer fake.jwt.token"


def test_get_process_group_status_with_explicit_id(mod, monkeypatch):
    monkeypatch.setenv("NIFI_PW", "secret")
    fake = _fake_requests(monkeypatch, mod)
    r = mod.NiFiResource(base_url="https://nifi.example.com", username="admin", password_env_var="NIFI_PW")

    r.get_process_group_status("abc-123")

    assert fake.get.call_args[0][0] == "https://nifi.example.com/nifi-api/flow/process-groups/abc-123/status"


def test_start_process_group_sends_running_state(mod, monkeypatch):
    monkeypatch.setenv("NIFI_PW", "secret")
    fake = _fake_requests(monkeypatch, mod, put_json={"id": "root", "state": "RUNNING"})
    r = mod.NiFiResource(base_url="https://nifi.example.com", username="admin", password_env_var="NIFI_PW")

    result = r.start_process_group()

    assert result == {"id": "root", "state": "RUNNING"}
    assert fake.put.call_args[0][0] == "https://nifi.example.com/nifi-api/flow/process-groups/root"
    assert fake.put.call_args[1]["json"] == {"id": "root", "state": "RUNNING"}


def test_stop_process_group_sends_stopped_state(mod, monkeypatch):
    monkeypatch.setenv("NIFI_PW", "secret")
    fake = _fake_requests(monkeypatch, mod, put_json={"id": "root", "state": "STOPPED"})
    r = mod.NiFiResource(base_url="https://nifi.example.com", username="admin", password_env_var="NIFI_PW")

    result = r.stop_process_group()

    assert result == {"id": "root", "state": "STOPPED"}
    assert fake.put.call_args[1]["json"] == {"id": "root", "state": "STOPPED"}


def test_start_process_group_with_explicit_id(mod, monkeypatch):
    monkeypatch.setenv("NIFI_PW", "secret")
    fake = _fake_requests(monkeypatch, mod)
    r = mod.NiFiResource(base_url="https://nifi.example.com", username="admin", password_env_var="NIFI_PW")

    r.start_process_group("pg-42")

    assert fake.put.call_args[0][0] == "https://nifi.example.com/nifi-api/flow/process-groups/pg-42"
    assert fake.put.call_args[1]["json"] == {"id": "pg-42", "state": "RUNNING"}


def test_token_exchange_uses_form_encoded_credentials(mod, monkeypatch):
    monkeypatch.setenv("NIFI_PW", "secret-pw")
    fake = _fake_requests(monkeypatch, mod)
    r = mod.NiFiResource(base_url="https://nifi.example.com", username="admin", password_env_var="NIFI_PW")

    r.get_process_group_status()

    assert fake.post.call_args[0][0] == "https://nifi.example.com/nifi-api/access/token"
    assert fake.post.call_args[1]["data"] == {"username": "admin", "password": "secret-pw"}


def test_username_env_var_used_when_username_unset(mod, monkeypatch):
    monkeypatch.setenv("NIFI_PW", "secret")
    monkeypatch.setenv("NIFI_USER", "service-account")
    fake = _fake_requests(monkeypatch, mod)
    r = mod.NiFiResource(base_url="https://nifi.example.com", username_env_var="NIFI_USER", password_env_var="NIFI_PW")

    r.get_process_group_status()

    assert fake.post.call_args[1]["data"]["username"] == "service-account"


def test_missing_password_env_var_raises_clearly(mod, monkeypatch):
    monkeypatch.delenv("NIFI_PW_UNSET", raising=False)
    r = mod.NiFiResource(base_url="https://nifi.example.com", username="admin", password_env_var="NIFI_PW_UNSET")

    with pytest.raises(KeyError, match="NIFI_PW_UNSET"):
        r.get_process_group_status()


def test_missing_username_raises_clearly(mod, monkeypatch):
    monkeypatch.setenv("NIFI_PW", "secret")
    r = mod.NiFiResource(base_url="https://nifi.example.com", password_env_var="NIFI_PW")

    with pytest.raises(KeyError, match="username"):
        r.get_process_group_status()


def test_verify_ssl_false_is_passed_through(mod, monkeypatch):
    monkeypatch.setenv("NIFI_PW", "secret")
    fake = _fake_requests(monkeypatch, mod)
    r = mod.NiFiResource(base_url="https://nifi.example.com", username="admin", password_env_var="NIFI_PW", verify_ssl=False)

    r.get_process_group_status()

    assert fake.post.call_args[1]["verify"] is False
    assert fake.get.call_args[1]["verify"] is False


def test_build_defs_registers_resource_under_resource_key(mod, monkeypatch):
    monkeypatch.setenv("NIFI_PW", "secret")
    component = mod.NiFiResourceComponent(
        resource_key="my_nifi", base_url="https://nifi.example.com", username="admin", password_env_var="NIFI_PW",
    )
    defs = component.build_defs(context=None)

    assert "my_nifi" in defs.resources
    assert isinstance(defs.resources["my_nifi"], mod.NiFiResource)

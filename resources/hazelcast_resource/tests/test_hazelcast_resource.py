"""HazelcastResourceComponent: builds a real hazelcast.HazelcastClient(**kwargs) call with the
correct connection/auth/TLS arguments. Only the hazelcast module itself is faked (it isn't
installed in this dev environment); everything the component owns runs for real."""
import sys
import types

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


class FakeHazelcastClient:
    last_kwargs = None

    def __init__(self, **kwargs):
        FakeHazelcastClient.last_kwargs = kwargs


@pytest.fixture(autouse=True)
def fake_hazelcast(monkeypatch):
    FakeHazelcastClient.last_kwargs = None
    fake_mod = types.ModuleType("hazelcast")
    fake_mod.HazelcastClient = FakeHazelcastClient
    monkeypatch.setitem(sys.modules, "hazelcast", fake_mod)
    return FakeHazelcastClient


def test_get_client_passes_cluster_members_and_name():
    resource = mod.HazelcastResource(cluster_members=["10.0.0.1:5701", "10.0.0.2:5701"], cluster_name="prod")
    resource.get_client()
    kwargs = FakeHazelcastClient.last_kwargs
    assert kwargs["cluster_members"] == ["10.0.0.1:5701", "10.0.0.2:5701"]
    assert kwargs["cluster_name"] == "prod"
    assert "creds_username" not in kwargs
    assert "ssl_enabled" not in kwargs


def test_get_client_passes_auth_when_set():
    resource = mod.HazelcastResource(cluster_members=["10.0.0.1:5701"], username="alice", password="s3cret")
    resource.get_client()
    kwargs = FakeHazelcastClient.last_kwargs
    assert kwargs["creds_username"] == "alice"
    assert kwargs["creds_password"] == "s3cret"


def test_get_client_passes_ssl_fields_when_enabled():
    resource = mod.HazelcastResource(
        cluster_members=["10.0.0.1:5701"], ssl_enabled=True,
        ssl_cafile="/ca.pem", ssl_certfile="/cert.pem", ssl_keyfile="/key.pem", ssl_password="keypass",
    )
    resource.get_client()
    kwargs = FakeHazelcastClient.last_kwargs
    assert kwargs["ssl_enabled"] is True
    assert kwargs["ssl_cafile"] == "/ca.pem"
    assert kwargs["ssl_certfile"] == "/cert.pem"
    assert kwargs["ssl_keyfile"] == "/key.pem"
    assert kwargs["ssl_password"] == "keypass"


def test_ssl_fields_omitted_when_ssl_disabled():
    resource = mod.HazelcastResource(cluster_members=["10.0.0.1:5701"], ssl_cafile="/ca.pem")
    resource.get_client()
    kwargs = FakeHazelcastClient.last_kwargs
    assert "ssl_enabled" not in kwargs
    assert "ssl_cafile" not in kwargs


def test_component_build_defs_registers_resource_under_resource_key(monkeypatch):
    monkeypatch.setenv("HZ_USER", "alice")
    monkeypatch.setenv("HZ_PASS", "s3cret")
    component = mod.HazelcastResourceComponent(
        resource_key="my_hazelcast",
        cluster_members=["10.0.0.1:5701"],
        cluster_name="prod",
        username_env_var="HZ_USER",
        password_env_var="HZ_PASS",
    )
    defs = component.build_defs(None)
    assert "my_hazelcast" in defs.resources
    resource = defs.resources["my_hazelcast"]
    assert resource.cluster_members == ["10.0.0.1:5701"]
    assert resource.cluster_name == "prod"


def test_component_defaults_cluster_name_to_dev():
    component = mod.HazelcastResourceComponent(cluster_members=["10.0.0.1:5701"])
    defs = component.build_defs(None)
    resource = defs.resources["hazelcast_resource"]
    assert resource.cluster_name == "dev"
    assert resource.cluster_members == ["10.0.0.1:5701"]

"""client_settings: the whole connection (addresses, login, TLS) for code that opens its own client."""
import sys
import types

import dagster as dg

from .conftest import load_component_module

mod = load_component_module()


def _resource(monkeypatch, **attrs):
    monkeypatch.setenv("KUSER", "me")
    monkeypatch.setenv("KPASS", "secret")
    component = mod.KafkaResourceComponent(bootstrap_servers="a:1,b:2", **attrs)
    return component.build_defs(None).resources["kafka_resource"].process_config_and_initialize()


def test_only_addresses(monkeypatch):
    assert _resource(monkeypatch).client_settings() == {"bootstrap_servers": ["a:1", "b:2"], "security_protocol": "PLAINTEXT"}


def test_login_and_tls_reach_own_clients_and_the_producer(monkeypatch):
    kafka = _resource(monkeypatch, security_protocol="SASL_SSL", sasl_mechanism="PLAIN", sasl_username_env_var="KUSER",
                      sasl_password_env_var="KPASS", ssl_ca_file="/ca.pem", ssl_cert_file="/c.pem", ssl_key_file="/k.pem")
    expected = {"bootstrap_servers": ["a:1", "b:2"], "security_protocol": "SASL_SSL", "sasl_mechanism": "PLAIN", "sasl_plain_username": "me",
                "sasl_plain_password": "secret", "ssl_cafile": "/ca.pem", "ssl_certfile": "/c.pem", "ssl_keyfile": "/k.pem"}
    assert kafka.client_settings() == expected
    monkeypatch.setitem(sys.modules, "kafka", types.SimpleNamespace(KafkaProducer=lambda **k: k))
    assert kafka.get_producer(acks=1) == {**expected, "acks": 1}


def test_it_is_a_resource():
    assert isinstance(mod.KafkaResource(bootstrap_servers="a:1"), dg.ConfigurableResource)


def test_the_same_connection_in_confluent_kafkas_names(monkeypatch):
    kafka = _resource(monkeypatch, security_protocol="SASL_SSL", sasl_mechanism="PLAIN", sasl_username_env_var="KUSER",
                      sasl_password_env_var="KPASS", ssl_ca_file="ca.pem")
    assert kafka.confluent_settings() == {
        "bootstrap.servers": "a:1,b:2", "security.protocol": "SASL_SSL", "sasl.mechanism": "PLAIN",
        "sasl.username": "me", "sasl.password": "secret", "ssl.ca.location": "ca.pem",
    }

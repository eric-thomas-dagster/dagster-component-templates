"""smtp_send_asset: host / sender from env vars and sending without authentication.
smtplib.SMTP is replaced by a recorder; nothing goes over the network."""
import importlib.util
import pathlib

import dagster as dg
import pandas as pd
import pytest

HERE = pathlib.Path(__file__).resolve().parent.parent


class FakeSMTP:
    instances = []

    def __init__(self, host, port):
        self.host, self.port, self.sent, self.logged_in = host, port, [], False
        self.esmtp_features = {"auth": "PLAIN"}
        FakeSMTP.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def starttls(self, context=None):
        pass

    def ehlo_or_helo_if_needed(self):
        pass

    def login(self, u, p):
        self.logged_in = True

    def send_message(self, m):
        self.sent.append(m)


@pytest.fixture()
def mod(monkeypatch):
    spec = importlib.util.spec_from_file_location("smtp_comp", HERE / "component.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    FakeSMTP.instances.clear()
    monkeypatch.setattr(m.smtplib, "SMTP", FakeSMTP)
    return m


def _run(m, **kwargs):
    @dg.asset(name="src")
    def src():
        return pd.DataFrame({"email": ["a@x.com"]})

    comp = m.SmtpSendAssetComponent(asset_name="sent", upstream_asset_key="src", to_template="{email}",
                                     subject_template="hi", body_template="body", **kwargs)
    return dg.materialize([src, *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})


def test_env_host_and_sender_without_auth(mod, monkeypatch):
    monkeypatch.setenv("SMTP_HOST", "relay.local")
    monkeypatch.setenv("SMTP_FROM", "bot@x.com")
    r = _run(mod, host_env_var="SMTP_HOST", sender_env_var="SMTP_FROM", port=25, use_starttls=False)
    assert r.success
    server = FakeSMTP.instances[0]
    assert server.host == "relay.local" and not server.logged_in
    assert server.sent[0]["From"] == "bot@x.com"


def test_auth_when_env_vars_named(mod, monkeypatch):
    monkeypatch.setenv("U", "u")
    monkeypatch.setenv("P", "p")
    assert _run(mod, host="smtp.x.com", sender="me@x.com", username_env_var="U", password_env_var="P").success
    assert FakeSMTP.instances[0].logged_in


def test_host_or_host_env_var_required(mod):
    with pytest.raises(Exception):
        mod.SmtpSendAssetComponent(asset_name="s", upstream_asset_key="u", sender="a@b.c", to_template="x")

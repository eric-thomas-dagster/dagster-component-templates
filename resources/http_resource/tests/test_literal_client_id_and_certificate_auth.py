"""ADF Web activity auth shapes: a literal oauth2_client_id, and auth_type='azure_client_certificate'
(an Entra ID service principal with a certificate: azure-identity's CertificateCredential, faked
here; the token is cached and fetched again once it nears expiry)."""
import base64
import sys
import time
import types

import pytest

from .conftest import FakeResponse, run_request


def test_literal_oauth2_client_id_is_sent_without_an_env_var(mod, monkeypatch):
    calls = []

    def fake_fetch(token_url, client_id, client_secret, scope, audience):
        calls.append(client_id)
        return {"access_token": "tok-lit", "expires_in": 3600}

    monkeypatch.setattr(mod, "_fetch_oauth2_client_credentials_token", fake_fetch)
    monkeypatch.setattr(mod, "_OAUTH2_TOKEN_CACHE", {})
    seen = []
    monkeypatch.setattr(
        "requests.Session.request",
        lambda self, method, url, **k: (seen.append(dict(self.headers)), FakeResponse(200))[1],
    )
    monkeypatch.setenv("OAUTH_SECRET", "s3cret")
    comp = mod.HTTPResourceComponent(
        base_url="https://api.example.com", auth_type="oauth2_client_credentials",
        oauth2_token_url="https://login.example.com/token",
        oauth2_client_id="11111111-2222-3333-4444-555555555555", oauth2_client_secret_env_var="OAUTH_SECRET",
    )
    _, ok = run_request(mod, comp)
    assert ok
    assert calls == ["11111111-2222-3333-4444-555555555555"]
    assert seen[0]["Authorization"] == "Bearer tok-lit"


def test_oauth2_needs_a_client_id_one_way_or_the_other(mod):
    with pytest.raises(ValueError, match="oauth2_client_id"):
        mod.HTTPResourceComponent(
            auth_type="oauth2_client_credentials", oauth2_token_url="https://x/token",
            oauth2_client_secret_env_var="S",
        ).build_defs(context=None)


def _fake_certificate_credential(monkeypatch, calls, lifetime=3600):
    class _Token:
        def __init__(self, token, expires_on):
            self.token = token
            self.expires_on = expires_on

    class CertificateCredential:
        def __init__(self, tenant_id, client_id, **kwargs):
            calls.append(("init", tenant_id, client_id, kwargs))

        def get_token(self, *scopes):
            n = sum(1 for c in calls if c[0] == "get_token") + 1
            calls.append(("get_token", scopes))
            return _Token(f"cert-token-{n}", int(time.time()) + lifetime)

    azure = types.ModuleType("azure")
    identity = types.ModuleType("azure.identity")
    identity.CertificateCredential = CertificateCredential
    azure.identity = identity
    monkeypatch.setitem(sys.modules, "azure", azure)
    monkeypatch.setitem(sys.modules, "azure.identity", identity)


def _capture(monkeypatch):
    seen = []
    monkeypatch.setattr(
        "requests.Session.request",
        lambda self, method, url, **k: (seen.append(dict(self.headers)), FakeResponse(200))[1],
    )
    return seen


def test_azure_client_certificate_takes_a_token_with_certificate_credential(mod, monkeypatch):
    calls = []
    _fake_certificate_credential(monkeypatch, calls)
    monkeypatch.setattr(mod, "_OAUTH2_TOKEN_CACHE", {})
    monkeypatch.setattr(mod, "_AZURE_CREDENTIALS", {})
    seen = _capture(monkeypatch)
    pfx = b"\x30\x82fake-pkcs12"
    monkeypatch.setenv("SP_PFX", base64.b64encode(pfx).decode())
    monkeypatch.setenv("SP_PFX_PASSWORD", "pw")
    comp = mod.HTTPResourceComponent(
        base_url="https://management.azure.com", auth_type="azure_client_certificate",
        azure_tenant_id="tenant-1", azure_client_id="app-1",
        azure_client_certificate_env_var="SP_PFX", azure_client_certificate_password_env_var="SP_PFX_PASSWORD",
        azure_scope="https://management.azure.com",
    )
    _, ok = run_request(mod, comp)
    assert ok
    assert seen[0]["Authorization"] == "Bearer cert-token-1"
    init = next(c for c in calls if c[0] == "init")
    assert init[1:3] == ("tenant-1", "app-1")
    assert init[3] == {"certificate_data": pfx, "password": b"pw"}
    assert ("get_token", ("https://management.azure.com/.default",)) in calls

    # cached while valid
    run_request(mod, comp)
    assert sum(1 for c in calls if c[0] == "get_token") == 1


def test_azure_client_certificate_token_is_fetched_again_near_expiry(mod, monkeypatch, tmp_path):
    calls = []
    _fake_certificate_credential(monkeypatch, calls, lifetime=30)  # inside the 60 s refresh margin
    monkeypatch.setattr(mod, "_OAUTH2_TOKEN_CACHE", {})
    monkeypatch.setattr(mod, "_AZURE_CREDENTIALS", {})
    seen = _capture(monkeypatch)
    cert = tmp_path / "sp.pfx"
    cert.write_bytes(b"pfx-bytes")
    monkeypatch.setenv("SP_PFX_PATH", str(cert))
    monkeypatch.setenv("SP_TENANT", "tenant-env")
    comp = mod.HTTPResourceComponent(
        base_url="https://x.example.com", auth_type="azure_client_certificate",
        azure_tenant_id_env_var="SP_TENANT", azure_client_id="app-1",
        azure_client_certificate_env_var="SP_PFX_PATH", azure_scope="api://my-api/.default",
    )
    run_request(mod, comp)
    run_request(mod, comp)
    assert [h["Authorization"] for h in seen] == ["Bearer cert-token-1", "Bearer cert-token-2"]
    init = next(c for c in calls if c[0] == "init")
    assert init[1] == "tenant-env"
    assert init[3] == {"certificate_data": b"pfx-bytes"}
    assert sum(1 for c in calls if c[0] == "init") == 1  # one credential, two tokens


def test_azure_client_certificate_requires_its_fields(mod):
    with pytest.raises(ValueError, match="azure_client_certificate"):
        mod.HTTPResourceComponent(
            auth_type="azure_client_certificate", azure_tenant_id="t", azure_client_id="c",
            azure_scope="https://x/.default",
        ).build_defs(context=None)

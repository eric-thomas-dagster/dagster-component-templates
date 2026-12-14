"""Certificate / managed-identity / DefaultAzureCredential auth, bypass headers, and the
entity-set / alternate-key metadata lookups. azure.identity is faked (never a live call)."""
import sys
import types

import pytest

from .conftest import FakeResponse, load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def fake_azid(monkeypatch):
    made = []

    class _Tok:
        def __init__(self, token):
            self.token = token
            self.expires_on = 4102444800  # 2100-01-01

    def _cred(kind):
        class C:
            def __init__(self, *args, **kwargs):
                made.append((kind, args, kwargs))
                self.scopes = []

            def get_token(self, scope):
                made.append(("get_token", scope))
                return _Tok(f"{kind}-token")
        return C

    azid = types.ModuleType("azure.identity")
    azid.CertificateCredential = _cred("cert")
    azid.ManagedIdentityCredential = _cred("mi")
    azid.DefaultAzureCredential = _cred("default")
    azure = types.ModuleType("azure")
    azure.identity = azid
    monkeypatch.setitem(sys.modules, "azure", azure)
    monkeypatch.setitem(sys.modules, "azure.identity", azid)
    return made


def _capture(monkeypatch, responses):
    import requests
    calls = []

    def fake_request(method, url, headers=None, params=None, json=None, timeout=None):
        calls.append({"method": method, "url": url, "headers": headers, "params": params, "json": json})
        return responses.pop(0)

    def no_post(*a, **k):
        raise AssertionError("client_credentials token endpoint must not be called")

    monkeypatch.setattr(requests, "request", fake_request)
    monkeypatch.setattr(requests, "post", no_post)
    return calls


def test_certificate_auth(mod, fake_azid, monkeypatch):
    monkeypatch.setenv("DYN_CID", "cid")
    monkeypatch.setenv("DYN_CERT", "/certs/app.pem")
    monkeypatch.setenv("DYN_CERT_PW", "pw")
    r = mod.DynamicsCrmResource(org_url="https://o.crm.dynamics.com/", tenant_id="t1", auth_type="certificate",
                                client_id_env_var="DYN_CID", certificate_path_env_var="DYN_CERT",
                                certificate_password_env_var="DYN_CERT_PW")
    calls = _capture(monkeypatch, [FakeResponse({"value": []})])
    r.get("accounts")
    assert fake_azid[0] == ("cert", ("t1", "cid"), {"certificate_path": "/certs/app.pem", "password": "pw"})
    assert fake_azid[1] == ("get_token", "https://o.crm.dynamics.com/.default")
    assert calls[0]["headers"]["Authorization"] == "Bearer cert-token"


def test_managed_identity_system_and_user_assigned(mod, fake_azid, monkeypatch):
    monkeypatch.delenv("DYN_MI_CID", raising=False)
    r = mod.DynamicsCrmResource(org_url="https://mi1.crm.dynamics.com", auth_type="managed_identity", client_id_env_var="DYN_MI_CID")
    assert r._get_access_token() == "mi-token"
    assert fake_azid[0] == ("mi", (), {})
    monkeypatch.setenv("DYN_MI_CID", "uami")
    r2 = mod.DynamicsCrmResource(org_url="https://mi2.crm.dynamics.com", auth_type="managed_identity", client_id_env_var="DYN_MI_CID")
    r2._get_access_token()
    assert ("mi", (), {"client_id": "uami"}) in fake_azid


def test_default_credential(mod, fake_azid):
    r = mod.DynamicsCrmResource(org_url="https://dc.crm.dynamics.com", auth_type="default_credential")
    assert r._get_access_token() == "default-token"


def test_component_validates_auth(mod):
    with pytest.raises(Exception, match="auth_type"):
        mod.DynamicsCrmResourceComponent(org_url="https://o", tenant_id="t", auth_type="password")
    with pytest.raises(Exception, match="certificate_path_env_var"):
        mod.DynamicsCrmResourceComponent(org_url="https://o", tenant_id="t", auth_type="certificate")
    with pytest.raises(Exception, match="tenant_id"):
        mod.DynamicsCrmResourceComponent(org_url="https://o")
    with pytest.raises(Exception, match="bypass_business_logic"):
        mod.DynamicsCrmResourceComponent(org_url="https://o", tenant_id="t", bypass_business_logic="All")
    comp = mod.DynamicsCrmResourceComponent(org_url="https://o", auth_type="managed_identity",
                                            bypass_business_logic="CustomSync, CustomAsync", bypass_power_automate_flows=True)
    res = comp.build_defs(None).resources["dynamics_crm"]
    assert res.auth_type == "managed_identity" and res.bypass_power_automate_flows is True


def test_bypass_headers_sent(mod, fake_azid, monkeypatch):
    r = mod.DynamicsCrmResource(org_url="https://bp.crm.dynamics.com", auth_type="default_credential",
                                bypass_business_logic="CustomSync, CustomAsync", bypass_power_automate_flows=True)
    calls = _capture(monkeypatch, [FakeResponse({"accountid": "x"}, status_code=201)])
    r.upsert_by_key("accounts", "k", "v", {"name": "n"})
    h = calls[0]["headers"]
    assert h["MSCRM.BypassBusinessLogicExecution"] == "CustomSync,CustomAsync"
    assert h["MSCRM.SuppressCallbackRegistrationExpanderJob"] == "true"


def test_no_bypass_headers_by_default(mod, fake_azid, monkeypatch):
    r = mod.DynamicsCrmResource(org_url="https://nb.crm.dynamics.com", auth_type="default_credential")
    calls = _capture(monkeypatch, [FakeResponse({"value": []})])
    r.get("accounts")
    assert not any(k.startswith("MSCRM.") for k in calls[0]["headers"])


def test_composite_key_patch_url(mod, fake_azid, monkeypatch):
    r = mod.DynamicsCrmResource(org_url="https://ck.crm.dynamics.com", auth_type="default_credential")
    calls = _capture(monkeypatch, [FakeResponse({}, status_code=204)])
    r.upsert_by_key("new_things", ["a", "b"], ["1", "2"], {"x": 1}, prefer_representation=False)
    assert calls[0]["method"] == "PATCH"
    assert calls[0]["url"] == "https://ck.crm.dynamics.com/api/data/v9.2/new_things(a='1',b='2')"


def test_entity_set_and_key_lookups(mod, fake_azid, monkeypatch):
    r = mod.DynamicsCrmResource(org_url="https://lk.crm.dynamics.com", auth_type="default_credential")
    calls = _capture(monkeypatch, [
        FakeResponse({"EntitySetName": "accounts"}),
        FakeResponse({"value": [
            {"LogicalName": "other", "SchemaName": "Other", "KeyAttributes": ["z"]},
            {"LogicalName": "cr_extkey", "SchemaName": "cr_ExtKey", "KeyAttributes": ["cr_src", "cr_extid"]},
        ]}),
        FakeResponse({"value": []}),
    ])
    assert r.get_entity_set_name("account") == "accounts"
    assert calls[0]["url"].endswith("/EntityDefinitions(LogicalName='account')")
    assert calls[0]["params"] == {"$select": "EntitySetName"}
    assert r.get_alternate_key_attributes("account", "cr_ExtKey") == ["cr_src", "cr_extid"]
    assert calls[1]["url"].endswith("/EntityDefinitions(LogicalName='account')/Keys")
    with pytest.raises(ValueError, match="no alternate key"):
        r.get_alternate_key_attributes("account", "missing")


def test_alternate_key_matched_case_insensitively(mod, fake_azid, monkeypatch):
    """ADF exports carry the key name as typed and match it case-insensitively; so does the resource."""
    r = mod.DynamicsCrmResource(org_url="https://ci.crm.dynamics.com", auth_type="default_credential")
    keys = {"value": [
        {"LogicalName": "other", "SchemaName": "Other", "KeyAttributes": ["z"]},
        {"LogicalName": "cr_extkey", "SchemaName": "cr_ExtKey", "KeyAttributes": ["cr_src", "cr_extid"]},
    ]}
    _capture(monkeypatch, [FakeResponse(keys), FakeResponse(keys), FakeResponse(keys)])
    assert r.get_alternate_key_attributes("account", "CR_EXTKEY") == ["cr_src", "cr_extid"]
    assert r.get_alternate_key_attributes("account", "Cr_ExtKey") == ["cr_src", "cr_extid"]
    with pytest.raises(ValueError, match=r"no alternate key 'cr_nokey'.*case-insensitively.*cr_extkey \(cr_ExtKey\)"):
        r.get_alternate_key_attributes("account", "cr_nokey")


def test_alternate_key_exact_match_wins_and_ambiguous_fold_errors(mod, fake_azid, monkeypatch):
    r = mod.DynamicsCrmResource(org_url="https://ca.crm.dynamics.com", auth_type="default_credential")
    keys = {"value": [
        {"LogicalName": "cr_key", "SchemaName": "cr_Key", "KeyAttributes": ["a"]},
        {"LogicalName": "cr_KEY2", "SchemaName": "cr_KEY", "KeyAttributes": ["b"]},
    ]}
    _capture(monkeypatch, [FakeResponse(keys), FakeResponse(keys)])
    assert r.get_alternate_key_attributes("account", "cr_KEY") == ["b"]
    with pytest.raises(ValueError, match="more than one key"):
        r.get_alternate_key_attributes("account", "CR_KEY")

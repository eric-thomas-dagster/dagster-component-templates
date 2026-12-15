"""queryAll, Bulk 2.0 query / insert, SOAP login. Only `requests` is faked."""
import json

import pytest
import requests

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class Resp:
    def __init__(self, status=200, body=None, text=None, headers=None):
        self.status_code = status
        self._body = body
        self.text = text if text is not None else (json.dumps(body) if body is not None else "")
        self.content = self.text.encode()
        self.headers = headers or {}

    def json(self):
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(response=self)


@pytest.fixture()
def http(monkeypatch):
    calls = []
    routes = {}

    def handle(method, url, **kw):
        calls.append((method, url, kw))
        for (m, frag), fn in routes.items():
            if m == method and frag in url:
                return fn(url, kw)
        raise AssertionError(f"unexpected {method} {url}")

    monkeypatch.setattr(requests, "request", lambda method, url, **kw: handle(method.upper(), url, **kw))
    monkeypatch.setattr(requests, "post", lambda url, **kw: handle("POST", url, **kw))
    monkeypatch.setattr(requests, "get", lambda url, **kw: handle("GET", url, **kw))
    monkeypatch.setattr(requests, "put", lambda url, **kw: handle("PUT", url, **kw))
    routes[("POST", "/services/oauth2/token")] = lambda u, kw: Resp(
        body={"access_token": "tok", "instance_url": "https://acme.my.salesforce.com"})
    return calls, routes


def _res(mod, **kw):
    kw.setdefault("username", "u@x.com")
    kw.setdefault("consumer_key", "ck")
    kw.setdefault("consumer_secret", "cs")
    kw.setdefault("password", "pw")
    return mod.SalesforceResource(**kw)


def test_soql_include_deleted_hits_query_all(mod, http):
    calls, routes = http
    routes[("GET", "/queryAll")] = lambda u, kw: Resp(body={"records": [{"Id": "1", "IsDeleted": True}]})
    routes[("GET", "/query")] = lambda u, kw: Resp(body={"records": [{"Id": "live"}]})
    assert list(_res(mod).soql("SELECT Id FROM Account", include_deleted=True)) == [{"Id": "1", "IsDeleted": True}]
    assert any(c[1].endswith("/services/data/v58.0/queryAll") for c in calls)
    assert list(_res(mod).soql("SELECT Id FROM Account")) == [{"Id": "live"}]


def test_bulk_query_creates_job_polls_and_returns_csv_rows(mod, http, monkeypatch):
    calls, routes = http
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    states = iter(["UploadComplete", "InProgress", "JobComplete"])
    pages = iter([
        Resp(text='"Id","Name"\n"1","A"\n', headers={"Sforce-Locator": "L2"}),
        Resp(text='"Id","Name"\n"2","B"\n', headers={"Sforce-Locator": "null"}),
    ])
    routes[("POST", "/jobs/query")] = lambda u, kw: Resp(body={"id": "750J"})
    routes[("GET", "/jobs/query/750J/results")] = lambda u, kw: next(pages)
    routes[("GET", "/jobs/query/750J")] = lambda u, kw: Resp(body={"state": next(states)})
    rows = _res(mod).bulk_query("SELECT Id, Name FROM Account", include_deleted=True)
    assert rows == [{"Id": "1", "Name": "A"}, {"Id": "2", "Name": "B"}]
    create = next(c for c in calls if c[0] == "POST" and "/jobs/query" in c[1])
    assert create[2]["json"]["operation"] == "queryAll"
    result_calls = [c for c in calls if c[1].endswith("/results")]
    assert result_calls[1][2]["params"] == {"locator": "L2"}


def test_bulk_query_failed_job_raises(mod, http, monkeypatch):
    calls, routes = http
    routes[("POST", "/jobs/query")] = lambda u, kw: Resp(body={"id": "J"})
    routes[("GET", "/jobs/query/J")] = lambda u, kw: Resp(body={"state": "Failed", "errorMessage": "bad soql"})
    with pytest.raises(RuntimeError, match="bad soql"):
        _res(mod).bulk_query("SELECT x")


def test_bulk_insert_creates_insert_job_without_external_id(mod, http, monkeypatch):
    calls, routes = http
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    routes[("POST", "/jobs/ingest")] = lambda u, kw: Resp(body={"id": "J1", "contentUrl": "services/data/v58.0/jobs/ingest/J1/batches"})
    routes[("PUT", "/jobs/ingest/J1/batches")] = lambda u, kw: Resp(201)
    routes[("PATCH", "/jobs/ingest/J1")] = lambda u, kw: Resp(body={"state": "UploadComplete"})
    routes[("GET", "/jobs/ingest/J1")] = lambda u, kw: Resp(body={"state": "JobComplete", "numberRecordsProcessed": 2})
    out = _res(mod).bulk_insert("Account", [{"Name": "A"}, {"Name": None}])
    assert out["state"] == "JobComplete" and out["records_processed"] == 2
    spec = next(c for c in calls if c[0] == "POST" and "/jobs/ingest" in c[1])[2]["json"]
    assert spec["operation"] == "insert" and "externalIdFieldName" not in spec
    put = next(c for c in calls if c[0] == "PUT")
    assert put[2]["data"].decode() == "Name\nA\n#N/A\n"


SOAP_OK = """<?xml version="1.0" encoding="UTF-8"?>
<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/" xmlns="urn:partner.soap.sforce.com">
<soapenv:Body><loginResponse><result>
<serverUrl>https://acme.my.salesforce.com/services/Soap/u/58.0/00D</serverUrl>
<sessionId>00D!SESSION</sessionId></result></loginResponse></soapenv:Body></soapenv:Envelope>"""


def test_soap_login_posts_envelope_and_uses_session_id(mod, http):
    calls, routes = http
    routes[("POST", "/services/Soap/u/58.0")] = lambda u, kw: Resp(text=SOAP_OK)
    routes[("GET", "/sobjects/Account/describe")] = lambda u, kw: Resp(body={"name": "Account"})
    r = mod.SalesforceResource(username="u@x.com", auth_mode="soap", password="p&w", security_token="TOK")
    assert r.describe_sobject("Account") == {"name": "Account"}
    method, url, kw = calls[0]
    assert url == "https://login.salesforce.com/services/Soap/u/58.0"
    assert kw["headers"]["SOAPAction"] == "login"
    body = kw["data"].decode()
    assert "<urn:username>u@x.com</urn:username>" in body and "<urn:password>p&amp;wTOK</urn:password>" in body
    get = calls[1]
    assert get[1].startswith("https://acme.my.salesforce.com/services/data/v58.0/")
    assert get[2]["headers"]["Authorization"] == "Bearer 00D!SESSION"
    assert not any("oauth2/token" in c[1] for c in calls)


def test_component_soap_mode_needs_no_consumer_key(mod, monkeypatch):
    monkeypatch.setenv("SF_PW", "pw")
    comp = mod.SalesforceResourceComponent(username="u@x.com", auth_mode="soap", password_env_var="SF_PW")
    res = comp.build_defs(None).resources["salesforce"]
    assert res.auth_mode == "soap" and res.password == "pw" and res.consumer_key == ""
    with pytest.raises(ValueError, match="consumer_key_env_var"):
        mod.SalesforceResourceComponent(username="u", password_env_var="SF_PW",
                                        consumer_secret_env_var="X").build_defs(None)


@pytest.mark.parametrize("raw, want", [("43.0", "43.0"), (43.0, "43.0"), (43, "43.0"), (58.5, "58.5"), ("v59.0", "59.0")])
def test_api_version_accepts_the_number_dagster_yaml_rendering_produces(mod, raw, want):
    comp = mod.SalesforceResourceComponent(username="u", api_version=raw)
    assert comp.api_version == want



def test_client_credentials_posts_grant_and_uses_returned_instance_url(mod, http):
    calls, routes = http
    routes[("GET", "/sobjects/Account/describe")] = lambda u, kw: Resp(body={"name": "Account"})
    r = mod.SalesforceResource(auth_mode="client_credentials", consumer_key="ck", consumer_secret="cs",
                               domain="acme.my")
    assert r.describe_sobject("Account") == {"name": "Account"}
    method, url, kw = calls[0]
    assert (method, url) == ("POST", "https://acme.my.salesforce.com/services/oauth2/token")
    assert kw["data"] == {"grant_type": "client_credentials", "client_id": "ck", "client_secret": "cs"}
    get = calls[1]
    assert get[1].startswith("https://acme.my.salesforce.com/services/data/v58.0/")
    assert get[2]["headers"]["Authorization"] == "Bearer tok"


def test_client_credentials_requires_key_and_secret(mod, http):
    r = mod.SalesforceResource(auth_mode="client_credentials", consumer_key="ck")
    with pytest.raises(RuntimeError, match="consumer_secret"):
        r.describe_sobject("Account")


def test_component_client_credentials_reads_env_vars_and_needs_no_username(mod, monkeypatch):
    monkeypatch.setenv("SF_CK", "key")
    monkeypatch.setenv("SF_CS", "secret")
    comp = mod.SalesforceResourceComponent(auth_mode="client_credentials", consumer_key_env_var="SF_CK",
                                           consumer_secret_env_var="SF_CS", domain="acme.my")
    res = comp.build_defs(None).resources["salesforce"]
    assert (res.auth_mode, res.consumer_key, res.consumer_secret, res.domain, res.username) == (
        "client_credentials", "key", "secret", "acme.my", "")
    with pytest.raises(ValueError, match="consumer_secret_env_var"):
        mod.SalesforceResourceComponent(auth_mode="client_credentials",
                                        consumer_key_env_var="SF_CK").build_defs(None)
    with pytest.raises(ValueError, match="consumer_key_env_var"):
        mod.SalesforceResourceComponent(auth_mode="client_credentials",
                                        consumer_secret_env_var="SF_CS").build_defs(None)


def test_component_password_mode_still_requires_username(mod, monkeypatch):
    with pytest.raises(ValueError, match="requires username"):
        mod.SalesforceResourceComponent(password_env_var="P", consumer_key_env_var="K",
                                        consumer_secret_env_var="S").build_defs(None)

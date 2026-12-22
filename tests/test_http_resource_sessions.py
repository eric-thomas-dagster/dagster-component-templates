"""Session reuse + teardown for the requests-based resources.

Each resource's own helper methods share ONE cached `requests.Session` per resource
instance (built lazily by its public `get_client()` / `get_session()`), and
`teardown_after_execution` closes it at the end of a Dagster run -- also when the asset
fails. `get_client()` / `get_session()` still return a NEW session on every call.

`requests.Session` is replaced by a fake that records requests and `close()`; no
network is touched. Each component.py is loaded by path, as the resources' own tests do.
"""
import importlib.util
import pathlib

import dagster as dg
import pytest
import requests
from requests.structures import CaseInsensitiveDict

RESOURCES_DIR = pathlib.Path(__file__).resolve().parent.parent / "resources"


class FakeResponse:
    def __init__(self, json_data=None, headers=None, status_code=200):
        self.status_code = status_code
        self._json = {} if json_data is None else json_data
        self.headers = headers or {}
        self.text = "{}"
        self.content = b"{}"

    def json(self):
        return self._json

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    instances: list = []
    responses: list = []  # optional queue of FakeResponse, consumed in order
    fail_close = False

    def __init__(self):
        self.headers = CaseInsensitiveDict({"User-Agent": "fake"})
        self.auth = None
        self.verify = True
        self.params = {}
        self.cert = None
        self.closed = False
        self.calls = []  # (method, url, kwargs, session headers at call time)
        FakeSession.instances.append(self)

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs, dict(self.headers)))
        if FakeSession.responses:
            return FakeSession.responses.pop(0)
        return FakeResponse()

    def get(self, url, **kw):
        return self.request("GET", url, **kw)

    def post(self, url, **kw):
        return self.request("POST", url, **kw)

    def put(self, url, **kw):
        return self.request("PUT", url, **kw)

    def patch(self, url, **kw):
        return self.request("PATCH", url, **kw)

    def delete(self, url, **kw):
        return self.request("DELETE", url, **kw)

    def close(self):
        if FakeSession.fail_close:
            raise RuntimeError("close boom")
        self.closed = True


@pytest.fixture(autouse=True)
def fake_session(monkeypatch):
    FakeSession.instances = []
    FakeSession.responses = []
    FakeSession.fail_close = False
    monkeypatch.setattr(requests, "Session", FakeSession)
    for var in ("LEVER_KEY", "PIPEDRIVE_TOKEN", "WORKABLE_TOKEN", "DEFAULT_KEY", "FD_KEY", "FS_KEY"):
        monkeypatch.setenv(var, "secret")
    return FakeSession


_MODULES: dict = {}


def load(folder):
    if folder not in _MODULES:
        path = RESOURCES_DIR / folder / "component.py"
        spec = importlib.util.spec_from_file_location(f"_sessions_test_{folder}", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        _MODULES[folder] = mod
    return _MODULES[folder]


# name -> (folder, class, constructor kwargs, helper call, oauth?, factory name)
CASES = {
    "jira": ("jira_resource", "JiraResource", dict(email="a@b.c", api_token="t", base_url="https://x.atlassian.net"), lambda r: r.get_issue("K-1"), False, "get_client"),
    "jira_service_management": ("jira_service_management_resource", "JiraServiceManagementResource", dict(email="a@b.c", api_token="t", site_domain="x"), lambda r: r.add_request_comment("K-1", "hi"), False, "get_client"),
    "launchdarkly": ("launchdarkly_resource", "LaunchDarklyResource", dict(api_token="t"), lambda r: r.add_segment_targets("p", "e", "s", add_keys=["u1"]), False, "get_client"),
    "lever": ("lever_resource", "LeverResource", dict(api_key_env_var="LEVER_KEY", perform_as="u1"), lambda r: r.search_opportunities_by_email("a@b.c"), False, "get_client"),
    "mailchimp": ("mailchimp_resource", "MailchimpResource", dict(api_key="abc-us1"), lambda r: r.upsert_member("l1", "a@b.c"), False, "get_client"),
    "pagerduty": ("pagerduty_resource", "PagerDutyResource", dict(api_token="t", from_email="ops@b.c"), lambda r: r.get_incident("P1"), False, "get_client"),
    "pipedrive": ("pipedrive_resource", "PipedriveResource", dict(api_token_env_var="PIPEDRIVE_TOKEN"), lambda r: r.upsert_person("email", "a@b.c", {"name": "A"}), False, "get_client"),
    "stripe": ("stripe_resource", "StripeResource", dict(api_key="sk_test_x"), lambda r: r.get_customer("cus_1"), False, "get_client"),
    "workable": ("workable_resource", "WorkableResource", dict(api_token_env_var="WORKABLE_TOKEN", subdomain="acme"), lambda r: r.find_candidate_by_email("a@b.c"), False, "get_client"),
    "airtable": ("airtable_resource", "AirtableResource", dict(api_key="pat_x"), lambda r: r.get_record("app1", "t", "rec1"), False, "get_client"),
    "confluence": ("confluence_resource", "ConfluenceResource", dict(site_domain="x", email="a@b.c", api_token="t"), lambda r: r.get_page("1"), False, "get_client"),
    "default": ("default_resource", "DefaultResource", dict(api_key_env_var="DEFAULT_KEY"), lambda r: r.list_triggers(), False, "get_client"),
    "github": ("github_resource", "GitHubResource", dict(token="ghp_x"), lambda r: r.get_repo("o/r"), False, "get_client"),
    "greenhouse": ("greenhouse_resource", "GreenhouseResource", dict(api_key="k", on_behalf_of_user_id="1"), lambda r: r.update_candidate("c1", tags=["a"]), False, "get_client"),
    "heap": ("heap_resource", "HeapResource", dict(app_id="1"), lambda r: r.add_user_properties("u1", {"plan": "pro"}), False, "get_client"),
    "okta": ("okta_resource", "OktaResource", dict(org_url="https://x.okta.com", client_id_env_var="OKTA_ID", client_secret_env_var="OKTA_SECRET"), lambda r: r.find_user("u1"), True, "get_client"),
    "ramp": ("ramp_resource", "RampResource", dict(client_id_env_var="RAMP_ID", client_secret_env_var="RAMP_SECRET"), lambda r: r.update_physical_card("card1", display_name="x"), True, "get_client"),
    "auth0": ("auth0_resource", "Auth0Resource", dict(tenant_domain="x.auth0.com", client_id_env_var="A0_ID", client_secret_env_var="A0_SECRET"), lambda r: r.find_user_by_email("a@b.c"), True, "get_client"),
    "help_scout": ("help_scout_resource", "HelpScoutResource", dict(client_id_env_var="HS_ID", client_secret_env_var="HS_SECRET"), lambda r: r.update_tags(1, ["a"]), True, "get_client"),
    "freshdesk": ("freshdesk_resource", "FreshdeskResource", dict(domain="x.freshdesk.com", api_key_env_var="FD_KEY"), lambda r: r.upsert_contact("ext1", {"name": "A"}), False, "get_session"),
    "freshservice": ("freshservice_resource", "FreshserviceResource", dict(domain="x.freshservice.com", api_key_env_var="FS_KEY"), lambda r: r.create_ticket({"subject": "s"}), False, "get_session"),
    "http": ("http_resource", "HTTPResource", dict(base_url="https://api.example.com", auth_type="bearer", auth_token="t"), lambda r: r.request("GET", "/ping"), False, "get_session"),
}


def make(name, monkeypatch, token_box=None):
    folder, cls_name, kwargs, call, oauth, factory = CASES[name]
    cls = getattr(load(folder), cls_name)
    if oauth:
        box = token_box if token_box is not None else ["tok-1"]
        monkeypatch.setattr(cls, "_get_access_token", lambda self: box[0])
    return cls(**kwargs), call, factory


@pytest.mark.parametrize("name", sorted(CASES))
def test_helpers_reuse_one_session(name, monkeypatch, fake_session):
    res, call, factory = make(name, monkeypatch)
    call(res)
    call(res)
    assert len(fake_session.instances) == 1
    session = fake_session.instances[0]
    assert len(session.calls) >= 2
    assert not session.closed
    # The public factory still hands out a NEW session the caller owns.
    other = getattr(res, factory)()
    assert other is not session
    assert len(fake_session.instances) == 2


@pytest.mark.parametrize("name", sorted(CASES))
@pytest.mark.parametrize("fail", [False, True], ids=["ok", "failing_asset"])
def test_teardown_closes_session(name, fail, monkeypatch, fake_session):
    res, call, _ = make(name, monkeypatch)

    @dg.asset(required_resource_keys={"svc"})
    def probe(context):
        call(context.resources.svc)
        call(context.resources.svc)
        if fail:
            raise RuntimeError("asset failed")

    result = dg.materialize([probe], resources={"svc": res}, raise_on_error=False)
    assert result.success is (not fail)
    assert len(fake_session.instances) == 1
    assert fake_session.instances[0].closed


@pytest.mark.parametrize("name", sorted(CASES))
def test_teardown_without_session_is_noop(name, monkeypatch, fake_session):
    res, _, _ = make(name, monkeypatch)

    @dg.asset(required_resource_keys={"svc"})
    def probe(context):
        context.resources.svc  # noqa: B018 -- resource initialised, no helper called

    assert dg.materialize([probe], resources={"svc": res}).success
    assert fake_session.instances == []
    # Called directly (outside a run) it is a no-op as well.
    res.teardown_after_execution(dg.build_init_resource_context())


@pytest.mark.parametrize("name", sorted(CASES))
def test_close_error_is_logged_not_raised(name, monkeypatch, fake_session):
    res, call, _ = make(name, monkeypatch)
    fake_session.fail_close = True

    @dg.asset(required_resource_keys={"svc"})
    def probe(context):
        call(context.resources.svc)

    assert dg.materialize([probe], resources={"svc": res}).success


@pytest.mark.parametrize("name", sorted(n for n, c in CASES.items() if c[4]))
def test_refreshed_oauth_token_is_applied_to_cached_session(name, monkeypatch, fake_session):
    box = ["tok-1"]
    res, call, _ = make(name, monkeypatch, token_box=box)
    call(res)
    box[0] = "tok-2"  # token refreshed between calls
    call(res)
    session = fake_session.instances[0]
    assert len(fake_session.instances) == 1
    assert session.calls[0][3]["Authorization"] == "Bearer tok-1"
    assert session.calls[-1][3]["Authorization"] == "Bearer tok-2"


def test_http_refreshed_oauth2_token_is_applied(monkeypatch, fake_session):
    mod = load("http_resource")
    tokens = iter(["tok-1", "tok-2"])
    monkeypatch.setattr(mod, "_get_oauth2_access_token", lambda **kw: next(tokens))
    res = mod.HTTPResource(base_url="https://api.example.com", auth_type="oauth2_client_credentials", oauth2_token_url="https://t")
    res.get("/a")
    res.get("/b")
    session = fake_session.instances[0]
    assert len(fake_session.instances) == 1
    assert session.calls[0][3]["Authorization"] == "Bearer tok-1"
    assert session.calls[1][3]["Authorization"] == "Bearer tok-2"


def test_http_per_call_headers_do_not_stick_to_shared_session(fake_session):
    mod = load("http_resource")
    res = mod.HTTPResource(base_url="https://api.example.com")
    res.request("GET", "/a", headers={"X-Once": "1"})
    assert res.poke("GET", "/b") is True
    session = fake_session.instances[0]
    assert session.calls[0][2]["headers"]["X-Once"] == "1"
    assert "X-Once" not in session.calls[1][2]["headers"]
    assert "X-Once" not in session.headers


def test_launchdarkly_semantic_patch_header_is_per_request(monkeypatch, fake_session):
    res, call, _ = make("launchdarkly", monkeypatch)
    call(res)
    session = fake_session.instances[0]
    assert "semanticpatch" in session.calls[0][2]["headers"]["Content-Type"]
    assert session.headers["Content-Type"] == "application/json"


def test_pagerduty_from_header_is_per_request(monkeypatch, fake_session):
    res, _, _ = make("pagerduty", monkeypatch)
    res.add_incident_note("P1", "note")
    res.get_incident("P1")
    session = fake_session.instances[0]
    assert session.calls[0][2]["headers"] == {"From": "ops@b.c"}
    assert "From" not in session.headers
    assert "headers" not in session.calls[1][2]


def test_github_pagination_uses_cached_session(monkeypatch, fake_session):
    res, _, _ = make("github", monkeypatch)
    fake_session.responses = [
        FakeResponse([{"n": 1}], headers={"Link": '<https://api.github.com/p2>; rel="next"'}),
        FakeResponse([{"n": 2}]),
    ]
    assert [i["n"] for i in res._iter_paginated("/repos/o/r/issues")] == [1, 2]
    assert len(fake_session.instances) == 1
    assert len(fake_session.instances[0].calls) == 2


def test_airtable_pagination_uses_cached_session(monkeypatch, fake_session):
    res, _, _ = make("airtable", monkeypatch)
    fake_session.responses = [
        FakeResponse({"records": [{"id": "r1"}], "offset": "o2"}),
        FakeResponse({"records": [{"id": "r2"}]}),
    ]
    assert [r["id"] for r in res.iter_records("app1", "t")] == ["r1", "r2"]
    assert len(fake_session.instances) == 1


def test_http_paginate_uses_cached_session(fake_session):
    mod = load("http_resource")
    res = mod.HTTPResource(base_url="https://api.example.com")
    fake_session.responses = [
        FakeResponse({"items": [1], "next": "https://api.example.com/p2"}),
        FakeResponse({"items": [2]}),
    ]
    assert list(res.paginate("GET", "/p1", next_url_field="next", items_field="items")) == [1, 2]
    assert len(fake_session.instances) == 1


def test_help_scout_real_token_fetch_feeds_cached_session(monkeypatch, fake_session):
    # Unpatched _get_access_token: it used to read the class-level ModelPrivateAttr
    # (no .get()) and raise AttributeError on every helper call.
    monkeypatch.setenv("HS_ID", "id")
    monkeypatch.setenv("HS_SECRET", "secret")
    posts = []
    monkeypatch.setattr(requests, "post", lambda *a, **k: posts.append(k) or FakeResponse({"access_token": "hs-tok", "expires_in": 3600}))
    folder, cls_name, kwargs, call, _, _ = CASES["help_scout"]
    res = getattr(load(folder), cls_name)(**kwargs)
    call(res)
    call(res)
    assert len(posts) == 1  # token cached
    assert fake_session.instances[0].calls[-1][3]["Authorization"] == "Bearer hs-tok"

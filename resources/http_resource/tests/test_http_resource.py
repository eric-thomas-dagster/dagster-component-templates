"""Real, committed tests for HTTPResource.request() -- the reusable operator logic
extracted from the (now-removed) http_step_asset. Mocks only requests.Session.request /
the one external OAuth2 token-fetch call, matching this repo's "mock only the external
call" convention.
"""
import dagster as dg
import pytest

from .conftest import FakeResponse, run_request


def test_basic_get_success(mod, monkeypatch):
    def fake_request(self, method, url, **kwargs):
        assert method == "GET"
        assert url == "https://api.example.com/v1/ping"
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com/v1")
    result, success = run_request(mod, component)
    assert success and result.success and result.status_code == 200


def test_auth_header_value_env_var_sets_header(mod, monkeypatch):
    monkeypatch.setenv("MY_AUTH_HEADER", "Bearer raw-header-token")
    seen = []

    def fake_request(self, method, url, **kwargs):
        seen.append(dict(self.headers))
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com", auth_header_env_var="MY_AUTH_HEADER")
    _, success = run_request(mod, component)
    assert success
    assert seen[0]["Authorization"] == "Bearer raw-header-token"


def test_auth_type_basic_sets_session_auth(mod, monkeypatch):
    monkeypatch.setenv("U", "alice")
    monkeypatch.setenv("P", "s3cr3t")
    seen_auth = []

    def fake_request(self, method, url, **kwargs):
        seen_auth.append(self.auth)
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(
        base_url="https://api.example.com", auth_type="basic",
        auth_username_env_var="U", auth_password_env_var="P",
    )
    _, success = run_request(mod, component)
    assert success
    assert seen_auth[0] == ("alice", "s3cr3t")


def test_auth_type_basic_requires_both_env_vars(mod):
    component = mod.HTTPResourceComponent(base_url="https://api.example.com", auth_type="basic", auth_username_env_var="U")
    with pytest.raises(ValueError, match="auth_type='basic'"):
        component.build_defs(context=None)


def test_auth_type_bearer_sets_authorization_header(mod, monkeypatch):
    monkeypatch.setenv("TOK", "s3cr3t-tok")
    seen = []

    def fake_request(self, method, url, **kwargs):
        seen.append(dict(self.headers))
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com", auth_type="bearer", auth_token_env_var="TOK")
    _, success = run_request(mod, component)
    assert success
    assert seen[0]["Authorization"] == "Bearer s3cr3t-tok"


def test_header_and_body_mutually_exclusive_auth_config(mod):
    component = mod.HTTPResourceComponent(base_url="https://api.example.com", auth_header_env_var="X", auth_type="bearer", auth_token_env_var="TOK")
    with pytest.raises(ValueError, match="not both"):
        component.build_defs(context=None)


def test_oauth2_client_credentials_fetches_and_caches_token(mod, monkeypatch):
    token_calls = []

    def fake_token_fetch(token_url, client_id, client_secret, scope, audience):
        token_calls.append((token_url, client_id, client_secret))
        return {"access_token": "tok-123", "expires_in": 3600}

    monkeypatch.setattr(mod, "_fetch_oauth2_client_credentials_token", fake_token_fetch)
    monkeypatch.setattr(mod, "_OAUTH2_TOKEN_CACHE", {})

    seen_headers = []

    def fake_request(self, method, url, **kwargs):
        seen_headers.append(dict(self.headers))
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    monkeypatch.setenv("OAUTH_CID", "client-id")
    monkeypatch.setenv("OAUTH_SECRET", "client-secret")
    component = mod.HTTPResourceComponent(
        base_url="https://api.example.com", auth_type="oauth2_client_credentials",
        oauth2_token_url="https://auth.example.com/oauth/token",
        oauth2_client_id_env_var="OAUTH_CID", oauth2_client_secret_env_var="OAUTH_SECRET",
    )
    _, success = run_request(mod, component)
    assert success
    assert seen_headers[0]["Authorization"] == "Bearer tok-123"
    assert len(token_calls) == 1

    # Second materialization within the same process reuses the cached token.
    _, success2 = run_request(mod, component)
    assert success2
    assert len(token_calls) == 1


def test_oauth2_requires_all_three_fields(mod):
    component = mod.HTTPResourceComponent(base_url="https://api.example.com", auth_type="oauth2_client_credentials")
    with pytest.raises(ValueError, match="oauth2_client_credentials"):
        component.build_defs(context=None)


def test_oauth2_refresh_token_fetches_and_caches_token(mod, monkeypatch):
    token_calls = []

    def fake_refresh_fetch(token_url, client_id, client_secret, refresh_token):
        token_calls.append((token_url, client_id, client_secret, refresh_token))
        return {"access_token": "refreshed-tok", "expires_in": 3600}

    monkeypatch.setattr(mod, "_fetch_oauth2_refresh_token", fake_refresh_fetch)
    monkeypatch.setattr(mod, "_OAUTH2_TOKEN_CACHE", {})

    seen_headers = []

    def fake_request(self, method, url, **kwargs):
        seen_headers.append(dict(self.headers))
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    monkeypatch.setenv("RT_CID", "client-id")
    monkeypatch.setenv("RT_SECRET", "client-secret")
    monkeypatch.setenv("RT_REFRESH", "refresh-token-value")
    component = mod.HTTPResourceComponent(
        base_url="https://api.example.com", auth_type="oauth2_refresh_token",
        oauth2_token_url="https://auth.example.com/oauth/token",
        oauth2_client_id_env_var="RT_CID", oauth2_client_secret_env_var="RT_SECRET",
        oauth2_refresh_token_env_var="RT_REFRESH",
    )
    _, success = run_request(mod, component)
    assert success
    assert seen_headers[0]["Authorization"] == "Bearer refreshed-tok"
    assert token_calls == [("https://auth.example.com/oauth/token", "client-id", "client-secret", "refresh-token-value")]

    # Cached on a second call within the same process.
    _, success2 = run_request(mod, component)
    assert success2
    assert len(token_calls) == 1


def test_oauth2_refresh_token_requires_all_four_fields(mod):
    component = mod.HTTPResourceComponent(
        base_url="https://api.example.com", auth_type="oauth2_refresh_token",
        oauth2_token_url="https://auth.example.com/oauth/token",
    )
    with pytest.raises(ValueError, match="oauth2_refresh_token"):
        component.build_defs(context=None)


def test_fetch_oauth2_refresh_token_posts_the_real_rfc6749_grant_shape(mod, monkeypatch):
    """Verifies the real request shape _fetch_oauth2_refresh_token itself builds (not the
    fake-fetch seam the other tests mock out)."""
    posted = {}

    class _FakeResp:
        def raise_for_status(self):
            pass

        def json(self):
            return {"access_token": "tok", "expires_in": 3600}

    def fake_post(url, data=None, timeout=None):
        posted["url"] = url
        posted["data"] = data
        return _FakeResp()

    import requests
    monkeypatch.setattr(requests, "post", fake_post)

    token = mod._fetch_oauth2_refresh_token(
        token_url="https://auth.example.com/token", client_id="cid", client_secret="secret",
        refresh_token="rt-value",
    )
    assert token == {"access_token": "tok", "expires_in": 3600}
    assert posted["url"] == "https://auth.example.com/token"
    assert posted["data"] == {
        "grant_type": "refresh_token", "refresh_token": "rt-value",
        "client_id": "cid", "client_secret": "secret",
    }


# --- paginate() ---------------------------------------------------------------------------

def test_paginate_follows_next_url_field_across_pages(mod, monkeypatch):
    pages = [
        {"items": [1, 2], "paging": {"nextUrl": "https://api.example.com/items?page=2"}},
        {"items": [3, 4], "paging": {"nextUrl": None}},
    ]
    calls = []

    def fake_request(self, method, url, **kwargs):
        calls.append(url)
        return FakeResponse(status_code=200, json_data=pages[len(calls) - 1])

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com")
    defs = component.build_defs(context=None)
    resource = defs.resources["http_resource"]

    results = resource.paginate(
        "GET", "/items", items_field="items", next_url_field="paging.nextUrl", max_pages=10,
    )
    assert results == [1, 2, 3, 4]
    assert calls == ["https://api.example.com/items", "https://api.example.com/items?page=2"]


def test_paginate_stops_on_has_next_field_false_even_with_a_next_url_present(mod, monkeypatch):
    """has_next_field is an additional stop condition checked alongside next_url_field -- a
    page can carry a nextUrl and still signal hasNext=false (e.g. a stale/cached link), and
    pagination must stop there rather than following the dangling URL."""
    pages = [
        {"items": [1], "hasNext": True, "nextUrl": "https://api.example.com/items?page=2"},
        {"items": [2], "hasNext": False, "nextUrl": "https://api.example.com/items?page=3"},
    ]
    calls = []

    def fake_request(self, method, url, **kwargs):
        calls.append(url)
        return FakeResponse(status_code=200, json_data=pages[len(calls) - 1])

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com")
    defs = component.build_defs(context=None)
    resource = defs.resources["http_resource"]

    results = resource.paginate(
        "GET", "/items", items_field="items", has_next_field="hasNext", next_url_field="nextUrl", max_pages=10,
    )
    assert results == [1, 2]
    assert len(calls) == 2


def test_paginate_respects_max_pages_safety_cap(mod, monkeypatch):
    def fake_request(self, method, url, **kwargs):
        return FakeResponse(status_code=200, json_data={"items": [1], "paging": {"nextUrl": "https://api.example.com/items?page=next"}})

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com")
    defs = component.build_defs(context=None)
    resource = defs.resources["http_resource"]

    results = resource.paginate(
        "GET", "/items", items_field="items", next_url_field="paging.nextUrl", max_pages=3,
    )
    assert results == [1, 1, 1]


def test_retries_on_retryable_status_then_succeeds(mod, monkeypatch):
    attempts = []

    def fake_request(self, method, url, **kwargs):
        attempts.append(1)
        if len(attempts) < 3:
            return FakeResponse(status_code=503)
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    monkeypatch.setattr("time.sleep", lambda s: None)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com", retries=3)
    result, success = run_request(mod, component)
    assert success and result.status_code == 200
    assert len(attempts) == 3


def test_retry_exhausted_raises_failure(mod, monkeypatch):
    def fake_request(self, method, url, **kwargs):
        return FakeResponse(status_code=503)

    monkeypatch.setattr("requests.Session.request", fake_request)
    monkeypatch.setattr("time.sleep", lambda s: None)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com", retries=2)
    with pytest.raises(Exception, match="503"):
        run_request(mod, component)


def test_connection_error_retries_then_raises(mod, monkeypatch):
    import requests as real_requests

    def fake_request(self, method, url, **kwargs):
        raise real_requests.exceptions.ConnectionError("boom")

    monkeypatch.setattr("requests.Session.request", fake_request)
    monkeypatch.setattr("time.sleep", lambda s: None)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com", retries=1)
    with pytest.raises(Exception, match="failed after 2 attempt"):
        run_request(mod, component)


def test_custom_headers_merged_into_request(mod, monkeypatch):
    seen = []

    def fake_request(self, method, url, **kwargs):
        seen.append(kwargs["headers"])
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com")
    result, success = run_request(mod, component, call_kwargs={"method": "GET", "path": "/ping", "headers": {"X-Custom": "yes"}})
    assert success
    assert seen[0]["X-Custom"] == "yes"


def test_response_json_path_success_check(mod, monkeypatch):
    def fake_request(self, method, url, **kwargs):
        return FakeResponse(status_code=200, json_data={"data": {"status": "ok"}})

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com")
    result, success = run_request(mod, component, call_kwargs={
        "method": "GET", "path": "/check",
        "response_json_path": "data.status", "response_json_success_value": "ok",
    })
    assert success and result.response_value == "ok"


def test_response_json_path_mismatch_raises(mod, monkeypatch):
    def fake_request(self, method, url, **kwargs):
        return FakeResponse(status_code=200, json_data={"data": {"status": "failed"}})

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com")
    with pytest.raises(Exception, match="response_value"):
        run_request(mod, component, call_kwargs={
            "method": "GET", "path": "/check",
            "response_json_path": "data.status", "response_json_success_value": "ok",
        })


def test_success_status_codes_custom_list(mod, monkeypatch):
    def fake_request(self, method, url, **kwargs):
        return FakeResponse(status_code=201)

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com")
    result, success = run_request(mod, component, call_kwargs={"method": "POST", "path": "/x", "success_status_codes": [201]})
    assert success and result.status_code == 201


def test_raise_on_failure_false_returns_result_instead_of_raising(mod, monkeypatch):
    def fake_request(self, method, url, **kwargs):
        return FakeResponse(status_code=500)

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com")
    result, success = run_request(mod, component, call_kwargs={"method": "GET", "path": "/x", "raise_on_failure": False})
    assert success  # the probe asset itself succeeds
    assert result.success is False
    assert result.status_code == 500


def test_params_passed_through_as_query_string(mod, monkeypatch):
    seen_params = []

    def fake_request(self, method, url, **kwargs):
        seen_params.append(kwargs.get("params"))
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com")
    result, success = run_request(mod, component, call_kwargs={
        "method": "GET", "path": "/search", "params": {"since": "2026-01-01", "limit": 50},
    })
    assert success and result.success
    assert seen_params[0] == {"since": "2026-01-01", "limit": 50}


def test_optional_auth_header_env_var_unset_does_not_crash_the_run(mod, monkeypatch):
    """auth_header_env_var is genuinely optional: an unset name must not blow up the whole
    run via DagsterInvalidConfigError -- it should just proceed with no Authorization
    header, same as if auth_header_env_var had never been set."""
    monkeypatch.delenv("DEFINITELY_UNSET_HEADER_VAR_XYZ", raising=False)
    seen_headers = []

    def fake_request(self, method, url, **kwargs):
        seen_headers.append(dict(self.headers))
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com", auth_header_env_var="DEFINITELY_UNSET_HEADER_VAR_XYZ")
    result, success = run_request(mod, component)
    assert success and result.success
    assert "Authorization" not in seen_headers[0]


def test_required_bearer_token_env_var_unset_still_fails_clearly(mod, monkeypatch):
    """A credential that IS required for the selected auth_type must still fail clearly
    when its env var is unset -- only the genuinely-optional auth_header_env_var gets the
    graceful-degradation treatment."""
    monkeypatch.delenv("DEFINITELY_UNSET_TOKEN_VAR_XYZ", raising=False)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com", auth_type="bearer", auth_token_env_var="DEFINITELY_UNSET_TOKEN_VAR_XYZ")
    defs = component.build_defs(context=None)
    resource = defs.resources[component.resource_key]

    @dg.asset
    def _probe(http_resource: mod.HTTPResource):
        http_resource.get_session()
        return dg.MaterializeResult()

    with pytest.raises(dg.DagsterInvalidConfigError):
        dg.materialize([_probe], resources={"http_resource": resource})


def test_poke_returns_true_on_default_2xx_success(mod, monkeypatch):
    def fake_request(self, method, url, **kwargs):
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    resource = mod.HTTPResource(base_url="https://api.example.com")
    assert resource.poke("GET", "/ready") is True


def test_poke_returns_false_on_non_matching_status(mod, monkeypatch):
    def fake_request(self, method, url, **kwargs):
        return FakeResponse(status_code=404)

    monkeypatch.setattr("requests.Session.request", fake_request)
    resource = mod.HTTPResource(base_url="https://api.example.com")
    assert resource.poke("GET", "/ready") is False


def test_poke_returns_false_on_connection_error_instead_of_raising(mod, monkeypatch):
    import requests

    def fake_request(self, method, url, **kwargs):
        raise requests.exceptions.ConnectionError("refused")

    monkeypatch.setattr("requests.Session.request", fake_request)
    resource = mod.HTTPResource(base_url="https://api.example.com")
    assert resource.poke("GET", "/ready") is False


def test_poke_uses_custom_response_check(mod, monkeypatch):
    def fake_request(self, method, url, **kwargs):
        return FakeResponse(status_code=200, json_data={"status": "pending"})

    monkeypatch.setattr("requests.Session.request", fake_request)
    resource = mod.HTTPResource(base_url="https://api.example.com")
    assert resource.poke("GET", "/job/1", response_check=lambda r: r.json()["status"] == "done") is False
    assert resource.poke("GET", "/job/1", response_check=lambda r: r.json()["status"] == "pending") is True


def test_poke_passes_params(mod, monkeypatch):
    seen_params = []

    def fake_request(self, method, url, **kwargs):
        seen_params.append(kwargs.get("params"))
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    resource = mod.HTTPResource(base_url="https://api.example.com")
    resource.poke("GET", "/ready", params={"check": "1"})
    assert seen_params[0] == {"check": "1"}


def test_request_timeout_seconds_zero_is_not_replaced_by_default(mod, monkeypatch):
    seen_timeout = []

    def fake_request(self, method, url, **kwargs):
        seen_timeout.append(kwargs.get("timeout"))
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    component = mod.HTTPResourceComponent(base_url="https://api.example.com", timeout_seconds=30)
    run_request(mod, component, call_kwargs={"method": "GET", "path": "/ping", "timeout_seconds": 0})
    assert seen_timeout[0] == 0


def test_poke_timeout_seconds_zero_is_not_replaced_by_default(mod, monkeypatch):
    seen_timeout = []

    def fake_request(self, method, url, **kwargs):
        seen_timeout.append(kwargs.get("timeout"))
        return FakeResponse(status_code=200)

    monkeypatch.setattr("requests.Session.request", fake_request)
    resource = mod.HTTPResource(base_url="https://api.example.com", timeout_seconds=30)
    resource.poke("GET", "/ready", timeout_seconds=0)
    assert seen_timeout[0] == 0


def test_connection_uri_env_var_derives_base_url_and_basic_auth(mod, monkeypatch):
    monkeypatch.setenv("TEST_HTTP_CONN_URI", "https://alice:s3cr%40t@api.example.com:8443/v2?x=1")
    component = mod.HTTPResourceComponent(connection_uri_env_var="TEST_HTTP_CONN_URI")
    defs = component.build_defs(context=None)
    resource = defs.resources["http_resource"]
    assert resource.base_url == "https://api.example.com:8443/v2"
    assert resource.auth_type == "basic"
    assert resource.auth_username == "alice"
    assert resource.auth_password == "s3cr@t"


def test_explicit_base_url_wins_over_connection_uri_env_var(mod, monkeypatch):
    monkeypatch.setenv("TEST_HTTP_CONN_URI2", "https://alice:pw@other-host.example.com")
    component = mod.HTTPResourceComponent(base_url="https://explicit.example.com", connection_uri_env_var="TEST_HTTP_CONN_URI2")
    defs = component.build_defs(context=None)
    resource = defs.resources["http_resource"]
    assert resource.base_url == "https://explicit.example.com"
    # Login from the URI is still used for auth since auth_type wasn't explicitly set.
    assert resource.auth_type == "basic"
    assert resource.auth_username == "alice"


def test_connection_uri_env_var_does_not_override_explicit_auth_type(mod, monkeypatch):
    monkeypatch.setenv("TEST_HTTP_CONN_URI3", "https://alice:pw@api.example.com")
    monkeypatch.setenv("TEST_HTTP_TOKEN", "tok123")
    component = mod.HTTPResourceComponent(
        connection_uri_env_var="TEST_HTTP_CONN_URI3", auth_type="bearer", auth_token_env_var="TEST_HTTP_TOKEN",
    )
    defs = component.build_defs(context=None)
    resource = defs.resources["http_resource"]
    assert resource.auth_type == "bearer"
    assert resource.auth_token.get_value() == "tok123"


def test_missing_base_url_and_connection_uri_no_longer_raises_at_build_defs_time(mod):
    """base_url is now genuinely optional -- a caller whose every request already passes an
    absolute URL has no use for it. build_defs() must not raise just because it's unset."""
    defs = mod.HTTPResourceComponent().build_defs(context=None)
    resource = defs.resources["http_resource"]
    assert resource.base_url is None


def test_relative_path_without_base_url_raises_clearly_at_request_time(mod):
    import pytest
    defs = mod.HTTPResourceComponent().build_defs(context=None)
    resource = defs.resources["http_resource"]
    with pytest.raises(ValueError, match="no base_url configured"):
        resource.get("some/relative/path")


def test_absolute_path_without_base_url_works(mod, monkeypatch):
    import requests

    calls = []

    class _FakeResp:
        status_code = 200

    def fake_get(self, url, **kw):
        calls.append(url)
        return _FakeResp()

    monkeypatch.setattr(requests.Session, "get", fake_get)
    defs = mod.HTTPResourceComponent().build_defs(context=None)
    resource = defs.resources["http_resource"]
    resource.get("https://example.com/absolute/path")
    assert calls == ["https://example.com/absolute/path"]

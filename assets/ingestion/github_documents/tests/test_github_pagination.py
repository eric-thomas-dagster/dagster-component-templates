"""Real-pagination test for GithubDocumentsComponent's 'issues'/'prs' fetch.

Mocks ONLY `requests.Session.send` and lets the real `requests` Link-header
parsing (`response.links`) drive `_github_fetch_issues`'s pagination loop end to
end, through a real dlt pipeline run against in-memory DuckDB -- per this repo's
"mock only the paid/external call" convention (mirrors gitlab_ingestion/tests/
test_gitlab_pagination.py, the sibling component's equivalent test).

GitHub's pagination (confirmed against docs.github.com/en/rest/using-the-rest-api/
using-pagination-in-the-rest-api, 2026-11): a standard RFC-5988 `Link` response
header with `rel="next"` giving the next page's full URL. This test serves two
pages (a Link header on the first response, none on the second) and asserts: (a)
exactly two HTTP requests were made, (b) the second request's URL is the exact
next-page URL the Link header specified, and (c) every row across both pages
lands in the materialized DataFrame.
"""
import importlib.util
import json
import pathlib
import sys

import dagster as dg
import pytest
import requests

_HERE = pathlib.Path(__file__).resolve().parent.parent
_COMPONENT_PY = _HERE / "component.py"
_spec = importlib.util.spec_from_file_location("github_documents_component_pagination", _COMPONENT_PY)
assert _spec is not None and _spec.loader is not None
_mod = importlib.util.module_from_spec(_spec)
# See test_github_documents.py for why this must happen before exec_module (dlt's
# @dlt.resource reflection needs sys.modules[fn.__module__] to resolve).
sys.modules[_spec.name] = _mod
_spec.loader.exec_module(_mod)

GithubDocumentsComponent = _mod.GithubDocumentsComponent


@pytest.fixture(autouse=True)
def _isolate_duckdb_pipeline_dir(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt_data"))
    monkeypatch.setenv("RUNTIME__DLTHUB_TELEMETRY", "false")


def _github_calls(calls):
    return [c for c in calls if "api.github.example" in c]


def _fake_send_two_pages(page_1_items, page_2_items, next_url):
    calls = []

    def _send(self, prepared_request, **kwargs):
        calls.append(prepared_request.url)
        resp = requests.Response()
        resp.status_code = 200
        resp.url = prepared_request.url
        resp.request = prepared_request
        if len(calls) == 1:
            resp.headers["Link"] = f'<{next_url}>; rel="next"'
            resp._content = json.dumps(page_1_items).encode()
        else:
            resp._content = json.dumps(page_2_items).encode()
        return resp

    return _send, calls


def test_issues_pagination_follows_link_header_across_two_pages(monkeypatch):
    page_1 = [{"id": 1, "title": "one", "body": "b1", "html_url": "u1", "updated_at": "2024-01-01T00:00:00Z"}]
    page_2 = [{"id": 2, "title": "two", "body": "b2", "html_url": "u2", "updated_at": "2024-01-02T00:00:00Z"}]
    next_url = "https://api.github.example/repos/acme/widgets/issues?per_page=1&page=2"
    fake_send, calls = _fake_send_two_pages(page_1, page_2, next_url)

    component = GithubDocumentsComponent(
        asset_name="pg_two_pages",
        owner="acme",
        repo="widgets",
        resources="issues",
        per_page=1,
        api_base_url="https://api.github.example",
    )
    asset_def = component.build_defs(context=None).assets[0]

    with monkeypatch.context() as m:
        m.setattr(requests.Session, "send", fake_send)
        result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})

    assert result.success
    github_calls = _github_calls(calls)
    assert len(github_calls) == 2  # exactly two HTTP requests -- one per page
    assert github_calls[1] == next_url  # the second request used GitHub's own next-page Link URL verbatim

    df = result.output_for_node(asset_def.op.name)
    assert sorted(df["doc_id"].tolist()) == ["1", "2"]  # rows from BOTH pages landed


def test_no_link_header_on_first_page_stops_after_one_request(monkeypatch):
    calls = []

    def _send(self, prepared_request, **kwargs):
        calls.append(prepared_request.url)
        resp = requests.Response()
        resp.status_code = 200
        resp.url = prepared_request.url
        resp.request = prepared_request
        resp._content = json.dumps([{"id": 1, "title": "t", "body": "b", "html_url": "u", "updated_at": "2024-01-01T00:00:00Z"}]).encode()
        return resp

    component = GithubDocumentsComponent(
        asset_name="pg_single_page",
        owner="acme",
        repo="widgets",
        resources="issues",
        api_base_url="https://api.github.example",
    )
    asset_def = component.build_defs(context=None).assets[0]

    with monkeypatch.context() as m:
        m.setattr(requests.Session, "send", _send)
        result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})

    assert result.success
    assert len(_github_calls(calls)) == 1
    df = result.output_for_node(asset_def.op.name)
    assert list(df["doc_id"]) == ["1"]


def test_bearer_auth_header_is_sent_on_every_request(monkeypatch):
    monkeypatch.setenv("GH_TOKEN", "ghp_secret_value")
    seen_headers = []

    def _send(self, prepared_request, **kwargs):
        seen_headers.append(dict(prepared_request.headers))
        resp = requests.Response()
        resp.status_code = 200
        resp.url = prepared_request.url
        resp.request = prepared_request
        resp._content = b"[]"
        return resp

    component = GithubDocumentsComponent(
        asset_name="pg_token_header",
        owner="acme",
        repo="widgets",
        resources="issues",
        access_token_env_var="GH_TOKEN",
        api_base_url="https://api.github.example",
    )
    asset_def = component.build_defs(context=None).assets[0]

    with monkeypatch.context() as m:
        m.setattr(requests.Session, "send", _send)
        result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()})

    assert result.success
    assert seen_headers[0]["Authorization"] == "Bearer ghp_secret_value"


def test_rate_limit_is_waited_out_and_progress_is_logged(monkeypatch):
    """A 403 rate limit is retried after Retry-After, and both the wait and the listing's progress reach the run log."""
    calls, sleeps = [], []
    pages = 12
    item = lambda i: {"id": i, "number": i, "title": f"t{i}", "body": "b", "html_url": f"u{i}",
                      "updated_at": "2024-01-01T00:00:00Z", **({"pull_request": {}} if i % 2 else {})}

    def _send(self, prepared_request, **kwargs):
        calls.append(prepared_request.url)
        resp = requests.Response()
        resp.url = prepared_request.url
        resp.request = prepared_request
        if len(calls) == 2:  # the second request hits the rate limit once
            resp.status_code = 403
            resp.headers["X-RateLimit-Remaining"] = "0"
            resp.headers["Retry-After"] = "7"
            resp._content = b'{"message": "API rate limit exceeded"}'
            return resp
        import re
        m_page = re.search(r"[?&]page=(\d+)", prepared_request.url)
        n = int(m_page.group(1)) if m_page else 1
        resp.status_code = 200
        resp.headers["X-RateLimit-Remaining"] = "4321"
        if n < pages:
            resp.headers["Link"] = f'<https://api.github.example/repos/acme/widgets/issues?per_page=1&page={n + 1}>; rel="next"'
        resp._content = json.dumps([item(n)]).encode()
        return resp

    component = GithubDocumentsComponent(asset_name="pg_progress", owner="acme", repo="widgets", resources="issues,prs",
                                         per_page=1, api_base_url="https://api.github.example")
    asset_def = component.build_defs(context=None).assets[0]
    instance = dg.DagsterInstance.ephemeral()
    with monkeypatch.context() as m:
        m.setattr(requests.Session, "send", _send)
        m.setattr("time.sleep", lambda s: sleeps.append(s))
        result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, instance=instance)
    assert result.success
    assert sleeps == [7.0]
    msgs = [e.user_message for e in instance.all_logs(result.run_id)]
    assert any("GitHub rate limited (403)" in x and "waiting 7s, retry 1/6" in x for x in msgs)
    assert any(x.startswith("GitHub issues/PRs: 10 page(s), 10 so far") and "(5 PRs)" in x and "4321 API calls left" in x
               for x in msgs)
    assert any(x.startswith("GitHub issues/PRs: done, 12 in 12 page(s)") for x in msgs)


def test_persistent_server_error_still_fails(monkeypatch):
    def _send(self, prepared_request, **kwargs):
        resp = requests.Response()
        resp.status_code = 502
        resp.url = prepared_request.url
        resp.request = prepared_request
        resp._content = b"bad gateway"
        return resp

    component = GithubDocumentsComponent(asset_name="pg_502", owner="acme", repo="widgets", resources="issues",
                                         api_base_url="https://api.github.example")
    asset_def = component.build_defs(context=None).assets[0]
    with monkeypatch.context() as m:
        m.setattr(requests.Session, "send", _send)
        m.setattr("time.sleep", lambda s: None)
        result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)
    assert not result.success

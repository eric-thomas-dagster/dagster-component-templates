"""JiraIssueSensorComponent against a faked `requests.get` (same response shape as Jira's
/rest/api/3/search/jql). Everything else runs for real through a real sensor invocation."""
import importlib.util
import pathlib
import sys
import types

import dagster as dg
import pytest


def _load():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("jira_issue_sensor_component", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Resp:
    def __init__(self, body):
        self._body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self._body


@pytest.fixture()
def calls(monkeypatch):
    seen = []
    issues = [
        {"key": "OPS-7", "fields": {"summary": "Orders ingest stuck", "updated": "2026-12-15T10:05:12.000+0000",
                                     "status": {"name": "Open"}, "priority": {"name": "High"}}},
        {"key": "OPS-8", "fields": {"summary": "x" * 300, "updated": "2026-12-15T10:07:40.000+0000",
                                     "status": {"name": "Open"}, "priority": None}},
    ]

    def fake_get(url, params=None, auth=None, timeout=None):
        seen.append({"url": url, "params": params})
        return _Resp({"issues": issues, "isLast": True})

    monkeypatch.setitem(sys.modules, "requests", types.SimpleNamespace(get=fake_get))
    monkeypatch.setenv("JIRA_API_TOKEN", "t")
    return seen


def _sensor(mod, **kw):
    attrs = dict(sensor_name="jira", asset_keys=["agent"], base_url="https://acme.atlassian.net/",
                 email="bot@acme.com", jql="project = OPS")
    attrs.update(kw)
    return mod.JiraIssueSensorComponent(**attrs).build_defs(None).sensors[0]


def test_uses_the_enhanced_search_endpoint_and_always_fetches_updated(calls):
    s = _sensor(_load(), fields=["status"])
    s(dg.build_sensor_context())
    [c] = calls
    assert c["url"] == "https://acme.atlassian.net/rest/api/3/search/jql"
    assert set(c["params"]["fields"].split(",")) == {"status", "updated", "summary"}
    assert c["params"]["jql"] == "(project = OPS) ORDER BY updated ASC"


def test_runs_are_tagged_with_the_issue(calls):
    out = _sensor(_load())(dg.build_sensor_context())
    r7, r8 = out.run_requests
    assert r7.tags["jira/issue_key"] == "OPS-7"
    assert r7.tags["jira/url"] == "https://acme.atlassian.net/browse/OPS-7"
    assert r7.tags["jira/summary"] == "Orders ingest stuck"
    assert r7.tags["jira/priority"] == "High" and r7.tags["priority"] == "High"
    assert r7.tags["status"] == "Open"
    assert r8.tags["jira/priority"] == ""
    assert len(r8.tags["jira/summary"]) == 200
    assert r7.run_key == "OPS-7:2026-12-15T10:05:12.000+0000"


def test_cursor_is_the_latest_minute_and_is_reused_inclusively(calls):
    s = _sensor(_load())
    ctx = dg.build_sensor_context()
    s(ctx)
    assert ctx.cursor == "2026-12-15 10:07"
    s(dg.build_sensor_context(cursor=ctx.cursor))
    assert calls[1]["params"]["jql"] == '(project = OPS) AND updated >= "2026-12-15 10:07" ORDER BY updated ASC'


def test_an_or_query_is_parenthesised_before_the_cursor_clause(calls):
    s = _sensor(_load(), jql="project = OPS OR labels = sre")
    s(dg.build_sensor_context(cursor="2026-12-15 10:00"))
    assert calls[0]["params"]["jql"].startswith("(project = OPS OR labels = sre) AND updated >=")

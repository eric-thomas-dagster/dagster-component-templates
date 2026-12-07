"""Committed test for the GitHub context-repo fetch path. Mocks ONLY `requests.request` (the one HTTP call
every GitHub call in this component makes) via a small in-memory fake GitHub API -- the tree listing, the
per-file contents fetch, the branch-head-SHA lookup, and the TTL/SHA-gated refresh logic are all exercised
for real against it."""
import base64
import json

import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


class _FakeResp:
    def __init__(self, status_code, body):
        self.status_code = status_code
        self._body = body
        self.text = json.dumps(body) if not isinstance(body, str) else body
        self.content = b"1" if body is not None else b""

    def json(self):
        return self._body


class FakeGithubApi:
    """A tiny in-memory GitHub REST API: /commits/{ref}, /git/trees/{sha}, /contents/{path}."""

    def __init__(self, repo="acme/context-repo"):
        self.repo = repo
        self.calls = []
        self.head_sha = "sha-v1"
        self.trees = {}       # sha -> list of {path, type}
        self.file_contents = {}  # (sha, path) -> text

    def set_tree(self, sha: str, entries) -> None:
        self.trees[sha] = entries

    def set_file(self, sha: str, path: str, text: str) -> None:
        self.file_contents[(sha, path)] = text

    def request(self, method, url, headers=None, params=None, timeout=None, **kwargs):
        self.calls.append((method, url, params))
        assert method == "GET"
        path = url.split(f"/repos/{self.repo}", 1)[-1]
        if path == f"/commits/{self.head_sha}" or path.startswith("/commits/"):
            return _FakeResp(200, {"sha": self.head_sha})
        if path.startswith("/git/trees/"):
            sha = path.rsplit("/", 1)[-1]
            return _FakeResp(200, {"tree": self.trees.get(sha, [])})
        if path.startswith("/contents/"):
            file_path = path[len("/contents/"):]
            sha = (params or {}).get("ref")
            text = self.file_contents.get((sha, file_path))
            if text is None:
                return _FakeResp(404, {"message": "Not Found"})
            return _FakeResp(200, {"content": base64.b64encode(text.encode()).decode()})
        return _FakeResp(404, {"message": "Not Found"})


@pytest.fixture()
def fake_api():
    return FakeGithubApi()


@pytest.fixture()
def tools(mod, fake_api, monkeypatch):
    import requests
    monkeypatch.setattr(requests, "request", fake_api.request)
    fake_api.set_tree("sha-v1", [
        {"path": "context/tables/orders.yaml", "type": "blob"},
        {"path": "context/metrics/order_count.yaml", "type": "blob"},
        {"path": "context/README.md", "type": "blob"},  # not .yaml -- never fetched
        {"path": "other_dir/tables/not_in_context.yaml", "type": "blob"},  # outside context_path -- ignored
    ])
    fake_api.set_file("sha-v1", "context/tables/orders.yaml", "table: orders\ndescription: orders\n")
    fake_api.set_file("sha-v1", "context/metrics/order_count.yaml", "name: order_count\nsql: \"select count(*) as value from orders\"\n")
    return mod.ContextSqlTools(context_repo=fake_api.repo, context_ref="main", context_path="context", duckdb_path=":memory:")


def test_context_status_fetches_over_github(tools, fake_api):
    status = tools.call("context_status", {})
    assert status["repo"] == "acme/context-repo"
    assert status["commit"] == "sha-v1"
    assert status["tables"] == ["orders"]
    assert status["metrics"] == ["order_count"]
    # exactly one /commits (head sha), one /git/trees, and one /contents per real context file (2) --
    # never the out-of-context-path file, never the non-yaml file.
    tree_calls = [c for c in fake_api.calls if "/git/trees/" in c[1]]
    contents_calls = [c for c in fake_api.calls if "/contents/" in c[1]]
    assert len(tree_calls) == 1
    assert len(contents_calls) == 2


def test_ttl_gates_refetch_when_sha_unchanged(tools, fake_api, monkeypatch):
    tools.context_ttl_seconds = 9999  # never expires within this test
    tools.call("context_status", {})
    calls_before = len(fake_api.calls)
    tools.call("context_status", {})  # within TTL -- must not make ANY GitHub call at all
    assert len(fake_api.calls) == calls_before


def test_sha_check_without_change_skips_tree_and_file_refetch(tools, fake_api):
    tools.context_ttl_seconds = 0  # always re-check the SHA
    tools.call("context_status", {})
    tree_calls_after_first = len([c for c in fake_api.calls if "/git/trees/" in c[1]])
    tools.call("context_status", {})  # SHA re-checked (unchanged) -- tree/contents must NOT be re-fetched
    commit_calls = [c for c in fake_api.calls if "/commits/" in c[1]]
    tree_calls_after_second = len([c for c in fake_api.calls if "/git/trees/" in c[1]])
    assert len(commit_calls) == 2  # the SHA check itself DOES run every call when ttl_seconds=0
    assert tree_calls_after_second == tree_calls_after_first  # but the tree/contents fetch is skipped since the SHA didn't change


def test_sha_change_triggers_full_refetch(tools, fake_api):
    tools.context_ttl_seconds = 0
    tools.call("context_status", {})
    fake_api.head_sha = "sha-v2"
    fake_api.set_tree("sha-v2", [{"path": "context/tables/orders.yaml", "type": "blob"}])
    fake_api.set_file("sha-v2", "context/tables/orders.yaml", "table: orders\ndescription: orders v2\n")
    status = tools.call("context_status", {})
    assert status["commit"] == "sha-v2"
    assert status["metrics"] == []  # order_count.yaml is gone at sha-v2

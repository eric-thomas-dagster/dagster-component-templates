"""Loads component.py directly, plus FakeTavily: an in-process stand-in for requests.post that records requests and
answers /search and /extract with canned results (including a blocked-domain result, to prove it is filtered)."""
import importlib.util
import pathlib

import pytest


def load_component_module():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("tavily_tool_server_component", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


SEARCH_RESULTS = [
    {"title": "Dagster 1.13 released", "url": "https://dagster.io/blog/1-13", "content": "x" * 50, "score": 0.9,
     "published_date": "2026-12-01"},
    {"title": "Spam", "url": "https://spam.example.com/a", "content": "buy now", "score": 0.5},
]


class _Resp:
    def __init__(self, status, body):
        self.status_code, self._body, self.text = status, body, str(body)

    def json(self):
        return self._body


class FakeTavily:
    def __init__(self):
        self.calls = []
        self.status = 200

    def __call__(self, url, headers=None, json=None, timeout=None):
        self.calls.append({"url": url, "headers": headers, "json": json})
        if self.status != 200:
            return _Resp(self.status, {"detail": "nope"})
        if url.endswith("/search"):
            return _Resp(200, {"query": json["query"], "results": SEARCH_RESULTS, "answer": "Dagster 1.13 is out."})
        if url.endswith("/extract"):
            return _Resp(200, {"results": [{"url": u, "raw_content": "page " * 2000} for u in json["urls"][:-1]],
                               "failed_results": [{"url": json["urls"][-1], "error": "timeout"}]})
        return _Resp(404, {"detail": "no route"})


@pytest.fixture
def mod():
    return load_component_module()


@pytest.fixture
def fake():
    return FakeTavily()


@pytest.fixture
def make_tools(mod, fake):
    def _make(**kw):
        return mod.TavilyTools(api_key="tvly-test", http=fake, **kw)
    return _make

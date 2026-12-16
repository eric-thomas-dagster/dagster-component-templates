import importlib.util
import json
import pathlib
import sys
import types

import pytest


@pytest.fixture
def mod():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location(f"{path.parent.name}_component", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


class FakeResponse:
    def __init__(self, status_code, payload=None, headers=None):
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}
        self.text = json.dumps(payload) if payload is not None else ""

    def json(self):
        if self._payload is None:
            raise ValueError("no body")
        return self._payload


class FakeZendesk:
    """In-memory stand-in for the Zendesk Tickets API behind `requests.Session`; records every request."""

    def __init__(self):
        self.calls = []        # (method, path, json_body)
        self.tickets = {}      # id -> {"id", "status", "tags"}
        self.fail_for = {}     # ticket id -> (status_code, payload) returned by PUT
        self.rate_limit_next = []  # queue of Retry-After values; each makes the next request return 429
        self.sessions = []

    def put_bodies(self):
        return [(path, body["ticket"]) for method, path, body in self.calls if method == "PUT"]

    def handle(self, method, url, json_body):
        path = url.split("/api/v2", 1)[1]
        self.calls.append((method, path, json_body))
        if self.rate_limit_next:
            return FakeResponse(429, {"error": "rate limited"}, {"Retry-After": self.rate_limit_next.pop(0)})
        ticket_id = int(path.split("/")[2].split(".")[0])
        if ticket_id not in self.tickets:
            return FakeResponse(404, {"error": "RecordNotFound"})
        ticket = self.tickets[ticket_id]
        if method == "GET":
            return FakeResponse(200, {"ticket": dict(ticket)})
        if ticket_id in self.fail_for:
            code, payload = self.fail_for[ticket_id]
            return FakeResponse(code, payload)
        body = json_body["ticket"]
        tags = list(ticket["tags"])
        tags += [t for t in body.get("additional_tags", []) if t not in tags]
        tags = [t for t in tags if t not in body.get("remove_tags", [])]
        ticket["tags"] = tags
        if "status" in body:
            ticket["status"] = body["status"]
        return FakeResponse(200, {"ticket": dict(ticket)})


@pytest.fixture
def zendesk(monkeypatch):
    fake = FakeZendesk()

    class Session:
        def __init__(self):
            self.auth = None
            self.headers = {}
            fake.sessions.append(self)

        def request(self, method, url, timeout=None, json=None, **kw):
            return fake.handle(method, url, json)

    module = types.ModuleType("requests")
    module.Session = Session
    monkeypatch.setitem(sys.modules, "requests", module)
    monkeypatch.setenv("ZENDESK_API_TOKEN", "zd_test_token")
    monkeypatch.setenv("ZENDESK_SUBDOMAIN", "acme")
    monkeypatch.setenv("ZENDESK_EMAIL", "bot@acme.test")
    return fake

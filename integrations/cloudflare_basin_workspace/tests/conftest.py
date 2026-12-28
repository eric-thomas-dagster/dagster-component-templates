import importlib.util
import json
import pathlib

import pytest
import requests


def load_component_module():
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("cloudflare_basin_workspace_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeCloudflare:
    """Answers by (method, path after the account id). An answer is a result, a (status, errors) refusal, or a function of the call."""

    def __init__(self):
        self.answers, self.calls = {}, []

    def request(self, session, method, url, **kwargs):
        assert session.headers["Authorization"] == "Bearer t0ken"
        path = url.split("/accounts/acc/")[-1]
        self.calls.append((method, path, kwargs.get("json"), kwargs.get("params")))
        answer = self.answers[(method, path)]
        if callable(answer):
            answer = answer(kwargs)
        status, body = 200, answer if isinstance(answer, dict) and "data" in answer else {"success": True, "errors": [], "messages": [], "result": answer}
        if isinstance(answer, tuple):
            status, body = answer[0], {"success": False, "errors": answer[1], "messages": [], "result": None}
        response = requests.Response()
        response.status_code, response._content = status, json.dumps(body).encode()
        return response


@pytest.fixture
def cloudflare(monkeypatch):
    fake = FakeCloudflare()
    monkeypatch.setattr(requests.Session, "request", lambda self, method, url, **kw: fake.request(self, method, url, **kw))
    monkeypatch.setenv("CF_TOKEN", "t0ken")
    return fake

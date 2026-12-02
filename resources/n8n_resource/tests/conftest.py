"""Shared test helpers for N8nResource. Mocks only the `requests` HTTP boundary --
validated for real against a live self-hosted n8n instance separately (not here)."""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType
from typing import Any, Dict, Optional

import pytest


def load_component_module() -> ModuleType:
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("n8n_resource_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


class FakeResponse:
    def __init__(self, json_body: Any = None, text_body: str = "", status_code: int = 200):
        self._json_body = json_body
        self._text_body = text_body
        self.status_code = status_code
        self.text = text_body if not json_body else ""

    def json(self):
        if self._json_body is None:
            raise ValueError("no json body")
        return self._json_body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise FakeHTTPError(f"{self.status_code} Client Error", response=self)


class FakeHTTPError(Exception):
    def __init__(self, message, response=None):
        super().__init__(message)
        self.response = response


class FakeRequestsModule(types.ModuleType):
    """Records every call and returns a pre-registered FakeResponse per (method, url)."""

    def __init__(self):
        super().__init__("requests")
        self.calls = []
        self._responses: Dict[str, FakeResponse] = {}
        self.exceptions = types.SimpleNamespace(HTTPError=FakeHTTPError)

    def register(self, method: str, url_suffix: str, response: FakeResponse):
        self._responses[f"{method.upper()} {url_suffix}"] = response

    def _resolve(self, method: str, url: str) -> FakeResponse:
        for key, resp in self._responses.items():
            key_method, key_suffix = key.split(" ", 1)
            if key_method == method.upper() and url.endswith(key_suffix):
                return resp
        raise AssertionError(f"no fake response registered for {method} {url}")

    def request(self, method, url, json=None, headers=None, params=None, timeout=None):
        self.calls.append({"method": method, "url": url, "json": json, "headers": headers, "params": params})
        return self._resolve(method, url)

    def get(self, url, headers=None, params=None, timeout=None):
        self.calls.append({"method": "GET", "url": url, "headers": headers, "params": params})
        return self._resolve("GET", url)

    def post(self, url, headers=None, json=None, timeout=None):
        self.calls.append({"method": "POST", "url": url, "headers": headers, "json": json})
        return self._resolve("POST", url)


@pytest.fixture()
def fake_requests(monkeypatch):
    fake_mod = FakeRequestsModule()
    monkeypatch.setitem(sys.modules, "requests", fake_mod)
    return fake_mod

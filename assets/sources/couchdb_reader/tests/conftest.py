"""Test helpers for CouchdbReaderComponent.

Loads component.py directly via importlib so tests don't require the parent package to
be pip-installed. Only the `requests.post` call is faked.
"""
import importlib.util
import pathlib
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("couchdb_reader_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeResponse:
    def __init__(self, docs):
        self._docs = docs
        self.status_code = 200

    def raise_for_status(self):
        pass

    def json(self):
        return {"docs": self._docs}


def install_fake_requests_post(monkeypatch, docs):
    """Patches requests.post (as imported by the component's own `import requests`) to
    return docs filtered by the posted selector's equality clauses -- enough to prove a
    partition token reached the real HTTP request body."""
    import requests

    calls = []

    def _fake_post(url, json=None, headers=None, timeout=None):
        calls.append(json)
        selector = (json or {}).get("selector") or {}
        matched = [d for d in docs if all(d.get(k) == v for k, v in selector.items())]
        return FakeResponse(matched)

    monkeypatch.setattr(requests, "post", _fake_post)
    return calls

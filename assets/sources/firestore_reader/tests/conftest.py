"""Test helpers for FirestoreReaderComponent.

Loads component.py directly via importlib so tests don't require the parent package to
be pip-installed. Only `google.cloud.firestore`/`google.oauth2.service_account` are
faked.
"""
import importlib.util
import pathlib
import sys
import types
from types import ModuleType


def load_component_module() -> ModuleType:
    here = pathlib.Path(__file__).resolve().parent.parent
    spec = importlib.util.spec_from_file_location("firestore_reader_component", here / "component.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Doc:
    def __init__(self, id_, data):
        self.id, self._data = id_, data

    def to_dict(self):
        return self._data


_OPS = {
    "==": lambda a, b: a == b,
    ">": lambda a, b: a > b,
    ">=": lambda a, b: a >= b,
    "<": lambda a, b: a < b,
    "<=": lambda a, b: a <= b,
}


class FakeQuery:
    def __init__(self, docs, wheres=None):
        self.docs, self.wheres = docs, wheres or []

    def where(self, field, op, value):
        return FakeQuery(self.docs, self.wheres + [(field, op, value)])

    def order_by(self, field):
        return self

    def limit(self, n):
        return FakeQuery(self.docs[:n], self.wheres)

    def stream(self):
        matched = [
            d for d in self.docs
            if all(_OPS[op](d["fields"].get(field), value) for field, op, value in self.wheres)
        ]
        return [_Doc(d["id"], d["fields"]) for d in matched]


class FakeFirestoreClient:
    instances = []
    docs: list = []  # [{"id":..., "fields": {...}}, ...]

    def __init__(self, project=None, credentials=None):
        self.project, self.credentials = project, credentials
        FakeFirestoreClient.instances.append(self)

    def collection(self, name):
        return FakeQuery(FakeFirestoreClient.docs)


def install_fake_firestore(monkeypatch, docs):
    FakeFirestoreClient.instances = []
    FakeFirestoreClient.docs = docs

    firestore_mod = types.ModuleType("google.cloud.firestore")
    firestore_mod.Client = FakeFirestoreClient
    cloud_mod = types.ModuleType("google.cloud")
    cloud_mod.firestore = firestore_mod

    service_account_mod = types.ModuleType("google.oauth2.service_account")
    service_account_mod.Credentials = types.SimpleNamespace(
        from_service_account_file=lambda path: f"creds:{path}"
    )
    oauth2_mod = types.ModuleType("google.oauth2")
    oauth2_mod.service_account = service_account_mod

    google_mod = sys.modules.get("google") or types.ModuleType("google")
    google_mod.cloud = cloud_mod
    google_mod.oauth2 = oauth2_mod

    monkeypatch.setitem(sys.modules, "google", google_mod)
    monkeypatch.setitem(sys.modules, "google.cloud", cloud_mod)
    monkeypatch.setitem(sys.modules, "google.cloud.firestore", firestore_mod)
    monkeypatch.setitem(sys.modules, "google.oauth2", oauth2_mod)
    monkeypatch.setitem(sys.modules, "google.oauth2.service_account", service_account_mod)
    return FakeFirestoreClient

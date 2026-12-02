"""Shared test helpers for VespaResource. Mocks only the pyvespa `Vespa` application
client boundary -- never a live Vespa server."""
import importlib.util
import pathlib

import pytest


def load_component_module():
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("vespa_resource_component", component_py)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


class FakeVespaResponse:
    def __init__(self, status_code=200, json=None):
        self.status_code = status_code
        self.json = json or {}


class FakeQueryResponse:
    def __init__(self, hits):
        self.status_code = 200
        self.hits = hits


class FakeVespaApp:
    """In-memory fake standing in for `vespa.application.Vespa`."""

    def __init__(self, *, docs=None, **kwargs):
        self.docs = docs if docs is not None else {}
        self.init_kwargs = kwargs
        self.calls = []

    def feed_data_point(self, schema, data_id, fields, namespace=None, timeout=None):
        self.calls.append(("feed", schema, data_id, fields))
        self.docs[data_id] = fields
        return FakeVespaResponse(200, {"id": f"id:{schema}:{schema}::{data_id}"})

    def get_data(self, schema, data_id, namespace=None, raise_on_not_found=False, timeout=None):
        self.calls.append(("get", schema, data_id))
        if data_id not in self.docs:
            return FakeVespaResponse(404, {})
        return FakeVespaResponse(200, {"fields": self.docs[data_id], "id": f"id:{schema}:{schema}::{data_id}"})

    def delete_data(self, schema, data_id, namespace=None, timeout=None):
        self.calls.append(("delete", schema, data_id))
        self.docs.pop(data_id, None)
        return FakeVespaResponse(200, {"id": f"id:{schema}:{schema}::{data_id}"})

    def query(self, body=None, timeout=None):
        self.calls.append(("query", body))
        query_text = (body or {}).get("query")
        hits = []
        for data_id, fields in self.docs.items():
            text = str(fields.get("text", ""))
            if query_text is None or query_text.lower() in text.lower():
                hits.append({"fields": fields})
        return FakeQueryResponse(hits)

"""A frame with Timestamp, date, Decimal, UUID and bytes values upserts: each value is converted as the
Dataverse Web API takes it (ISO 8601, number, text, base64). The second test runs the component against
the real DynamicsCrmResource with requests.request faked (it json.dumps the body as requests does) and
azure.identity faked: never a live call."""
import datetime as dt
import importlib.util
import json
import pathlib
import sys
import types
import uuid
from decimal import Decimal

import dagster as dg
import pandas as pd
import pytest

from .conftest import FakeDynamicsCrmResource, load_component_module, make_upstream_asset

GUID = uuid.UUID("12345678-1234-5678-1234-567812345678")


@pytest.fixture()
def mod():
    return load_component_module()


def _frame():
    return pd.DataFrame({
        "k": ["A1", "A2"],
        "created": pd.to_datetime(["2024-01-02 03:04:05", "2024-01-02 03:04:05.5"], format="ISO8601"),
        "birth": [dt.date(1990, 5, 6), None],
        "amount": [Decimal("10.50"), Decimal("3")],
        "ref": [GUID, None],
        "blob": [b"hi", None],
    })


EXPECTED = [
    {"created": "2024-01-02T03:04:05", "birth": "1990-05-06", "amount": 10.5,
     "ref": "12345678-1234-5678-1234-567812345678", "blob": "aGk="},
    {"created": "2024-01-02T03:04:05.500000", "amount": 3.0},
]


def _comp(mod):
    return mod.DynamicsCrmRecordUpsertComponent(
        asset_name="out", upstream_asset_key="up", entity_set_name="accounts", alternate_key_field="k",
    )


def test_values_converted_for_the_web_api(mod):
    resource = FakeDynamicsCrmResource()
    result = dg.materialize([make_upstream_asset("up", _frame()), *_comp(mod).build_defs(context=None).assets],
                            resources={"dynamics_crm": resource})
    assert result.success
    bodies = [c["body"] for c in resource.calls]
    assert bodies == EXPECTED
    json.dumps(bodies)  # plain JSON


def _load_resource_module():
    path = pathlib.Path(__file__).resolve().parents[4] / "resources" / "dynamics_crm_resource" / "component.py"
    spec = importlib.util.spec_from_file_location("dynamics_crm_resource_component_j2", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_real_resource_with_faked_transport(mod, monkeypatch):
    import requests

    class _Tok:
        token = "tok"
        expires_on = 4102444800

    class _Cred:
        def __init__(self, *a, **k):
            pass

        def get_token(self, scope):
            return _Tok()

    azid = types.ModuleType("azure.identity")
    azid.DefaultAzureCredential = _Cred
    azure = types.ModuleType("azure")
    azure.identity = azid
    monkeypatch.setitem(sys.modules, "azure", azure)
    monkeypatch.setitem(sys.modules, "azure.identity", azid)

    sent = []

    class _Resp:
        status_code = 201
        headers = {}
        content = b"{}"

        def json(self):
            return {"accountid": "g"}

        def raise_for_status(self):
            pass

    def fake_request(method, url, headers=None, params=None, json=None, timeout=None):
        sent.append((method, url, __import__("json").dumps(json)))
        return _Resp()

    monkeypatch.setattr(requests, "request", fake_request)
    res_mod = _load_resource_module()
    resource = res_mod.DynamicsCrmResource(org_url="https://e2e.crm.dynamics.com", auth_type="default_credential")
    result = dg.materialize([make_upstream_asset("up", _frame()), *_comp(mod).build_defs(context=None).assets],
                            resources={"dynamics_crm": resource})
    assert result.success
    assert [m for m, _, _ in sent] == ["PATCH", "PATCH"]
    assert sent[0][1].endswith("accounts(k='A1')")
    assert [json.loads(b) for _, _, b in sent] == EXPECTED

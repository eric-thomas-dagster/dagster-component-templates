"""Row values the Web API takes as JSON: datetimes/dates -> ISO 8601, Decimal -> number, UUID -> text,
bytes -> base64. requests.request is faked and serializes `json=` the way requests does (json.dumps),
so a value it can't serialize fails here as it would on a real call. azure.identity is faked."""
import datetime as dt
import json
import sys
import types
import uuid
from decimal import Decimal

import pandas as pd
import pytest

from .conftest import FakeResponse, load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def fake_azid(monkeypatch):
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


def _capture(monkeypatch):
    import requests
    calls = []

    def fake_request(method, url, headers=None, params=None, json=None, timeout=None):
        calls.append({"method": method, "url": url, "body": __import__("json").dumps(json)})
        return FakeResponse({"accountid": "g"}, status_code=201)

    monkeypatch.setattr(requests, "request", fake_request)
    return calls


GUID = uuid.UUID("12345678-1234-5678-1234-567812345678")


def test_web_api_value_conversions(mod):
    assert mod._web_api_value(pd.Timestamp("2024-01-02 03:04:05")) == "2024-01-02T03:04:05"
    assert mod._web_api_value(dt.datetime(2024, 1, 2, 3, 4, 5, 500000)) == "2024-01-02T03:04:05.500000"
    assert mod._web_api_value(dt.date(2024, 1, 2)) == "2024-01-02"
    assert mod._web_api_value(Decimal("10.50")) == 10.5
    assert mod._web_api_value(GUID) == "12345678-1234-5678-1234-567812345678"
    assert mod._web_api_value(b"\x00\x01hi") == "AAFoaQ=="
    assert mod._web_api_value({"a": [Decimal("1")]}) == {"a": [1.0]}
    assert mod._web_api_value("x") == "x" and mod._web_api_value(None) is None and mod._web_api_value(5) == 5


def test_upsert_body_with_timestamp_decimal_uuid_bytes_serializes(mod, fake_azid, monkeypatch):
    r = mod.DynamicsCrmResource(org_url="https://v.crm.dynamics.com", auth_type="default_credential")
    calls = _capture(monkeypatch)
    out = r.upsert_by_key("accounts", "accountnumber", "A1", {
        "createdon": pd.Timestamp("2024-01-02 03:04:05"), "birth": dt.date(1990, 5, 6),
        "amount": Decimal("10.50"), "ref": GUID, "blob": b"hi",
    })
    assert out["action"] == "created"
    assert json.loads(calls[0]["body"]) == {
        "createdon": "2024-01-02T03:04:05", "birth": "1990-05-06", "amount": 10.5,
        "ref": "12345678-1234-5678-1234-567812345678", "blob": "aGk=",
    }


def test_uuid_and_decimal_key_literals(mod, fake_azid, monkeypatch):
    r = mod.DynamicsCrmResource(org_url="https://k.crm.dynamics.com", auth_type="default_credential")
    calls = _capture(monkeypatch)
    r.upsert_by_key("things", ["g", "d"], [GUID, Decimal("2.50")], {"x": 1})
    assert calls[0]["url"].endswith("things(g=12345678-1234-5678-1234-567812345678,d=2.50)")

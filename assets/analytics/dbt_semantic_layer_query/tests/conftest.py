import base64
import importlib.util
import json
import pathlib

import pytest


@pytest.fixture
def mod():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location(f"{path.parent.name}_component", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def table_json(records, encoded=True):
    """What the Semantic Layer's jsonResult returns: pandas orient=table JSON, base64-encoded by default."""
    fields = [{"name": "index", "type": "integer"}] + [
        {"name": k, "type": "number" if isinstance(v, (int, float)) else "string"} for k, v in records[0].items()
    ] if records else [{"name": "index", "type": "integer"}]
    payload = {
        "schema": {"fields": fields, "primaryKey": ["index"], "pandas_version": "1.4.0"},
        "data": [{"index": i, **r} for i, r in enumerate(records)],
    }
    text = json.dumps(payload)
    return base64.b64encode(text.encode()).decode() if encoded else text


class _Resp:
    def __init__(self, body, status_code=200):
        self._body = body
        self.status_code = status_code
        self.text = json.dumps(body)

    def json(self):
        return self._body


class FakeSemanticLayer:
    """Stand-in for the Semantic Layer GraphQL endpoint: records every POST and replies from a script.

    `statuses` is the sequence of statuses returned by successive page-1 polls; `pages` maps pageNum to the
    jsonResult for that page once the query is SUCCESSFUL."""

    table_json = staticmethod(table_json)

    def __init__(self):
        self.calls = []
        self.query_id = "QueryID_42"
        self.statuses = ["PENDING", "RUNNING", "SUCCESSFUL"]
        self.pages = {1: table_json([{"METRIC_TIME__MONTH": "2024-01-01", "REVENUE": 100.0}])}
        self.sql = "SELECT metric_time__month, SUM(revenue) AS revenue FROM analytics.orders GROUP BY 1"
        self.error = None
        self.create_errors = None
        self.http_status = 200

    def post(self, url, json=None, headers=None, timeout=None):
        self.calls.append({"url": url, "body": json, "headers": headers, "timeout": timeout})
        if self.http_status != 200:
            return _Resp({"message": "unauthorized"}, self.http_status)
        query = json["query"]
        if "createQuery" in query:
            if self.create_errors:
                return _Resp({"data": None, "errors": [{"message": m} for m in self.create_errors]})
            return _Resp({"data": {"createQuery": {"queryId": self.query_id}}})
        page = json["variables"]["pageNum"]
        if page == 1:
            status = self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]
        else:
            status = "SUCCESSFUL"
        done = status == "SUCCESSFUL"
        result = {
            "status": status,
            "error": self.error if status == "FAILED" else None,
            "sql": self.sql if status in ("COMPILED", "RUNNING", "SUCCESSFUL", "FAILED") else None,
            "totalPages": len(self.pages) if done else None,
        }
        field = "arrowResult" if "arrowResult" in query else "jsonResult"
        result[field] = self.pages.get(page) if done else None
        return _Resp({"data": {"query": result}})

    def creates(self):
        return [c for c in self.calls if "createQuery" in c["body"]["query"]]

    def polls(self):
        return [c for c in self.calls if "createQuery" not in c["body"]["query"]]


@pytest.fixture
def fake_sl(monkeypatch):
    import time

    import requests

    fake = FakeSemanticLayer()
    monkeypatch.setattr(requests, "post", fake.post)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    monkeypatch.setenv("DBT_CLOUD_SERVICE_TOKEN", "dbtc_test_token")
    monkeypatch.setenv("DBT_CLOUD_ENVIRONMENT_ID", "123456")
    return fake

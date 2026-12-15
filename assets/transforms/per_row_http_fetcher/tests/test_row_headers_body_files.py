"""Alteryx Download options on per_row_http_fetcher (AX19): headers from fields, body
from several fields, response headers column, response written to a file."""
import json

import dagster as dg
import pytest

from .conftest import FakeResponse, load_component_module, source_asset

ROWS = [
    {"id": 1, "url": "https://api.example.com/t/1", "key": "k1", "name": "a b", "note": None},
    {"id": 2, "url": "https://api.example.com/t/2", "key": None, "name": "c", "note": "x"},
]


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, monkeypatch, sent, response=None, **kw):
    def fake_request(self, method, url, **kwargs):
        sent.append((method, url, kwargs))
        r = response or FakeResponse(status_code=200, text="col\n1\n", headers={"Content-Type": "text/csv"})
        return r

    monkeypatch.setattr("requests.Session.request", fake_request)
    comp = mod.PerRowHttpFetcherComponent(
        asset_name="fetched", upstream_asset_key="rows_src", url_column="url", **kw
    )
    result = dg.materialize([source_asset(rows=ROWS), comp.build_defs(None).assets[0]])
    assert result.success
    return result.output_for_node("fetched")


def test_header_fields_per_row_and_null_skipped(mod, monkeypatch):
    sent = []
    _run(mod, monkeypatch, sent, headers={"Accept": "text/csv"}, header_fields={"X-Api-Key": "key"})
    assert sent[0][2]["headers"] == {"X-Api-Key": "k1"}
    assert "headers" not in sent[1][2] or "X-Api-Key" not in sent[1][2]["headers"]


def test_body_fields_form_and_json(mod, monkeypatch):
    sent = []
    _run(mod, monkeypatch, sent, method="POST", body_fields=["id", "name", "note"])
    assert sent[0][2]["data"] == "id=1&name=a+b"
    assert sent[0][2]["headers"]["Content-Type"] == "application/x-www-form-urlencoded"
    sent.clear()
    _run(mod, monkeypatch, sent, method="POST", body_fields=["id", "note"], body_fields_format="json")
    assert json.loads(sent[1][2]["data"]) == {"id": 2, "note": "x"}
    assert sent[1][2]["headers"]["Content-Type"] == "application/json"


def test_body_fields_and_template_conflict(mod):
    comp = mod.PerRowHttpFetcherComponent(
        asset_name="f", upstream_asset_key="u", url_column="url",
        body_template="{id}", body_fields=["id"],
    )
    with pytest.raises(ValueError, match="not both"):
        comp.build_defs(None)


def test_response_headers_column(mod, monkeypatch):
    out = _run(mod, monkeypatch, [], response_headers_column="DownloadHeaders")
    assert out.loc[0, "DownloadHeaders"] == "HTTP/1.1 200\r\nContent-Type: text/csv\r\n"


def test_default_has_no_headers_column(mod, monkeypatch):
    out = _run(mod, monkeypatch, [])
    assert "DownloadHeaders" not in out.columns
    assert out.loc[0, "response_body"] == "col\n1\n"


def test_output_file_template_writes_body(mod, monkeypatch, tmp_path):
    tpl = str(tmp_path / "dl" / "{id}.csv")
    out = _run(mod, monkeypatch, [], output_file_template=tpl)
    p1 = tmp_path / "dl" / "1.csv"
    assert p1.read_bytes() == b"col\n1\n"
    assert out.loc[0, "response_body"] == str(p1)
    assert out.loc[0, "response_status"] == 200

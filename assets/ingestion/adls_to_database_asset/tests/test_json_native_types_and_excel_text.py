"""json_native_types (JSON keeps its own types: '001' stays text, a gapped integer stays integer,
read_as_text gives '3' not '3.0') and Excel read_as_text keeping 'NA' as text. Fake Azure blob
client, real SQLite (values checked with SQLite's own typeof())."""
import gzip
import io
import json
import sqlite3

import pandas as pd
import pytest

from .conftest import load_component_module
from .test_adls_to_database_asset import _make_component
from .test_json_lines_and_sheet_name import _BytesBlobServiceClient, _run


@pytest.fixture()
def mod():
    return load_component_module()


ROWS = [
    {"code": "001", "n": 3, "price": 1.5, "flag": True, "cust": {"id": 7, "tier": "gold"}, "tags": ["a", "b"]},
    {"code": "002", "price": 2.0, "flag": False, "cust": {"id": 8}},
    {"code": None, "n": 5, "price": None, "flag": None, "cust": {"id": 9, "tier": None}},
]


def _rows(db, cols):
    conn = sqlite3.connect(db)
    sel = ", ".join(f'"{c}", typeof("{c}")' for c in cols)
    out = conn.execute(f"SELECT {sel} FROM sales ORDER BY rowid").fetchall()
    conn.close()
    return out


def _load(mod, tmp_path, monkeypatch, content, blob="c/data.json", **kw):
    db = tmp_path / "t.db"
    container, name = blob.split("/", 1)
    comp = _make_component(mod, db, monkeypatch, container_name=container, blob_name=name, file_format="json", **kw)
    _run(comp, _BytesBlobServiceClient({blob: content}), monkeypatch)
    return db


def test_json_native_types_keeps_strings_and_gapped_ints(mod, tmp_path, monkeypatch):
    db = _load(mod, tmp_path, monkeypatch, json.dumps(ROWS), json_native_types=True)
    assert _rows(db, ["code", "n", "price"]) == [
        ("001", "text", 3, "integer", 1.5, "real"),
        ("002", "text", None, "null", 2.0, "real"),
        (None, "null", 5, "integer", None, "null"),
    ]
    assert _rows(db, ["cust.id", "cust.tier", "tags"]) == [
        (7, "integer", "gold", "text", '["a", "b"]', "text"),
        (8, "integer", None, "null", None, "null"),
        (9, "integer", None, "null", None, "null"),
    ]


def test_json_native_types_read_as_text(mod, tmp_path, monkeypatch):
    db = _load(mod, tmp_path, monkeypatch, json.dumps(ROWS), json_native_types=True, read_as_text=True)
    assert _rows(db, ["code", "n", "price", "flag"]) == [
        ("001", "text", "3", "text", "1.5", "text", "true", "text"),
        ("002", "text", None, "null", "2.0", "text", "false", "text"),
        (None, "null", "5", "text", None, "null", None, "null"),
    ]


def test_json_native_types_lines_and_gzip(mod, tmp_path, monkeypatch):
    body = "\n".join(json.dumps(r) for r in [{"id": "007", "v": 1}, {"id": "008"}]) + "\n"
    db = _load(mod, tmp_path, monkeypatch, gzip.compress(body.encode()), blob="c/d.jsonl.gz",
               json_native_types=True, json_lines=True, compression="infer")
    assert _rows(db, ["id", "v"]) == [("007", "text", 1, "integer"), ("008", "text", None, "null")]


def test_json_default_unchanged(mod, tmp_path, monkeypatch):
    db = _load(mod, tmp_path, monkeypatch, json.dumps([{"code": "001", "n": 3}, {"code": "002"}]))
    # pandas.read_json's own inference, as before: '001' -> 1, gapped int -> real.
    assert _rows(db, ["code", "n"]) == [(1, "integer", 3.0, "real"), (2, "integer", None, "null")]


def test_excel_read_as_text_keeps_na_text(mod, tmp_path, monkeypatch):
    pytest.importorskip("openpyxl")
    buf = io.BytesIO()
    pd.DataFrame({"code": ["001", "NA", None, "MISSING"], "n": [1, 2, 3, 4]}).to_excel(buf, index=False)
    db = tmp_path / "t.db"
    comp = _make_component(mod, db, monkeypatch, container_name="c", blob_name="b.xlsx",
                           read_as_text=True, null_value="MISSING")
    _run(comp, _BytesBlobServiceClient({"c/b.xlsx": buf.getvalue()}), monkeypatch)
    assert _rows(db, ["code", "n"]) == [
        ("001", "text", "1", "text"),
        ("NA", "text", "2", "text"),
        (None, "null", "3", "text"),  # empty cell stays null
        (None, "null", "4", "text"),  # null_value still honoured
    ]

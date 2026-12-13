"""json_lines: auto -- JSON Lines vs one array (vs one object) detected per file. Fake Azure blob client,
real SQLite."""
import gzip

import pandas as pd
import pytest
from sqlalchemy import create_engine

from .conftest import load_component_module
from .test_adls_to_database_asset import _make_component
from .test_json_lines_and_sheet_name import _BytesBlobServiceClient, _run


@pytest.fixture()
def mod():
    return load_component_module()


def _rows(db):
    return pd.read_sql("select * from sales order by id", create_engine(f"sqlite:///{db}"))


@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize("content", [
    '{"id": 1, "v": "a"}\n{"id": 2, "v": "b"}\n',          # JSON Lines
    '[\n  {"id": 1, "v": "a"},\n  {"id": 2, "v": "b"}\n]',  # one array, pretty-printed
    '﻿  [{"id": 1, "v": "a"}, {"id": 2, "v": "b"}]',   # BOM + leading whitespace
])
def test_auto_reads_lines_or_array(mod, tmp_path, monkeypatch, content, native):
    db = tmp_path / "t.db"
    fake = _BytesBlobServiceClient({"c/orders.json": content.encode("utf-8")})
    _run(_make_component(mod, db, monkeypatch, container_name="c", blob_name="orders.json", file_format="json",
                         json_lines="auto", json_native_types=native), fake, monkeypatch)
    df = _rows(db)
    assert df["id"].tolist() == [1, 2] and df["v"].tolist() == ["a", "b"]


def test_auto_single_pretty_object_is_one_row(mod, tmp_path, monkeypatch):
    db = tmp_path / "t.db"
    fake = _BytesBlobServiceClient({"c/o.json": b'{\n  "id": 7,\n  "v": "x"\n}\n'})
    _run(_make_component(mod, db, monkeypatch, container_name="c", blob_name="o.json", file_format="json",
                         json_lines="auto"), fake, monkeypatch)
    df = _rows(db)
    assert df["id"].tolist() == [7] and df["v"].tolist() == ["x"]


def test_auto_with_gzip(mod, tmp_path, monkeypatch):
    db = tmp_path / "t.db"
    fake = _BytesBlobServiceClient({"c/o.json.gz": gzip.compress(b'{"id": 1, "v": "a"}\n{"id": 2, "v": "b"}\n')})
    _run(_make_component(mod, db, monkeypatch, container_name="c", blob_name="o.json.gz", file_format="json",
                         json_lines="auto", compression="infer"), fake, monkeypatch)
    assert _rows(db)["id"].tolist() == [1, 2]


def test_detect_helper(mod):
    assert mod._autodetect_json_lines(b'[{"a":1}]', encoding=None, compression=None)[0] is False
    assert mod._autodetect_json_lines(b'{"a":1}\n{"a":2}', encoding=None, compression=None)[0] is True


def test_invalid_value_rejected(mod, tmp_path, monkeypatch):
    with pytest.raises(Exception):
        _make_component(mod, tmp_path / "t.db", monkeypatch, container_name="c", blob_name="o.json", json_lines="sometimes")

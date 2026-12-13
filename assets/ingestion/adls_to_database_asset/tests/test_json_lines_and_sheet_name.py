"""json_lines (JSON Lines files) and sheet_name (Excel worksheets). Fake Azure blob client, real SQLite."""
import io
from unittest.mock import MagicMock, patch

import dagster as dg
import pandas as pd
import pytest
from sqlalchemy import create_engine

from .conftest import load_component_module
from .test_adls_to_database_asset import FakeBlobServiceClient, _install_fake_azure_module, _make_component


@pytest.fixture()
def mod():
    return load_component_module()


class _BytesBlobServiceClient(FakeBlobServiceClient):
    def get_blob_client(self, container, blob):
        self.calls.append((container, blob))
        content = self.files[f"{container}/{blob}"]
        blob_obj = MagicMock()
        blob_obj.download_blob.return_value.readall.return_value = content if isinstance(content, bytes) else content.encode()
        return blob_obj


def _run(component, fake, monkeypatch):
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake):
        result = dg.materialize([asset_def])
    assert result.success


def test_json_lines(mod, tmp_path, monkeypatch):
    db = tmp_path / "t.db"
    fake = _BytesBlobServiceClient({"c/orders.jsonl": '{"id": 1, "v": "a"}\n{"id": 2, "v": "b"}\n'})
    _run(_make_component(mod, db, monkeypatch, container_name="c", blob_name="orders.jsonl", file_format="json", json_lines=True), fake, monkeypatch)
    df = pd.read_sql("select * from sales order by id", create_engine(f"sqlite:///{db}"))
    assert df["id"].tolist() == [1, 2] and df["v"].tolist() == ["a", "b"]


def test_excel_sheet_name(mod, tmp_path, monkeypatch):
    pytest.importorskip("openpyxl")
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as xw:
        pd.DataFrame({"id": [9]}).to_excel(xw, sheet_name="Cover", index=False)
        pd.DataFrame({"id": [1, 2], "name": ["a", "b"]}).to_excel(xw, sheet_name="Orders", index=False)
    db = tmp_path / "t.db"
    fake = _BytesBlobServiceClient({"c/book.xlsx": buf.getvalue()})
    _run(_make_component(mod, db, monkeypatch, container_name="c", blob_name="book.xlsx", sheet_name="Orders"), fake, monkeypatch)
    df = pd.read_sql("select * from sales order by id", create_engine(f"sqlite:///{db}"))
    assert df["id"].tolist() == [1, 2] and df["name"].tolist() == ["a", "b"]


def test_excel_defaults_to_first_sheet(mod, tmp_path, monkeypatch):
    pytest.importorskip("openpyxl")
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as xw:
        pd.DataFrame({"id": [9]}).to_excel(xw, sheet_name="Cover", index=False)
        pd.DataFrame({"id": [1]}).to_excel(xw, sheet_name="Orders", index=False)
    db = tmp_path / "t.db"
    _run(_make_component(mod, db, monkeypatch, container_name="c", blob_name="book.xlsx", file_format="excel"), _BytesBlobServiceClient({"c/book.xlsx": buf.getvalue()}), monkeypatch)
    df = pd.read_sql("select * from sales", create_engine(f"sqlite:///{db}"))
    assert df["id"].tolist() == [9]

"""Tests for ADLSToDatabaseAssetComponent's read_as_text/null_value/encoding CSV options and its
account-name+key auth alternative to connection_string_env_var. Same FakeBlobServiceClient /
real-temp-file-SQLite conventions as test_adls_to_database_asset.py and test_adf_parity_options.py.
"""
import warnings
from unittest.mock import patch

import dagster as dg
import pandas as pd
import pytest
from sqlalchemy import create_engine

from .conftest import load_component_module
from .test_adls_to_database_asset import (
    FakeBlobServiceClient,
    _install_fake_azure_module,
    _make_component,
    _materialize,
)


@pytest.fixture()
def mod():
    return load_component_module()


def test_read_as_text_keeps_numeric_looking_and_na_values_as_literal_text(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,code\n007,NA\n042,1\n"})
    component = _make_component(
        mod, db_path, monkeypatch, container_name="my-container", blob_name="orders.csv",
        read_as_text=True,
    )
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake):
        result = dg.materialize([asset_def])
    assert result.success
    engine = create_engine(f"sqlite:///{db_path}")
    df = pd.read_sql("select * from sales", engine)
    assert df["id"].tolist() == ["007", "042"]
    assert df["code"].tolist() == ["NA", "1"]


def test_null_value_is_honored_with_read_as_text(mod, tmp_path, monkeypatch):
    """Real bug (fixed): read_as_text used to ignore null_value entirely -- a
    cell matching it was kept as the literal string instead of becoming null,
    because the read_as_text branch set keep_default_na=False and never
    looked at null_value/na_values at all. Confirmed fixed: na_values is now
    applied in BOTH branches, so a null_value match becomes a real null while
    every other cell -- including a numeric-looking one -- stays plain,
    unretyped text (dtype=str still applies)."""
    db_path = tmp_path / "test.db"
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,code\n007,MISSING\n042,1\n"})
    component = _make_component(
        mod, db_path, monkeypatch, container_name="my-container", blob_name="orders.csv",
        read_as_text=True, null_value="MISSING",
    )
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake):
        result = dg.materialize([asset_def])
    assert result.success
    engine = create_engine(f"sqlite:///{db_path}")
    df = pd.read_sql("select * from sales", engine)
    assert df["id"].tolist() == ["007", "042"]  # numeric-looking id stays plain text (not retyped)
    assert pd.isna(df["code"].iloc[0])  # null_value match becomes a real null, not the literal string
    assert df["code"].iloc[1] == "1"  # non-matching value stays plain text (not retyped to a number)


def test_null_value_without_read_as_text_becomes_a_real_null(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,code\n1,MISSING\n2,5\n"})
    component = _make_component(
        mod, db_path, monkeypatch, container_name="my-container", blob_name="orders.csv",
        null_value="MISSING",
    )
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake):
        result = dg.materialize([asset_def])
    assert result.success
    engine = create_engine(f"sqlite:///{db_path}")
    df = pd.read_sql("select * from sales", engine)
    assert pd.isna(df["code"].iloc[0])


def test_null_value_without_dtype_protection_warns_at_construction_time(mod, tmp_path, monkeypatch):
    """Real gap fixed: the null_value/type-inference interaction (a column like '001' silently
    becoming 1.0) was previously documented in prose only -- a caller had to go read the README/
    field description to find out. Now it's surfaced proactively as a warning the moment the
    component is constructed (defs-load time), not just left silent until a real run loses data."""
    with pytest.warns(UserWarning, match=r"null_value='MISSING' is set with read_as_text=false and no dtype_mapping"):
        _make_component(mod, tmp_path / "t.db", monkeypatch, null_value="MISSING")


def test_null_value_warning_suppressed_by_dtype_mapping(mod, tmp_path, monkeypatch):
    with warnings.catch_warnings():
        warnings.simplefilter("error")  # any warning here fails the test
        _make_component(
            mod, tmp_path / "t.db", monkeypatch, null_value="MISSING",
            dtype_mapping='{"id": "str"}',
        )


def test_null_value_warning_suppressed_by_read_as_text(mod, tmp_path, monkeypatch):
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        _make_component(mod, tmp_path / "t.db", monkeypatch, null_value="MISSING", read_as_text=True)


def test_no_null_value_no_warning(mod, tmp_path, monkeypatch):
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        _make_component(mod, tmp_path / "t.db", monkeypatch)


def test_encoding_decodes_a_non_utf8_file(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    content_bytes = "id,note\n1,caf\xe9\n".encode("latin-1")  # "café" in latin-1, NOT valid utf-8

    class _LatinBlobServiceClient(FakeBlobServiceClient):
        def get_blob_client(self, container, blob):
            self.calls.append((container, blob))
            from unittest.mock import MagicMock
            blob_obj = MagicMock()
            blob_obj.download_blob.return_value.readall.return_value = content_bytes
            return blob_obj

    fake = _LatinBlobServiceClient({})
    component = _make_component(
        mod, db_path, monkeypatch, container_name="my-container", blob_name="orders.csv",
        encoding="latin-1",
    )
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake):
        result = dg.materialize([asset_def])
    assert result.success
    engine = create_engine(f"sqlite:///{db_path}")
    df = pd.read_sql("select * from sales", engine)
    assert df["note"].iloc[0] == "caf\xe9"


def test_account_name_and_key_auth_builds_client_with_account_url_and_key_credential(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    monkeypatch.setenv("FAKE_ACCOUNT_NAME", "myaccount")
    monkeypatch.setenv("FAKE_ACCOUNT_KEY", "fake-account-key")
    component = mod.ADLSToDatabaseAssetComponent(
        asset_name="adls_sales",
        azure_account_name_env_var="FAKE_ACCOUNT_NAME",
        azure_account_key_env_var="FAKE_ACCOUNT_KEY",
        database_url=f"sqlite:///{db_path}",
        table_name="sales",
        if_exists="append",
        container_name="my-container",
        blob_name="orders.csv",
    )
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,total\n1,10.0\n"})
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient", return_value=fake) as ctor:
        result = dg.materialize([asset_def])
    assert result.success
    ctor.assert_called_once_with(
        account_url="https://myaccount.blob.core.windows.net",
        credential="fake-account-key",
    )


def test_neither_connection_string_nor_account_name_key_raises_at_construction(mod, tmp_path):
    with pytest.raises(Exception, match="connection_string_env_var"):
        mod.ADLSToDatabaseAssetComponent(
            asset_name="adls_sales",
            database_url=f"sqlite:///{tmp_path / 'test.db'}",
            table_name="sales",
        )

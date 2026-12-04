"""Tests for ADLSToDatabaseAssetComponent's azure_sas_token_env_var auth
alternative and its compression field. Same FakeBlobServiceClient /
real-temp-file-SQLite conventions as test_adls_to_database_asset.py and
test_text_encoding_and_account_key_auth.py.

azure.core.credentials isn't installed in this test environment either (same
situation as azure.storage.blob) -- inject a minimal fake module the same way
adls_ingestion's own tests do for the same class, via monkeypatch.setitem so
it's undone after each test.
"""
import gzip
import sys
import types
from unittest.mock import MagicMock, patch

import dagster as dg
import pandas as pd
import pytest
from sqlalchemy import create_engine

from .conftest import load_component_module
from .test_adls_to_database_asset import (
    FakeBlobServiceClient,
    _install_fake_azure_module,
    _make_component,
)


def _install_fake_azure_core_credentials(monkeypatch):
    if "azure" in sys.modules:
        azure_mod = sys.modules["azure"]
    else:
        azure_mod = types.ModuleType("azure")
        monkeypatch.setitem(sys.modules, "azure", azure_mod)

    if "azure.core" in sys.modules:
        core_mod = sys.modules["azure.core"]
    else:
        core_mod = types.ModuleType("azure.core")
        monkeypatch.setitem(sys.modules, "azure.core", core_mod)
        monkeypatch.setattr(azure_mod, "core", core_mod, raising=False)

    if "azure.core.credentials" in sys.modules and hasattr(sys.modules["azure.core.credentials"], "AzureSasCredential"):
        cred_mod = sys.modules["azure.core.credentials"]
    else:
        cred_mod = types.ModuleType("azure.core.credentials")
        cred_mod.AzureSasCredential = MagicMock()
        monkeypatch.setitem(sys.modules, "azure.core.credentials", cred_mod)
        monkeypatch.setattr(core_mod, "credentials", cred_mod, raising=False)


@pytest.fixture()
def mod():
    return load_component_module()


def test_sas_token_auth_builds_client_with_sas_credential(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    monkeypatch.setenv("FAKE_ACCOUNT_NAME", "myaccount")
    monkeypatch.setenv("FAKE_SAS_TOKEN", "sv=2023-01-01&sig=fake-sig")
    component = mod.ADLSToDatabaseAssetComponent(
        asset_name="adls_sales",
        azure_account_name_env_var="FAKE_ACCOUNT_NAME",
        azure_sas_token_env_var="FAKE_SAS_TOKEN",
        database_url=f"sqlite:///{db_path}",
        table_name="sales",
        container_name="my-container",
        blob_name="orders.csv",
    )
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,total\n1,10.0\n"})
    _install_fake_azure_core_credentials(monkeypatch)
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient", return_value=fake) as ctor, \
         patch("azure.core.credentials.AzureSasCredential") as sas_cls:
        sas_cls.return_value = "fake-sas-credential-object"
        result = dg.materialize([asset_def])
    assert result.success
    sas_cls.assert_called_once_with("sv=2023-01-01&sig=fake-sig")
    ctor.assert_called_once_with(
        account_url="https://myaccount.blob.core.windows.net",
        credential="fake-sas-credential-object",
    )


def test_sas_token_takes_precedence_over_account_key_when_both_are_set(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    monkeypatch.setenv("FAKE_ACCOUNT_NAME", "myaccount")
    monkeypatch.setenv("FAKE_ACCOUNT_KEY", "fake-account-key")
    monkeypatch.setenv("FAKE_SAS_TOKEN", "sv=2023-01-01&sig=fake-sig")
    component = mod.ADLSToDatabaseAssetComponent(
        asset_name="adls_sales",
        azure_account_name_env_var="FAKE_ACCOUNT_NAME",
        azure_account_key_env_var="FAKE_ACCOUNT_KEY",
        azure_sas_token_env_var="FAKE_SAS_TOKEN",
        database_url=f"sqlite:///{db_path}",
        table_name="sales",
        container_name="my-container",
        blob_name="orders.csv",
    )
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,total\n1,10.0\n"})
    _install_fake_azure_core_credentials(monkeypatch)
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient", return_value=fake) as ctor, \
         patch("azure.core.credentials.AzureSasCredential") as sas_cls:
        sas_cls.return_value = "fake-sas-credential-object"
        result = dg.materialize([asset_def])
    assert result.success
    sas_cls.assert_called_once_with("sv=2023-01-01&sig=fake-sig")
    ctor.assert_called_once_with(
        account_url="https://myaccount.blob.core.windows.net",
        credential="fake-sas-credential-object",  # NOT "fake-account-key"
    )


def test_account_name_and_sas_token_alone_passes_construction_validation(mod, tmp_path, monkeypatch):
    """No azure_account_key_env_var at all -- account_name + sas_token is a
    sufficient auth combination on its own."""
    mod.ADLSToDatabaseAssetComponent(
        asset_name="adls_sales",
        azure_account_name_env_var="FAKE_ACCOUNT_NAME",
        azure_sas_token_env_var="FAKE_SAS_TOKEN",
        database_url=f"sqlite:///{tmp_path / 'test.db'}",
        table_name="sales",
    )


def test_compression_gzip_reads_a_gzipped_csv(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    raw = b"id,total\n1,10.0\n2,20.0\n"
    gz_bytes = gzip.compress(raw)

    class _GzBlobServiceClient(FakeBlobServiceClient):
        def get_blob_client(self, container, blob):
            self.calls.append((container, blob))
            blob_obj = MagicMock()
            blob_obj.download_blob.return_value.readall.return_value = gz_bytes
            return blob_obj

    fake = _GzBlobServiceClient({})
    component = _make_component(
        mod, db_path, monkeypatch, container_name="my-container", blob_name="orders.csv.gz",
        compression="gzip",
    )
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake):
        result = dg.materialize([asset_def])
    assert result.success
    engine = create_engine(f"sqlite:///{db_path}")
    df = pd.read_sql("select * from sales", engine)
    assert len(df) == 2
    assert sorted(df["total"].tolist()) == [10.0, 20.0]


def test_compression_infer_detects_gz_extension_from_blob_name(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    raw = b"id,total\n1,10.0\n"
    gz_bytes = gzip.compress(raw)

    class _GzBlobServiceClient(FakeBlobServiceClient):
        def get_blob_client(self, container, blob):
            self.calls.append((container, blob))
            blob_obj = MagicMock()
            blob_obj.download_blob.return_value.readall.return_value = gz_bytes
            return blob_obj

    fake = _GzBlobServiceClient({})
    component = _make_component(
        mod, db_path, monkeypatch, container_name="my-container", blob_name="orders.csv.gz",
        compression="infer",
    )
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake):
        result = dg.materialize([asset_def])
    assert result.success
    engine = create_engine(f"sqlite:///{db_path}")
    df = pd.read_sql("select * from sales", engine)
    assert len(df) == 1
    assert df["total"].iloc[0] == 10.0


def test_compression_unset_reads_an_uncompressed_file_unchanged(mod, tmp_path, monkeypatch):
    """compression defaults to None -- no behavior change for the common,
    uncompressed case."""
    db_path = tmp_path / "test.db"
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,total\n1,10.0\n"})
    component = _make_component(mod, db_path, monkeypatch, container_name="my-container", blob_name="orders.csv")
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake):
        result = dg.materialize([asset_def])
    assert result.success
    engine = create_engine(f"sqlite:///{db_path}")
    df = pd.read_sql("select * from sales", engine)
    assert len(df) == 1

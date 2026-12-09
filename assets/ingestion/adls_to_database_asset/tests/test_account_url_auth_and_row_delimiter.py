"""Tests for ADLSToDatabaseAssetComponent's azure_account_url_env_var auth alternative, its
row_delimiter field, and the documented null_value/dtype_mapping type-inference interaction.
Same FakeBlobServiceClient / real-temp-file-SQLite conventions as test_adls_to_database_asset.py.

azure_account_url_env_var: confirmed live (see component.py's field description) that
azure-storage-blob's BlobServiceClient parses a SAS token straight out of account_url's own
query string when credential=None -- NOT an fsspec/adlfs URI (adlfs's real az://)/abfs:// URIs
never carry credentials in the URL itself; this component doesn't use fsspec/adlfs at all).

row_delimiter: confirmed live that pandas' read_csv(lineterminator=...) only accepts a single
character (anything longer raises "ValueError: Only length-1 line terminators supported").

null_value-without-read_as_text: a real bug, now fixed (see component.py's null_value field
description and _restore_zero_padded_columns) -- setting null_value could flip a column's
inferred dtype as a side effect: a non-numeric null-marker token that used to block full
numeric inference becomes NaN once null_value matches it, so the rest of the column (e.g.
'001'/'002') got converted to float, losing its leading zeros. This component now detects
exactly that case at read time and restores only the affected column(s), with no
dtype_mapping needed; dtype_mapping remains available to force a specific column's type
regardless.
"""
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
)


@pytest.fixture()
def mod():
    return load_component_module()


def test_account_url_auth_builds_client_with_account_url_and_no_credential(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    sas_url = "https://myaccount.blob.core.windows.net/?sv=2023-01-03&sp=rwdlacx&se=2030-01-01T00:00:00Z&sig=fakesig"
    monkeypatch.setenv("FAKE_ACCOUNT_URL", sas_url)
    component = mod.ADLSToDatabaseAssetComponent(
        asset_name="adls_sales",
        azure_account_url_env_var="FAKE_ACCOUNT_URL",
        database_url=f"sqlite:///{db_path}",
        table_name="sales",
        container_name="my-container",
        blob_name="orders.csv",
    )
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,total\n1,10.0\n"})
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient", return_value=fake) as ctor:
        result = dg.materialize([asset_def])
    assert result.success
    ctor.assert_called_once_with(account_url=sas_url, credential=None)


def test_account_url_takes_precedence_over_connection_string_when_both_are_set(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    sas_url = "https://myaccount.blob.core.windows.net/?sv=2023-01-03&sig=fakesig"
    monkeypatch.setenv("FAKE_ACCOUNT_URL", sas_url)
    monkeypatch.setenv("FAKE_ADLS_CONN_STR", "fake-connection-string")
    component = mod.ADLSToDatabaseAssetComponent(
        asset_name="adls_sales",
        azure_account_url_env_var="FAKE_ACCOUNT_URL",
        connection_string_env_var="FAKE_ADLS_CONN_STR",
        database_url=f"sqlite:///{db_path}",
        table_name="sales",
        container_name="my-container",
        blob_name="orders.csv",
    )
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,total\n1,10.0\n"})
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient", return_value=fake) as ctor, \
         patch("azure.storage.blob.BlobServiceClient.from_connection_string") as from_conn_str:
        result = dg.materialize([asset_def])
    assert result.success
    ctor.assert_called_once_with(account_url=sas_url, credential=None)
    from_conn_str.assert_not_called()


def test_account_url_alone_passes_construction_validation(mod, tmp_path):
    """No connection_string_env_var / account_name pairs at all -- account_url alone is a
    sufficient auth combination on its own."""
    mod.ADLSToDatabaseAssetComponent(
        asset_name="adls_sales",
        azure_account_url_env_var="FAKE_ACCOUNT_URL",
        database_url=f"sqlite:///{tmp_path / 'test.db'}",
        table_name="sales",
    )


def test_row_delimiter_splits_on_a_custom_single_char_terminator(mod, tmp_path, monkeypatch):
    db_path = tmp_path / "test.db"
    # Old-Mac-style line endings: bare '\r', no '\n' at all.
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,total\r1,10.0\r2,20.0\r"})
    component = _make_component(
        mod, db_path, monkeypatch, container_name="my-container", blob_name="orders.csv",
        row_delimiter="\r",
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


def test_row_delimiter_longer_than_one_char_raises_a_clear_error_at_construction(mod, tmp_path):
    """Confirmed live: pandas' own read_csv(lineterminator=...) only supports a single
    character. This component raises that restriction up front at construction time instead
    of letting a run fail deep inside pandas."""
    with pytest.raises(Exception, match="row_delimiter must be a single character"):
        _make_component_direct(mod, tmp_path, row_delimiter="\r\n")


def _make_component_direct(mod, tmp_path, **overrides):
    kwargs = dict(
        asset_name="adls_sales",
        connection_string_env_var="FAKE_ADLS_CONN_STR",
        database_url=f"sqlite:///{tmp_path / 'test.db'}",
        table_name="sales",
    )
    kwargs.update(overrides)
    return mod.ADLSToDatabaseAssetComponent(**kwargs)


def test_null_value_without_read_as_text_no_longer_flips_a_leading_zero_column_to_numeric(mod, tmp_path, monkeypatch):
    """Real bug, now fixed: a null-marker token ('MISSING') that isn't itself numeric-looking
    used to be what blocked pandas from treating the 'id' column as fully numeric. Once
    null_value='MISSING' turned that token into NaN, the blocker was gone and pandas inferred
    the column as float -- so '001'/'002' became 1.0/2.0, silently losing their leading zeros.
    This component now detects exactly that case at read time (re-reads the raw text and
    checks whether any cell pandas coerced to a number was actually zero-padded) and restores
    the affected column to its original text, WITHOUT needing dtype_mapping and without forcing
    every other column to text too (see the next test: 'amount', a genuinely numeric column
    with no zero-padding, still gets normal numeric inference)."""
    db_path = tmp_path / "test.db"
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,amount\n001,100\n002,200\nMISSING,300\n"})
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
    assert df["id"].tolist()[:2] == ["001", "002"]  # leading zeros preserved, no dtype_mapping needed
    assert pd.isna(df["id"].iloc[2])  # the null_value match itself still becomes null, as expected
    assert df["amount"].tolist() == [100, 200, 300]  # genuinely numeric column: normal inference, untouched


def test_dtype_mapping_combined_with_null_value_preserves_the_leading_zero_column(mod, tmp_path, monkeypatch):
    """The documented fix for the above interaction: pin the specific text-shaped column with
    dtype_mapping so it stays a string, while null_value still substitutes nulls and every
    OTHER column still gets normal numeric inference. Confirmed live that pandas accepts a
    per-column dtype dict together with na_values before relying on it here."""
    db_path = tmp_path / "test.db"
    fake = FakeBlobServiceClient({"my-container/orders.csv": "id,amount\n001,100\n002,200\nMISSING,300\n"})
    component = _make_component(
        mod, db_path, monkeypatch, container_name="my-container", blob_name="orders.csv",
        null_value="MISSING", dtype_mapping='{"id": "str"}',
    )
    _install_fake_azure_module(monkeypatch)
    asset_def = component.build_defs(context=None).assets[0]
    with patch("azure.storage.blob.BlobServiceClient.from_connection_string", return_value=fake):
        result = dg.materialize([asset_def])
    assert result.success
    engine = create_engine(f"sqlite:///{db_path}")
    df = pd.read_sql("select * from sales", engine)
    assert df["id"].tolist()[:2] == ["001", "002"]  # leading zeros preserved
    assert pd.isna(df["id"].iloc[2])  # null_value match still becomes null
    assert df["amount"].tolist() == [100, 200, 300]  # other column still gets normal numeric inference

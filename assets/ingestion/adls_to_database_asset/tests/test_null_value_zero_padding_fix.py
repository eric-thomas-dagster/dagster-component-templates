"""Real reported bug, now fixed: with null_value set and read_as_text off, a zero-padded text
column (e.g. '001') could silently become a number (1.0), losing the padding, because setting
null_value removes the non-numeric token that was blocking pandas' own numeric inference for
that column (see component.py's null_value field description and _restore_zero_padded_columns
for the full mechanism). These tests exercise _restore_zero_padded_columns directly (unit-level)
and through a real end-to-end materialize (same FakeBlobServiceClient / real-temp-file-SQLite
convention as the rest of this component's tests)."""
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


# ─── unit-level: _restore_zero_padded_columns directly ──────────────────────────────────────────


def test_restores_only_the_column_that_actually_has_zero_padding(mod):
    csv_bytes = b"id,amount,note\n001,100,hi\n002,200,bye\nMISSING,300,ok\n"
    csv_kwargs = {"delimiter": ",", "header": 0, "na_values": ["MISSING"]}
    df = pd.read_csv(__import__("io").BytesIO(csv_bytes), **csv_kwargs)
    assert df["id"].tolist()[:2] == [1.0, 2.0]  # confirm the bug reproduces before the fix runs

    fixed = mod._restore_zero_padded_columns(df, csv_bytes, csv_kwargs, dtype_mapping=None)
    assert fixed["id"].tolist()[:2] == ["001", "002"]
    assert pd.isna(fixed["id"].iloc[2])
    assert fixed["amount"].tolist() == [100, 200, 300]  # genuinely numeric, untouched
    assert fixed["note"].tolist() == ["hi", "bye", "ok"]  # already text, untouched


def test_a_plain_numeric_column_with_no_zero_padding_is_left_alone(mod):
    """'1'/'2' (no leading zero) becoming int is NOT the bug -- no information is lost, so this
    must NOT be "restored" to text; only genuinely zero-padded values trigger the fix."""
    csv_bytes = b"id,code\n1,MISSING\n2,5\n"
    csv_kwargs = {"delimiter": ",", "header": 0, "na_values": ["MISSING"]}
    df = pd.read_csv(__import__("io").BytesIO(csv_bytes), **csv_kwargs)
    fixed = mod._restore_zero_padded_columns(df, csv_bytes, csv_kwargs, dtype_mapping=None)
    assert fixed["id"].tolist() == [1, 2]  # left as numeric -- no padding, nothing lost


def test_negative_zero_padded_values_are_also_protected(mod):
    csv_bytes = b"id,amount\n-001,100\n-002,200\nMISSING,300\n"
    csv_kwargs = {"delimiter": ",", "header": 0, "na_values": ["MISSING"]}
    df = pd.read_csv(__import__("io").BytesIO(csv_bytes), **csv_kwargs)
    fixed = mod._restore_zero_padded_columns(df, csv_bytes, csv_kwargs, dtype_mapping=None)
    assert fixed["id"].tolist()[:2] == ["-001", "-002"]


def test_a_column_already_pinned_by_dtype_mapping_is_skipped(mod):
    """dtype_mapping already forced this column to str -- it's not a numeric dtype at all, so
    there's nothing for the auto-detection to "restore"; confirms no interference/double-work."""
    csv_bytes = b"id,amount\n001,100\n002,200\nMISSING,300\n"
    csv_kwargs = {"delimiter": ",", "header": 0, "na_values": ["MISSING"], "dtype": {"id": "str"}}
    df = pd.read_csv(__import__("io").BytesIO(csv_bytes), **csv_kwargs)
    assert df["id"].tolist()[:2] == ["001", "002"]  # dtype_mapping already protected it
    fixed = mod._restore_zero_padded_columns(df, csv_bytes, csv_kwargs, dtype_mapping={"id": "str"})
    assert fixed["id"].tolist()[:2] == ["001", "002"]
    assert fixed["amount"].tolist() == [100, 200, 300]


# ─── end-to-end: real materialize through the asset, same convention as sibling test files ──────


def test_end_to_end_leading_zero_column_survives_a_real_materialize(mod, tmp_path, monkeypatch):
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
    assert df["id"].tolist()[:2] == ["001", "002"]
    assert pd.isna(df["id"].iloc[2])
    assert df["amount"].tolist() == [100, 200, 300]

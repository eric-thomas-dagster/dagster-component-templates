"""Tests for SQLToDatabaseAssetComponent's column_mapping_mode ('mapped_only' allow-list vs
the default 'rename_and_keep_all') and pre_copy_script (ADF Copy activity Sink "Pre-copy
script" parity, matching adls_to_database_asset's own pre_copy_script). Real temp-file
SQLite databases for both source and destination, same conventions as
test_sql_to_database_asset.py -- no mocking.
"""
import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from .conftest import load_component_module
from .test_sql_to_database_asset import _make_component, _materialize, _row_count


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def src_db(tmp_path):
    db_path = tmp_path / "src.db"
    engine = create_engine(f"sqlite:///{db_path}")
    df = pd.DataFrame({
        "id": [1, 2],
        "CustName": ["Alice", "Bob"],
        "CustEmail": ["alice@example.com", "bob@example.com"],
    })
    df.to_sql("customers", engine, index=False)
    engine.dispose()
    return f"sqlite:///{db_path}"


def test_rename_and_keep_all_is_the_default(mod, src_db, tmp_path, monkeypatch):
    dst_url = f"sqlite:///{tmp_path / 'dst.db'}"
    component = _make_component(
        mod, src_db, dst_url, monkeypatch,
        source_table="customers", destination_table="customers_sink",
        column_mapping={"CustName": "customer_name"},
    )
    result = _materialize(component)
    assert result.success
    engine = create_engine(dst_url)
    df = pd.read_sql("select * from customers_sink", engine)
    assert set(df.columns) == {"id", "customer_name", "CustEmail"}


def test_mapped_only_drops_every_unmapped_column(mod, src_db, tmp_path, monkeypatch):
    dst_url = f"sqlite:///{tmp_path / 'dst.db'}"
    component = _make_component(
        mod, src_db, dst_url, monkeypatch,
        source_table="customers", destination_table="customers_sink",
        column_mapping={"CustName": "customer_name", "CustEmail": "customer_email"},
        column_mapping_mode="mapped_only",
    )
    result = _materialize(component)
    assert result.success
    engine = create_engine(dst_url)
    df = pd.read_sql("select * from customers_sink", engine)
    assert set(df.columns) == {"customer_name", "customer_email"}
    assert "id" not in df.columns


def test_mapped_only_with_no_column_mapping_has_no_effect(mod, src_db, tmp_path, monkeypatch):
    dst_url = f"sqlite:///{tmp_path / 'dst.db'}"
    component = _make_component(
        mod, src_db, dst_url, monkeypatch,
        source_table="customers", destination_table="customers_sink",
        column_mapping_mode="mapped_only",
    )
    result = _materialize(component)
    assert result.success
    assert _row_count(dst_url, "customers_sink") == 2


def test_pre_copy_script_runs_once_before_first_write(mod, src_db, tmp_path, monkeypatch):
    dst_url = f"sqlite:///{tmp_path / 'dst.db'}"
    dst_engine = create_engine(dst_url)
    with dst_engine.begin() as conn:
        conn.execute(text("CREATE TABLE customers_sink (id INTEGER, CustName TEXT, CustEmail TEXT)"))
        conn.execute(text("INSERT INTO customers_sink VALUES (99, 'Stale', 'stale@example.com')"))
    dst_engine.dispose()

    component = _make_component(
        mod, src_db, dst_url, monkeypatch,
        source_table="customers", destination_table="customers_sink",
        pre_copy_script="DELETE FROM customers_sink",
    )
    result = _materialize(component)
    assert result.success
    assert _row_count(dst_url, "customers_sink") == 2  # stale row gone, only the fresh 2 remain


def test_pre_copy_script_skipped_entirely_in_dry_run(mod, src_db, tmp_path, monkeypatch):
    dst_url = f"sqlite:///{tmp_path / 'dst.db'}"
    dst_engine = create_engine(dst_url)
    with dst_engine.begin() as conn:
        conn.execute(text("CREATE TABLE customers_sink (id INTEGER, CustName TEXT, CustEmail TEXT)"))
        conn.execute(text("INSERT INTO customers_sink VALUES (99, 'Stale', 'stale@example.com')"))
    dst_engine.dispose()

    component = _make_component(
        mod, src_db, dst_url, monkeypatch,
        source_table="customers", destination_table="customers_sink",
        pre_copy_script="DELETE FROM customers_sink",
        dry_run=True,
    )
    result = _materialize(component)
    assert result.success
    assert _row_count(dst_url, "customers_sink") == 1  # untouched -- dry_run never connects

"""Hooli feedback item 1: receipts_db_path is a plain SQLite file, lost on every redeploy on
Dagster+ Hybrid (agent runs/sensors land on different pods). receipts_sql_url_env_var is the
alternative -- writes through a real SQLAlchemy engine instead. These tests exercise the REAL
SQLAlchemy code path (a real file reached through a sqlalchemy `sqlite:///`/`duckdb:///` URL, not
a mock) end to end through HybridKnowledgeSearchResource.search()/record_feedback(), then verify
the rows by reading the same file directly -- proving the writer actually commits."""
import os
import sqlite3

import pytest

from .conftest import load_component_module
from .test_receipts import _hit, _patch_vector_internals, _resource


@pytest.fixture()
def mod():
    return load_component_module()


def test_sql_receipt_writer_creates_tables_and_round_trips(mod, tmp_path):
    db_file = tmp_path / "sql_receipts.sqlite3"
    os.environ["_TEST_HKSS_SQL_URL"] = f"sqlite:///{db_file}"
    try:
        writer = mod._SqlReceiptWriter("_TEST_HKSS_SQL_URL")
        receipt_id = writer.record_retrieval(
            context_name="kb", items=[{"item_id": "c1", "source_asset_key": "kb_asset", "rank": 0, "score": 0.9}],
            eligible_count=1, query_hash="abc123",
        )
        writer.record_outcome(receipt_id, signal="thumbs_up")
        assert writer.counts() == {"retrievals": 1, "outcomes": 1}
    finally:
        os.environ.pop("_TEST_HKSS_SQL_URL", None)

    conn = sqlite3.connect(str(db_file))
    try:
        assert conn.execute("SELECT COUNT(*) FROM context_receipts").fetchone()[0] == 1
        pk_cols = [row[1] for row in conn.execute("PRAGMA table_info(context_receipts)") if row[5]]
        assert pk_cols == ["receipt_id"]
    finally:
        conn.close()


def test_sql_receipt_writer_against_duckdb_uses_generic_multi_dialect_ddl(mod, tmp_path):
    pytest.importorskip("duckdb_engine")
    db_file = tmp_path / "receipts.duckdb"
    os.environ["_TEST_HKSS_DUCKDB_URL"] = f"duckdb:///{db_file}"
    try:
        writer = mod._SqlReceiptWriter("_TEST_HKSS_DUCKDB_URL")
        assert writer._dialect == "duckdb"
        receipt_id = writer.record_retrieval(context_name="kb", items=[{"item_id": "c1", "rank": 0, "score": 0.9}])
        writer.record_outcome(receipt_id, signal="thumbs_down")
        assert writer.counts() == {"retrievals": 1, "outcomes": 1}
    finally:
        os.environ.pop("_TEST_HKSS_DUCKDB_URL", None)


def test_build_receipt_writer_rejects_both_db_path_and_sql_url(mod, tmp_path):
    with pytest.raises(ValueError, match="at most one of"):
        mod._build_receipt_writer(db_path=str(tmp_path / "x.sqlite3"), sql_url_env_var="SOME_ENV_VAR")


def test_build_receipt_writer_returns_none_when_neither_set(mod):
    assert mod._build_receipt_writer() is None


def test_search_and_record_feedback_end_to_end_through_sql_backend(mod, monkeypatch, tmp_path):
    hits = [_hit("c1"), _hit("c2")]
    _patch_vector_internals(monkeypatch, mod, hits)
    db_file = tmp_path / "e2e.sqlite3"
    monkeypatch.setenv("_TEST_HKSS_SQL_URL_E2E", f"sqlite:///{db_file}")

    resource = _resource(mod, receipts_sql_url_env_var="_TEST_HKSS_SQL_URL_E2E")
    result = resource.search("q", mode="vector")
    assert "receipt_id" in result
    resource.record_feedback(result["receipt_id"], "thumbs_down")

    conn = sqlite3.connect(str(db_file))
    try:
        assert conn.execute("SELECT COUNT(*) FROM context_receipts").fetchone()[0] == 1
        row = conn.execute("SELECT payload_json FROM context_receipt_events WHERE event_type = 'outcome'").fetchone()
        assert "thumbs_down" in row[0]
    finally:
        conn.close()


def test_search_without_any_receipts_config_is_unchanged(mod, monkeypatch):
    hits = [_hit("c1")]
    _patch_vector_internals(monkeypatch, mod, hits)
    resource = _resource(mod)
    result = resource.search("q", mode="vector")
    assert "receipt_id" not in result

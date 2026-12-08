"""Hooli feedback item 1: receipts_db_path is a plain SQLite file, lost on every redeploy on
Dagster+ Hybrid (agent runs/sensors land on different pods). receipts_sql_url_env_var is the
alternative -- writes through a real SQLAlchemy engine instead. These tests exercise the REAL
SQLAlchemy code path (a real sqlite3 file reached through a sqlalchemy `sqlite:///` URL, not a
mock) end to end through KnowledgeSearchResource.search()/record_feedback(), then verify the rows
by reading the same file with a plain sqlite3 connection -- proving the writer actually commits,
not just that it doesn't raise."""
import os
import sqlite3

import pytest

from .test_receipts import _hit, _patch_search_internals


def test_sql_receipt_writer_creates_tables_and_round_trips(mod, tmp_path):
    db_file = tmp_path / "sql_receipts.sqlite3"
    os.environ["_TEST_KSS_SQL_URL"] = f"sqlite:///{db_file}"
    try:
        writer = mod._SqlReceiptWriter("_TEST_KSS_SQL_URL")
        receipt_id = writer.record_retrieval(
            context_name="kb", items=[{"item_id": "c1", "source_asset_key": "kb_asset", "rank": 0, "score": 0.9}],
            eligible_count=1, query_hash="abc123",
        )
        writer.record_outcome(receipt_id, signal="thumbs_up")
        assert writer.counts() == {"retrievals": 1, "outcomes": 1}
    finally:
        os.environ.pop("_TEST_KSS_SQL_URL", None)

    # Read back with a plain sqlite3 connection -- proves the writer actually committed real rows
    # to the real file, with the PRIMARY KEY/UNIQUE constraints context_receipt_store itself uses.
    conn = sqlite3.connect(str(db_file))
    try:
        assert conn.execute("SELECT COUNT(*) FROM context_receipts").fetchone()[0] == 1
        assert conn.execute("SELECT item_id FROM context_receipt_items").fetchone()[0] == "c1"
        assert conn.execute("SELECT COUNT(*) FROM context_receipt_events WHERE event_type = 'outcome'").fetchone()[0] == 1
        cols = {row[1] for row in conn.execute("PRAGMA table_info(context_item_scores)")}
        assert "item_id" in cols
        pk_cols = [row[1] for row in conn.execute("PRAGMA table_info(context_receipts)") if row[5]]  # row[5] = pk index
        assert pk_cols == ["receipt_id"]
    finally:
        conn.close()


def test_sql_receipt_writer_rejects_unset_env_var(mod):
    os.environ.pop("_TEST_KSS_SQL_URL_UNSET", None)
    with pytest.raises(ValueError, match="is not set"):
        mod._SqlReceiptWriter("_TEST_KSS_SQL_URL_UNSET")


def test_build_receipt_writer_rejects_both_db_path_and_sql_url(mod, tmp_path):
    with pytest.raises(ValueError, match="at most one of"):
        mod._build_receipt_writer(db_path=str(tmp_path / "x.sqlite3"), sql_url_env_var="SOME_ENV_VAR")


def test_build_receipt_writer_returns_none_when_neither_set(mod):
    assert mod._build_receipt_writer() is None


def test_search_and_record_feedback_end_to_end_through_sql_backend(mod, monkeypatch, tmp_path):
    """The exact previously-broken production path: a search records a retrieval, record_feedback
    records a thumbs_up/thumbs_down -- both through receipts_sql_url_env_var instead of
    receipts_db_path, landing in a real (sqlite-backed, for this test) SQL database."""
    hits = [_hit("c1"), _hit("c2")]
    _patch_search_internals(monkeypatch, mod, hits)
    db_file = tmp_path / "e2e.sqlite3"
    monkeypatch.setenv("_TEST_KSS_SQL_URL_E2E", f"sqlite:///{db_file}")

    resource = mod.KnowledgeSearchResource(
        provider="chromadb", collection_name="kb", receipts_sql_url_env_var="_TEST_KSS_SQL_URL_E2E",
    )
    result = resource.search("q")
    assert "receipt_id" in result
    resource.record_feedback(result["receipt_id"], "thumbs_down")

    conn = sqlite3.connect(str(db_file))
    try:
        assert conn.execute("SELECT COUNT(*) FROM context_receipts").fetchone()[0] == 1
        row = conn.execute(
            "SELECT payload_json FROM context_receipt_events WHERE event_type = 'outcome'"
        ).fetchone()
        assert "thumbs_down" in row[0]
    finally:
        conn.close()


def test_sql_receipt_writer_against_duckdb_uses_generic_multi_dialect_ddl(mod, tmp_path):
    """sqlite is special-cased (PK-constrained DDL, see _ensure_tables); every OTHER dialect this
    field actually targets in production (Postgres/MySQL/Snowflake/Databricks/DuckDB) goes through
    the generic canonical receipt_table_ddl() instead -- this proves that path for real against a
    real DuckDB file (duckdb-engine), not a mock."""
    pytest.importorskip("duckdb_engine")
    db_file = tmp_path / "receipts.duckdb"
    os.environ["_TEST_KSS_DUCKDB_URL"] = f"duckdb:///{db_file}"
    try:
        writer = mod._SqlReceiptWriter("_TEST_KSS_DUCKDB_URL")
        assert writer._dialect == "duckdb"
        receipt_id = writer.record_retrieval(
            context_name="kb", items=[{"item_id": "c1", "source_asset_key": "kb_asset", "rank": 0, "score": 0.9}],
            eligible_count=1,
        )
        writer.record_outcome(receipt_id, signal="thumbs_up")
        assert writer.counts() == {"retrievals": 1, "outcomes": 1}
        # ensure_tables is idempotent (CREATE TABLE IF NOT EXISTS) -- a second writer against the
        # same file must not raise on re-creation.
        mod._SqlReceiptWriter("_TEST_KSS_DUCKDB_URL")
    finally:
        os.environ.pop("_TEST_KSS_DUCKDB_URL", None)


def test_search_without_any_receipts_config_is_unchanged(mod, monkeypatch):
    """Back-compat: omitting receipts_db_path AND receipts_sql_url_env_var behaves exactly as
    before -- no receipt_id, no writer constructed at all."""
    hits = [_hit("c1")]
    _patch_search_internals(monkeypatch, mod, hits)
    resource = mod.KnowledgeSearchResource(provider="chromadb", collection_name="kb")
    result = resource.search("q")
    assert "receipt_id" not in result

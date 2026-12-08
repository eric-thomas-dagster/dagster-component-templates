"""Hooli feedback item 2: receipts_db_path is SQLite-only -- lost on every redeploy on Dagster+
Hybrid. receipts_sql_url_env_var is the alternative, exercising the REAL SQLAlchemy code path
(a real sqlite3 file reached through a sqlalchemy `sqlite:///` URL, not a mock) through the same
module-level functions build_defs calls."""
import os
import sqlite3

import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _seed_context_receipts_via_sql(db_file, rows):
    """rows: [(receipt_id, dagster_run_id), ...]."""
    conn = sqlite3.connect(str(db_file))
    conn.execute("CREATE TABLE context_receipts (receipt_id TEXT, dagster_run_id TEXT)")
    conn.executemany("INSERT INTO context_receipts VALUES (?, ?)", rows)
    conn.execute("CREATE TABLE context_receipt_events (event_id TEXT, receipt_id TEXT, event_type TEXT, occurred_at TEXT, payload_json TEXT)")
    conn.commit()
    conn.close()


def test_record_message_links_and_receipt_ids_for_message_round_trip_through_sql(mod, tmp_path):
    db_file = tmp_path / "sql.sqlite3"
    env_var = "_TEST_SLACK_REPLY_SQL_URL"
    os.environ[env_var] = f"sqlite:///{db_file}"
    try:
        mod.record_message_links(None, ["r1"], platform="slack", channel="C1", message_ts="100.001", sql_url_env_var=env_var)
        ids = mod.receipt_ids_for_message(None, platform="slack", channel="C1", message_ts="100.001", sql_url_env_var=env_var)
        assert ids == ["r1"]
        recent = mod.recent_message_links(None, platform="slack", limit=10, sql_url_env_var=env_var)
        assert recent == [{"channel": "C1", "message_ts": "100.001"}]
    finally:
        os.environ.pop(env_var, None)


def test_receipt_ids_for_run_and_record_outcome_through_sql(mod, tmp_path):
    db_file = tmp_path / "sql2.sqlite3"
    env_var = "_TEST_SLACK_REPLY_SQL_URL_2"
    os.environ[env_var] = f"sqlite:///{db_file}"
    try:
        _seed_context_receipts_via_sql(db_file, [("r1", "run-a"), ("r2", "run-a")])
        ids = mod.receipt_ids_for_run(None, "run-a", sql_url_env_var=env_var)
        assert ids == ["r1", "r2"]  # oldest first
        mod.record_outcome(None, "r2", signal="thumbs_up", outcome_ref="jane@co.com", sql_url_env_var=env_var)
        conn = sqlite3.connect(str(db_file))
        row = conn.execute("SELECT payload_json FROM context_receipt_events WHERE receipt_id = 'r2'").fetchone()
        conn.close()
        assert '"signal":"thumbs_up"' in row[0]
    finally:
        os.environ.pop(env_var, None)


def test_receipt_ids_for_run_returns_empty_when_table_missing_through_sql(mod, tmp_path):
    db_file = tmp_path / "empty.sqlite3"
    env_var = "_TEST_SLACK_REPLY_SQL_URL_EMPTY"
    os.environ[env_var] = f"sqlite:///{db_file}"
    try:
        assert mod.receipt_ids_for_run(None, "run-a", sql_url_env_var=env_var) == []
    finally:
        os.environ.pop(env_var, None)


def test_record_outcome_unknown_receipt_is_a_no_op_through_sql(mod, tmp_path):
    db_file = tmp_path / "sql3.sqlite3"
    env_var = "_TEST_SLACK_REPLY_SQL_URL_3"
    os.environ[env_var] = f"sqlite:///{db_file}"
    try:
        _seed_context_receipts_via_sql(db_file, [])
        mod.record_outcome(None, "does-not-exist", signal="thumbs_up", sql_url_env_var=env_var)  # must not raise
        conn = sqlite3.connect(str(db_file))
        assert conn.execute("SELECT COUNT(*) FROM context_receipt_events").fetchone()[0] == 0
        conn.close()
    finally:
        os.environ.pop(env_var, None)


def test_rejects_unset_env_var(mod):
    os.environ.pop("_TEST_SLACK_REPLY_SQL_URL_UNSET", None)
    with pytest.raises(ValueError, match="is not set"):
        mod.record_message_links(
            None, ["r1"], platform="slack", channel="C1", message_ts="1", sql_url_env_var="_TEST_SLACK_REPLY_SQL_URL_UNSET",
        )

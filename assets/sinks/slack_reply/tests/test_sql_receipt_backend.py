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


def test_record_answer_writes_and_replaces_one_row_per_run(mod, tmp_path):
    db_file = tmp_path / "answers.sqlite3"
    env_var = "_TEST_SLACK_REPLY_SQL_URL_ANSWERS"
    os.environ[env_var] = f"sqlite:///{db_file}"
    try:
        kw = dict(asked_by="jane@co.com", receipt_ids=["r1", "r2"], channel_ref="C1/1.2", run_id="run-a", sql_url_env_var=env_var)
        mod.record_answer(question="How do I partition?", answer="first try", **kw)
        mod.record_answer(question="How do I partition?", answer="Use a partitions_def.", **kw)  # re-executed run
        conn = sqlite3.connect(str(db_file))
        rows = conn.execute("SELECT answer_id, channel, asked_by, question, answer, receipt_ids, source_ref FROM answer_log").fetchall()
        conn.close()
        assert rows == [("slack-run-a", "slack", "jane@co.com", "How do I partition?", "Use a partitions_def.", '["r1", "r2"]', "C1/1.2")]
    finally:
        os.environ.pop(env_var, None)


def test_question_read_back_from_root_or_thread_reply(mod):
    class Client:
        def conversations_history(self, **kw):
            return {"messages": [{"ts": kw["latest"], "text": "root question"}]}

        def conversations_replies(self, **kw):  # Slack always returns the thread's parent first
            return {"messages": [{"ts": kw["ts"], "text": "root question"}, {"ts": kw["latest"], "text": "follow-up"}]}

    assert mod._slack_message_text(Client(), "C1", "1.0", "1.0") == "root question"
    assert mod._slack_message_text(Client(), "C1", "1.0", "2.0") == "follow-up"
    assert mod._slack_message_text(Client(), "C1", "1.0", None) is None


def test_log_answers_needs_a_sql_store(mod):
    with pytest.raises(Exception, match="log_answers needs"):
        mod.SlackReplyComponent(asset_name="r", upstream_asset_key="a", log_answers=True)

"""Real reported bug (item 3 of the Hooli feedback doc against 0.10.211): when this server's
own _ReceiptWriter creates the sqlite receipts file FIRST (CREATE TABLE IF NOT EXISTS, via the
shared canonical receipt_table_ddl() -- no PRIMARY KEY/UNIQUE constraints), a real
ContextReceiptStore pointed at the SAME file later has its own CREATE TABLE IF NOT EXISTS silently
no-op against the already-unconstrained table, and ContextReceiptStore.refresh_item_scores's own
ON CONFLICT(item_id) then fails with sqlite3.OperationalError: ON CONFLICT clause does not match
any PRIMARY KEY or UNIQUE constraint. Proven end-to-end here against the REAL ContextReceiptStore
class (loaded from resources/context_receipt_store/component.py by path, same cross-file loading
convention test_drift.py already uses for drift-checking this same component), not a re-derived
copy of its SQL."""
import importlib.util
import sqlite3
from pathlib import Path

import pytest

CONTEXT_RECEIPT_STORE_PY = Path(__file__).resolve().parents[4] / "resources" / "context_receipt_store" / "component.py"


def _load_context_receipt_store_module():
    spec = importlib.util.spec_from_file_location("context_receipt_store_for_schema_check", CONTEXT_RECEIPT_STORE_PY)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_a_table_created_by_this_writer_first_still_accepts_context_receipt_stores_on_conflict_upsert(mod, tmp_path):
    db_path = str(tmp_path / "receipts.sqlite3")

    # This server's own writer creates the file first (exactly the order Hooli's loop hits: the
    # search server runs before any ContextReceiptStoreComponent resource touches the same file).
    writer = mod._ReceiptWriter(db_path)
    receipt_id = writer.record_retrieval(context_name="kb", items=[{"item_id": "chunk-1", "rank": 0, "score": 0.9}])
    writer.record_outcome(receipt_id, signal="thumbs_up")

    crs_mod = _load_context_receipt_store_module()
    store = crs_mod.ContextReceiptStore(db_path)
    # Before the fix, this raised sqlite3.OperationalError: ON CONFLICT clause does not match any
    # PRIMARY KEY or UNIQUE constraint, because context_item_scores had no PRIMARY KEY on item_id.
    n = store.refresh_item_scores(prior_strength=0)
    assert n == 1
    assert store.get_item_scores(["chunk-1"])["chunk-1"]["prior"] == pytest.approx(1.0)


def test_sqlite_ddl_declares_the_same_primary_keys_context_receipt_store_itself_uses(mod):
    ddl = "\n".join(mod._sqlite_receipt_table_ddl_with_keys())
    assert "context_receipts" in ddl and "receipt_id TEXT PRIMARY KEY" in ddl
    assert "item_id TEXT PRIMARY KEY" in ddl  # context_item_scores -- the column refresh_item_scores's ON CONFLICT targets
    assert "PRIMARY KEY (receipt_id, item_id, rank)" in ddl  # context_receipt_items
    assert "PRIMARY KEY (receipt_id, item_id)" in ddl  # context_receipt_excluded
    assert "event_id TEXT PRIMARY KEY" in ddl  # context_receipt_events


def test_tables_created_this_way_still_round_trip_through_this_writer_itself(mod, tmp_path):
    """Sanity check: the PRIMARY KEY fix must not break this writer's own normal usage."""
    db_path = str(tmp_path / "receipts.sqlite3")
    writer = mod._ReceiptWriter(db_path)
    receipt_id = writer.record_retrieval(context_name="kb", items=[{"item_id": "a", "rank": 0, "score": 0.5}])
    writer.record_outcome(receipt_id, signal="thumbs_down")
    assert writer.counts() == {"retrievals": 1, "outcomes": 1}

    # A second receipt with the same item re-ranked/re-scored must still insert cleanly (not collide
    # on the new (receipt_id, item_id, rank) PRIMARY KEY, since receipt_id differs per search).
    receipt_id_2 = writer.record_retrieval(context_name="kb", items=[{"item_id": "a", "rank": 0, "score": 0.6}])
    assert receipt_id_2 != receipt_id


def test_duplicate_item_at_two_ranks_in_the_same_receipt_is_rejected_not_silently_dropped(mod, tmp_path):
    """The new PRIMARY KEY (receipt_id, item_id, rank) allows the same item at two DIFFERENT ranks
    within one receipt (not expected in practice, but not a logical impossibility either) and must
    only reject a true full duplicate (same receipt_id, item_id, AND rank)."""
    db_path = str(tmp_path / "receipts.sqlite3")
    writer = mod._ReceiptWriter(db_path)
    # Same item at two different ranks: allowed (distinct primary keys).
    writer.record_retrieval(context_name="kb", items=[{"item_id": "a", "rank": 0, "score": 0.9}, {"item_id": "a", "rank": 1, "score": 0.1}])

    # A literal duplicate (same receipt_id, item_id, rank) can only happen via a direct low-level
    # insert (record_retrieval always assigns a fresh receipt_id) -- confirm the constraint itself
    # is real and enforced, not just declared.
    with writer._connect() as conn:
        conn.execute("INSERT INTO context_receipt_items (receipt_id, item_id, rank) VALUES ('r1', 'x', 0)")
    with pytest.raises(sqlite3.IntegrityError):
        with writer._connect() as conn:
            conn.execute("INSERT INTO context_receipt_items (receipt_id, item_id, rank) VALUES ('r1', 'x', 0)")

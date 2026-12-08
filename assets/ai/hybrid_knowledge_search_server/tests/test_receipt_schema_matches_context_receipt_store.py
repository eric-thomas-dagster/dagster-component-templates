"""Real reported bug (item 3 of the Hooli feedback doc against 0.10.211): when this server's
own _ReceiptWriter creates the sqlite receipts file FIRST (CREATE TABLE IF NOT EXISTS, via the
shared canonical receipt_table_ddl() -- no PRIMARY KEY/UNIQUE constraints), a real
ContextReceiptStore pointed at the SAME file later has its own CREATE TABLE IF NOT EXISTS silently
no-op against the already-unconstrained table, and ContextReceiptStore.refresh_item_scores's own
ON CONFLICT(item_id) then fails with sqlite3.OperationalError: ON CONFLICT clause does not match
any PRIMARY KEY or UNIQUE constraint. Proven end-to-end here against the REAL ContextReceiptStore
class (loaded from resources/context_receipt_store/component.py by path), not a re-derived copy
of its SQL. Mirrors knowledge_search_server's own test of the same fix (it has the identical
_ReceiptWriter, copied per this repo's self-contained-component convention)."""
import importlib.util
import sqlite3
from pathlib import Path

import pytest

from .conftest import load_component_module

CONTEXT_RECEIPT_STORE_PY = Path(__file__).resolve().parents[4] / "resources" / "context_receipt_store" / "component.py"


@pytest.fixture()
def mod():
    return load_component_module()


def _load_context_receipt_store_module():
    spec = importlib.util.spec_from_file_location("context_receipt_store_for_schema_check_hybrid", CONTEXT_RECEIPT_STORE_PY)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_a_table_created_by_this_writer_first_still_accepts_context_receipt_stores_on_conflict_upsert(mod, tmp_path):
    db_path = str(tmp_path / "receipts.sqlite3")

    writer = mod._ReceiptWriter(db_path)
    receipt_id = writer.record_retrieval(context_name="kb", items=[{"item_id": "chunk-1", "rank": 0, "score": 0.9}])
    writer.record_outcome(receipt_id, signal="thumbs_up")

    crs_mod = _load_context_receipt_store_module()
    store = crs_mod.ContextReceiptStore(db_path)
    n = store.refresh_item_scores(prior_strength=0)
    assert n == 1
    assert store.get_item_scores(["chunk-1"])["chunk-1"]["prior"] == pytest.approx(1.0)


def test_sqlite_ddl_declares_the_same_primary_keys_context_receipt_store_itself_uses(mod):
    ddl = "\n".join(mod._sqlite_receipt_table_ddl_with_keys())
    assert "receipt_id TEXT PRIMARY KEY" in ddl
    assert "item_id TEXT PRIMARY KEY" in ddl
    assert "PRIMARY KEY (receipt_id, item_id, rank)" in ddl
    assert "PRIMARY KEY (receipt_id, item_id)" in ddl
    assert "event_id TEXT PRIMARY KEY" in ddl


def test_tables_created_this_way_still_round_trip_through_this_writer_itself(mod, tmp_path):
    db_path = str(tmp_path / "receipts.sqlite3")
    writer = mod._ReceiptWriter(db_path)
    receipt_id = writer.record_retrieval(context_name="kb", items=[{"item_id": "a", "rank": 0, "score": 0.5}])
    writer.record_outcome(receipt_id, signal="thumbs_down")
    assert writer.counts() == {"retrievals": 1, "outcomes": 1}

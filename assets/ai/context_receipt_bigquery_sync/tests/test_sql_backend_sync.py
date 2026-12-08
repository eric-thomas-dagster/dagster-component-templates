"""ContextReceiptBigQuerySyncComponent's backend: 'sql' path (item 7: generalize the BigQuery-only sync to any SQL backend) against the
REAL ContextReceiptStore (source) and a REAL SQLite database reached through SQLAlchemy (destination) -- the same sync_receipts_sql()
code path a Snowflake/Postgres/MySQL/Databricks destination runs, only the SQLAlchemy URL differs. Nothing here mocks the DB layer."""
import sqlite3

import dagster as dg
import pytest

sqlalchemy = pytest.importorskip("sqlalchemy")

DS = ""  # sqlite: "" means the connection default (receipt_table's own documented convention)


def component(comp, **kw):
    kw.setdefault("store_resource_key", "receipts")
    kw.setdefault("backend", "sql")
    kw.setdefault("sql_url_env_var", "CTX_SYNC_TEST_DB_URL")
    kw.setdefault("dataset", DS)
    return comp.ContextReceiptBigQuerySyncComponent(**kw)


def run_asset(comp, store, db_url, monkeypatch, **kw):
    monkeypatch.setenv(kw.pop("sql_url_env_var", "CTX_SYNC_TEST_DB_URL"), db_url)
    defs = component(comp, **kw).build_defs(None)
    r = dg.materialize(list(defs.assets), resources={"receipts": store}, raise_on_error=False)
    assert r.success, [e.event_specific_data for e in r.all_events if e.is_failure]
    return r.asset_materializations_for_node(kw.get("asset_name", "context_receipt_bigquery_sync"))[0].metadata


def seed(store, n=3, prefix="r"):
    ids = []
    for i in range(n):
        ids.append(store.record_retrieval(
            context_name="kb", items=[{"item_id": f"{prefix}{i}-a", "source_asset_key": "docs", "source_version": "v1", "rank": 0, "score": 0.9}],
            excluded=[{"item_id": f"{prefix}{i}-x", "reason": "pii", "source_asset_key": "docs"}],
            caller_id="u1", purpose="support", query_hash=f"h{i}", eligible_count=2, dagster_asset_key="docs", trace_id=f"t{i}"))
    return ids


def sqlite_rows(path, table, order):
    con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in con.execute(f'SELECT * FROM "{table}" ORDER BY {order}')]
    finally:
        con.close()


def count(path, table):
    con = sqlite3.connect(path)
    try:
        return con.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
    finally:
        con.close()


def test_full_sync_round_trips_receipts_items_excluded_and_events(comp, store, tmp_path, monkeypatch):
    seed(store, n=3)
    store.record_outcome(store.find_by_source_asset("docs")[0], signal="thumbs_up")
    dest = str(tmp_path / "dest.sqlite3")
    db_url = f"sqlite:///{dest}"

    md = run_asset(comp, store, db_url, monkeypatch)

    assert count(dest, "context_receipts") == 3
    assert count(dest, "context_receipt_items") == 3
    assert count(dest, "context_receipt_excluded") == 3
    assert count(dest, "context_receipt_events") == 1  # the one outcome
    assert md["rows_context_receipts"].value == 3
    assert md["drained"].value is True
    assert md["receipt_cursor_after"].value > 0

    mine = {r["receipt_id"] for r in sqlite_rows(store.database_path, "context_receipts", "receipt_id")}
    theirs = {r["receipt_id"] for r in sqlite_rows(dest, "context_receipts", "receipt_id")}
    assert mine == theirs


def test_rerun_with_no_new_data_is_a_clean_drained_noop(comp, store, tmp_path, monkeypatch):
    seed(store, n=2)
    dest = str(tmp_path / "dest.sqlite3")
    db_url = f"sqlite:///{dest}"
    run_asset(comp, store, db_url, monkeypatch)
    before = count(dest, "context_receipts")

    md = run_asset(comp, store, db_url, monkeypatch)

    assert count(dest, "context_receipts") == before  # no duplicates
    assert md["rows_context_receipts"].value == 0
    assert md["drained"].value is True


def test_rerunning_the_same_batch_is_idempotent_not_duplicated(comp, store, store_mod, tmp_path, monkeypatch):
    """Simulates a crash between loading rows and advancing the cursor: replaying sync_receipts_sql against cursors that
    were never advanced must not duplicate receipts/items/excluded (DELETE-then-INSERT) or events (dedup by event_id)."""
    seed(store, n=2)
    store.record_outcome(store.find_by_source_asset("docs")[0], signal="thumbs_up")
    dest = str(tmp_path / "dest.sqlite3")
    engine = sqlalchemy.create_engine(f"sqlite:///{dest}")

    comp_mod = comp
    res1 = comp_mod.sync_receipts_sql(store, engine, dataset=DS, dialect="sqlite")
    res2 = comp_mod.sync_receipts_sql(store, engine, dataset=DS, dialect="sqlite")  # cursor already advanced: nothing new

    assert res1["rows_shipped"]["context_receipts"] == 2
    assert res2["rows_shipped"]["context_receipts"] == 0
    assert count(dest, "context_receipts") == 2
    assert count(dest, "context_receipt_events") == 1

    # replay the exact same batch again (as if the cursor write had crashed and never happened)
    rc0, ec0 = 0, 0
    batch = store.read_since(rc0, ec0, 1000)
    comp_mod._sql_sync_batch(engine, DS, "", "sqlite", batch)
    comp_mod._sql_sync_batch(engine, DS, "", "sqlite", batch)

    assert count(dest, "context_receipts") == 2
    assert count(dest, "context_receipt_items") == 2
    assert count(dest, "context_receipt_excluded") == 2
    assert count(dest, "context_receipt_events") == 1  # event_id dedup: not duplicated


def test_sql_dialect_is_inferred_from_the_url_scheme_when_omitted(comp):
    assert comp._infer_sql_dialect("sqlite:///x.db") == "sqlite"
    assert comp._infer_sql_dialect("postgresql://h/db") == "postgres"
    assert comp._infer_sql_dialect("postgresql+psycopg2://h/db") == "postgres"
    assert comp._infer_sql_dialect("mysql+pymysql://h/db") == "mysql"
    assert comp._infer_sql_dialect("snowflake://a/b") == "snowflake"
    assert comp._infer_sql_dialect("databricks://h") == "databricks"
    with pytest.raises(ValueError, match="could not infer"):
        comp._infer_sql_dialect("oracle://h/db")


def test_build_defs_requires_sql_url_env_var_for_backend_sql(comp):
    bad = comp.ContextReceiptBigQuerySyncComponent(store_resource_key="receipts", backend="sql", dataset=DS)
    with pytest.raises(ValueError, match="sql_url_env_var"):
        bad.build_defs(None)


def test_build_defs_requires_bigquery_resource_key_for_backend_bigquery(comp):
    bad = comp.ContextReceiptBigQuerySyncComponent(store_resource_key="receipts", backend="bigquery", dataset=DS)
    with pytest.raises(ValueError, match="bigquery_resource_key"):
        bad.build_defs(None)


def test_build_defs_rejects_unknown_backend(comp):
    bad = comp.ContextReceiptBigQuerySyncComponent(store_resource_key="receipts", backend="mongodb", dataset=DS)
    with pytest.raises(ValueError, match="backend must be"):
        bad.build_defs(None)


def test_backend_sql_asset_needs_no_bigquery_resource(comp, store, tmp_path, monkeypatch):
    """A backend: sql asset must not require a bigquery_resource_key resource at all (confirms required_resource_keys
    is backend-conditional, not the original hardcoded {store, bigquery})."""
    dest = str(tmp_path / "dest.sqlite3")
    monkeypatch.setenv("CTX_SYNC_TEST_DB_URL", f"sqlite:///{dest}")
    defs = component(comp).build_defs(None)
    asset_def = list(defs.assets)[0]
    assert "receipts" in asset_def.required_resource_keys
    assert "bigquery" not in asset_def.required_resource_keys

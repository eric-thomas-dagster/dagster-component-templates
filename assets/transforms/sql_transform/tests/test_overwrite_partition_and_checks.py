"""Tests for 2 gaps confirmed in a customer demo report
(component-feedback/2026-12-03-witron-odc-witool-site-kpis.md section 3):
sql_transform's `if_exists` was only 'replace' (drops and recreates the
WHOLE table, wiping every other partition) or 'append' (rerunning a
partition duplicates it) -- no partition-overwrite mode, so backfills and
reruns weren't idempotent. There was also no way to attach blocking/non-
blocking SQL checks to a transform.

Real SQL against a real SQLite file through the component's own SQLAlchemy
path, same convention as test_backfill_policy.py -- nothing mocked.
"""
import dagster as dg
import pandas as pd
import pytest
import sqlalchemy

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def db(tmp_path, monkeypatch):
    url = f"sqlite:///{tmp_path / 'wh.db'}"
    monkeypatch.setenv("TEST_SQL_TRANSFORM_URL", url)
    return url


def _comp(mod, **kw):
    args = dict(asset_name="out_asset", connection_url_env_var="TEST_SQL_TRANSFORM_URL")
    args.update(kw)
    return mod.SqlTransformComponent(**args)


def _dest_rows(url, table="dest", order_by="business_date"):
    eng = sqlalchemy.create_engine(url)
    try:
        with eng.begin() as conn:
            return list(conn.execute(sqlalchemy.text(f"SELECT * FROM {table} ORDER BY {order_by}")))
    finally:
        eng.dispose()


# ── if_exists='overwrite_partition': single-axis ──────────────────────────

def test_overwrite_partition_single_axis_replaces_only_that_days_rows(mod, db):
    eng = sqlalchemy.create_engine(db)
    pd.DataFrame({"business_date": ["2024-01-01", "2024-01-02"], "value": [1, 2]}).to_sql("dest", eng, index=False)
    eng.dispose()

    comp = _comp(
        mod,
        destination_table="dest",
        sql="SELECT '{{ partition_key }}' AS business_date, 99 AS value",
        if_exists="overwrite_partition",
        partition_columns={"date": "business_date"},
        partition_type="daily", partition_start="2024-01-01",
    )
    asset_def = comp.build_defs(None).assets[0]
    result = dg.materialize([asset_def], partition_key="2024-01-01", raise_on_error=True)
    assert result.success

    rows = _dest_rows(db)
    # 2024-01-01 was overwritten (value=99); 2024-01-02 is untouched (value=2).
    by_date = {r.business_date: r.value for r in rows}
    assert by_date == {"2024-01-01": 99, "2024-01-02": 2}


def test_overwrite_partition_rerun_is_idempotent_not_duplicating(mod, db):
    comp = _comp(
        mod,
        destination_table="dest",
        sql="SELECT '{{ partition_key }}' AS business_date, 1 AS value",
        if_exists="overwrite_partition",
        partition_columns={"date": "business_date"},
        partition_type="daily", partition_start="2024-01-01",
    )
    asset_def = comp.build_defs(None).assets[0]
    dg.materialize([asset_def], partition_key="2024-01-01", raise_on_error=True)
    dg.materialize([asset_def], partition_key="2024-01-01", raise_on_error=True)  # rerun
    rows = _dest_rows(db)
    assert len(rows) == 1  # not duplicated


def test_overwrite_partition_creates_table_on_first_run(mod, db):
    """No table exists yet -- overwrite_partition must not crash trying to DELETE
    from a table that was never created; it CTAS's instead, same as if_exists='replace'
    would on an empty warehouse."""
    comp = _comp(
        mod,
        destination_table="dest",
        sql="SELECT '{{ partition_key }}' AS business_date, 1 AS value",
        if_exists="overwrite_partition",
        partition_columns={"date": "business_date"},
        partition_type="daily", partition_start="2024-01-01",
    )
    asset_def = comp.build_defs(None).assets[0]
    result = dg.materialize([asset_def], partition_key="2024-01-01", raise_on_error=True)
    assert result.success
    rows = _dest_rows(db)
    assert len(rows) == 1


# ── if_exists='replace' on a partitioned asset is a real data-loss footgun ──

def test_replace_on_a_partitioned_asset_is_rejected(mod, db):
    """DROP + CREATE TABLE AS using only ONE partition's SELECT result would
    silently wipe every other partition's data on every run -- this must
    never be allowed, not even as the (previously default) if_exists value."""
    comp = _comp(
        mod,
        destination_table="dest",
        sql="SELECT '{{ partition_key }}' AS business_date, 1 AS value",
        # if_exists left at its default ('replace') -- the dangerous combo.
        partition_type="daily", partition_start="2024-01-01",
    )
    with pytest.raises(ValueError, match="if_exists='replace' on a partitioned asset"):
        comp.build_defs(None)


def test_replace_with_return_dataframe_on_a_partitioned_asset_is_allowed(mod, db):
    """return_dataframe=true never issues DROP/CREATE TABLE at all -- if_exists
    is ignored in that mode, so the safety check doesn't apply."""
    comp = _comp(
        mod,
        return_dataframe=True,
        sql="SELECT '{{ partition_key }}' AS business_date, 1 AS value",
        partition_type="daily", partition_start="2024-01-01",
    )
    comp.build_defs(None)  # must not raise


def test_overwrite_partition_requires_partition_columns(mod, db):
    comp = _comp(
        mod,
        destination_table="dest",
        sql="SELECT '{{ partition_key }}' AS business_date, 1 AS value",
        if_exists="overwrite_partition",
        partition_type="daily", partition_start="2024-01-01",
    )
    asset_def = comp.build_defs(None).assets[0]
    result = dg.materialize([asset_def], partition_key="2024-01-01", raise_on_error=False)
    assert not result.success


def test_overwrite_partition_without_a_partition_key_raises_clear_error(mod, db):
    comp = _comp(
        mod,
        destination_table="dest",
        sql="SELECT 'x' AS business_date, 1 AS value",
        if_exists="overwrite_partition",
        partition_columns={"date": "business_date"},
    )
    asset_def = comp.build_defs(None).assets[0]
    result = dg.materialize([asset_def], raise_on_error=False)
    assert not result.success


# ── if_exists='overwrite_partition': multi-axis (MultiPartitionsDefinition) ──

def test_overwrite_partition_multi_axis_matches_both_dimensions(mod, db):
    eng = sqlalchemy.create_engine(db)
    pd.DataFrame({
        "business_date": ["2024-01-01", "2024-01-01", "2024-01-02"],
        "site_id": ["dc_01", "dc_02", "dc_01"],
        "value": [1, 2, 3],
    }).to_sql("dest", eng, index=False)
    eng.dispose()

    comp = _comp(
        mod,
        destination_table="dest",
        sql="SELECT business_date, site_id, 99 AS value FROM (SELECT '2024-01-01' AS business_date, 'dc_01' AS site_id)",
        if_exists="overwrite_partition",
        partition_columns={"date": "business_date", "site": "site_id"},
        partition_dimensions=[
            {"name": "date", "type": "daily", "start": "2024-01-01"},
            {"name": "site", "type": "static", "values": "dc_01,dc_02"},
        ],
    )
    asset_def = comp.build_defs(None).assets[0]
    result = dg.materialize(
        [asset_def], partition_key=dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"}), raise_on_error=True,
    )
    assert result.success
    rows = {(r.business_date, r.site_id): r.value for r in _dest_rows(db, order_by="business_date, site_id")}
    # Only (2024-01-01, dc_01) was overwritten; the other two site/day combos untouched.
    assert rows[("2024-01-01", "dc_01")] == 99
    assert rows[("2024-01-01", "dc_02")] == 2
    assert rows[("2024-01-02", "dc_01")] == 3


# ── checks: ───────────────────────────────────────────────────────────────

def test_check_passes_when_violation_count_is_zero(mod, db):
    eng = sqlalchemy.create_engine(db)
    pd.DataFrame({"id": [1, 2], "amount": [10, 20]}).to_sql("source", eng, index=False)
    pd.DataFrame({"id": [], "amount": []}).to_sql("dest", eng, index=False)
    eng.dispose()

    comp = _comp(
        mod,
        destination_table="dest",
        sql="SELECT * FROM source",
        if_exists="append",
        checks=[{"name": "no_negative_amounts", "sql": "SELECT COUNT(*) FROM dest WHERE amount < 0", "blocking": True}],
    )
    defs = comp.build_defs(None)
    assert len(list(defs.asset_checks)) == 1
    result = dg.materialize(list(defs.assets) + list(defs.asset_checks), raise_on_error=True)
    assert result.success
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 1
    assert evals[0].passed
    assert evals[0].metadata["violation_count"].value == 0


def test_check_fails_when_violations_found(mod, db):
    eng = sqlalchemy.create_engine(db)
    pd.DataFrame({"id": [1, 2], "amount": [10, -5]}).to_sql("source", eng, index=False)
    pd.DataFrame({"id": [], "amount": []}).to_sql("dest", eng, index=False)
    eng.dispose()

    comp = _comp(
        mod,
        destination_table="dest",
        sql="SELECT * FROM source",
        if_exists="append",
        checks=[{"name": "no_negative_amounts", "sql": "SELECT COUNT(*) FROM dest WHERE amount < 0"}],
    )
    defs = comp.build_defs(None)
    result = dg.materialize(list(defs.assets) + list(defs.asset_checks), raise_on_error=True)
    evals = result.get_asset_check_evaluations()
    assert len(evals) == 1
    assert not evals[0].passed
    assert evals[0].metadata["violation_count"].value == 1


def test_no_checks_without_checks_field(mod, db):
    comp = _comp(mod, destination_table="dest", sql="SELECT 1 AS id", if_exists="replace")
    defs = comp.build_defs(None)
    assert not defs.asset_checks


def test_checks_entry_missing_sql_raises_clear_error(mod, db):
    comp = _comp(
        mod, destination_table="dest", sql="SELECT 1 AS id", if_exists="replace",
        checks=[{"name": "bad_check"}],
    )
    with pytest.raises(ValueError, match="must be a mapping with at least 'name' and 'sql'"):
        comp.build_defs(None)

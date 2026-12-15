"""dry_run (no connection, nothing written) and effective_from_column: null (end-date-only history)."""
import dagster as dg
import pandas as pd
import pytest
import sqlalchemy

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


@pytest.fixture
def no_db(monkeypatch):
    def _boom(*a, **k):
        raise AssertionError("dry_run must not open a connection")
    monkeypatch.setattr(sqlalchemy, "create_engine", _boom)
    monkeypatch.setattr(pd, "read_sql", _boom)
    monkeypatch.delenv("FAKE_CONVERTER_URL", raising=False)


def test_warehouse_merge_dry_run_opens_no_connection(mod, no_db):
    comp = mod.ScdType2Component(
        asset_name="dim_customer", mode="warehouse_merge", target_table="dim",
        source={"kind": "warehouse_query", "database_url_env_var": "FAKE_CONVERTER_URL", "sql": "SELECT id, tier FROM s"},
        business_key_columns=["id"], track_columns=["tier"], dry_run=True,
    )
    res = dg.materialize(comp.build_defs(None).assets)
    assert res.success
    md = res.asset_materializations_for_node("dim_customer")[0].metadata
    assert md["dry_run"].value is True
    assert md["target_table"].value == "dim"
    assert md["merge_sql"].value.startswith("MERGE INTO dim")
    assert md["insert_sql"].value.startswith("INSERT INTO dim (id, tier, effective_from, effective_to, is_current)")


def test_warehouse_merge_dry_run_needs_no_resource(mod, no_db):
    comp = mod.ScdType2Component(
        asset_name="dim_customer", mode="warehouse_merge", target_table="dim",
        source={"kind": "warehouse_query", "resource_key": "wh", "sql": "SELECT id, tier FROM s"},
        business_key_columns=["id"], track_columns=["tier"], dry_run=True,
    )
    assert dg.materialize(comp.build_defs(None).assets).success


def test_dataframe_dry_run_source_not_queried(mod, no_db):
    @dg.asset(name="dim_in")
    def _target():
        return pd.DataFrame({"id": [1], "tier": ["gold"], "effective_from": [pd.Timestamp("2026-01-01")],
                             "effective_to": [pd.NaT], "is_current": [True]})

    comp = mod.ScdType2Component(
        asset_name="dim_out", upstream_target_key="dim_in", business_key_columns=["id"], track_columns=["tier"],
        source={"kind": "warehouse_query", "database_url_env_var": "FAKE_CONVERTER_URL", "sql": "SELECT * FROM s"},
        dry_run=True,
    )
    res = dg.materialize([_target, *comp.build_defs(None).assets])
    assert res.success
    assert res.asset_materializations_for_node("dim_out")[0].metadata["dry_run"].value is True
    assert res.output_for_node("dim_out")["tier"].tolist() == ["gold"]


def _end_date_only_db(tmp_path, monkeypatch):
    url = f"sqlite:///{tmp_path / 'dw.db'}"
    e = sqlalchemy.create_engine(url)
    with e.begin() as c:
        c.exec_driver_sql("CREATE TABLE dim (id INTEGER, tier TEXT, end_date TEXT)")
        c.exec_driver_sql("INSERT INTO dim VALUES (1, 'gold', NULL), (2, 'silver', NULL), (2, 'bronze', '2025-01-01')")
        c.exec_driver_sql("CREATE TABLE incoming (id INTEGER, tier TEXT)")
        # 1 unchanged, 2 changed, 3 new
        c.exec_driver_sql("INSERT INTO incoming VALUES (1, 'gold'), (2, 'gold'), (3, 'silver')")
    monkeypatch.setenv("DW_URL", url)
    return e


def test_end_date_only_warehouse_merge(mod, tmp_path, monkeypatch):
    engine = _end_date_only_db(tmp_path, monkeypatch)
    comp = mod.ScdType2Component(
        asset_name="dim_customer", mode="warehouse_merge", target_table="dim", merge_syntax="update",
        source={"kind": "warehouse_query", "database_url_env_var": "DW_URL", "sql": "SELECT id, tier FROM incoming"},
        business_key_columns=["id"], track_columns=["tier"], effective_from_column=None,
        effective_to_column="end_date", is_current_column=None, end_date_is_null=True,
        as_of_timestamp="2026-06-01",
    )
    res = dg.materialize(comp.build_defs(None).assets)
    assert res.success
    md = res.asset_materializations_for_node("dim_customer")[0].metadata
    assert md["insert_sql"].value.startswith("INSERT INTO dim (id, tier, end_date) SELECT s.id, s.tier, NULL FROM")
    with engine.connect() as c:
        rows = c.exec_driver_sql("SELECT id, tier, end_date FROM dim ORDER BY id, end_date IS NULL, end_date").fetchall()
    assert [tuple(r) for r in rows] == [
        (1, "gold", None),                                          # unchanged stays current
        (2, "bronze", "2025-01-01"), (2, "silver", "2026-06-01"),    # old version closed with only an end date
        (2, "gold", None),                                          # new version
        (3, "silver", None),                                        # new key
    ]
    # Re-running with the same input changes nothing.
    assert dg.materialize(comp.build_defs(None).assets).success
    with engine.connect() as c:
        assert c.exec_driver_sql("SELECT count(*) FROM dim").scalar() == 5


def test_end_date_only_dataframe_mode(mod):
    @dg.asset(name="dim_in")
    def _target():
        return pd.DataFrame({"id": [1, 2], "tier": ["gold", "silver"], "effective_to": [pd.NaT, pd.NaT],
                             "is_current": [True, True]})

    @dg.asset(name="incoming")
    def _incoming():
        return pd.DataFrame({"id": [1, 2, 3], "tier": ["gold", "gold", "silver"]})

    comp = mod.ScdType2Component(
        asset_name="dim_out", upstream_asset_key="incoming", upstream_target_key="dim_in",
        business_key_columns=["id"], track_columns=["tier"], effective_from_column=None,
        as_of_timestamp="2026-06-01",
    )
    res = dg.materialize([_target, _incoming, *comp.build_defs(None).assets])
    assert res.success
    out = res.output_for_node("dim_out")
    assert "effective_from" not in out.columns
    got = sorted((int(r.id), r.tier, bool(r.is_current), None if pd.isna(r.effective_to) else str(r.effective_to.date()))
                 for r in out.itertuples())
    assert got == [
        (1, "gold", True, None),
        (2, "gold", True, None),
        (2, "silver", False, "2026-06-01"),
        (3, "silver", True, None),
    ]


def test_default_still_writes_effective_from(mod):
    comp = mod.ScdType2Component(
        asset_name="d", mode="warehouse_merge", target_table="dim",
        source={"kind": "warehouse_query", "database_url_env_var": "X", "sql": "SELECT id, tier FROM s"},
        business_key_columns=["id"], track_columns=["tier"],
    )
    assert "effective_from" in comp._scd_statements(["id", "tier"])["insert"]

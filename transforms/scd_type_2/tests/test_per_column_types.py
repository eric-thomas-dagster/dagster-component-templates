"""type1_columns / type2_columns / fixed_columns and current_row_where / end_date_is_null in
mode='warehouse_merge', run for real on SQLite (merge_syntax: update) and DuckDB (MERGE)."""
import contextlib
import sqlite3

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


def _sqlite(tmp_path, flag=True):
    path = str(tmp_path / "w.db")
    c = sqlite3.connect(path)
    flag_col = ", is_current INTEGER" if flag else ""
    c.execute(f"CREATE TABLE dim (id INT, name TEXT, tier TEXT, region TEXT, effective_from TEXT, effective_to TEXT{flag_col})")
    rows = [
        (1, "a", "gold", "us"), (2, "b", "silver", "us"), (3, "c", "gold", "eu"),
    ]
    for r in rows:
        vals = r + ("2026-01-01", None) + ((1,) if flag else ())
        c.execute(f"INSERT INTO dim VALUES ({', '.join('?' * len(vals))})", vals)
    # an expired history row for id 1 (name was 'a0')
    hist = (1, "a0", "gold", "us", "2025-01-01", "2026-01-01") + ((0,) if flag else ())
    c.execute(f"INSERT INTO dim VALUES ({', '.join('?' * len(hist))})", hist)
    c.execute("CREATE TABLE incoming (id INT, name TEXT, tier TEXT, region TEXT)")
    # 1: name changed (type 1); 2: tier changed (type 2); 3: unchanged; 4: new
    c.executemany("INSERT INTO incoming VALUES (?, ?, ?, ?)",
                  [(1, "A", "gold", "us"), (2, "b", "platinum", "us"), (3, "c", "gold", "eu"), (4, "d", "silver", "eu")])
    c.commit()
    c.close()
    return path


def _comp(mod, monkeypatch, path, **kw):
    monkeypatch.setenv("SCD_DB_URL", f"sqlite:///{path}")
    kw.setdefault("is_current_column", "is_current")
    return mod.ScdType2Component(
        asset_name="dim_customer", mode="warehouse_merge", target_table="dim", merge_syntax="update",
        source={"kind": "warehouse_query", "database_url_env_var": "SCD_DB_URL", "sql": "SELECT id, name, tier, region FROM incoming"},
        business_key_columns=["id"], as_of_timestamp="2026-06-01 00:00:00", **kw,
    )


def _rows(path, cols="id, name, tier, effective_to, is_current"):
    c = sqlite3.connect(path)
    try:
        return c.execute(f"SELECT {cols} FROM dim ORDER BY id, effective_from").fetchall()
    finally:
        c.close()


def test_type1_updates_in_place_type2_versions(mod, tmp_path, monkeypatch):
    path = _sqlite(tmp_path)
    comp = _comp(mod, monkeypatch, path, type1_columns=["name"], type2_columns=["tier"])
    res = dg.materialize(comp.build_defs(None).assets)
    assert res.success
    md = res.asset_materializations_for_node("dim_customer")[0].metadata
    assert md["rows_type1_updated"].value == 1 and md["rows_expired"].value == 1 and md["rows_inserted"].value == 2
    assert md["merge_sql"].value.startswith("UPDATE dim SET effective_to")
    assert _rows(path) == [
        (1, "a0", "gold", "2026-01-01", 0),          # history row untouched (scope current)
        (1, "A", "gold", None, 1),                   # type 1: in place
        (2, "b", "silver", "2026-06-01 00:00:00", 0),  # type 2: expired
        (2, "b", "platinum", None, 1),               # ... and new version
        (3, "c", "gold", None, 1),
        (4, "d", "silver", None, 1),
    ]


def test_type1_scope_all_updates_history_too(mod, tmp_path, monkeypatch):
    path = _sqlite(tmp_path)
    comp = _comp(mod, monkeypatch, path, type1_columns=["name"], type2_columns=["tier"], type1_update_scope="all")
    assert dg.materialize(comp.build_defs(None).assets).success
    assert [r[1] for r in _rows(path) if r[0] == 1] == ["A", "A"]


def test_fixed_column_change_fails_before_any_write(mod, tmp_path, monkeypatch):
    path = _sqlite(tmp_path)
    c = sqlite3.connect(path)
    c.execute("UPDATE incoming SET region = 'apac' WHERE id = 3")
    c.commit()
    c.close()
    before = _rows(path)
    comp = _comp(mod, monkeypatch, path, type1_columns=["name"], type2_columns=["tier"], fixed_columns=["region"])
    with pytest.raises(Exception, match="change a fixed column"):
        dg.materialize(comp.build_defs(None).assets)
    assert _rows(path) == before


def test_fixed_column_unchanged_passes(mod, tmp_path, monkeypatch):
    path = _sqlite(tmp_path)
    comp = _comp(mod, monkeypatch, path, type2_columns=["tier"], fixed_columns=["region"])
    res = dg.materialize(comp.build_defs(None).assets)
    assert res.success
    assert "fixed_check_sql" in res.asset_materializations_for_node("dim_customer")[0].metadata


def test_end_date_rule_without_flag_column(mod, tmp_path, monkeypatch):
    path = _sqlite(tmp_path, flag=False)
    comp = _comp(mod, monkeypatch, path, type2_columns=["tier", "name"], end_date_is_null=True, is_current_column=None)
    assert dg.materialize(comp.build_defs(None).assets).success
    rows = _rows(path, "id, name, tier, effective_to")
    assert rows == [
        (1, "a0", "gold", "2026-01-01"),
        (1, "a", "gold", "2026-06-01 00:00:00"), (1, "A", "gold", None),
        (2, "b", "silver", "2026-06-01 00:00:00"), (2, "b", "platinum", None),
        (3, "c", "gold", None),
        (4, "d", "silver", None),
    ]


def test_current_row_where_predicate(mod, tmp_path, monkeypatch):
    path = _sqlite(tmp_path)
    comp = _comp(mod, monkeypatch, path, type2_columns=["tier"],
                 current_row_where="{t}.effective_to IS NULL AND {t}.is_current = 1")
    st = comp._scd_statements(["id", "name", "tier", "region"])
    assert "(dim.effective_to IS NULL AND dim.is_current = 1)" in st["expire"]
    assert "(t.effective_to IS NULL AND t.is_current = 1)" in st["insert"]
    assert dg.materialize(comp.build_defs(None).assets).success
    assert [r for r in _rows(path) if r[0] == 2][-1] == (2, "b", "platinum", None, 1)


def test_default_sql_unchanged(mod):
    comp = mod.ScdType2Component(
        asset_name="d", mode="warehouse_merge", target_table="dim",
        source={"kind": "warehouse_query", "database_url_env_var": "X", "sql": "SELECT id, tier FROM incoming"},
        business_key_columns=["id"], track_columns=["tier"],
    )
    merge, insert = comp._merge_statements(["id", "tier"])
    assert merge == (
        "MERGE INTO dim AS t USING (SELECT id, tier FROM incoming) AS s ON t.id = s.id AND t.is_current = TRUE "
        "WHEN MATCHED AND ((t.tier <> s.tier OR (t.tier IS NULL AND s.tier IS NOT NULL) OR (t.tier IS NOT NULL AND s.tier IS NULL))) "
        "THEN UPDATE SET effective_to = CURRENT_TIMESTAMP, is_current = FALSE"
    )
    assert insert.endswith("WHERE NOT EXISTS (SELECT 1 FROM dim AS t WHERE t.id = s.id AND t.is_current = TRUE)")


def test_warehouse_only_fields_rejected_in_dataframe_mode(mod):
    comp = mod.ScdType2Component(asset_name="d", upstream_asset_key="u", upstream_target_key="t",
                                 business_key_columns=["id"], track_columns=["x"], type1_columns=["y"])
    with pytest.raises(ValueError, match="need mode='warehouse_merge'"):
        comp.build_defs(None)


def test_duckdb_merge_type1_and_type2(mod, tmp_path):
    duckdb = pytest.importorskip("duckdb")
    path = str(tmp_path / "w.duckdb")
    c = duckdb.connect(path)
    c.execute("CREATE TABLE dim (id INT, name TEXT, tier TEXT, effective_from TIMESTAMP, effective_to TIMESTAMP, is_current BOOLEAN)")
    c.execute("INSERT INTO dim VALUES (1, 'a', 'gold', '2026-01-01', NULL, TRUE), (2, 'b', 'silver', '2026-01-01', NULL, TRUE)")
    c.execute("CREATE TABLE incoming AS SELECT * FROM (VALUES (1, 'A', 'gold'), (2, 'b', 'platinum')) v(id, name, tier)")
    c.close()

    class DuckConn(dg.ConfigurableResource):
        path: str

        @contextlib.contextmanager
        def get_connection(self):
            conn = duckdb.connect(self.path)
            try:
                yield conn
            finally:
                conn.close()

    comp = mod.ScdType2Component(
        asset_name="dim_customer", mode="warehouse_merge", target_table="dim",
        source={"kind": "warehouse_query", "resource_key": "wh", "sql": "SELECT id, name, tier FROM incoming"},
        business_key_columns=["id"], type1_columns=["name"], type2_columns=["tier"], as_of_timestamp="2026-06-01 00:00:00",
    )
    assert dg.materialize(comp.build_defs(None).assets, resources={"wh": DuckConn(path=path)}).success
    c = duckdb.connect(path)
    rows = c.execute("SELECT id, name, tier, is_current FROM dim ORDER BY id, is_current").fetchall()
    assert rows == [(1, "A", "gold", True), (2, "b", "silver", False), (2, "b", "platinum", True)]

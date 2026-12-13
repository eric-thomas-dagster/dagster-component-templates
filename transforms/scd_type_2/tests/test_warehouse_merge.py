"""mode='warehouse_merge': SCD2 pushed down as MERGE + INSERT (real DuckDB)."""
import contextlib

import dagster as dg
import pytest

from .conftest import load_component_module

duckdb = pytest.importorskip("duckdb")


@pytest.fixture
def mod():
    return load_component_module()


class DuckConn(dg.ConfigurableResource):
    path: str

    @contextlib.contextmanager
    def get_connection(self):
        conn = duckdb.connect(self.path)
        try:
            yield conn
        finally:
            conn.close()


def _setup(tmp_path):
    path = str(tmp_path / "w.duckdb")
    c = duckdb.connect(path)
    c.execute("CREATE TABLE dim (id INT, name TEXT, tier TEXT, effective_from TIMESTAMP, effective_to TIMESTAMP, is_current BOOLEAN)")
    c.execute("INSERT INTO dim VALUES (1, 'a', 'gold', '2026-01-01', NULL, TRUE), (2, 'b', 'silver', '2026-01-01', NULL, TRUE),"
              " (3, 'c', NULL, '2026-01-01', NULL, TRUE)")
    c.execute("CREATE TABLE incoming (id INT, name TEXT, tier TEXT)")
    # 1 unchanged, 2 changed tier, 3 NULL -> value (changed), 4 new
    c.execute("INSERT INTO incoming VALUES (1, 'a', 'gold'), (2, 'b', 'gold'), (3, 'c', 'bronze'), (4, 'd', 'silver')")
    c.close()
    return path


def test_warehouse_merge_expires_changed_rows_and_inserts_versions(mod, tmp_path):
    path = _setup(tmp_path)
    comp = mod.ScdType2Component(
        asset_name="dim_customer", mode="warehouse_merge", target_table="dim",
        source={"kind": "warehouse_query", "resource_key": "wh", "sql": "SELECT id, name, tier FROM incoming"},
        business_key_columns=["id"], track_columns=["tier"], as_of_timestamp="2026-06-01 00:00:00",
    )
    res = dg.materialize(comp.build_defs(None).assets, resources={"wh": DuckConn(path=path)})
    assert res.success
    md = res.asset_materializations_for_node("dim_customer")[0].metadata
    assert md["merge_sql"].value.startswith("MERGE INTO dim AS t USING (SELECT id, name, tier FROM incoming) AS s")
    c = duckdb.connect(path)
    rows = c.execute("SELECT id, tier, is_current, CAST(effective_to AS VARCHAR) FROM dim ORDER BY id, is_current").fetchall()
    assert rows == [
        (1, "gold", True, None),
        (2, "silver", False, "2026-06-01 00:00:00"), (2, "gold", True, None),
        (3, None, False, "2026-06-01 00:00:00"), (3, "bronze", True, None),
        (4, "silver", True, None),
    ]
    # Re-running with the same input changes nothing.
    c.close()
    assert dg.materialize(comp.build_defs(None).assets, resources={"wh": DuckConn(path=path)}).success
    assert duckdb.connect(path).execute("SELECT count(*) FROM dim").fetchone()[0] == 6


def test_warehouse_merge_validation(mod):
    with pytest.raises(ValueError, match="target_table"):
        mod.ScdType2Component(asset_name="x", mode="warehouse_merge", business_key_columns=["id"], track_columns=["t"],
                              source={"kind": "warehouse_query", "resource_key": "wh", "sql": "SELECT 1"}).build_defs(None)
    with pytest.raises(ValueError, match="upstream_target_key"):
        mod.ScdType2Component(asset_name="x", upstream_asset_key="u", business_key_columns=["id"],
                              track_columns=["t"]).build_defs(None)

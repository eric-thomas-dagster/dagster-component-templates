"""`dedup` with a subset leaves no `_dedup_rn` helper column where the dialect can avoid it, and the column-schema
metadata still comes through when the dialect's reflection fails (duckdb-engine on SQLAlchemy 2.1)."""
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _materialize(mod, tmp_path, operations):
    import dagster as dg
    import sqlalchemy

    pytest.importorskip("duckdb_engine")
    url = f"duckdb:///{tmp_path / 'wp.duckdb'}"
    eng = sqlalchemy.create_engine(url)
    with eng.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE src (k VARCHAR, v INTEGER)")
        conn.exec_driver_sql("INSERT INTO src VALUES ('a', 3), ('a', 1), ('b', 2), ('b', 5), ('c', 4)")
    eng.dispose()
    comp = mod.WarehousePipelineComponent(
        asset_name="out_asset", dialect="duckdb", database_url=url,
        source={"upstream_table": "src"}, operations=operations, output_table="out", mode="replace",
    )
    result = dg.materialize(comp.build_defs(None).assets)
    assert result.success
    eng = sqlalchemy.create_engine(url)
    with eng.connect() as conn:
        cols = [r[0] for r in conn.exec_driver_sql("SELECT * FROM out LIMIT 0").cursor.description]
        rows = conn.exec_driver_sql("SELECT k, v FROM out ORDER BY k").fetchall()
    eng.dispose()
    return result, cols, [tuple(r) for r in rows]


def test_dedup_subset_keeps_first_row_without_helper_column(mod, tmp_path):
    _, cols, rows = _materialize(mod, tmp_path, [{"op": "dedup", "subset": ["k"], "order_by": ["v"]}])
    assert cols == ["k", "v"]
    assert rows == [("a", 1), ("b", 2), ("c", 4)]


def test_dedup_sql_shape_per_dialect(mod):
    op = {"op": "dedup", "subset": ["k"], "order_by": ["v"], "descending": True}
    sql = lambda d: mod._build_op_sql("prev", op, d, {})  # noqa: E731
    assert 'EXCLUDE ("_dedup_rn")' in sql("duckdb") and 'EXCLUDE ("_dedup_rn")' in sql("snowflake")
    assert 'EXCEPT ("_dedup_rn")' in sql("databricks")
    pg = sql("postgres")
    assert pg.startswith('SELECT DISTINCT ON ("k") * FROM "prev" ORDER BY "k", "v" DESC') and "_dedup_rn" not in pg
    # No way to exclude a column from `*` there: the helper stays (always 1).
    assert sql("mysql").startswith("SELECT * FROM (SELECT *, ROW_NUMBER()")


def test_column_schema_metadata_survives_broken_reflection(mod, tmp_path, monkeypatch):
    import sqlalchemy

    real_inspect = sqlalchemy.inspect

    class _Broken:
        def __init__(self, target):
            self._i = real_inspect(target)

        def get_columns(self, *a, **k):
            raise RuntimeError("reflection broken")

        def __getattr__(self, name):
            return getattr(self._i, name)

    monkeypatch.setattr(sqlalchemy, "inspect", lambda t: _Broken(t) if isinstance(t, sqlalchemy.engine.Engine) else real_inspect(t))
    result, _, _ = _materialize(mod, tmp_path, [{"op": "filter", "predicate": "v > 1"}])
    mat = result.asset_materializations_for_node(result.all_node_events[0].node_name)[0]
    schema = mat.metadata["dagster/column_schema"].value
    assert [c.name for c in schema.columns] == ["k", "v"]

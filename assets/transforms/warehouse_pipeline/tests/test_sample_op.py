"""The `sample` op on WarehousePipelineComponent: real DuckDB runs, plus the SQL shape per dialect."""
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, tmp_path, dialect, op):
    import dagster as dg
    import sqlalchemy

    ext = "duckdb" if dialect == "duckdb" else "db"
    url = f"{dialect}:///{tmp_path / ('wp.' + ext)}"
    eng = sqlalchemy.create_engine(url)
    with eng.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE src (id INTEGER, v INTEGER)")
        conn.exec_driver_sql("INSERT INTO src VALUES " + ", ".join(f"({i}, {i * 10})" for i in range(20)))
    eng.dispose()
    comp = mod.WarehousePipelineComponent(
        asset_name="out_asset", dialect=dialect, database_url=url,
        source={"upstream_table": "src"}, operations=[op], output_table="out", mode="replace",
    )
    assert dg.materialize(comp.build_defs(None).assets).success
    eng = sqlalchemy.create_engine(url)
    with eng.connect() as conn:
        cols = [r[0] for r in conn.exec_driver_sql("SELECT * FROM out LIMIT 0").cursor.description]
        rows = conn.exec_driver_sql("SELECT id FROM out ORDER BY id").fetchall()
    eng.dispose()
    return cols, [r[0] for r in rows]


@pytest.mark.parametrize("dialect", ["duckdb"])
@pytest.mark.parametrize("op, count", [
    ({"op": "sample", "n": 5}, 5),
    ({"op": "sample", "fraction": 0.25}, 5),
    ({"op": "sample", "n": 500}, 20),
])
def test_random_sample_counts_and_no_helper_columns(mod, tmp_path, dialect, op, count):
    if dialect == "duckdb":
        pytest.importorskip("duckdb_engine")
    cols, ids = _run(mod, tmp_path, dialect, op)
    assert cols == ["id", "v"]
    assert len(ids) == count and len(set(ids)) == count


@pytest.mark.parametrize("dialect", ["duckdb"])
@pytest.mark.parametrize("op, count", [({"op": "sample", "n": 4, "random": False}, 4),
                                       ({"op": "sample", "fraction": 0.5, "random": False}, 10)])
def test_first_rows(mod, tmp_path, dialect, op, count):
    pytest.importorskip("duckdb_engine")
    cols, ids = _run(mod, tmp_path, dialect, op)
    assert cols == ["id", "v"] and len(ids) == count


def test_sql_shape_per_dialect(mod):
    sql = lambda d, op: mod._build_op_sql("prev", op, d, {})  # noqa: E731
    assert "ORDER BY NEWID()" in sql("mssql", {"op": "sample", "n": 5}) and "TOP (5)" in sql("mssql", {"op": "sample", "n": 5})
    assert "ORDER BY RAND() LIMIT 5" in sql("bigquery", {"op": "sample", "n": 5})
    snow = sql("snowflake", {"op": "sample", "fraction": 0.1})
    assert "EXCLUDE" in snow and "RANDOM() AS" in snow and "LIMIT" not in snow
    assert "LIMIT (SELECT CAST(COUNT(*) * 0.1 AS INTEGER)" in sql("postgresql", {"op": "sample", "fraction": 0.1})
    for d in ("mysql", "redshift"):
        with pytest.raises(ValueError, match="computed row count"):
            sql(d, {"op": "sample", "fraction": 0.1})
    with pytest.raises(ValueError, match="sample op"):
        sql("duckdb", {"op": "sample"})

"""The `text_case` op on WarehousePipelineComponent: real DuckDB runs, plus the SQL per dialect."""
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, tmp_path, op):
    import dagster as dg
    import sqlalchemy

    pytest.importorskip("duckdb_engine")
    url = f"duckdb:///{tmp_path / 'wp.duckdb'}"
    eng = sqlalchemy.create_engine(url)
    with eng.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE src (name VARCHAR, n INTEGER)")
        conn.exec_driver_sql("INSERT INTO src VALUES ('SAM MOORE', 1), ('kira evans', 2), (NULL, 3)")
    eng.dispose()
    comp = mod.WarehousePipelineComponent(asset_name="out_asset", dialect="duckdb", database_url=url,
                                          source={"upstream_table": "src"}, operations=[op], output_table="out", mode="replace")
    assert dg.materialize(comp.build_defs(None).assets).success
    eng = sqlalchemy.create_engine(url)
    with eng.connect() as conn:
        res = conn.exec_driver_sql("SELECT * FROM out ORDER BY n")
        cols, rows = [d[0] for d in res.cursor.description], res.fetchall()
    eng.dispose()
    return cols, rows


@pytest.mark.parametrize("case, expected", [
    ("upper", ["SAM MOORE", "KIRA EVANS", None]),
    ("lower", ["sam moore", "kira evans", None]),
    ("title", ["Sam Moore", "Kira Evans", None]),
    ("sentence", ["Sam moore", "Kira evans", None]),
])
def test_duckdb_in_place_keeps_column_order(mod, tmp_path, case, expected):
    cols, rows = _run(mod, tmp_path, {"op": "text_case", "columns": ["name"], "case": case})
    assert cols == ["name", "n"] and [r[0] for r in rows] == expected


def test_duckdb_suffix(mod, tmp_path):
    cols, rows = _run(mod, tmp_path, {"op": "text_case", "columns": ["name"], "case": "title", "suffix": "_t"})
    assert cols == ["name", "n", "name_t"] and rows[0][2] == "Sam Moore"


def test_sql_per_dialect(mod):
    sql = lambda d, op: mod._build_op_sql("prev", op, d, {})  # noqa: E731
    assert "INITCAP" in sql("snowflake", {"op": "text_case", "columns": ["a"], "case": "title"})
    assert "EXCEPT" in sql("databricks", {"op": "text_case", "columns": ["a"], "case": "upper"})
    assert "LEN(" in sql("mssql", {"op": "text_case", "columns": ["a"], "case": "sentence", "suffix": "_s"})
    assert sql("postgresql", {"op": "text_case", "columns": ["a"], "case": "lower", "suffix": "_l"}).startswith("SELECT *, LOWER(")
    with pytest.raises(ValueError, match="suffix"):
        sql("postgresql", {"op": "text_case", "columns": ["a"], "case": "upper"})
    with pytest.raises(ValueError, match="title case"):
        sql("mysql", {"op": "text_case", "columns": ["a"], "case": "title", "suffix": "_t"})

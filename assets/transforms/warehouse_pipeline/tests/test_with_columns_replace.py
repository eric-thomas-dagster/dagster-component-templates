"""`with_columns` on a name the data already has replaces that column, in every form of the component."""
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, tmp_path, **attrs):
    import dagster as dg
    import sqlalchemy

    pytest.importorskip("duckdb_engine")
    url = f"duckdb:///{tmp_path / 'wp.duckdb'}"
    eng = sqlalchemy.create_engine(url)
    with eng.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE src AS SELECT 'a' AS name, 10 AS amount, 1 AS n UNION ALL SELECT 'b', NULL, 2")
    eng.dispose()
    comp = mod.WarehousePipelineComponent(asset_name="out_asset", dialect="duckdb", database_url=url, **attrs)
    assert dg.materialize(comp.build_defs(None).assets).success
    eng = sqlalchemy.create_engine(url)
    with eng.connect() as conn:
        res = conn.exec_driver_sql("SELECT * FROM out ORDER BY n")
        cols, rows = [d[0] for d in res.cursor.description], [tuple(r) for r in res.fetchall()]
    eng.dispose()
    return cols, rows


OPS = [{"op": "with_columns", "expressions": {"AMOUNT": "COALESCE(amount, 0) * 2", "extra": "amount"}},
       {"op": "filter", "predicate": "amount >= 0"}]
SINKS = [{"from": "s", "table": "out", "mode": "replace"}]
FORMS = {
    "flat": dict(source={"upstream_table": "src"}, operations=OPS, output_table="out", mode="replace"),
    "steps": dict(steps=[{"id": "s", "source": {"upstream_table": "src"}, "operations": OPS}], sinks=SINKS),
    "steps_two": dict(steps=[{"id": "first", "source": {"upstream_table": "src"}},
                             {"id": "s", "source": {"kind": "ref", "ref": "first"}, "operations": OPS}], sinks=SINKS),
    "one_op_each": dict(steps=[{"id": "s", "source": {"upstream_table": "src"}, "operations": OPS}], sinks=SINKS, step_execution="op_per_step"),
    "own_asset": dict(steps=[{"id": "s", "source": {"upstream_table": "src"}, "operations": OPS}], sinks=[{**SINKS[0], "asset_name": "out_table"}]),
}


@pytest.mark.parametrize("form", FORMS)
def test_the_new_value_takes_the_column_s_place(mod, tmp_path, form):
    cols, rows = _run(mod, tmp_path, **FORMS[form])
    assert cols == ["name", "AMOUNT", "n", "extra"]
    assert rows == [("a", 20, 1, 10), ("b", 0, 2, None)]


def test_names_match_as_the_dialect_does(mod):
    sql = mod._with_columns_sql
    assert sql('"p"', {"x": "1"}, "postgres", ["X"]) == 'SELECT *, (1) AS "x" FROM "p"'
    assert sql('"p"', {"x": "1"}, "postgres", ["a", "x"]) == 'SELECT "a", (1) AS "x" FROM "p"'
    assert sql("[p]", {"x": "1"}, "mssql", ["X", "a.b"]) == "SELECT (1) AS [x], [a.b] FROM [p]"
    assert sql('"p"', {"x": "1"}, "duckdb", None) == 'SELECT *, (1) AS "x" FROM "p"'

"""ADF Mapping Data Flow ops in SQL: surrogate_key, window, alter_row, assert, flatten, parse, stringify, and a
merge sink driven by an alter_row tag (row_action_column). Same op names and fields as pandas_pipeline /
polars_pipeline. Real execution against a file-backed DuckDB database (and SQLite for the multi-statement
row-action path); other dialects are checked by the SQL they compile to."""
import sqlite3

import pytest

from .conftest import load_component_module

duckdb = pytest.importorskip("duckdb")


@pytest.fixture()
def mod():
    return load_component_module()


def _engine(db_path):
    import sqlalchemy
    return sqlalchemy.create_engine(f"duckdb:///{db_path}")


def _exec(db_path, *statements):
    eng = _engine(db_path)
    try:
        with eng.begin() as conn:
            for stmt in statements:
                conn.exec_driver_sql(stmt)
    finally:
        eng.dispose()


def _fetch(db_path, query):
    eng = _engine(db_path)
    try:
        with eng.connect() as conn:
            return conn.exec_driver_sql(query).fetchall()
    finally:
        eng.dispose()


def _run(mod, db_path, steps, sinks, raise_on_error=True):
    import dagster as dg
    comp = mod.WarehousePipelineComponent(asset_name="out_asset", dialect="duckdb", database_url=f"duckdb:///{db_path}",
                                          steps=steps, sinks=sinks)
    return dg.materialize(comp.build_defs(None).assets, raise_on_error=raise_on_error)


def _flat(mod, db_path, table, operations, out="out_t"):
    assert _run(mod, db_path, [{"id": "s", "source": {"upstream_table": table}, "operations": operations}],
                [{"from": "s", "table": out, "mode": "replace"}]).success


def test_valid_ops_include_the_data_flow_ops(mod):
    assert {"surrogate_key", "window", "alter_row", "assert", "flatten", "parse", "stringify"} <= mod._VALID_OPS


# -- surrogate_key / window ------------------------------------------------------

def test_surrogate_key_and_window_real_duckdb(mod, tmp_path):
    db = tmp_path / "w.duckdb"
    _exec(db, "CREATE TABLE ev (g VARCHAR, t INTEGER, v DOUBLE)",
          "INSERT INTO ev VALUES ('a', 3, 30), ('a', 1, 10), ('a', 2, NULL), ('b', 1, 5), ('b', 2, 7)")
    _flat(mod, db, "ev", [
        {"op": "surrogate_key", "column": "sk", "start": 100, "order_by": ["g", "t"]},
        {"op": "window", "group_by": "g", "order_by": "t", "columns": {
            "rn": "row_number",
            "prev_v": {"function": "lag", "column": "v"},
            "next_t": {"function": "lead", "column": "t", "default": -1},
            "total": {"function": "sum", "column": "v"},
            "running": {"function": "sum", "column": "v", "rows_between": [None, 0]},
            "last2": {"function": "mean", "column": "v", "rows_between": [-1, 0]},
            "first_v": {"function": "first", "column": "v"},
        }},
    ])
    rows = _fetch(db, "SELECT g, t, sk, rn, prev_v, next_t, total, running, last2, first_v FROM out_t ORDER BY g, t")
    assert rows == [
        ("a", 1, 100, 1, None, 2, 40.0, 10.0, 10.0, 10.0),
        ("a", 2, 101, 2, 10.0, 3, 40.0, 10.0, 10.0, 10.0),
        ("a", 3, 102, 3, None, -1, 40.0, 40.0, 30.0, 10.0),
        ("b", 1, 103, 1, None, 2, 12.0, 5.0, 5.0, 5.0),
        ("b", 2, 104, 2, 5.0, -1, 12.0, 12.0, 6.0, 5.0),
    ]


def test_window_rank_ties_real_duckdb(mod, tmp_path):
    db = tmp_path / "w.duckdb"
    _exec(db, "CREATE TABLE s (s INTEGER)", "INSERT INTO s VALUES (10), (20), (20), (30)")
    _flat(mod, db, "s", [{"op": "window", "order_by": "s", "ascending": False, "columns": {"r": "rank", "d": "dense_rank"}}])
    assert _fetch(db, "SELECT s, r, d FROM out_t ORDER BY s") == [(10, 4, 3), (20, 2, 2), (20, 2, 2), (30, 1, 1)]


def test_window_and_surrogate_key_sql_per_dialect(mod):
    op = {"op": "window", "order_by": "t", "columns": {"m": {"function": "mean", "column": "v", "rows_between": [-2, 0]}}}
    mssql = mod._build_op_sql("p", op, "mssql", {})
    assert "AVG(CAST([v] AS FLOAT)) OVER (ORDER BY (CASE WHEN [t] IS NULL THEN 1 ELSE 0 END) ASC, [t] ASC ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)" in mssql
    sf = mod._build_op_sql("p", op, "snowflake", {})
    assert 'ORDER BY "t" ASC NULLS LAST ROWS BETWEEN 2 PRECEDING AND CURRENT ROW' in sf
    sk = {"op": "surrogate_key", "column": "sk"}
    assert "ROW_NUMBER() OVER (ORDER BY (SELECT NULL))" in mod._build_op_sql("p", sk, "mssql", {})
    assert "ROW_NUMBER() OVER ()" in mod._build_op_sql("p", sk, "bigquery", {})
    with pytest.raises(ValueError, match="order_by"):
        mod._build_op_sql("p", sk, "redshift", {})


# -- alter_row + merge sink ------------------------------------------------------

CHANGES = ("CREATE TABLE changes (id INTEGER, name VARCHAR, op VARCHAR)",
           "INSERT INTO changes VALUES (1, 'ONE', 'U'), (2, 'x', 'D'), (4, 'four', 'U'), (5, 'five', 'S'), (6, 'six', 'I'), (3, 'dup', 'I')")
ALTER = {"op": "alter_row", "policies": [
    {"action": "update", "condition": "op = 'U'"},
    {"action": "delete", "condition": "op = 'D'"},
    {"action": "upsert", "condition": "op = 'S'"}]}


def test_alter_row_merge_sink_real_duckdb(mod, tmp_path):
    db = tmp_path / "m.duckdb"
    _exec(db, *CHANGES, "CREATE TABLE dim (id INTEGER, name VARCHAR)", "INSERT INTO dim VALUES (1, 'one'), (2, 'two'), (3, 'three')")
    result = _run(mod, db, [{"id": "tagged", "source": {"upstream_table": "changes"},
                             "operations": [ALTER, {"op": "drop", "columns": ["op"]}]}],
                  [{"from": "tagged", "table": "dim", "mode": "merge", "merge_keys": ["id"], "row_action_column": "_row_action"}])
    assert result.success
    assert _fetch(db, "SELECT id, name FROM dim ORDER BY id") == [(1, "ONE"), (3, "three"), (5, "five"), (6, "six")]
    assert [c[0] for c in _fetch(db, "DESCRIBE dim")] == ["id", "name"]     # the tag column is not written


def test_alter_row_statements_real_sqlite(mod, tmp_path):
    db = sqlite3.connect(tmp_path / "s.db")
    db.executescript("""
        CREATE TABLE changes (id INTEGER, name TEXT, op TEXT);
        INSERT INTO changes VALUES (1, 'ONE', 'U'), (2, 'x', 'D'), (4, 'four', 'U'), (5, 'five', 'S'), (6, 'six', 'I'), (3, 'dup', 'I');
        CREATE TABLE dim (id INTEGER, name TEXT);
        INSERT INTO dim VALUES (1, 'one'), (2, 'two'), (3, 'three');
    """)
    ctes, refs = mod._compile_pipeline([{"id": "tagged", "source": {"upstream_table": "changes"},
                                         "operations": [ALTER, {"op": "select", "columns": ["id", "name", "_row_action"]}]}], "sqlite")
    sink = {"from": "tagged", "table": "dim", "mode": "merge", "merge_keys": ["id"], "row_action_column": "_row_action"}
    sql = mod._emit_sink_sql(sink, refs, ctes, "sqlite", columns=["id", "name", "_row_action"])
    for stmt in sql.split(";\n"):
        db.execute(stmt)
    assert db.execute("SELECT id, name FROM dim ORDER BY id").fetchall() == [(1, "ONE"), (3, "three"), (5, "five"), (6, "six")]
    db.close()


def test_alter_row_merge_sql_shapes(mod):
    ctes, refs = mod._compile_pipeline([{"id": "t", "source": {"upstream_table": "c"}, "operations": [ALTER]}], "snowflake")
    sink = {"from": "t", "table": "dim", "mode": "merge", "merge_keys": ["id"], "row_action_column": "_row_action"}
    sf = mod._emit_sink_sql(sink, refs, ctes, "snowflake", columns=["id", "name", "op", "_row_action"])
    assert "WHEN MATCHED AND s.\"_row_action\" = 'delete' THEN DELETE" in sf
    assert "WHEN NOT MATCHED AND s.\"_row_action\" IN ('insert', 'upsert') THEN INSERT (\"id\", \"name\", \"op\")" in sf
    my = mod._emit_sink_sql(sink, refs, ctes, "mysql", columns=["id", "name", "op", "_row_action"])
    assert "UPDATE `dim` JOIN (" in my
    with pytest.raises(ValueError, match="row_action_column"):
        mod._emit_sink_sql(sink, refs, ctes, "snowflake", columns=["id", "name"])


# -- assert ----------------------------------------------------------------------

ASSERT_DATA = ("CREATE TABLE o (id INTEGER, qty INTEGER, cust VARCHAR)",
               "INSERT INTO o VALUES (1, 5, 'a'), (2, -1, 'b'), (2, 3, 'z'), (NULL, NULL, 'a')",
               "CREATE TABLE customers (cust VARCHAR)", "INSERT INTO customers VALUES ('a'), ('b')")


def test_assert_record_mode_real_duckdb(mod, tmp_path):
    db = tmp_path / "a.duckdb"
    _exec(db, *ASSERT_DATA)
    steps = [{"id": "cust", "source": {"upstream_table": "customers"}, "operations": []},
             {"id": "s", "source": {"upstream_table": "o"}, "operations": [
                 {"op": "assert", "on_failure": "record", "checks": [
                     {"id": "positive_qty", "expect": "true", "condition": "qty > 0"},
                     {"id": "unique_id", "expect": "unique", "columns": ["id"], "ignore_nulls": True},
                     {"id": "known_cust", "expect": "exists", "right": {"ref": "cust"}, "on_columns": ["cust"]}]}]}]
    assert _run(mod, db, steps, [{"from": "s", "table": "checked", "mode": "replace"}]).success
    rows = _fetch(db, 'SELECT id, qty, cust, "_assert_positive_qty", "_assert_unique_id", "_assert_known_cust", "_is_error" '
                      "FROM checked ORDER BY cust, qty NULLS LAST")
    assert rows == [
        (1, 5, "a", False, False, False, False),
        (None, None, "a", True, False, False, True),
        (2, -1, "b", True, False, False, True),
        (2, 3, "z", False, True, True, True),
    ]


def test_assert_fail_mode_stops_before_the_sink_writes(mod, tmp_path):
    db = tmp_path / "a.duckdb"
    _exec(db, *ASSERT_DATA)
    steps = [{"id": "s", "source": {"upstream_table": "o"}, "operations": [
        {"op": "assert", "checks": [{"id": "positive_qty", "expect": "true", "condition": "qty > 0", "ignore_nulls": True,
                                     "description": "quantities are positive"}]}]}]
    result = _run(mod, db, steps, [{"from": "s", "table": "checked", "mode": "replace"}], raise_on_error=False)
    assert not result.success
    failure = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    assert "'positive_qty' failed on 1 row(s): quantities are positive" in str(failure.step_failure_data.error)
    assert not _fetch(db, "SELECT * FROM information_schema.tables WHERE table_name = 'checked'")


def test_assert_fail_mode_passes_through(mod, tmp_path):
    db = tmp_path / "a.duckdb"
    _exec(db, *ASSERT_DATA)
    steps = [{"id": "s", "source": {"upstream_table": "o"}, "operations": [
        {"op": "assert", "checks": [{"id": "known", "expect": "true", "condition": "cust IS NOT NULL"}]}]}]
    assert _run(mod, db, steps, [{"from": "s", "table": "checked", "mode": "replace"}]).success
    assert [c[0] for c in _fetch(db, "DESCRIBE checked")] == ["id", "qty", "cust"]


# -- flatten / parse / stringify --------------------------------------------------

def test_flatten_real_duckdb(mod, tmp_path):
    db = tmp_path / "f.duckdb"
    _exec(db, "CREATE TABLE orders (ord INTEGER, items STRUCT(sku VARCHAR, p STRUCT(q INTEGER))[])",
          "INSERT INTO orders VALUES (1, [{'sku': 'A', 'p': {'q': 1}}, {'sku': 'B', 'p': {'q': 2}}]), (2, []), (3, NULL)")
    _flat(mod, db, "orders", [{"op": "flatten", "column": "items", "output_column": "item", "fields": {"sku": "sku", "qty": "p.q"}}])
    assert _fetch(db, "SELECT ord, sku, qty FROM out_t ORDER BY ord, sku NULLS LAST") == [
        (1, "A", 1), (1, "B", 2), (2, None, None), (3, None, None)]
    _flat(mod, db, "orders", [{"op": "flatten", "column": "items", "keep_empty": False}], out="dropped")
    assert [c[0] for c in _fetch(db, "DESCRIBE dropped")] == ["ord", "items"]
    assert _fetch(db, "SELECT count(*) FROM dropped") == [(2,)]


def test_flatten_sql_per_dialect(mod):
    op = {"op": "flatten", "column": "items", "output_column": "item"}
    assert "LATERAL FLATTEN(input => _l.\"items\", outer => TRUE)" in mod._build_op_sql("p", op, "snowflake", {})
    assert 'LEFT JOIN UNNEST(_l."items") AS _u' in mod._build_op_sql("p", op, "bigquery", {})
    assert "LATERAL VIEW OUTER explode(" in mod._build_op_sql("p", op, "databricks", {})
    with pytest.raises(ValueError, match="OPENJSON"):
        mod._build_op_sql("p", op, "mssql", {})


def test_parse_and_stringify_real_duckdb(mod, tmp_path):
    db = tmp_path / "j.duckdb"
    _exec(db, "CREATE TABLE raw (id INTEGER, j VARCHAR, a DOUBLE, b VARCHAR)",
          """INSERT INTO raw VALUES (1, '{"a": {"b": 1}, "c": "x"}', 1, 'x'), (2, 'not json', NULL, 'y'), (3, NULL, 2, NULL)""")
    _flat(mod, db, "raw", [
        {"op": "parse", "column": "j", "fields": {"jb": "a.b", "jc": "c"}},
        {"op": "stringify", "columns": ["a", "b"], "output_column": "obj"},
    ])
    assert _fetch(db, "SELECT id, jb, jc, obj FROM out_t ORDER BY id") == [
        (1, "1", "x", '{"a":1.0,"b":"x"}'), (2, None, None, '{"a":null,"b":"y"}'), (3, None, None, '{"a":2.0,"b":null}')]


def test_parse_and_stringify_sql_per_dialect(mod):
    parse = {"op": "parse", "column": "j", "fields": {"city": "addr.city"}}
    assert "JSON_VALUE(SAFE.PARSE_JSON(_l.\"j\"), '$.addr.city')" in mod._build_op_sql("p", parse, "bigquery", {})
    assert "CASE WHEN ISJSON(_l.[j]) = 1 THEN JSON_VALUE(_l.[j], '$.addr.city') END" in mod._build_op_sql("p", parse, "mssql", {})
    assert "JSON_EXTRACT_PATH_TEXT(_l.\"j\", 'addr', 'city', TRUE)" in mod._build_op_sql("p", parse, "redshift", {})
    with pytest.raises(ValueError, match="fields"):
        mod._build_op_sql("p", {"op": "parse", "column": "j", "output_column": "o"}, "mssql", {})
    st = {"op": "stringify", "columns": ["a", "b"], "output_column": "j"}
    assert "OBJECT_CONSTRUCT_KEEP_NULL('a', _l.\"a\", 'b', _l.\"b\")" in mod._build_op_sql("p", st, "snowflake", {})
    assert "FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES" in mod._build_op_sql("p", st, "mssql", {})
    with pytest.raises(ValueError, match="redshift"):
        mod._build_op_sql("p", st, "redshift", {})

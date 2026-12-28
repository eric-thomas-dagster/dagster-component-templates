"""ADF Mapping Data Flow ops: surrogate_key, window, alter_row, assert, flatten, parse, stringify, and the
alter_row-aware table sink (row_action_column). polars_pipeline has the same ops and fields and a twin of this file;
the expected values follow the data flow reference semantics (the full ADF converter's interpreter)."""
import math

import dagster as dg
import pandas as pd
import pytest


def _op(mod, df, op, step_outputs=None):
    return mod._apply_op(df, op, step_outputs or {})


def _vals(series):
    return [None if (v is None or (isinstance(v, float) and math.isnan(v)) or v is pd.NA) else v for v in series.tolist()]


# -- surrogate_key ------------------------------------------------------------

def test_surrogate_key_counts_from_start(mod):
    out = _op(mod, pd.DataFrame({"x": ["a", "b", "c"]}), {"op": "surrogate_key", "column": "sk", "start": 100})
    assert _vals(out["sk"]) == [100, 101, 102]


def test_surrogate_key_step_and_order_by(mod):
    df = pd.DataFrame({"x": ["c", "a", "b"]})
    out = _op(mod, df, {"op": "surrogate_key", "column": "sk", "start": 1, "step": 10, "order_by": "x"})
    assert list(out["x"]) == ["c", "a", "b"]          # row order kept
    assert _vals(out["sk"]) == [21, 1, 11]


def test_surrogate_key_rejects_zero_step(mod):
    with pytest.raises(ValueError, match="step"):
        _op(mod, pd.DataFrame({"x": [1]}), {"op": "surrogate_key", "column": "sk", "step": 0})


# -- window -------------------------------------------------------------------

WINDOW_DF = pd.DataFrame({
    "g": ["a", "a", "a", "b", "b"],
    "t": [3, 1, 2, 1, 2],
    "v": [30.0, 10.0, None, 5.0, 7.0],
})


def test_window_ranking_and_offsets(mod):
    out = _op(mod, WINDOW_DF, {
        "op": "window", "group_by": ["g"], "order_by": ["t"],
        "columns": {
            "rn": "row_number",
            "prev_v": {"function": "lag", "column": "v"},
            "next_t": {"function": "lead", "column": "t", "default": -1},
        },
    })
    assert _vals(out["rn"]) == [3, 1, 2, 1, 2]
    assert _vals(out["prev_v"]) == [None, None, 10.0, None, 5.0]
    assert _vals(out["next_t"]) == [-1, 2, 3, 2, -1]


def test_window_rank_and_dense_rank_ties(mod):
    df = pd.DataFrame({"s": [10, 20, 20, 30]})
    out = _op(mod, df, {"op": "window", "order_by": "s", "ascending": False,
                        "columns": {"r": "rank", "d": "dense_rank"}})
    assert _vals(out["r"]) == [4, 2, 2, 1]
    assert _vals(out["d"]) == [3, 2, 2, 1]


def test_window_aggregate_whole_partition_by_default(mod):
    out = _op(mod, WINDOW_DF, {"op": "window", "group_by": "g", "order_by": "t",
                               "columns": {"total": {"function": "sum", "column": "v"},
                                           "n": {"function": "count", "column": "v"},
                                           "first_v": {"function": "first", "column": "v"}}})
    assert _vals(out["total"]) == [40.0, 40.0, 40.0, 12.0, 12.0]
    assert _vals(out["n"]) == [2, 2, 2, 2, 2]
    assert _vals(out["first_v"]) == [10.0, 10.0, 10.0, 5.0, 5.0]


def test_window_running_and_trailing_frames(mod):
    out = _op(mod, WINDOW_DF, {"op": "window", "group_by": "g", "order_by": "t", "columns": {
        "running": {"function": "sum", "column": "v", "rows_between": [None, 0]},
        "last2": {"function": "mean", "column": "v", "rows_between": [-1, 0]},
        "rows": {"function": "count", "rows_between": [None, 0]},
    }})
    # group a in t order: t=1 v=10, t=2 v=None, t=3 v=30
    assert _vals(out["running"]) == [40.0, 10.0, 10.0, 5.0, 12.0]
    assert _vals(out["last2"]) == [30.0, 10.0, 10.0, 5.0, 6.0]
    assert _vals(out["rows"]) == [3, 1, 2, 1, 2]


def test_window_validation(mod):
    with pytest.raises(ValueError, match="needs 'order_by'"):
        _op(mod, WINDOW_DF, {"op": "window", "columns": {"rn": "row_number"}})
    with pytest.raises(ValueError, match="rows_between"):
        _op(mod, WINDOW_DF, {"op": "window", "order_by": "t", "columns": {"s": {"function": "sum", "column": "v", "rows_between": [0, 2]}}})


# -- alter_row ----------------------------------------------------------------

def test_alter_row_first_matching_policy_wins_default_insert(mod):
    df = pd.DataFrame({"id": [1, 2, 3, 4], "status": ["gone", "changed", "new", "other"]})
    out = _op(mod, df, {"op": "alter_row", "policies": [
        {"action": "delete", "condition": "status = 'gone'"},
        {"action": "update", "condition": "status IN ('changed', 'gone')"},
        {"action": "upsert", "condition": "status = 'new'"},
    ]})
    assert list(out["_row_action"]) == ["delete", "update", "upsert", "insert"]


def test_alter_row_custom_column_and_bad_action(mod):
    out = _op(mod, pd.DataFrame({"id": [1]}), {"op": "alter_row", "column": "act", "policies": [{"action": "upsert"}]})
    assert list(out["act"]) == ["upsert"]
    with pytest.raises(ValueError, match="action"):
        _op(mod, pd.DataFrame({"id": [1]}), {"op": "alter_row", "policies": [{"action": "merge"}]})


# -- assert -------------------------------------------------------------------

ASSERT_DF = pd.DataFrame({"id": [1, 2, 2, None], "qty": [5, -1, 3, None], "cust": ["a", "b", "z", "a"]})
CUSTOMERS = pd.DataFrame({"cust": ["a", "b"]})


def test_assert_fail_mode_raises_with_check_id(mod):
    with pytest.raises(ValueError, match="'positive_qty' failed on 1 row"):
        _op(mod, ASSERT_DF, {"op": "assert", "checks": [
            {"id": "positive_qty", "expect": "true", "condition": "qty > 0", "ignore_nulls": True}]})


def test_assert_passes_returns_frame_unchanged(mod):
    out = _op(mod, ASSERT_DF, {"op": "assert", "checks": [
        {"id": "known_qty", "expect": "true", "condition": "qty IS NULL OR qty < 100"}]})
    assert list(out.columns) == list(ASSERT_DF.columns)


def test_assert_record_mode_flags_each_check(mod):
    out = _op(mod, ASSERT_DF, {"op": "assert", "on_failure": "record", "checks": [
        {"id": "positive_qty", "expect": "true", "condition": "qty > 0"},
        {"id": "unique_id", "expect": "unique", "columns": ["id"], "ignore_nulls": True},
        {"id": "known_cust", "expect": "exists", "right": {"ref": "customers"}, "on_columns": ["cust"]},
    ]}, {"customers": CUSTOMERS})
    assert list(out["_assert_positive_qty"]) == [False, True, False, True]    # a NULL condition fails without ignore_nulls
    assert list(out["_assert_unique_id"]) == [False, False, True, False]      # the second 2 fails; NULL id ignored
    assert list(out["_assert_known_cust"]) == [False, False, True, False]
    assert list(out["_is_error"]) == [False, True, True, True]


def test_assert_filter_limits_rows_checked(mod):
    out = _op(mod, ASSERT_DF, {"op": "assert", "on_failure": "record", "checks": [
        {"id": "pos", "expect": "true", "condition": "qty > 0", "filter": "cust = 'b'"}]})
    assert list(out["_assert_pos"]) == [False, True, False, False]


# -- flatten ------------------------------------------------------------------

def test_flatten_unrolls_and_keeps_empty_as_null(mod):
    df = pd.DataFrame({"order": [1, 2, 3], "items": [[{"sku": "A", "p": {"q": 1}}, {"sku": "B", "p": {"q": 2}}], [], None]})
    out = _op(mod, df, {"op": "flatten", "column": "items", "output_column": "item", "fields": {"sku": "sku", "qty": "p.q"}})
    assert list(out["order"]) == [1, 1, 2, 3]
    assert _vals(out["sku"]) == ["A", "B", None, None]
    assert _vals(out["qty"]) == [1, 2, None, None]


def test_flatten_drop_empty_and_replace_in_place(mod):
    df = pd.DataFrame({"order": [1, 2], "tags": [["x", "y"], []]})
    out = _op(mod, df, {"op": "flatten", "column": "tags", "keep_empty": False})
    assert list(out.columns) == ["order", "tags"]
    assert list(out["tags"]) == ["x", "y"]


# -- parse / stringify ----------------------------------------------------------

def test_parse_fields_and_bad_json_is_null(mod):
    df = pd.DataFrame({"j": ['{"a": {"B": 1}, "c": "x"}', "not json", None]})
    out = _op(mod, df, {"op": "parse", "column": "j", "fields": {"b": "a.b", "c": "c"}})
    assert _vals(out["b"]) == [1, None, None]          # keys match case-insensitively
    assert _vals(out["c"]) == ["x", None, None]
    assert list(out["j"])[0].startswith("{")              # with fields only, the text column is kept as it was


def test_parse_whole_document_into_column(mod):
    out = _op(mod, pd.DataFrame({"j": ['[1, 2]']}), {"op": "parse", "column": "j", "output_column": "arr"})
    assert out["arr"].iloc[0] == [1, 2]


def test_stringify_columns_and_single_column(mod):
    df = pd.DataFrame({"a": [1, None], "b": ["x", "y"], "o": [{"k": 1}, None]})
    out = _op(mod, df, {"op": "stringify", "columns": ["a", "b"], "output_column": "j"})
    assert list(out["j"]) == ['{"a":1.0,"b":"x"}', '{"a":null,"b":"y"}']
    out = _op(mod, df, {"op": "stringify", "column": "o", "output_column": "oj"})
    assert _vals(out["oj"]) == ['{"k":1}', None]
    with pytest.raises(ValueError, match="exactly one"):
        _op(mod, df, {"op": "stringify", "columns": ["a"], "column": "o"})


def test_parse_then_stringify_round_trip(mod):
    df = pd.DataFrame({"j": ['{"a":1,"b":[1,2]}']})
    out = _op(mod, _op(mod, df, {"op": "parse", "column": "j", "output_column": "o"}),
              {"op": "stringify", "column": "o", "output_column": "j2"})
    assert out["j2"].iloc[0] == '{"a":1,"b":[1,2]}'


# -- group_by keeps a null key as its own group (ADF Aggregate, SQL, polars) -----

def test_group_by_keeps_null_group_key(mod):
    df = pd.DataFrame({"region": ["east", None, "east", None], "amt": [1, 2, 3, 4]})
    out = _op(mod, df, {"op": "group_by", "group_by": ["region"], "aggregations": {"total": {"col": "amt", "agg": "sum"}}})
    assert sorted(zip(_vals(out["region"]), out["total"]), key=str) == [("east", 4), (None, 6)]


# -- materialized flow: source -> derive -> window -> alter_row -> table sink ---

class _DuckResource(dg.ConfigurableResource):
    path: str

    def get_connection(self):
        import duckdb
        return duckdb.connect(self.path)


def test_row_action_table_sink_applies_delete_update_upsert_insert(mod, tmp_path):
    import duckdb
    db = str(tmp_path / "t.duckdb")
    con = duckdb.connect(db)
    con.execute("CREATE TABLE dim (id INTEGER, name VARCHAR)")
    con.execute("INSERT INTO dim VALUES (1, 'one'), (2, 'two'), (3, 'three')")
    con.close()

    @dg.asset
    def changes():
        return pd.DataFrame({"id": [1, 2, 4, 5, 6, 3], "name": ["ONE", "x", "four", "five", "six", "dup"],
                             "op": ["U", "D", "U", "S", "I", "I"]})

    comp = mod.PandasPipelineComponent(
        asset_name="dim_changes",
        steps=[{"id": "tagged", "source": {"kind": "upstream", "upstream_asset_key": "changes"}, "operations": [
            {"op": "alter_row", "policies": [
                {"action": "update", "condition": "op = 'U'"},
                {"action": "delete", "condition": "op = 'D'"},
                {"action": "upsert", "condition": "op = 'S'"}]},
            {"op": "drop", "columns": ["op"]},
        ]}],
        sinks=[{"from": "tagged", "kind": "table", "resource_key": "db", "table": "dim",
                "match": ["id"], "row_action_column": "_row_action"}],
    )
    defs = dg.Definitions.merge(dg.Definitions(assets=[changes]), comp.build_defs(None))
    result = dg.materialize([changes, defs.get_assets_def(dg.AssetKey("dim_changes"))],
                            resources={"db": _DuckResource(path=db)})
    assert result.success
    con = duckdb.connect(db)
    rows = con.execute("SELECT id, name FROM dim ORDER BY id").fetchall()
    con.close()
    # 1 updated, 2 deleted, 3 kept (insert of an existing key is skipped), 4 skipped (update of a missing key),
    # 5 upserted (added), 6 inserted
    assert rows == [(1, "ONE"), (3, "three"), (5, "five"), (6, "six")]


def test_row_action_sink_over_sqlalchemy(mod, tmp_path):
    import sqlalchemy
    eng = sqlalchemy.create_engine(f"sqlite:///{tmp_path / 's.db'}")
    with eng.begin() as c:
        c.exec_driver_sql("CREATE TABLE dim (id INTEGER, name TEXT)")
        c.exec_driver_sql("INSERT INTO dim VALUES (1, 'one'), (2, 'two')")
    sdf = pd.DataFrame({"id": [1, 2, 3], "name": ["ONE", "two", "three"], "_row_action": ["upsert", "delete", "insert"]})
    counts = mod._write_row_actions(eng, "dim", "dim", None, sdf, "_row_action", ["id"], "_b")
    assert counts == {"insert": 1, "update": 0, "upsert": 1, "delete": 1}
    with eng.connect() as c:
        assert c.exec_driver_sql("SELECT id, name FROM dim ORDER BY id").fetchall() == [(1, "ONE"), (3, "three")]
    eng.dispose()

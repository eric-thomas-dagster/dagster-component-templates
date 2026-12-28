"""ADF Mapping Data Flow ops: surrogate_key, window, alter_row, assert, flatten, parse, stringify, and the
alter_row-aware table sink (row_action_column). The twin of pandas_pipeline's test_adf_dataflow_ops.py: same ops,
same fields, same expected values."""
import dagster as dg
import polars as pl
import pytest


def _op(mod, data, op, step_outputs=None):
    lf = pl.DataFrame(data, strict=False).lazy() if isinstance(data, dict) else data.lazy()
    refs = {k: pl.DataFrame(v, strict=False).lazy() for k, v in (step_outputs or {}).items()}
    return mod._apply_op(pl, lf, op, refs).collect()


# -- surrogate_key ------------------------------------------------------------

def test_surrogate_key_counts_from_start(mod):
    out = _op(mod, {"x": ["a", "b", "c"]}, {"op": "surrogate_key", "column": "sk", "start": 100})
    assert out["sk"].to_list() == [100, 101, 102]


def test_surrogate_key_step_and_order_by(mod):
    out = _op(mod, {"x": ["c", "a", "b"]}, {"op": "surrogate_key", "column": "sk", "start": 1, "step": 10, "order_by": "x"})
    assert out["x"].to_list() == ["c", "a", "b"]
    assert out["sk"].to_list() == [21, 1, 11]


def test_surrogate_key_rejects_zero_step(mod):
    with pytest.raises(ValueError, match="step"):
        _op(mod, {"x": [1]}, {"op": "surrogate_key", "column": "sk", "step": 0})


# -- window -------------------------------------------------------------------

WINDOW_DF = {"g": ["a", "a", "a", "b", "b"], "t": [3, 1, 2, 1, 2], "v": [30.0, 10.0, None, 5.0, 7.0]}


def test_window_ranking_and_offsets(mod):
    out = _op(mod, WINDOW_DF, {
        "op": "window", "group_by": ["g"], "order_by": ["t"],
        "columns": {
            "rn": "row_number",
            "prev_v": {"function": "lag", "column": "v"},
            "next_t": {"function": "lead", "column": "t", "default": -1},
        },
    })
    assert out["rn"].to_list() == [3, 1, 2, 1, 2]
    assert out["prev_v"].to_list() == [None, None, 10.0, None, 5.0]
    assert out["next_t"].to_list() == [-1, 2, 3, 2, -1]


def test_window_rank_and_dense_rank_ties(mod):
    out = _op(mod, {"s": [10, 20, 20, 30]}, {"op": "window", "order_by": "s", "ascending": False,
                                              "columns": {"r": "rank", "d": "dense_rank"}})
    assert out["r"].to_list() == [4, 2, 2, 1]
    assert out["d"].to_list() == [3, 2, 2, 1]


def test_window_aggregate_whole_partition_by_default(mod):
    out = _op(mod, WINDOW_DF, {"op": "window", "group_by": "g", "order_by": "t",
                               "columns": {"total": {"function": "sum", "column": "v"},
                                           "n": {"function": "count", "column": "v"},
                                           "first_v": {"function": "first", "column": "v"}}})
    assert out["total"].to_list() == [40.0, 40.0, 40.0, 12.0, 12.0]
    assert out["n"].to_list() == [2, 2, 2, 2, 2]
    assert out["first_v"].to_list() == [10.0, 10.0, 10.0, 5.0, 5.0]


def test_window_running_and_trailing_frames(mod):
    out = _op(mod, WINDOW_DF, {"op": "window", "group_by": "g", "order_by": "t", "columns": {
        "running": {"function": "sum", "column": "v", "rows_between": [None, 0]},
        "last2": {"function": "mean", "column": "v", "rows_between": [-1, 0]},
        "rows": {"function": "count", "rows_between": [None, 0]},
    }})
    assert out["running"].to_list() == [40.0, 10.0, 10.0, 5.0, 12.0]
    assert out["last2"].to_list() == [30.0, 10.0, 10.0, 5.0, 6.0]
    assert out["rows"].to_list() == [3, 1, 2, 1, 2]


def test_window_validation(mod):
    with pytest.raises(ValueError, match="needs 'order_by'"):
        _op(mod, WINDOW_DF, {"op": "window", "columns": {"rn": "row_number"}})
    with pytest.raises(ValueError, match="rows_between"):
        _op(mod, WINDOW_DF, {"op": "window", "order_by": "t", "columns": {"s": {"function": "sum", "column": "v", "rows_between": [0, 2]}}})


# -- alter_row ----------------------------------------------------------------

def test_alter_row_first_matching_policy_wins_default_insert(mod):
    out = _op(mod, {"id": [1, 2, 3, 4], "status": ["gone", "changed", "new", "other"]}, {"op": "alter_row", "policies": [
        {"action": "delete", "condition": "status = 'gone'"},
        {"action": "update", "condition": "status IN ('changed', 'gone')"},
        {"action": "upsert", "condition": "status = 'new'"},
    ]})
    assert out["_row_action"].to_list() == ["delete", "update", "upsert", "insert"]


def test_alter_row_custom_column_and_bad_action(mod):
    out = _op(mod, {"id": [1]}, {"op": "alter_row", "column": "act", "policies": [{"action": "upsert"}]})
    assert out["act"].to_list() == ["upsert"]
    with pytest.raises(ValueError, match="action"):
        _op(mod, {"id": [1]}, {"op": "alter_row", "policies": [{"action": "merge"}]})


# -- assert -------------------------------------------------------------------

ASSERT_DF = {"id": [1, 2, 2, None], "qty": [5, -1, 3, None], "cust": ["a", "b", "z", "a"]}
CUSTOMERS = {"cust": ["a", "b"]}


def test_assert_fail_mode_raises_with_check_id(mod):
    with pytest.raises(ValueError, match="'positive_qty' failed on 1 row"):
        _op(mod, ASSERT_DF, {"op": "assert", "checks": [
            {"id": "positive_qty", "expect": "true", "condition": "qty > 0", "ignore_nulls": True}]})


def test_assert_passes_returns_frame_unchanged(mod):
    out = _op(mod, ASSERT_DF, {"op": "assert", "checks": [
        {"id": "known_qty", "expect": "true", "condition": "qty IS NULL OR qty < 100"}]})
    assert out.columns == list(ASSERT_DF)


def test_assert_record_mode_flags_each_check(mod):
    out = _op(mod, ASSERT_DF, {"op": "assert", "on_failure": "record", "checks": [
        {"id": "positive_qty", "expect": "true", "condition": "qty > 0"},
        {"id": "unique_id", "expect": "unique", "columns": ["id"], "ignore_nulls": True},
        {"id": "known_cust", "expect": "exists", "right": {"ref": "customers"}, "on_columns": ["cust"]},
    ]}, {"customers": CUSTOMERS})
    assert out["_assert_positive_qty"].to_list() == [False, True, False, True]
    assert out["_assert_unique_id"].to_list() == [False, False, True, False]
    assert out["_assert_known_cust"].to_list() == [False, False, True, False]
    assert out["_is_error"].to_list() == [False, True, True, True]
    assert out.columns[:3] == ["id", "qty", "cust"]


def test_assert_filter_limits_rows_checked(mod):
    out = _op(mod, ASSERT_DF, {"op": "assert", "on_failure": "record", "checks": [
        {"id": "pos", "expect": "true", "condition": "qty > 0", "filter": "cust = 'b'"}]})
    assert out["_assert_pos"].to_list() == [False, True, False, False]


# -- flatten ------------------------------------------------------------------

def test_flatten_unrolls_and_keeps_empty_as_null(mod):
    data = {"order": [1, 2, 3], "items": [[{"sku": "A", "p": {"q": 1}}, {"sku": "B", "p": {"q": 2}}], [], None]}
    out = _op(mod, data, {"op": "flatten", "column": "items", "output_column": "item", "fields": {"sku": "sku", "qty": "p.q"}})
    assert out["order"].to_list() == [1, 1, 2, 3]
    assert out["sku"].to_list() == ["A", "B", None, None]
    assert out["qty"].to_list() == [1, 2, None, None]


def test_flatten_drop_empty_and_replace_in_place(mod):
    out = _op(mod, {"order": [1, 2], "tags": [["x", "y"], []]}, {"op": "flatten", "column": "tags", "keep_empty": False})
    assert out.columns == ["order", "tags"]
    assert out["tags"].to_list() == ["x", "y"]


# -- parse / stringify ----------------------------------------------------------

def test_parse_fields_and_bad_json_is_null(mod):
    out = _op(mod, {"j": ['{"a": {"B": 1}, "c": "x"}', "not json", None]},
              {"op": "parse", "column": "j", "fields": {"b": "a.b", "c": "c"}})
    assert out["b"].to_list() == [1, None, None]
    assert out["c"].to_list() == ["x", None, None]
    assert out["j"].to_list()[0].startswith("{")


def test_parse_whole_document_into_column(mod):
    out = _op(mod, {"j": ['{"k": 1, "arr": [1, 2]}']}, {"op": "parse", "column": "j", "output_column": "o"})
    assert out["o"].to_list() == [{"k": 1, "arr": [1, 2]}]


def test_stringify_columns_and_single_column(mod):
    data = pl.DataFrame({"a": [1.0, None], "b": ["x", "y"], "o": [{"k": 1}, None]})
    out = _op(mod, data, {"op": "stringify", "columns": ["a", "b"], "output_column": "j"})
    assert out["j"].to_list() == ['{"a":1.0,"b":"x"}', '{"a":null,"b":"y"}']
    out = _op(mod, data, {"op": "stringify", "column": "o", "output_column": "oj"})
    assert out["oj"].to_list() == ['{"k":1}', None]
    with pytest.raises(ValueError, match="exactly one"):
        _op(mod, data, {"op": "stringify", "columns": ["a"], "column": "o"})


def test_parse_then_stringify_round_trip(mod):
    lf = pl.DataFrame({"j": ['{"a":1,"b":[1,2]}']}).lazy()
    lf = mod._apply_op(pl, lf, {"op": "parse", "column": "j", "output_column": "o"}, {})
    out = mod._apply_op(pl, lf, {"op": "stringify", "column": "o", "output_column": "j2"}, {}).collect()
    assert out["j2"].to_list() == ['{"a":1,"b":[1,2]}']


def test_new_ops_have_required_field_checks(mod):
    with pytest.raises(ValueError, match="needs `column:`"):
        mod._fix_and_check_op("s", 0, {"op": "flatten"})


# -- materialized flow with the row-action table sink -----------------------------

class _DuckResource(dg.ConfigurableResource):
    path: str

    def get_connection(self):
        import duckdb
        return duckdb.connect(self.path)


def test_row_action_table_sink_applies_delete_update_upsert_insert(mod, tmp_path):
    import duckdb
    db = str(tmp_path / "t.duckdb")
    con = duckdb.connect(db)
    con.execute("CREATE TABLE dim (id BIGINT, name VARCHAR)")
    con.execute("INSERT INTO dim VALUES (1, 'one'), (2, 'two'), (3, 'three')")
    con.close()

    @dg.asset
    def changes():
        return pl.DataFrame({"id": [1, 2, 4, 5, 6, 3], "name": ["ONE", "x", "four", "five", "six", "dup"],
                             "op": ["U", "D", "U", "S", "I", "I"]})

    comp = mod.PolarsPipelineComponent(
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
    assert rows == [(1, "ONE"), (3, "three"), (5, "five"), (6, "six")]

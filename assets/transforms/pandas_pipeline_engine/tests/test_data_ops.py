"""Data steps on real files (local disk) and SQLite, compared with pandas computed by hand."""
import pandas as pd
import pytest

from .conftest import example_docs, metadata, run

ORDERS = pd.DataFrame({
    "order_id": [1, 2, 3, 4, 5, 6, 7],
    "region": ["EU", "US", "EU", "APAC", "US", "EU", None],
    "amount": [120.0, 80.0, 300.0, 150.0, None, 99.0, 500.0],
    "status": ["paid", "paid", "cancelled", "paid", "paid", "paid", "paid"],
    "customer": ["c1", "c2", "c1", "c3", "c2", "c4", "c5"],
})


@pytest.fixture()
def orders_csv(tmp_path):
    p = tmp_path / "orders.csv"
    ORDERS.to_csv(p, index=False)
    return p


def test_example_csv_filter_aggregate_parquet(mod, orders_csv, tmp_path):
    doc = example_docs()[1]
    out = tmp_path / "out" / "by_region.parquet"
    comp = mod.PandasPipelineEngineComponent(**doc["attributes"])
    result = run(comp, {"ops": {"orders_by_region_pipeline": {"config": {"source_path": str(orders_csv), "output_path": str(out)}}}})
    written = pd.read_parquet(out)
    # by hand: amount >= 100, not cancelled -> EU 120, APAC 150, None 500 ; NULL amount (order 5) is dropped
    expected = (ORDERS[(ORDERS.amount >= 100) & (ORDERS.status != "cancelled")]
                .groupby("region", dropna=False).agg(orders=("order_id", "size"), total_amount=("amount", "sum"), avg_amount=("amount", "mean"))
                .reset_index().sort_values("total_amount", ascending=False).reset_index(drop=True))
    pd.testing.assert_frame_equal(written, expected, check_dtype=False)
    md = metadata(result, "orders_by_region_pipeline")
    assert md["outputs"] == {"regions": 3} and md["dagster/row_count"] == 3
    assert metadata(result, "orders_by_region")["rows_written"] == 3            # the write target is its own asset
    assert result.output_for_node("orders_by_region_pipeline", "result").equals(written)  # output_dataset

    result = run(comp, {"ops": {"orders_by_region_pipeline": {"config": {"source_path": str(orders_csv), "output_path": str(out), "min_amount": 1000}}}})
    assert len(pd.read_parquet(out)) == 0


def test_null_semantics_in_where(mod, orders_csv):
    """SQL three-valued logic: NOT (amount > 100) does not keep the NULL-amount row."""
    c = mod.PandasPipelineEngineComponent(asset_name="p", output_dataset="f", steps=[
        {"name": "o", "op": "read", "path": str(orders_csv)},
        {"name": "f", "op": "filter_rows", "input": "o", "where": "NOT (amount > 100) AND region IS NOT NULL"}])
    got = run(c).output_for_node("p", "result")
    assert sorted(got.order_id) == [2, 6]


def test_row_expressions(mod, orders_csv):
    c = mod.PandasPipelineEngineComponent(asset_name="p", output_dataset="d", parameters={"regions": ["EU", "US"]}, steps=[
        {"name": "o", "op": "read", "path": str(orders_csv)},
        {"name": "d", "op": "derive", "input": "o", "columns": {
            "big": "CASE WHEN amount >= 150 THEN 'big' WHEN amount IS NULL THEN 'unknown' ELSE 'small' END",
            "in_scope": "region IN (@{pipeline().parameters.regions})",
            "mid": "amount BETWEEN 90 AND 150",
            "c_like": "customer LIKE 'c_'",
            "amount_int": "CAST(amount AS int)",
            "label": "lower(coalesce(region, 'none')) || '-' || CAST(order_id AS varchar)",
            "doubled": "amount * 2",
            "plus_one": "doubled + 1",
        }}])
    d = run(c).output_for_node("p", "result").set_index("order_id")
    assert list(d.big) == ["small", "small", "big", "big", "unknown", "small", "big"]
    assert d.in_scope.tolist()[:6] == [True, True, True, False, True, True] and pd.isna(d.in_scope[7])
    assert d.mid.tolist()[:4] == [True, False, False, True] and pd.isna(d.mid[5])
    assert d.c_like.all()
    assert d.amount_int[3] == 300 and pd.isna(d.amount_int[5])
    assert d.label[7] == "none-7" and d.label[1] == "eu-1"
    assert d.plus_one[1] == 241.0


def test_join_union_pivot_sort_select_distinct_limit(mod, orders_csv, tmp_path):
    regions = tmp_path / "regions.json"
    pd.DataFrame({"code": ["EU", "US"], "name": ["Europe", "United States"]}).to_json(regions, orient="records")
    steps = [
        {"name": "o", "op": "read", "path": str(orders_csv)},
        {"name": "r", "op": "read", "path": str(regions)},
        {"name": "inner", "op": "join", "input": "o", "right": "r", "on": {"region": "code"}},
        {"name": "left", "op": "join", "input": "o", "right": "r", "on": {"region": "code"}, "how": "left"},
        {"name": "semi", "op": "join", "input": "o", "right": "r", "on": {"region": "code"}, "how": "semi"},
        {"name": "anti", "op": "join", "input": "o", "right": "r", "on": {"region": "code"}, "how": "anti"},
        {"name": "both", "op": "union", "inputs": ["semi", "anti", "semi"], "distinct": True},
        {"name": "pv", "op": "pivot", "input": "o", "index": "status", "columns": "region", "values": "amount", "agg": "sum"},
        {"name": "srt", "op": "sort", "input": "o", "by": ["region", "amount desc"]},
        {"name": "sel", "op": "select", "input": "srt", "columns": ["order_id AS id", "region"], "rename": {"region": "r"}},
        {"name": "dst", "op": "distinct", "input": "o", "columns": "customer"},
        {"name": "top2", "op": "limit", "input": "srt", "n": 2},
    ]
    c = mod.PandasPipelineEngineComponent(asset_name="p", steps=steps)
    md = metadata(run(c))
    assert md["datasets"] == {"o": 7, "r": 2, "inner": 5, "left": 7, "semi": 5, "anti": 2, "both": 7, "pv": 2, "srt": 7, "sel": 7, "dst": 5, "top2": 2}
    c = mod.PandasPipelineEngineComponent(asset_name="p", steps=steps, output_dataset="sel")
    sel = run(c).output_for_node("p", "result")
    assert list(sel.columns) == ["id", "r"] and sel.id.tolist()[:3] == [4, 3, 1]
    c = mod.PandasPipelineEngineComponent(asset_name="p", steps=steps, output_dataset="pv")
    pv = run(c).output_for_node("p", "result").set_index("status")
    assert pv.loc["paid", "EU"] == 219.0 and pv.loc["cancelled", "EU"] == 300.0


def test_global_aggregate_and_count_distinct(mod, orders_csv):
    c = mod.PandasPipelineEngineComponent(asset_name="p", output_dataset="a", steps=[
        {"name": "o", "op": "read", "path": str(orders_csv)},
        {"name": "a", "op": "aggregate", "input": "o", "aggregations": {
            "n": "count(*)", "n_amount": "count(amount)", "customers": "count(distinct customer)", "big_total": "sum(amount * 2)", "mx": "max(amount)"}}])
    a = run(c).output_for_node("p", "result").iloc[0].to_dict()
    assert a == {"n": 7, "n_amount": 6, "customers": 5, "big_total": 2498.0, "mx": 500.0}


def test_lookup_drives_a_foreach_that_writes_one_file_per_region(mod, orders_csv, tmp_path):
    """Data -> control flow: a lookup's rows become foreach items; each iteration filters and writes."""
    c = mod.PandasPipelineEngineComponent(asset_name="p", variables={"files": []}, steps=[
        {"name": "o", "op": "read", "path": str(orders_csv)},
        {"name": "regions", "op": "aggregate", "input": "o", "group_by": "region", "aggregations": {"n": "count(*)"}, "depends_on": "o"},
        {"name": "known", "op": "filter_rows", "input": "regions", "where": "region IS NOT NULL", "depends_on": "regions"},
        {"name": "list", "op": "lookup", "input": "known", "first_row_only": False, "depends_on": "known"},
        {"name": "each", "op": "foreach", "items": "@activity('list').output.value", "batch_count": 3, "depends_on": "list", "steps": [
            {"name": "rows", "op": "filter_rows", "input": "o", "where": "region = @{item().region}"},
            {"name": "save", "op": "write", "input": "rows", "path": str(tmp_path / "by_region" / "@{item().region}.csv"),
             "asset_key": "region_files", "depends_on": "rows"},
            {"name": "note", "op": "append_variable", "variable": "files", "value": "@{item().region}:@{activity('save').output.rowsWritten}",
             "depends_on": "save"}]}])
    result = run(c)
    assert sorted(metadata(result, "p")["variables"]["files"]) == ["APAC:1", "EU:3", "US:2"]
    assert len(pd.read_csv(tmp_path / "by_region" / "EU.csv")) == 3
    md = metadata(result, "region_files")
    assert md["writes"] == 3 and md["rows_written"] == 6


def test_write_modes_and_glob_read(mod, tmp_path):
    for i in range(3):
        pd.DataFrame({"x": [i, i]}).to_csv(tmp_path / f"part-{i}.csv", index=False)
    out = tmp_path / "all.csv"
    steps = [{"name": "parts", "op": "read", "path": str(tmp_path / "part-*.csv")},
             {"name": "save", "op": "write", "input": "parts", "path": str(out), "mode": "@pipeline().parameters.mode"}]
    c = mod.PandasPipelineEngineComponent(asset_name="p", parameters={"mode": "overwrite"}, steps=steps)
    run(c)
    run(c, {"ops": {"p": {"config": {"mode": "append"}}}})
    assert len(pd.read_csv(out)) == 12
    result = run(c, {"ops": {"p": {"config": {"mode": "error_if_exists"}}}}, raise_on_error=False)
    assert not result.success


def test_sql_read_and_write_via_env_var(mod, monkeypatch, tmp_path, orders_csv):
    monkeypatch.setenv("PIPE_DB_URL", f"sqlite:///{(tmp_path / 'w.db').as_posix()}")
    c = mod.PandasPipelineEngineComponent(asset_name="p", variables={"total": 0}, steps=[
        {"name": "o", "op": "read", "path": str(orders_csv)},
        {"name": "load", "op": "write", "input": "o", "table": "orders", "connection_env_var": "PIPE_DB_URL", "depends_on": "o"},
        {"name": "q", "op": "lookup", "connection_env_var": "PIPE_DB_URL", "depends_on": "load",
         "query": "SELECT SUM(amount) AS total FROM orders WHERE region = '@{string('EU')}'"},
        {"name": "set", "op": "set_variable", "variable": "total", "value": "@activity('q').output.firstRow.total", "depends_on": "q"}])
    assert metadata(run(c))["variables"] == {"total": 519.0}

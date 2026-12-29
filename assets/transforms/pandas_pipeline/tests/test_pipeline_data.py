"""Pipeline mode with this component's own data steps ({id, source, operations}), on real files and DuckDB."""
import dagster as dg
import pandas as pd
import pytest

from .pipeline_helpers import example_doc, metadata, run

ORDERS = pd.DataFrame({
    "order_id": [1, 2, 3, 4, 5, 6, 7],
    "region": ["EU", "US", "EU", "APAC", "US", "EU", None],
    "amount": [120.0, 80.0, 300.0, 150.0, None, 99.0, 500.0],
    "status": ["paid", "paid", "cancelled", "paid", "paid", "paid", "paid"],
    "customer": ["c1", "O'Brien", "c1", "c3", "O'Brien", "c4", "c5"],
})


@pytest.fixture()
def orders_csv(tmp_path):
    p = tmp_path / "orders.csv"
    ORDERS.to_csv(p, index=False)
    return p


def _c(mod, **attrs):
    return mod.PandasPipelineComponent(asset_name="p", **attrs)


def _src(path):
    return {"kind": "file", "path": str(path), "format": "csv"}


def test_example_orders_pipeline(mod, orders_csv, tmp_path):
    out = tmp_path / "out.parquet"
    comp = mod.PandasPipelineComponent(**example_doc("orders_pipeline")["attributes"])
    cfg = {"ops": {"orders_by_region_pipeline": {"config": {"source_path": str(orders_csv), "output_path": str(out)}}}}
    result = run(comp, cfg)
    written = pd.read_parquet(out)
    expected = (ORDERS[(ORDERS.amount >= 100) & (ORDERS.status != "cancelled")]
                .groupby("region", sort=False, dropna=False).agg(orders=("order_id", "count"), total_amount=("amount", "sum"), avg_amount=("amount", "mean"))
                .reset_index().sort_values("total_amount", ascending=False).reset_index(drop=True))
    pd.testing.assert_frame_equal(written.reset_index(drop=True), expected, check_dtype=False)
    md = metadata(result, "orders_by_region_pipeline")
    assert md["outputs"] == {"regions": len(expected)} and md["dagster/row_count"] == len(expected)
    assert metadata(result, "orders_by_region")["rows_written"] == len(expected)       # the write target is its own asset
    assert result.output_for_node("orders_by_region_pipeline", "result").reset_index(drop=True).equals(written.reset_index(drop=True))
    cfg["ops"]["orders_by_region_pipeline"]["config"]["min_amount"] = 1000
    run(comp, cfg)
    assert len(pd.read_parquet(out)) == 0


def test_interpolation_in_sql_is_a_literal(mod, orders_csv):
    """@{...} in a predicate becomes a quoted SQL literal: a quote in the value matches, and cannot inject SQL."""
    c = _c(mod, parameters={"who": "O'Brien"}, steps=[
        {"id": "f", "source": _src(orders_csv), "retry": 0,
         "operations": [{"op": "filter", "predicate": "customer = @{pipeline().parameters.who}"}]}])
    assert sorted(run(c).output_for_node("p", "result").order_id) == [2, 5]
    injected = run(c, {"ops": {"p": {"config": {"who": "x' OR '1'='1"}}}}).output_for_node("p", "result")
    assert len(injected) == 0



def test_sql_literals_cannot_be_escaped_out_of_with_a_backslash(mod, orders_csv):
    """In dialects where a backslash escapes (Spark, Databricks, BigQuery, Snowflake, MySQL), doubling quotes alone lets
    \\' end the string early. Each style keeps the whole value inside the literal."""
    v = "\\' OR 1=1 --"
    assert mod._sql_literal(v, "standard") == "'\\'' OR 1=1 --'"            # DuckDB / Postgres: \ is ordinary
    assert mod._sql_literal(v, "backslash") == "'\\\\\\' OR 1=1 --'"     # Spark / Databricks / BigQuery
    assert mod._sql_literal(v, "safe") == "'\\\\'' OR 1=1 --'"            # reads exactly on Snowflake / MySQL
    assert mod._sql_literal(["a'b", "c\\d"], "backslash") == "'a\\'b', 'c\\\\d'"
    c = _c(mod, parameters={"who": "x"}, steps=[
        {"id": "f", "source": _src(orders_csv), "retry": 0,
         "operations": [{"op": "filter", "predicate": "customer = @{pipeline().parameters.who}"}]}])
    assert len(run(c, {"ops": {"p": {"config": {"who": v}}}}).output_for_node("p", "result")) == 0

def test_python_expressions_are_never_resolved(mod, orders_csv):
    c = _c(mod, parameters={"p": "boom"}, steps=[
        {"id": "f", "source": _src(orders_csv), "retry": 0,
         "operations": [{"op": "with_columns", "python_expressions": {"x": "'@{pipeline().parameters.p}'"}}]}])
    assert set(run(c).output_for_node("p", "result").x) == {"@{pipeline().parameters.p}"}


def test_lookup_drives_a_foreach_of_data_and_write_steps(mod, orders_csv, tmp_path):
    c = _c(mod, variables={"done": []}, steps=[
        {"id": "regions", "source": _src(orders_csv),
         "operations": [{"op": "filter", "predicate": "region IS NOT NULL"}, {"op": "unique", "subset": ["region"]},
                        {"op": "select", "columns": ["region"]}]},
        {"name": "look", "op": "lookup", "input": "regions", "first_row_only": False, "depends_on": "regions"},
        {"name": "each", "op": "foreach", "items": "@activity('look').output.value", "batch_count": 3, "depends_on": "look",
         "steps": [
             {"id": "one", "source": _src(orders_csv), "operations": [{"op": "filter", "predicate": "region = @{item().region}"}]},
             {"name": "save", "op": "write", "from": "one", "kind": "csv", "depends_on": "one",
              "path": str(tmp_path / "region_@{item().region}.csv")},
             {"name": "note", "op": "append_variable", "variable": "done", "depends_on": "save",
              "value": "@concat(item().region, '=', string(activity('one').output.rowCount))"}]}],
        primary_step="regions")
    result = run(c)
    assert sorted(metadata(result)["variables"]["done"]) == ["APAC=1", "EU=3", "US=2"]
    for region, n in (("EU", 3), ("US", 2), ("APAC", 1)):
        assert len(pd.read_csv(tmp_path / f"region_{region}.csv")) == n
    assert set(metadata(result)["datasets"]) == {"regions"}                     # iteration datasets stay in the iteration


def test_refs_joins_and_sql_see_earlier_datasets(mod, orders_csv, tmp_path):
    names = tmp_path / "names.csv"
    pd.DataFrame({"region": ["EU", "US"], "region_name": ["Europe", "United States"]}).to_csv(names, index=False)
    c = _c(mod, variables={"n": 0}, steps=[
        {"id": "names", "source": _src(names)},
        {"id": "paid", "source": _src(orders_csv), "operations": [{"op": "filter", "predicate": "status = 'paid'"}]},
        {"id": "joined", "source": {"kind": "ref", "ref": "paid"}, "depends_on": ["names", "paid"],
         "operations": [{"op": "join", "right": {"ref": "names"}, "on_columns": ["region"], "how": "inner"},
                        {"op": "sql", "sql": "SELECT region_name, count(*) AS n FROM self GROUP BY 1 ORDER BY 1"}]},
        {"name": "count", "op": "set_variable", "variable": "n", "value": "@activity('joined').output.rowCount", "depends_on": "joined"}])
    result = run(c)
    got = result.output_for_node("p", "result")
    assert got.to_dict("records") == [{"region_name": "Europe", "n": 2}, {"region_name": "United States", "n": 2}]
    assert metadata(result)["variables"] == {"n": 2}


def test_top_level_sinks_run_after_the_steps(mod, orders_csv, tmp_path):
    out = tmp_path / "paid.parquet"
    c = _c(mod, parameters={"status": "paid"},
           steps=[{"id": "paid", "source": _src(orders_csv), "operations": [{"op": "filter", "predicate": "status = @{pipeline().parameters.status}"}]}],
           sinks=[{"from": "paid", "kind": "parquet", "path": str(out)}])
    result = run(c)
    assert len(pd.read_parquet(out)) == 6 and metadata(result)["sink/paid/row_count"] == 6


def test_failed_data_step_handled_by_a_failed_branch(mod, tmp_path):
    c = _c(mod, variables={"why": ""}, steps=[
        {"id": "missing", "source": _src(tmp_path / "nope.csv")},
        {"name": "catch", "op": "set_variable", "variable": "why", "value": "@activity('missing').status", "depends_on": {"missing": "Failed"}}])
    result = run(c)
    assert metadata(result)["variables"] == {"why": "Failed"}
    assert result.output_for_node("p", "result") is None                      # no dataset was made


def test_lookup_query_through_a_resource(mod, tmp_path):
    import duckdb

    db = tmp_path / "w.duckdb"
    con = duckdb.connect(str(db))
    con.execute("CREATE TABLE cfg AS SELECT * FROM (VALUES ('a', 1), ('b', 2), ('O''x', 3)) t(k, v)")
    con.close()

    class Warehouse(dg.ConfigurableResource):
        path: str

        def get_connection(self):
            return duckdb.connect(self.path)

    c = _c(mod, parameters={"key": "O'x"}, variables={"v": 0}, steps=[
        {"name": "look", "op": "lookup", "resource_key": "wh", "query": "SELECT v FROM cfg WHERE k = @{pipeline().parameters.key}"},
        {"name": "set", "op": "set_variable", "variable": "v", "value": "@activity('look').output.firstRow.v", "depends_on": "look"}])
    assert metadata(run(c, resources={"wh": Warehouse(path=str(db))}))["variables"] == {"v": 3}


def test_partition_key_is_on_pipeline(mod):
    c = _c(mod, partition_type="static", partition_values="a,b", variables={"pk": ""},
           steps=[{"name": "s", "op": "set_variable", "variable": "pk", "value": "@pipeline().partitionKey"}])
    assets = c.build_defs(None).assets
    result = dg.materialize(assets, partition_key="b", resources={"io_manager": dg.InMemoryIOManager()})
    assert metadata(result)["variables"] == {"pk": "b"}


def test_plain_steps_keep_the_original_behaviour(mod, orders_csv):
    """No parameters, variables or step envelope: the original runner, no pipeline metadata."""
    c = _c(mod, steps=[{"id": "paid", "source": _src(orders_csv), "operations": [{"op": "filter", "predicate": "status = 'paid'"}]}])
    assert not c._engine_mode()
    result = run(c)
    md = metadata(result)
    assert "mode" not in md and md["step_count"] == 1 and md["dagster/row_count"] == 6


def test_exact_numbers_keeps_a_decimal_only_where_a_float_would_change_it(mod):
    from decimal import Decimal
    f = mod._exact_numbers([(Decimal("345.6700"), Decimal("123456789012345.6789"), 2 ** 60 + 1, "x", 3), (None, None, None, None, None)], list("abcde"))
    assert f["a"].dtype == "float64" and f["a"][0] == 345.67
    assert f["b"][0] == Decimal("123456789012345.6789") and f["c"][0] == 2 ** 60 + 1 and f["d"][0] == "x" and f["e"].dtype == "float64"


def test_a_group_key_with_only_nulls_keeps_its_type(mod):
    f = pd.DataFrame({"id": [1, 2], "region": pd.Series([None, None], dtype=object), "x": [1.0, 2.0]})
    out = mod._apply_op(f, {"op": "group_by", "group_by": ["id", "region"], "aggregations": {"t": {"col": "x", "agg": "sum"}}}, {})
    assert out["region"].dtype == object
    assert len(mod._apply_op(out, {"op": "filter", "predicate": "region = 'CLOSED'"}, {})) == 0

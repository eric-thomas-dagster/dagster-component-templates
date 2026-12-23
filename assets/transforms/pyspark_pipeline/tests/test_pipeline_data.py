"""Pipeline mode on real data, on a real local SparkSession: data steps stay lazy Spark DataFrames, control flow runs
in Python, and run-config values reach Spark SQL as literals."""
import sys

import dagster as dg
import pandas as pd
import pytest

from .pipeline_helpers import example_doc, failure_metadata, metadata, run

pytestmark = pytest.mark.usefixtures("spark")      # a real local SparkSession (skips without a JVM)
# Spark writes files through Hadoop, which needs winutils.exe on Windows (the existing sink tests need it too).
needs_hadoop = pytest.mark.skipif(sys.platform == "win32", reason="Spark file writes need Hadoop winutils on Windows")


@pytest.fixture
def orders_csv(tmp_path):
    path = tmp_path / "orders.csv"
    pd.DataFrame({
        "order_id": [1, 2, 3, 4, 5, 6],
        "region": ["EU", "US", "EU", "APAC", "US", "EU"],
        "amount": [120.0, 80.0, 40.0, 300.0, 15.0, 60.0],
        "status": ["paid", "paid", "refunded", "paid", "paid", "paid"],
    }).to_csv(path, index=False)
    return str(path)


def _c(mod, **attrs):
    return mod.PySparkPipelineComponent(asset_name="p", **attrs)


def test_parameter_reaches_spark_sql_as_a_literal(mod, orders_csv):
    c = _c(mod, parameters={"status": "paid"}, sinks=[{"from": "o", "kind": "none"}], steps=[
        {"id": "o", "source": {"kind": "csv", "path": orders_csv},
         "operations": [{"op": "filter", "predicate": "status = @{pipeline().parameters.status}"}]}])
    assert len(run(c).output_for_node("p", "result")) == 5
    injected = run(c, run_config={"ops": {"p": {"config": {"status": "x' OR '1'='1"}}}})
    assert len(injected.output_for_node("p", "result")) == 0          # quoted, so it matches nothing



def test_backslash_in_a_parameter_cannot_escape_the_spark_literal(mod, tmp_path):
    """Spark SQL reads a backslash as an escape, so \\' must not end the string: the value matches nothing (it would
    have matched every row as 'OR 1=1'), and a real backslash in the data still matches exactly."""
    path = tmp_path / "s.csv"
    pd.DataFrame({"id": [1, 2], "status": ["a\\b", "paid"]}).to_csv(path, index=False)
    c = _c(mod, parameters={"status": "paid"}, sinks=[{"from": "o", "kind": "none"}], steps=[
        {"id": "o", "source": {"kind": "csv", "path": str(path)},
         "operations": [{"op": "filter", "predicate": "status = @{pipeline().parameters.status}"}]}])
    out = lambda value: run(c, run_config={"ops": {"p": {"config": {"status": value}}}}).output_for_node("p", "result")
    assert len(out("\\' OR 1=1 --")) == 0
    assert list(out("a\\b").id) == [1]

def test_lookup_drives_a_foreach_with_per_iteration_filters(mod, orders_csv):
    c = _c(mod, variables={"totals": []}, steps=[
        {"id": "o", "source": {"kind": "csv", "path": orders_csv}},
        {"id": "region_list", "depends_on": "o", "source": {"kind": "ref", "ref": "o"},
         "operations": [{"op": "select", "columns": ["region"]}, {"op": "distinct"}]},
        {"name": "regions", "op": "lookup", "first_row_only": False, "depends_on": "region_list", "input": "region_list"},
        {"name": "each", "op": "foreach", "depends_on": "regions", "batch_count": 3,
         "items": "@union(createArray(), activity('regions').output.value)", "steps": [
             {"id": "slice", "source": {"kind": "ref", "ref": "o"},
              "operations": [{"op": "filter", "predicate": "region = @{item().region}"},
                             {"op": "group_by", "group_by": ["region"], "aggregations": {"total": {"col": "amount", "agg": "sum"}}}]},
             {"name": "row", "op": "lookup", "input": "slice", "depends_on": "slice"},
             {"name": "add", "op": "append_variable", "variable": "totals", "depends_on": "row",
              "value": "@concat(activity('row').output.firstRow.region, '=', string(activity('row').output.firstRow.total))"}]}])
    totals = metadata(run(c))["variables"]["totals"]
    assert sorted(totals) == ["APAC=300.0", "EU=220.0", "US=95.0"]


def test_sql_op_in_a_parallel_foreach_sees_its_own_self(mod, orders_csv):
    """op: sql registers session-wide temp views; a parallel foreach must not let one iteration's 'self' leak into another."""
    c = _c(mod, variables={"seen": []}, steps=[
        {"id": "o", "source": {"kind": "csv", "path": orders_csv}},
        {"name": "each", "op": "foreach", "items": "@createArray('EU', 'US', 'APAC', 'EU', 'US', 'APAC')", "batch_count": 6,
         "depends_on": "o", "steps": [
             {"id": "q", "source": {"kind": "ref", "ref": "o"}, "operations": [
                 {"op": "filter", "predicate": "region = @{item()}"},
                 {"op": "sql", "sql": "SELECT region, COUNT(*) AS n FROM self GROUP BY region"}]},
             {"name": "row", "op": "lookup", "input": "q", "depends_on": "q"},
             {"name": "add", "op": "append_variable", "variable": "seen", "depends_on": "row",
              "value": "@concat(activity('row').output.firstRow.region, ':', string(activity('row').output.firstRow.n))"}]}])
    assert sorted(metadata(run(c))["variables"]["seen"]) == ["APAC:1", "APAC:1", "EU:3", "EU:3", "US:2", "US:2"]


def test_row_count_branches_and_lookup_query_runs_as_spark_sql(mod, orders_csv, spark):
    spark.createDataFrame(pd.DataFrame({"threshold": [100.0]})).createOrReplaceTempView("pipeline_test_settings")
    c = _c(mod, variables={"route": ""}, sinks=[{"from": "big", "kind": "none"}], steps=[
        {"name": "cfg", "op": "lookup", "query": "SELECT threshold FROM pipeline_test_settings"},
        {"id": "big", "depends_on": "cfg", "source": {"kind": "csv", "path": orders_csv},
         "operations": [{"op": "filter", "predicate": "amount > @{activity('cfg').output.firstRow.threshold}"}]},
        {"name": "branch", "op": "if", "depends_on": "big", "condition": "@greater(activity('big').output.rowCount, 1)",
         "if_true": [{"name": "t", "op": "set_variable", "variable": "route", "value": "many"}],
         "if_false": [{"name": "f", "op": "set_variable", "variable": "route", "value": "few"}]}])
    result = run(c)
    assert sorted(result.output_for_node("p", "result")["order_id"]) == [1, 4]
    assert metadata(result)["variables"] == {"route": "many"}


def test_upstream_asset_feeds_a_data_step(mod):
    @dg.asset(key="raw_orders")
    def raw_orders():
        return pd.DataFrame({"x": [1, 2, 3, 4]})

    c = _c(mod, parameters={"min": 2}, sinks=[{"from": "u", "kind": "none"}], steps=[
        {"id": "u", "source": {"kind": "upstream", "upstream_asset_key": "raw_orders"},
         "operations": [{"op": "filter", "predicate": "x > @{pipeline().parameters.min}"}]}])
    result = dg.materialize([raw_orders, *c.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    assert sorted(result.output_for_node("p", "result")["x"]) == [3, 4]


def test_failed_step_marks_the_run_failed_with_its_log(mod, orders_csv):
    c = _c(mod, steps=[
        {"id": "o", "source": {"kind": "csv", "path": orders_csv}, "operations": [{"op": "filter", "predicate": "no_such_column > 1"}]},
        {"name": "after", "op": "wait", "seconds": 0, "depends_on": "o"}])
    md = failure_metadata(run(c, raise_on_error=False))
    assert md["steps_failed"] == 1 and md["steps_skipped"] == 1


def test_example_runs(mod):
    result = run(mod.PySparkPipelineComponent(**example_doc("filter_foreach")["attributes"]))
    assert metadata(result)["steps_failed"] == 0


@needs_hadoop
def test_write_steps_in_a_foreach_become_their_own_asset(mod, orders_csv, tmp_path):
    out = tmp_path / "out"
    c = _c(mod, steps=[
        {"id": "o", "source": {"kind": "csv", "path": orders_csv}},
        {"name": "each", "op": "foreach", "items": "@createArray('EU', 'US')", "depends_on": "o", "steps": [
            {"id": "slice", "source": {"kind": "ref", "ref": "o"}, "operations": [{"op": "filter", "predicate": "region = @{item()}"}]},
            {"name": "w", "op": "write", "from": "slice", "depends_on": "slice", "kind": "parquet", "mode": "overwrite",
             "path": f"{out.as_posix()}/@{{item()}}", "asset_key": "orders_by_region"}]}])
    result = run(c)
    assert metadata(result, "orders_by_region")["rows_written"] == 5
    assert len(pd.read_parquet(out / "EU")) == 3

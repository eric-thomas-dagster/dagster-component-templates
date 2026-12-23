"""Pipeline mode with warehouse data steps ({id, source, operations}) on a real DuckDB file: datasets stay SQL until a
write, lookup or count runs them."""
import dagster as dg
import duckdb
import pandas as pd
import pytest

from .pipeline_helpers import DB_URL, example_component, metadata, run

DB_PATH = DB_URL[len("duckdb:///"):]


@pytest.fixture(autouse=True)
def orders():
    con = duckdb.connect(DB_PATH)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    con.execute("CREATE OR REPLACE TABLE raw.orders AS SELECT * FROM (VALUES "
                "(1, 'EU', 120.0, 'paid', 'c1'), (2, 'US', 80.0, 'paid', 'O''Brien'), (3, 'EU', 300.0, 'cancelled', 'c1'), "
                "(4, 'APAC', 150.0, 'paid', 'c3'), (5, 'US', NULL, 'paid', 'O''Brien'), (6, 'EU', 99.0, 'paid', 'c4'), "
                "(7, 'US', 500.0, 'paid', 'c5')) t(order_id, region, amount, status, customer)")
    con.execute("CREATE OR REPLACE TABLE raw.regions AS SELECT * FROM (VALUES ('EU', 'Europe'), ('US', 'United States')) t(region, region_name)")
    con.close()
    yield


def query(sql):
    con = duckdb.connect(DB_PATH, read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def _c(mod, **attrs):
    return mod.WarehousePipelineComponent(asset_name="p", dialect="duckdb", database_url=DB_URL, **attrs)


ORDERS = {"kind": "table", "table": "raw.orders"}


def test_example_orders_pipeline(mod):
    comp = example_component(mod, "orders_pipeline")
    result = run(comp)
    assert query("SELECT region, orders, total_amount FROM analytics.orders_by_region ORDER BY total_amount DESC") == [
        ("US", 1, 500.0), ("APAC", 1, 150.0), ("EU", 1, 120.0)]
    md = metadata(result, "orders_by_region_pipeline")
    assert md["outputs"] == {"regions": 3} and md["mode"] == "pipeline"
    assert "CREATE OR REPLACE TABLE" in md["sql"]
    assert metadata(result, "orders_by_region")["rows_written"] == 3        # the write target is its own asset
    run(comp, {"ops": {"orders_by_region_pipeline": {"config": {"min_amount": 1000}}}})
    assert query("SELECT count(*) FROM analytics.orders_by_region") == [(0,)]


def test_interpolation_in_sql_is_a_literal(mod):
    """@{...} in a predicate, and in a kind: sql source, becomes a quoted SQL literal: a quote in the value matches,
    and cannot inject SQL."""
    for step in ({"id": "f", "source": ORDERS, "retry": 0,
                  "operations": [{"op": "filter", "predicate": "customer = @{pipeline().parameters.who}"}]},
                 {"id": "f", "retry": 0,
                  "source": {"kind": "sql", "sql": "SELECT * FROM raw.orders WHERE customer = @{pipeline().parameters.who}"}}):
        c = _c(mod, parameters={"who": "O'Brien"}, return_dataframe=True, steps=[step])
        assert sorted(run(c).output_for_node("p", "result").order_id) == [2, 5]
        injected = run(c, {"ops": {"p": {"config": {"who": "x' OR '1'='1"}}}}).output_for_node("p", "result")
        assert len(injected) == 0


def test_lookup_drives_a_foreach_of_data_and_write_steps(mod):
    c = _c(mod, variables={"done": []}, steps=[
        {"name": "look", "op": "lookup", "first_row_only": False,
         "query": "SELECT DISTINCT region FROM raw.orders WHERE region IS NOT NULL ORDER BY region"},
        {"name": "each", "op": "foreach", "items": "@activity('look').output.value", "batch_count": 3, "depends_on": "look",
         "steps": [
             {"id": "one", "source": ORDERS, "operations": [{"op": "filter", "predicate": "region = @{item().region}"}]},
             {"name": "save", "op": "write", "from": "one", "depends_on": "one", "mode": "replace",
              "table": "out.region_@{toLower(item().region)}"},
             {"name": "note", "op": "append_variable", "variable": "done", "depends_on": "save",
              "value": "@concat(item().region, '=', string(activity('one').output.rowCount))"}]}])
    result = run(c)
    assert sorted(metadata(result)["variables"]["done"]) == ["APAC=1", "EU=3", "US=3"]
    for region, n in (("eu", 3), ("us", 3), ("apac", 1)):
        assert query(f"SELECT count(*) FROM out.region_{region}") == [(n,)]


def test_refs_joins_and_sql_see_earlier_datasets(mod):
    c = _c(mod, variables={"n": 0}, return_dataframe=True, steps=[
        {"id": "names", "source": {"kind": "table", "table": "raw.regions"}},
        {"id": "paid", "source": ORDERS, "operations": [{"op": "filter", "predicate": "status = 'paid'"}]},
        {"id": "joined", "source": {"kind": "ref", "ref": "paid"}, "depends_on": ["names", "paid"],
         "operations": [{"op": "join", "right": {"ref": "names"}, "on_columns": ["region"], "how": "inner"},
                        {"op": "sql", "sql": "SELECT region_name, count(*) AS n FROM <<self>> GROUP BY 1 ORDER BY 1"}]},
        {"name": "count", "op": "set_variable", "variable": "n", "value": "@activity('joined').output.rowCount", "depends_on": "joined"}])
    result = run(c)
    got = result.output_for_node("p", "result")
    assert got.to_dict("records") == [{"region_name": "Europe", "n": 2}, {"region_name": "United States", "n": 3}]
    assert metadata(result)["variables"] == {"n": 2}


def test_top_level_sinks_and_merge_writes(mod):
    c = _c(mod, parameters={"status": "paid"},
           steps=[{"id": "paid", "source": ORDERS, "operations": [{"op": "filter", "predicate": "status = @{pipeline().parameters.status}"}]}],
           sinks=[{"from": "paid", "table": "out.paid", "mode": "merge", "merge_keys": ["order_id"]}])
    result = run(c)
    run(c)                                                                  # merge on order_id: re-running adds nothing
    assert query("SELECT count(*) FROM out.paid") == [(6,)]
    assert metadata(result)["out.paid/row_count"] == 6


def test_failed_data_step_handled_by_a_failed_branch(mod):
    c = _c(mod, variables={"why": ""}, steps=[
        {"id": "missing", "source": {"kind": "table", "table": "raw.nope"}},
        {"name": "catch", "op": "set_variable", "variable": "why", "value": "@activity('missing').status", "depends_on": {"missing": "Failed"}}])
    assert metadata(run(c))["variables"] == {"why": "Failed"}


def test_a_python_frame_lands_in_the_warehouse_and_joins(mod, tmp_path, monkeypatch):
    (tmp_path / "wh_steps_demo.py").write_text(
        "import pandas as pd\n"
        "def targets():\n"
        "    return pd.DataFrame({'region': ['EU', 'US'], 'target': [100.0, 400.0]})\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    c = _c(mod, return_dataframe=True, steps=[
        {"name": "targets", "op": "call_python", "function": "wh_steps_demo:targets"},
        {"id": "hit", "source": ORDERS, "depends_on": "targets",
         "operations": [{"op": "join", "right": {"ref": "targets"}, "on_columns": ["region"], "how": "inner"},
                        {"op": "filter", "predicate": "amount >= target"},
                        {"op": "select", "columns": ["order_id"]}]}])
    assert sorted(run(c).output_for_node("p", "result").order_id) == [1, 3, 7]
    assert query("SELECT count(*) FROM information_schema.tables WHERE table_name LIKE '_dagster_pipeline_%'") == [(0,)]   # scratch dropped


def test_partition_key_in_expressions_and_chevrons(mod):
    c = _c(mod, partition_type="static", partition_values="EU,US", variables={"pk": "", "n": 0}, steps=[
        {"id": "part", "source": ORDERS, "operations": [{"op": "filter", "predicate": "region = '<<partition_key>>'"}]},
        {"name": "s", "op": "set_variable", "variable": "pk", "value": "@pipeline().partitionKey"},
        {"name": "n", "op": "set_variable", "variable": "n", "value": "@activity('part').output.rowCount", "depends_on": "part"}])
    result = dg.materialize(c.build_defs(None).assets, partition_key="US", resources={"io_manager": dg.InMemoryIOManager()})
    assert metadata(result)["variables"] == {"pk": "US", "n": 3}


def test_plain_steps_keep_the_original_behaviour(mod):
    """No parameters, variables or step envelope: the original CTE-CTAS compiler, no pipeline metadata."""
    c = _c(mod, steps=[{"id": "paid", "source": ORDERS, "operations": [{"op": "filter", "predicate": "status = 'paid'"}]}],
           sinks=[{"from": "paid", "table": "out.plain_paid"}])
    assert not c._engine_mode()
    md = metadata(run(c))
    assert "mode" not in md and md["step_count"] == 1 and md["dagster/row_count"] == 6

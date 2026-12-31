"""databricks_pipeline on a stand-in WorkspaceClient (see conftest): jobs, notebooks and pipeline updates waited on,
control flow over their results, SQL with named parameters on the SQL warehouse, and data steps kept as SQL."""
import contextlib

import dagster as dg
import duckdb
import pytest
import sqlalchemy
import yaml

from .conftest import HERE

CONN = {"workspace_host": "https://ws", "warehouse_id": "wh-1"}


def _c(mod, **attrs):
    return mod.DatabricksPipelineComponent(asset_name="p", **{**CONN, **attrs})


def run(c, **kw):
    return dg.materialize(c.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()}, **kw)


def md(result, key="p"):
    for ev in result.get_asset_materialization_events():
        if ev.materialization.asset_key.to_user_string() == key:
            return {k.split("/", 1)[-1]: getattr(v, "value", v) for k, v in ev.materialization.metadata.items()}
    raise AssertionError(key)


def failure_md(result):
    ev = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    return {k.split("/", 1)[-1]: getattr(v, "value", v) for k, v in ev.step_failure_data.user_failure_data.metadata.items()}


def test_job_pipeline_notebook_chain(mod, ws):
    ws.jobs.jobs["ingest_sales"] = 7
    ws.jobs.script[7] = [("PENDING", None), ("RUNNING", None), ("TERMINATED", "SUCCESS")]
    ws.pipelines.pipelines["sales_dlt"] = "pl-1"
    ws.pipelines.script["pl-1"] = ["INITIALIZING", "RUNNING", "COMPLETED"]
    ws.jobs.outputs["/Repos/ml/score"] = '{"scored": 42}'
    c = _c(mod, parameters={"run_date": "2026-01-01"}, variables={"scored": 0}, steps=[
        {"name": "ingest", "op": "run_job", "job_name": "ingest_sales", "job_parameters": {"run_date": "@pipeline().parameters.run_date", "n": 3}},
        {"name": "refresh", "op": "run_pipeline", "pipeline_name": "sales_dlt", "full_refresh": True, "depends_on": "ingest"},
        {"name": "score", "op": "run_notebook", "notebook_path": "/Repos/ml/score", "depends_on": "refresh",
         "parameters": {"run_date": "@pipeline().parameters.run_date"}, "cluster_id": "c-1"},
        {"name": "keep", "op": "set_variable", "variable": "scored", "value": "@activity('score').output.notebookOutput.scored", "depends_on": "score"}],
        outputs={"run": "@activity('ingest').output.runId", "update": "@activity('refresh').output.state"})
    m = md(run(c))
    assert m["variables"] == {"scored": 42}
    assert m["outputs"] == {"run": 100, "update": "COMPLETED"}
    assert ws.jobs.calls[0] == ("run_now", {"job_id": 7, "job_parameters": {"run_date": "2026-01-01", "n": "3"}})
    kind, name, task = ws.jobs.calls[1]
    assert (kind, name, task.existing_cluster_id, task.notebook_task.base_parameters) == ("submit", "p:score", "c-1", {"run_date": "2026-01-01"})
    assert ws.pipelines.calls == [("pl-1", {"full_refresh": True})]
    assert [r["label"] for r in m["runs"]] == ["job ingest_sales", "pipeline sales_dlt", "notebook /Repos/ml/score"]
    assert ws.client_kwargs["kwargs"] == {"host": "https://ws"}


def test_failed_job_runs_the_failure_path_and_retries(mod, ws):
    ws.db.execute("CREATE TABLE alerts (run_id VARCHAR, msg VARCHAR)")
    ws.jobs.script[9] = [("TERMINATED", "FAILED")]
    c = _c(mod, steps=[
        {"name": "j", "op": "run_job", "job_id": 9, "poll_interval_seconds": 0},
        {"name": "alert", "op": "sql", "depends_on": {"j": "Failed"},
         "statement": "INSERT INTO alerts VALUES (@{pipeline().RunId}, @{activity('j').error.message})"}])
    m = md(run(c))
    assert m["steps_failed"] == 1
    (msg,), = ws.db.execute("SELECT msg FROM alerts").fetchall()
    assert msg.startswith("job 9 run 100 FAILED: msg")
    ws.jobs.script[9] = [("TERMINATED", "FAILED"), ("TERMINATED", "SUCCESS")]
    c = _c(mod, steps=[{"name": "j", "op": "run_job", "job_id": 9, "retry": 1, "retry_interval_seconds": 0}])
    assert md(run(c))["steps_failed"] == 0


def test_pipeline_update_failure_and_no_wait(mod, ws):
    ws.pipelines.script["pl-9"] = ["RUNNING", "FAILED"]
    c = _c(mod, steps=[{"name": "u", "op": "run_pipeline", "pipeline_id": "pl-9"}])
    assert "update u-1 FAILED" in failure_md(run(c, raise_on_error=False))["step_log"]
    c = _c(mod, variables={"u": ""}, steps=[{"name": "u", "op": "run_pipeline", "pipeline_id": "pl-9", "wait": False},
                                           {"name": "s", "op": "set_variable", "variable": "u", "value": "@activity('u').output.updateId", "depends_on": "u"}])
    assert md(run(c))["variables"] == {"u": "u-2"}


def test_sql_values_travel_as_parameters_never_as_sql(mod, ws):
    ws.db.execute("CREATE TABLE orders AS SELECT * FROM (VALUES (1, 'EU', 10.0), (2, 'US', 500.0), (3, 'EU', 900.0)) t(id, region, amount)")
    hostile = "\\' OR 1=1 --"
    c = _c(mod, parameters={"region": "EU", "min": {"type": "int", "default": 100}}, steps=[
        {"id": "big", "source": {"kind": "sql", "sql": "SELECT * FROM orders WHERE region = @{pipeline().parameters.region} AND amount > @{pipeline().parameters.min}"}},
        {"name": "w", "op": "write", "from": "big", "table": "big_orders", "depends_on": "big"}])
    run(c)
    assert ws.db.execute("SELECT id FROM big_orders").fetchall() == [(3,)]
    create = next(s for s in ws.statement_execution.log if s.startswith("CREATE OR REPLACE TABLE big_orders"))
    assert "'EU'" not in create and "100" not in create and ":__p" in create
    assert {"EU", 100} <= set(ws.statement_execution.params[ws.statement_execution.log.index(create)].values())
    run(c, run_config={"ops": {"p": {"config": {"region": hostile}}}})
    assert ws.db.execute("SELECT COUNT(*) FROM big_orders").fetchone() == (0,)      # the whole value was compared, safely
    assert not any(hostile in s for s in ws.statement_execution.log)


class DuckDB(dg.ConfigurableResource):
    path: str

    @contextlib.contextmanager
    def get_connection(self):
        with duckdb.connect(self.path) as connection:
            yield connection


class SQLite(dg.ConfigurableResource):
    path: str

    def get_engine(self):
        return sqlalchemy.create_engine(f"sqlite:///{self.path}")


@pytest.mark.parametrize("database", [DuckDB, SQLite])
def test_lookup_reads_another_database_and_not_the_warehouse(mod, ws, tmp_path, database):
    other = database(path=str(tmp_path / "other"))
    rows = "CREATE TABLE config AS SELECT 'O''Hara' AS region, 9007199254740993 AS big, 0.123456789012345 AS ratio UNION ALL SELECT 'EU', 2, 0.5"
    if database is SQLite:
        with other.get_engine().begin() as c:
            c.exec_driver_sql(rows)
    else:
        with other.get_connection() as c:
            c.execute(rows)
    query = "SELECT * FROM config WHERE region = @{pipeline().parameters.region}"
    c = _c(mod, parameters={"region": "O'Hara"}, steps=[
        {"name": "one", "op": "lookup", "resource_key": "other", "query": query},
        {"name": "all", "op": "lookup", "resource_key": "other", "query": "SELECT region FROM config ORDER BY region", "first_row_only": False},
        {"name": "capped", "op": "lookup", "resource_key": "other", "query": "SELECT region FROM config ORDER BY region", "first_row_only": False, "max_rows": 1},
        {"name": "none", "op": "lookup", "resource_key": "other", "query": "SELECT * FROM config WHERE region = 'x'"}],
        outputs={"one": "@activity('one').output.firstRow", "all": "@activity('all').output.value",
                 "capped": "@activity('capped').output.count", "none": "@activity('none').output.count"})
    result = dg.materialize(c.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager(), "other": other})
    assert md(result)["outputs"] == {"one": {"region": "O'Hara", "big": 9007199254740993, "ratio": 0.123456789012345},
                                     "all": [{"region": "EU"}, {"region": "O'Hara"}], "capped": 1, "none": 0}
    assert not ws.statement_execution.log                   # nothing ran on the SQL warehouse


def test_lookup_drives_a_parallel_foreach_of_writes(mod, ws):
    ws.db.execute("CREATE TABLE orders AS SELECT * FROM (VALUES (1, 'EU', 10.0), (2, 'US', 5.0), (3, 'EU', 7.0), (4, 'APAC', 1.0), (5, 'US', 2.0)) t(id, region, amount)")
    c = _c(mod, variables={"done": []}, steps=[
        {"name": "list", "op": "lookup", "query": "SELECT DISTINCT region FROM orders ORDER BY region", "first_row_only": False},
        {"name": "each", "op": "foreach", "items": "@activity('list').output.value", "depends_on": "list", "batch_count": 3, "steps": [
            {"id": "slice", "source": {"kind": "sql", "sql": "SELECT * FROM orders WHERE region = @{item().region}"}},
            {"name": "w", "op": "write", "from": "slice", "table": "out_@{item().region}", "mode": "append", "depends_on": "slice", "asset_key": "by_region"},
            {"name": "add", "op": "append_variable", "variable": "done", "value": "@{item().region}:@{activity('w').output.rowsWritten}", "depends_on": "w"}]}])
    ws.db.execute("CREATE TABLE out_EU (id INT, region VARCHAR, amount DOUBLE); CREATE TABLE out_US AS SELECT * FROM out_EU; CREATE TABLE out_APAC AS SELECT * FROM out_EU")
    result = run(c)
    assert sorted(md(result)["variables"]["done"]) == ["APAC:1", "EU:2", "US:2"]        # 3 rows came back in 2 chunks
    assert md(result, "by_region")["rows_written"] == 5


def test_row_count_branch_chained_relations_and_typed_results(mod, ws):
    ws.db.execute("CREATE TABLE orders AS SELECT * FROM (VALUES (1, 10.5, true), (2, 500.0, false), (3, 900.0, true)) t(id, amount, paid)")
    c = _c(mod, parameters={"floor": {"type": "float", "default": 100.0}}, variables={"top": None, "flag": None}, steps=[
        {"id": "big", "source": {"kind": "sql", "sql": "SELECT * FROM orders WHERE amount > @{pipeline().parameters.floor}"}},
        {"id": "top", "depends_on": "big", "source": {"kind": "sql", "sql": "SELECT MAX(id) AS id, BOOL_OR(paid) AS paid FROM <<big>>"}},
        {"name": "branch", "op": "if", "condition": "@equals(activity('big').output.rowCount, 2)", "depends_on": "top", "if_true": [
            {"name": "l", "op": "lookup", "input": "top"},
            {"name": "s1", "op": "set_variable", "variable": "top", "value": "@activity('l').output.firstRow.id", "depends_on": "l"},
            {"name": "s2", "op": "set_variable", "variable": "flag", "value": "@activity('l').output.firstRow.paid", "depends_on": "l"}]},
        {"name": "v", "op": "write", "from": "big", "table": "big_view", "mode": "view", "depends_on": "branch"}])
    m = md(run(c))
    assert m["variables"] == {"top": 3, "flag": True}                     # ints and booleans, not strings
    view = next(s for s in ws.statement_execution.log if s.startswith("CREATE OR REPLACE VIEW"))
    assert ":__p" not in view and "100.0" in view                         # views cannot take parameters: a literal


def test_names_and_dataframes_are_refused(mod, ws, tmp_path, monkeypatch):
    c = _c(mod, parameters={"t": "x; DROP TABLE y"}, steps=[{"id": "a", "source": {"kind": "table", "table": "@pipeline().parameters.t"}},
                                                              {"name": "w", "op": "write", "from": "a", "table": "z", "depends_on": "a"}])
    assert "not a Databricks object name" in failure_md(run(c, raise_on_error=False))["step_log"]
    assert not any("DROP" in s for s in ws.statement_execution.log)
    (tmp_path / "db_demo_steps.py").write_text("import pandas as pd\ndef frame():\n    return pd.DataFrame({'a': [1]})\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    c = _c(mod, steps=[{"name": "f", "op": "call_python", "function": "db_demo_steps:frame"},
                       {"name": "w", "op": "write", "from": "f", "table": "t", "depends_on": "f"}])
    assert "cannot upload a DataFrame" in failure_md(run(c, raise_on_error=False))["step_log"]


def test_resource_client_and_partition_key(mod, ws):
    class Res(dg.ConfigurableResource):
        def get_client(self):
            class C:
                workspace_client = ws
            return C()

    ws.jobs.jobs["nightly"] = 3
    c = mod.DatabricksPipelineComponent(asset_name="p", resource_key="databricks", partition_type="static", partition_values="EU,US", steps=[
        {"name": "j", "op": "run_job", "job_name": "nightly", "job_parameters": {"region": "<<partition_key>>", "key": "@pipeline().partitionKey"}}])
    dg.materialize(c.build_defs(None).assets, partition_key="US", resources={"io_manager": dg.InMemoryIOManager(), "databricks": Res()})
    assert ws.jobs.calls[0][1]["job_parameters"] == {"region": "US", "key": "US"}


def test_validation(mod):
    with pytest.raises(ValueError, match="warehouse_id"):
        mod.DatabricksPipelineComponent(asset_name="p", steps=[{"name": "s", "op": "sql", "statement": "SELECT 1"}]).build_defs(None)
    with pytest.raises(ValueError, match="source only"):
        _c(mod, steps=[{"id": "a", "source": {"kind": "table", "table": "t"}, "operations": [{"op": "filter"}]}]).build_defs(None)
    with pytest.raises(ValueError, match="needs notebook_path"):
        _c(mod, steps=[{"name": "a", "op": "run_notebook"}]).build_defs(None)
    with pytest.raises(ValueError, match="unknown op"):
        _c(mod, steps=[{"name": "a", "op": "call_procedure"}]).build_defs(None)
    asset = _c(mod, parameters={"d": "x"}, steps=[{"id": "a", "source": {"kind": "table", "table": "main.raw.t"}},
                                                    {"name": "w", "op": "write", "from": "a", "table": "u", "asset_key": "clean/u"}]).build_defs(None).assets[0]
    assert {k.to_user_string() for k in asset.keys} == {"p", "clean/u"}
    assert set(asset.op.config_schema.config_type.fields) == {"d"}
    mod.DatabricksPipelineComponent(asset_name="p", steps=[{"name": "j", "op": "run_job", "job_id": 1}]).build_defs(None)   # no SQL, no warehouse needed


def test_example_loads(mod):
    doc = yaml.safe_load((HERE / "example.yaml").read_text(encoding="utf-8"))
    assert doc["type"] == "dagster_community_components.DatabricksPipelineComponent"
    mod.DatabricksPipelineComponent(**doc["attributes"]).build_defs(None)

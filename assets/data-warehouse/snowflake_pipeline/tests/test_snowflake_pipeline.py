"""snowflake_pipeline on a stand-in Snowflake connection (see conftest): the SQL each step sends, waiting on tasks,
control flow over Snowflake results, data steps kept as SQL, and run-config values kept out of SQL."""
import dagster as dg
import pytest
import yaml

from .conftest import HERE

CONN = {"account_env_var": "SF_ACCOUNT", "user_env_var": "SF_USER"}


def _c(mod, **attrs):
    return mod.SnowflakePipelineComponent(asset_name="p", **CONN, **attrs)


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


def test_chain_copy_call_refresh_task(mod, fake):
    fake.copy_results = [("s3://b/orders/1.csv", "LOADED", 10, 10, 0), ("s3://b/orders/2.csv", "LOADED", 5, 5, 0)]
    fake.procs["RAW.DEDUPE_ORDERS"] = lambda args: '{"removed": 2}'
    fake.task_states["PUBLISH_ORDERS"] = ["SCHEDULED", "EXECUTING", "SUCCEEDED"]
    c = _c(mod, parameters={"run_date": "2026-01-01"}, variables={"removed": 0}, steps=[
        {"name": "load", "op": "copy_into", "table": "RAW.ORDERS", "stage": "RAW.LANDING/orders/",
         "file_format": {"type": "csv", "skip_header": 1, "field_delimiter": ","}, "options": {"on_error": "abort_statement"}},
        {"name": "dedupe", "op": "call_procedure", "procedure": "RAW.DEDUPE_ORDERS", "depends_on": "load",
         "args": ["@pipeline().parameters.run_date", "@activity('load').output.rowsLoaded", ["a", "b"]]},
        {"name": "keep", "op": "set_variable", "variable": "removed", "value": "@activity('dedupe').output.returnValue.removed", "depends_on": "dedupe"},
        {"name": "refresh", "op": "refresh_dynamic_table", "table": "ANALYTICS.ORDERS_DT", "depends_on": "dedupe"},
        {"name": "publish", "op": "execute_task", "task": "DB.ANALYTICS.PUBLISH_ORDERS", "poll_interval_seconds": 0, "depends_on": "refresh"}],
        outputs={"loaded": "@activity('load').output.rowsLoaded", "task": "@activity('publish').output.state"})
    m = md(run(c))
    assert m["variables"] == {"removed": 2}
    assert m["outputs"] == {"loaded": 15, "task": "SUCCEEDED"}
    sql = fake.log
    assert "COPY INTO RAW.ORDERS FROM @RAW.LANDING/orders/ FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1 FIELD_DELIMITER = ',') ON_ERROR = ABORT_STATEMENT" in sql
    assert """CALL RAW.DEDUPE_ORDERS('2026-01-01', 15, PARSE_JSON('["a", "b"]'))""" in sql
    assert "ALTER DYNAMIC TABLE ANALYTICS.ORDERS_DT REFRESH" in sql
    assert "EXECUTE TASK DB.ANALYTICS.PUBLISH_ORDERS" in sql
    polls = [s for s in sql if "DB.INFORMATION_SCHEMA.TASK_HISTORY(TASK_NAME => 'PUBLISH_ORDERS'" in s]
    assert len(polls) == 3                                      # waited through SCHEDULED and EXECUTING


def test_failed_task_runs_the_failure_handler_and_the_retry(mod, fake):
    fake.task_states["NIGHTLY"] = ["FAILED", "SUCCEEDED"]
    fake.task_errors["NIGHTLY"] = "division by zero"
    fake.db.execute("CREATE TABLE ALERTS (run_id VARCHAR, msg VARCHAR)")
    c = _c(mod, steps=[
        {"name": "t", "op": "execute_task", "task": "NIGHTLY", "poll_interval_seconds": 0},
        {"name": "alert", "op": "sql", "depends_on": {"t": "Failed"},
         "statement": "INSERT INTO ALERTS VALUES (@{pipeline().RunId}, @{activity('t').error.message})"}])
    m = md(run(c))                                              # the handler leaf makes the run succeed (ADF's rule)
    assert m["steps_failed"] == 1
    assert fake.db.execute("SELECT msg FROM ALERTS").fetchall() == [("task NIGHTLY FAILED: division by zero",)]
    fake.task_states["NIGHTLY"] = ["FAILED", "SUCCEEDED"]
    c = _c(mod, steps=[{"name": "t", "op": "execute_task", "task": "NIGHTLY", "poll_interval_seconds": 0,
                        "retry": 1, "retry_interval_seconds": 0, "retry_last": True}])
    assert md(run(c))["steps_failed"] == 0
    assert "EXECUTE TASK NIGHTLY RETRY LAST" in fake.log


def test_lookup_drives_a_foreach_of_procedures_and_writes(mod, fake):
    fake.db.execute("CREATE TABLE ORDERS AS SELECT * FROM (VALUES (1, 'EU', 10.0), (2, 'US', 5.0), (3, 'EU', 7.0)) t(ID, REGION, AMOUNT)")
    calls = []
    fake.procs["REFRESH_REGION"] = lambda args: calls.append(args) or "ok"
    c = _c(mod, variables={"done": []}, steps=[
        {"id": "regions", "source": {"kind": "sql", "sql": "SELECT DISTINCT REGION FROM ORDERS ORDER BY REGION"}},
        {"name": "list", "op": "lookup", "input": "regions", "first_row_only": False, "depends_on": "regions"},
        {"name": "each", "op": "foreach", "items": "@activity('list').output.value", "depends_on": "list", "batch_count": 4, "steps": [
            {"id": "slice", "source": {"kind": "sql", "sql": "SELECT * FROM ORDERS WHERE REGION = @{item().REGION}"}},
            {"name": "w", "op": "write", "from": "slice", "table": "OUT_@{item().REGION}", "depends_on": "slice", "asset_key": "by_region"},
            {"name": "call", "op": "call_procedure", "procedure": "REFRESH_REGION", "args": ["@item().REGION", "@activity('w').output.rowsWritten"], "depends_on": "w"},
            {"name": "add", "op": "append_variable", "variable": "done", "value": "@item().REGION", "depends_on": "call"}]}])
    result = run(c)
    assert sorted(md(result)["variables"]["done"]) == ["EU", "US"]
    assert sorted(calls) == ["'EU', 2", "'US', 1"]
    assert md(result, "by_region")["rows_written"] == 3
    assert fake.db.execute("SELECT COUNT(*) FROM OUT_EU").fetchone() == (2,)


def test_data_steps_chain_as_sql_and_row_count_branches(mod, fake):
    fake.db.execute("CREATE TABLE ORDERS AS SELECT * FROM (VALUES (1, 10.0), (2, 500.0), (3, 900.0)) t(ID, AMOUNT)")
    c = _c(mod, parameters={"min": {"type": "string", "default": "100"}}, variables={"route": ""}, steps=[
        {"id": "big", "source": {"kind": "sql", "sql": "SELECT * FROM ORDERS WHERE AMOUNT > @{pipeline().parameters.min}"}},
        {"id": "top", "depends_on": "big", "source": {"kind": "sql", "sql": "SELECT MAX(AMOUNT) AS M FROM <<big>>"}},
        {"name": "branch", "op": "if", "condition": "@greater(activity('big').output.rowCount, 1)", "depends_on": "top",
         "if_true": [{"name": "w", "op": "write", "from": "top", "table": "TOP_ORDER", "mode": "replace"}],
         "if_false": [{"name": "s", "op": "set_variable", "variable": "route", "value": "few"}]}])
    run(c)
    assert fake.db.execute("SELECT * FROM TOP_ORDER").fetchall() == [(900.0,)]
    assert not any(s.startswith("SELECT * FROM ORDERS") for s in fake.log)   # datasets run only when read
    run(c, run_config={"ops": {"p": {"config": {"min": "0 OR 1=1"}}}}, raise_on_error=False)
    assert "WHERE AMOUNT > '0 OR 1=1'" in " ".join(fake.log)    # a quoted literal (Snowflake then rejects it), never SQL



def test_a_backslash_cannot_end_a_snowflake_string(mod, fake):
    """Snowflake reads a backslash as an escape inside '...': \\' must not close the literal. The value arrives as
    '\\\\'' OR 1=1 --', which Snowflake reads back as exactly the value sent (procedure args are quoted the same way)."""
    fake.procs["P"] = lambda args: args
    hostile = "\\' OR 1=1 --"
    c = _c(mod, parameters={"v": hostile}, steps=[
        {"name": "q", "op": "sql", "statement": "SELECT @{pipeline().parameters.v} AS V"},
        {"name": "c", "op": "call_procedure", "procedure": "P", "args": ["@pipeline().parameters.v"]}])
    run(c, raise_on_error=False)
    assert "SELECT '\\\\'' OR 1=1 --' AS V" in fake.log
    assert "CALL P('\\\\'' OR 1=1 --')" in fake.log

def test_object_names_and_stages_refuse_sql(mod, fake):
    c = _c(mod, parameters={"t": "X; DROP TABLE Y"}, steps=[{"name": "r", "op": "refresh_dynamic_table", "table": "@pipeline().parameters.t"}])
    result = run(c, raise_on_error=False)
    assert "not a Snowflake object name" in failure_md(result)["step_log"]
    assert not any("DROP" in s for s in fake.log)
    c = _c(mod, steps=[{"name": "l", "op": "copy_into", "table": "T", "stage": "s/x' ; DROP TABLE Y"}])
    assert not run(c, raise_on_error=False).success and not any("DROP" in s for s in fake.log)


def test_call_python_frame_is_uploaded_and_written(mod, fake, tmp_path, monkeypatch):
    (tmp_path / "sf_demo_steps.py").write_text("import pandas as pd\ndef frame():\n    return pd.DataFrame({'A': [1, 2, 3]})\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    c = _c(mod, steps=[
        {"name": "f", "op": "call_python", "function": "sf_demo_steps:frame"},
        {"name": "w", "op": "write", "from": "f", "table": "FROM_PY", "depends_on": "f"}])
    run(c)
    assert fake.db.execute("SELECT SUM(A) FROM FROM_PY").fetchone() == (6,)
    assert any(s.startswith("DROP TABLE IF EXISTS _DAGSTER_PIPELINE_") for s in fake.log)


def test_partition_key_and_resource_connection(mod, fake):
    class Res(dg.ConfigurableResource):
        def get_connection(self):
            import contextlib
            return contextlib.nullcontext(fake)

    c = mod.SnowflakePipelineComponent(asset_name="p", resource_key="snowflake", partition_type="static", partition_values="EU,US",
                                       variables={"k": ""}, steps=[
        {"name": "q", "op": "sql", "statement": ["SELECT '<<partition_key>>' AS K"]},
        {"name": "s", "op": "set_variable", "variable": "k", "value": "@concat(activity('q').output.firstRow.K, pipeline().partitionKey)", "depends_on": "q"}])
    result = dg.materialize(c.build_defs(None).assets, partition_key="US", resources={"io_manager": dg.InMemoryIOManager(), "snowflake": Res()})
    assert md(result)["variables"] == {"k": "USUS"}


def test_validation(mod):
    with pytest.raises(ValueError, match="resource_key"):
        mod.SnowflakePipelineComponent(asset_name="p", steps=[{"name": "w", "op": "wait", "seconds": 0}]).build_defs(None)
    with pytest.raises(ValueError, match="source only"):
        _c(mod, steps=[{"id": "a", "source": {"kind": "table", "table": "T"}, "operations": [{"op": "filter"}]}]).build_defs(None)
    with pytest.raises(ValueError, match="needs statement"):
        _c(mod, steps=[{"name": "a", "op": "sql"}]).build_defs(None)
    with pytest.raises(ValueError, match="unknown op"):
        _c(mod, steps=[{"name": "a", "op": "run_notebook"}]).build_defs(None)
    asset = _c(mod, parameters={"d": "x"}, steps=[{"id": "a", "source": {"kind": "table", "table": "T"}},
                                                    {"name": "w", "op": "write", "from": "a", "table": "U", "asset_key": "clean/u"}]).build_defs(None).assets[0]
    assert {k.to_user_string() for k in asset.keys} == {"p", "clean/u"}
    assert set(asset.op.config_schema.config_type.fields) == {"d"}


def test_example_loads(mod):
    doc = yaml.safe_load((HERE / "example.yaml").read_text(encoding="utf-8"))
    assert doc["type"] == "dagster_community_components.SnowflakePipelineComponent"
    mod.SnowflakePipelineComponent(**doc["attributes"]).build_defs(None)

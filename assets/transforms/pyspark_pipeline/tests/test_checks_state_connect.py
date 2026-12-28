"""pyspark_pipeline: op: check steps become Dagster asset checks, persist_variables keeps values between runs (a JSON
file or a Spark table), write assets carry row count and column schema, and the session can be Spark Connect
(spark_remote) or Databricks Connect (databricks_connect)."""
import json
import sys
import types

import dagster as dg
import pytest

from .pipeline_helpers import metadata, run

ON_WINDOWS = sys.platform == "win32"            # local Spark cannot write files here without Hadoop's winutils


def _c(mod, **attrs):
    return mod.PySparkPipelineComponent(asset_name="p", **attrs)


def _checks(result):
    return {(e.asset_key.to_user_string(), e.check_name): e for e in result.get_asset_check_evaluations()}


ORDERS = {"id": "orders", "source": {"kind": "sql", "sql": "SELECT * FROM VALUES (1, 10.0), (2, -5.0), (3, 7.5) AS t(id, amount)"}}


def test_checks_on_data_with_a_foreach_and_an_untaken_branch(mod, spark):
    c = _c(mod, parameters={"limits": {"type": "array", "default": [0, 100]}}, steps=[
        ORDERS,
        {"name": "neg", "op": "lookup", "input": "orders", "first_row_only": False, "depends_on": "orders"},
        {"name": "no_negatives", "op": "check", "depends_on": "neg",
         "condition": "@equals(length(filter_rows), 0)".replace("filter_rows", "activity('neg').output.value"),
         "metadata": {"rows": "@activity('neg').output.count"}},
        {"name": "each", "op": "foreach", "items": "@pipeline().parameters.limits", "steps": [
            {"name": "under", "op": "check", "condition": "@less(item(), 50)", "severity": "WARN"}]},
        {"name": "branch", "op": "if", "condition": "@bool(false)", "if_true": [
            {"name": "never", "op": "check", "condition": "@bool(true)", "if_not_run": "pass"}]}])
    result = run(c)
    assert result.success
    got = _checks(result)
    assert not got[("p", "no_negatives")].passed and got[("p", "no_negatives")].metadata["rows"].value == 3
    under = got[("p", "under")]
    assert not under.passed and under.severity == dg.AssetCheckSeverity.WARN
    assert under.metadata["evaluations"].value == 2 and under.metadata["failed"].value == 1
    assert got[("p", "never")].passed and got[("p", "never")].metadata["evaluated"].value is False


def test_persist_variables_in_a_json_file(mod, spark, tmp_path):
    state = tmp_path / "state" / "vars.json"
    c = _c(mod, variables={"watermark": 0, "seen": []}, persist_variables={"path": str(state), "variables": ["watermark"]}, steps=[
        {"id": "newer", "source": {"kind": "sql", "sql": "SELECT * FROM VALUES (1), (2), (3) AS t(n) WHERE n > @{variables('watermark')}"}},
        {"name": "hi", "op": "lookup", "input": "newer", "first_row_only": False, "depends_on": "newer"},
        {"name": "mark", "op": "set_variable", "variable": "watermark", "depends_on": "hi",
         "value": "@if(equals(activity('hi').output.count, 0), variables('watermark'), last(activity('hi').output.value).n)"},
        {"name": "note", "op": "append_variable", "variable": "seen", "value": "@activity('hi').output.count", "depends_on": "hi"}])
    first = metadata(run(c))
    assert first["persisted_variables"] == {"watermark": 3}
    assert json.loads(state.read_text(encoding="utf-8"))["p"] == {"watermark": 3}
    second = metadata(run(c))
    assert second["variables"] == {"watermark": 3, "seen": [0]}       # nothing newer than 3; seen is not persisted


def test_persist_variables_per_partition_and_validation(mod, spark, tmp_path):
    state = tmp_path / "s.json"
    c = _c(mod, partition_type="static", partition_values=["a", "b"], variables={"n": 0},
           persist_variables={"path": str(state), "per_partition": True},
           steps=[{"name": "inc", "op": "set_variable", "variable": "n", "value": "@add(variables('n'), 1)"}])
    assets = c.build_defs(None).assets
    for key in ("a", "a", "b"):
        dg.materialize(assets, partition_key=key, resources={"io_manager": dg.InMemoryIOManager()})
    assert json.loads(state.read_text(encoding="utf-8")) == {"p|a": {"n": 2}, "p|b": {"n": 1}}
    with pytest.raises(ValueError, match="exactly one of path"):
        _c(mod, variables={"n": 0}, persist_variables={"variables": ["n"]}, steps=[{"name": "s", "op": "wait", "seconds": 0}]).build_defs(None)


@pytest.mark.skipif(ON_WINDOWS, reason="Spark table writes need Hadoop winutils on Windows")
def test_persist_variables_in_a_spark_table_and_write_metadata(mod, spark, tmp_path):
    out = str(tmp_path / "out")
    c = _c(mod, variables={"n": 0}, persist_variables={"table": "pipeline_state_t"}, steps=[
        ORDERS,
        {"name": "save", "op": "write", "input": "orders", "kind": "parquet", "path": out, "asset_key": "orders_out", "depends_on": "orders"},
        {"name": "inc", "op": "set_variable", "variable": "n", "value": "@add(variables('n'), 1)"}])
    result = run(c)
    ev = next(e for e in result.get_asset_materialization_events() if e.materialization.asset_key.to_user_string() == "orders_out")
    m = ev.materialization.metadata
    assert m["dagster/row_count"].value == 3
    assert [col.name for col in m["dagster/column_schema"].value.columns] == ["id", "amount"]
    run(c)
    assert metadata(run(c), "p")["persisted_variables"] == {"n": 3}


class _FakeBuilder:
    calls = []

    def __getattr__(self, name):
        def call(*args, **kwargs):
            self.calls.append((name, args, kwargs))
            return "SESSION" if name == "getOrCreate" else self
        return call


def test_databricks_connect_session(mod, monkeypatch):
    pytest.importorskip("databricks.sdk")
    fake = types.ModuleType("databricks.connect")
    fake.DatabricksSession = types.SimpleNamespace(builder=_FakeBuilder())
    monkeypatch.setitem(sys.modules, "databricks.connect", fake)
    monkeypatch.setenv("DBX_HOST", "https://ws.example")
    monkeypatch.setenv("DBX_TOKEN", "t0k")
    _FakeBuilder.calls = []
    assert mod._get_spark("app", {}, databricks_connect={"host_env_var": "DBX_HOST", "token_env_var": "DBX_TOKEN", "serverless": True}) == "SESSION"
    names = [n for n, _, _ in _FakeBuilder.calls]
    assert names == ["sdkConfig", "serverless", "getOrCreate"]
    cfg = _FakeBuilder.calls[0][1][0]
    assert cfg.host == "https://ws.example" and cfg.token == "t0k"
    _FakeBuilder.calls = []
    mod._get_spark("app", {}, databricks_connect={"profile": "prod"})
    assert _FakeBuilder.calls[0] == ("profile", ("prod",), {})
    with pytest.raises(ValueError, match="DBX_MISSING"):
        mod._get_spark("app", {}, databricks_connect={"host_env_var": "DBX_MISSING"})


def test_spark_connect_session_and_field_validation(mod, monkeypatch):
    import pyspark.sql
    _FakeBuilder.calls = []
    monkeypatch.setattr(pyspark.sql, "SparkSession", types.SimpleNamespace(builder=_FakeBuilder()))
    assert mod._get_spark("app", {"spark.x": 1}, spark_remote="sc://spark:15002") == "SESSION"
    assert [(n, a) for n, a, _ in _FakeBuilder.calls] == [("appName", ("app",)), ("remote", ("sc://spark:15002",)),
                                                          ("config", ("spark.x", "1")), ("getOrCreate", ())]
    monkeypatch.setenv("SPARK_URL", "sc://from-env")
    assert _c(mod, spark_remote_env_var="SPARK_URL", steps=[])._remote() == "sc://from-env"
    with pytest.raises(ValueError, match="set one"):
        _c(mod, spark_remote="sc://x", databricks_connect={"profile": "p"}, steps=[])._remote()


def test_windows_hadoop_gap_gets_a_readable_error(mod, monkeypatch):
    monkeypatch.setattr(mod.os, "name", "nt")
    hint = mod._windows_hadoop_hint(RuntimeError("java.io.FileNotFoundException: HADOOP_HOME and hadoop.home.dir are unset."))
    assert "winutils.exe" in hint and "databricks_connect" in hint
    assert mod._windows_hadoop_hint(RuntimeError("Table or view not found")) is None
    monkeypatch.setattr(mod.os, "name", "posix")
    assert mod._windows_hadoop_hint(RuntimeError("HADOOP_HOME and hadoop.home.dir are unset")) is None

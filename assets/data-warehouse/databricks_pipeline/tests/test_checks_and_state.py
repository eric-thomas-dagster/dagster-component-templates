"""databricks_pipeline: op: check steps become Dagster asset checks, persist_variables keeps a watermark in a table
between runs, and a write asset carries its row count, column schema, table name and the SELECT behind it."""
import dagster as dg
import pytest

from .test_databricks_pipeline import _c, md, run


def checks(result):
    return {(e.asset_key.to_user_string(), e.check_name): e for e in result.get_asset_check_evaluations()}


def _orders(ws):
    ws.db.execute("CREATE TABLE orders (id INTEGER, amount DOUBLE, loaded_at INTEGER)")
    ws.db.execute("INSERT INTO orders VALUES (1, 10.0, 1), (2, -5.0, 2), (3, 7.5, 3)")


def test_checks_become_asset_checks_on_the_pipeline_and_write_assets(mod, ws):
    _orders(ws)
    c = _c(mod, variables={"bad": 0}, steps=[
        {"name": "neg", "op": "lookup", "query": "SELECT COUNT(*) AS n FROM orders WHERE amount < 0"},
        {"name": "no_negatives", "op": "check", "depends_on": "neg", "condition": "@equals(activity('neg').output.firstRow.n, 0)",
         "severity": "WARN", "metadata": {"negative_rows": "@activity('neg').output.firstRow.n"}},
        {"id": "clean", "source": {"kind": "sql", "sql": "SELECT * FROM orders WHERE amount >= 0"}},
        {"name": "save", "op": "write", "input": "clean", "table": "orders_clean", "asset_key": "orders_clean", "depends_on": "clean"},
        {"name": "has_rows", "op": "check", "asset_key": "orders_clean", "blocking": True, "depends_on": "save",
         "condition": "@greater(activity('save').output.tableRowCount, 0)"},
        {"name": "branch", "op": "if", "condition": "@bool(false)", "if_true": [
            {"name": "never", "op": "check", "condition": "@bool(true)"}]}])
    spec_names = {(k.asset_key.to_user_string(), k.name) for k in c.build_defs(None).assets[0].check_keys}
    assert spec_names == {("p", "no_negatives"), ("orders_clean", "has_rows"), ("p", "never")}
    result = run(c)
    assert result.success                                   # a failed check does not fail the run (on_fail: continue)
    got = checks(result)
    neg = got[("p", "no_negatives")]
    assert not neg.passed and neg.severity == dg.AssetCheckSeverity.WARN and neg.metadata["negative_rows"].value == 1
    assert got[("orders_clean", "has_rows")].passed
    never = got[("p", "never")]
    assert not never.passed and never.severity == dg.AssetCheckSeverity.WARN and never.metadata["evaluated"].value is False


def test_on_fail_fail_step_takes_the_failure_path(mod, ws):
    _orders(ws)
    c = _c(mod, variables={"path": ""}, steps=[
        {"name": "gate", "op": "check", "condition": "@bool(false)", "on_fail": "fail_step"},
        {"name": "ok", "op": "set_variable", "variable": "path", "value": "published", "depends_on": "gate"},
        {"name": "alert", "op": "set_variable", "variable": "path", "value": "alerted", "depends_on": {"gate": "Failed"}}])
    result = run(c, raise_on_error=False)
    assert not checks(result)[("p", "gate")].passed
    assert not result.success                              # the failed step is a leaf of its own: ADF's rule fails the run


def test_check_validation(mod, ws):
    with pytest.raises(ValueError, match="asset_key 'nope'"):
        _c(mod, steps=[{"name": "c", "op": "check", "condition": "@bool(true)", "asset_key": "nope"}]).build_defs(None)
    with pytest.raises(ValueError, match="severity"):
        _c(mod, steps=[{"name": "c", "op": "check", "condition": "@bool(true)", "severity": "LOUD"}]).build_defs(None)
    with pytest.raises(ValueError, match="needs condition"):
        _c(mod, steps=[{"name": "c", "op": "check"}]).build_defs(None)


def test_persist_variables_keeps_a_watermark_between_runs(mod, ws):
    _orders(ws)
    ws.db.execute("CREATE TABLE loaded (id INTEGER)")
    c = _c(mod, variables={"watermark": 0, "runs": 0}, persist_variables={"table": "pipeline_state"}, steps=[
        {"name": "new", "op": "sql", "statement": "INSERT INTO loaded SELECT id FROM orders WHERE loaded_at > @{variables('watermark')}"},
        {"name": "hi", "op": "lookup", "query": "SELECT COALESCE(MAX(loaded_at), 0) AS m FROM orders", "depends_on": "new"},
        {"name": "mark", "op": "set_variable", "variable": "watermark", "value": "@activity('hi').output.firstRow.m", "depends_on": "hi"},
        {"name": "count", "op": "set_variable", "variable": "runs", "value": "@add(variables('runs'), 1)"}])
    assert md(run(c))["persisted_variables"] == {"watermark": 3, "runs": 1}
    ws.db.execute("INSERT INTO orders VALUES (4, 1.0, 4)")
    second = md(run(c))
    assert second["persisted_variables"] == {"watermark": 4, "runs": 2}
    assert ws.db.execute("SELECT COUNT(*) FROM loaded").fetchone()[0] == 4      # each order loaded once
    assert ws.db.execute("SELECT COUNT(*) FROM pipeline_state").fetchone()[0] == 2


def test_persist_variables_saves_nothing_when_the_run_fails(mod, ws):
    c = _c(mod, variables={"n": 0}, persist_variables={"table": "st", "variables": ["n"]}, steps=[
        {"name": "inc", "op": "set_variable", "variable": "n", "value": 5},
        {"name": "boom", "op": "fail", "message": "no", "depends_on": "inc"}])
    run(c, raise_on_error=False)
    assert ws.db.execute("SELECT COUNT(*) FROM st").fetchone()[0] == 0
    with pytest.raises(ValueError, match="declared variables"):
        _c(mod, variables={"n": 0}, persist_variables={"table": "st", "variables": ["m"]}, steps=[]).build_defs(None)
    with pytest.raises(ValueError, match="table"):
        _c(mod, variables={"n": 0}, persist_variables={"path": "x.json"}, steps=[]).build_defs(None)


def test_write_assets_carry_row_count_schema_and_sql(mod, ws):
    _orders(ws)
    c = _c(mod, steps=[
        {"id": "big", "source": {"kind": "sql", "sql": "SELECT id, amount FROM orders WHERE amount > 0"}},
        {"name": "save", "op": "write", "input": "big", "table": "big_orders", "asset_key": "big_orders", "depends_on": "big"}])
    result = run(c)
    ev = next(e for e in result.get_asset_materialization_events() if e.materialization.asset_key.to_user_string() == "big_orders")
    m = ev.materialization.metadata
    assert m["dagster/row_count"].value == 2 and m["dagster/table_name"].value == "big_orders"
    assert [(col.name, col.type) for col in m["dagster/column_schema"].value.columns] == [("id", "int"), ("amount", "double")]
    assert "amount > 0" in m["databricks/sql"].value

"""template_vars: run-time `{name}` values (partition key, ds, run id, ...) substituted into the SQL,
plus autocommit and the partition fields that give the asset a partition key at all. Real SQLite via
connection_string_env_var; the component is loaded from YAML to prove `{ds}` survives Dagster's
load-time Jinja rendering (which would have turned Airflow's `{{ ds }}` into an empty string)."""
import sqlite3

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


@pytest.fixture()
def db(tmp_path, monkeypatch):
    path = tmp_path / "w.db"
    c = sqlite3.connect(path)
    c.execute("CREATE TABLE events (d TEXT, n INTEGER)")
    c.execute("CREATE TABLE daily (d TEXT, total INTEGER, run_id TEXT)")
    c.executemany("INSERT INTO events VALUES (?, ?)", [("2026-01-02", 1), ("2026-01-03", 2), ("2026-01-03", 3), ("2026-01-04", 4)])
    c.commit()
    c.close()
    monkeypatch.setenv("SQL_TEMPLATE_URL", f"sqlite:///{path}")
    return path


def _rows(path, sql):
    c = sqlite3.connect(path)
    try:
        return c.execute(sql).fetchall()
    finally:
        c.close()


def _materialize(comp, **kw):
    return dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()}, **kw)


def test_daily_partition_ds_selects_that_days_rows_loaded_from_yaml(mod, db):
    comp = mod.SqlAssetComponent.resolve_from_yaml(
        "asset_key: daily_totals\n"
        "connection_string_env_var: SQL_TEMPLATE_URL\n"
        "partition_type: daily\n"
        "partition_start: '2026-01-01'\n"
        "template_vars: true\n"
        "sql: \"INSERT INTO daily SELECT '{ds}', SUM(n), '{run_id}' FROM events WHERE d = '{ds}'\"\n"
    )
    assert comp.sql == "INSERT INTO daily SELECT '{ds}', SUM(n), '{run_id}' FROM events WHERE d = '{ds}'"
    result = _materialize(comp, partition_key="2026-01-03")
    assert result.success
    (row,) = _rows(db, "SELECT d, total, run_id FROM daily")
    assert row == ("2026-01-03", 5, result.run_id)


def test_double_brace_airflow_syntax_is_rendered_away_at_load_time(mod):
    comp = mod.SqlAssetComponent.resolve_from_yaml(
        "asset_key: a\ndry_run: true\nsql: \"SELECT * FROM t WHERE d = '{{ ds }}'\"\n")
    assert comp.sql == "SELECT * FROM t WHERE d = ''"  # why the run-time syntax is {ds}, not {{ ds }}


def test_template_vars_bind_as_named_parameters_and_name_identifiers(mod, db):
    comp = mod.SqlAssetComponent(
        asset_key="bound", connection_string_env_var="SQL_TEMPLATE_URL",
        partition_type="daily", partition_start="2026-01-01", template_vars=True, named_parameters=True,
        pre_sql=["CREATE TABLE IF NOT EXISTS daily_{ds_nodash} (d TEXT, total INTEGER)"],
        sql="INSERT INTO daily_{ds_nodash} SELECT :ds, SUM(n) FROM events WHERE d = :partition_key AND d >= :min_d",
        parameters={"min_d": "2026-01-01"},
    )
    assert _materialize(comp, partition_key="2026-01-04").success
    assert _rows(db, "SELECT d, total FROM daily_20260104") == [("2026-01-04", 4)]


def test_literal_braces_and_unknown_names_are_left_alone(mod, db):
    comp = mod.SqlAssetComponent(
        asset_key="lit", connection_string_env_var="SQL_TEMPLATE_URL",
        partition_type="daily", partition_start="2026-01-01", template_vars=True,
        sql_statements=[
            "CREATE TABLE j (doc TEXT, other TEXT, prev TEXT)",
            "INSERT INTO j VALUES ('{\"a\": 1}', '{not_a_var}', '{prev_ds}')",
        ],
    )
    assert _materialize(comp, partition_key="2026-01-01").success
    assert _rows(db, "SELECT doc, other, prev FROM j") == [('{"a": 1}', "{not_a_var}", "2025-12-31")]


def test_template_vars_off_by_default_leaves_braces_in_the_sql(mod, db):
    comp = mod.SqlAssetComponent(
        asset_key="off", connection_string_env_var="SQL_TEMPLATE_URL",
        partition_type="daily", partition_start="2026-01-01",
        sql="INSERT INTO daily SELECT '{ds}', 0, 'x'",
    )
    assert _materialize(comp, partition_key="2026-01-03").success
    assert _rows(db, "SELECT d FROM daily") == [("{ds}",)]


def test_unpartitioned_run_uses_the_schedule_tick_and_rejects_partition_names(mod, db):
    comp = mod.SqlAssetComponent(
        asset_key="tick", connection_string_env_var="SQL_TEMPLATE_URL", template_vars=True,
        sql="INSERT INTO daily SELECT '{ds}', 0, '{ts}'",
    )
    assert _materialize(comp, tags={"dagster/scheduled_execution_time": "2026-02-01T06:00:00+00:00"}).success
    assert _rows(db, "SELECT d, run_id FROM daily") == [("2026-02-01", "2026-02-01T06:00:00+00:00")]

    bad = mod.SqlAssetComponent(
        asset_key="bad", connection_string_env_var="SQL_TEMPLATE_URL", template_vars=True,
        sql="SELECT '{partition_key}'",
    )
    result = _materialize(bad, raise_on_error=False)
    assert not result.success


def test_dry_run_logs_the_rendered_sql(mod):
    comp = mod.SqlAssetComponent(
        asset_key="dry", dry_run=True, partition_type="daily", partition_start="2026-01-01", template_vars=True,
        sql="DELETE FROM t WHERE d = '{ds}'",
    )
    result = _materialize(comp, partition_key="2026-01-05")
    md = result.asset_materializations_for_node("dry")[0].metadata
    assert md["statements"].value == ["DELETE FROM t WHERE d = '2026-01-05'"]


def test_autocommit_keeps_earlier_statements_when_a_later_one_fails(mod, db):
    def run(autocommit, table):
        comp = mod.SqlAssetComponent(
            asset_key="ac", connection_string_env_var="SQL_TEMPLATE_URL", autocommit=autocommit,
            sql_statements=[f"CREATE TABLE {table} (x INTEGER)", f"INSERT INTO {table} VALUES (1)", "SELECT * FROM missing_table"],
        )
        assert not _materialize(comp, raise_on_error=False).success
    run(True, "kept")
    assert _rows(db, "SELECT x FROM kept") == [(1,)]
    run(False, "rolled")
    assert _rows(db, "SELECT x FROM rolled") == []  # one transaction, never committed (DDL is transactional in sqlite)


def test_autocommit_without_a_driver_switch_warns_and_runs(mod):
    class NoSwitch:
        __slots__ = ()

    logged = []
    ctx = type("Ctx", (), {"log": type("L", (), {"warning": staticmethod(logged.append)})()})()
    mod._enable_autocommit(NoSwitch(), ctx)
    assert logged and "no autocommit switch" in logged[0]

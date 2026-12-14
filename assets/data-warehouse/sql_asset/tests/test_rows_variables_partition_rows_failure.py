"""return_rows (rows as the asset value), parameters from run config, script_variables (&name / ${name}
substituted into the SQL text), partition_rows ({partition.<column>}), continue_on_failure +
failure_check, and a dry run with a missing sql_file. Real SQLite via connection_string_env_var."""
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
    c.execute("CREATE TABLE orders (id INTEGER, region TEXT, amount INTEGER)")
    c.executemany("INSERT INTO orders VALUES (?, ?, ?)", [(1, "EU", 10), (2, "EU", 20), (3, "US", 5)])
    c.execute("CREATE TABLE log (region TEXT, note TEXT)")
    c.commit()
    c.close()
    monkeypatch.setenv("A1_SQL_URL", f"sqlite:///{path}")
    return path


def _rows(path, sql):
    c = sqlite3.connect(path)
    try:
        return c.execute(sql).fetchall()
    finally:
        c.close()


def _defs_with_consumer(comp, seen):
    (asset_def,) = comp.build_defs(None).assets

    @dg.asset(ins={"rows": dg.AssetIn(key=asset_def.key)}, partitions_def=asset_def.partitions_def)
    def consumer(rows):
        seen.append(rows)

    return asset_def, consumer


def test_return_rows_single_is_the_asset_value_and_previewed_in_metadata(mod, db):
    comp = mod.SqlAssetComponent(
        asset_key="totals", connection_string_env_var="A1_SQL_URL", return_rows="single",
        sql="SELECT region, SUM(amount) AS total FROM orders WHERE region = 'EU' GROUP BY region",
    )
    seen = []
    asset_def, consumer = _defs_with_consumer(comp, seen)
    result = dg.materialize([asset_def, consumer], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert seen == [{"region": "EU", "total": 30}]
    md = result.asset_materializations_for_node(asset_def.node_def.name)[0].metadata
    assert md["row_count"].value == 1
    assert md["columns"].value == ["region", "total"]
    assert md["rows_preview"].value == [{"region": "EU", "total": 30}]


def test_return_rows_all_and_parameters_from_run_config(mod, db):
    comp = mod.SqlAssetComponent(
        asset_key="by_region", connection_string_env_var="A1_SQL_URL", return_rows="all",
        sql="SELECT id FROM orders WHERE region = :region ORDER BY id", parameters={"region": "US"},
    )
    seen = []
    asset_def, consumer = _defs_with_consumer(comp, seen)
    result = dg.materialize(
        [asset_def, consumer], resources={"io_manager": dg.InMemoryIOManager()},
        run_config={"ops": {asset_def.node_def.name: {"config": {"parameters": {"region": "EU"}}}}},
    )
    assert result.success
    assert seen == [[{"id": 1}, {"id": 2}]]
    # no run config: the YAML parameters
    seen.clear()
    assert dg.materialize([asset_def, consumer], resources={"io_manager": dg.InMemoryIOManager()}).success
    assert seen == [[{"id": 3}]]


def test_return_rows_single_with_no_rows_is_none(mod, db):
    comp = mod.SqlAssetComponent(
        asset_key="none_row", connection_string_env_var="A1_SQL_URL", return_rows="single",
        sql="SELECT id FROM orders WHERE region = 'APAC'",
    )
    seen = []
    asset_def, consumer = _defs_with_consumer(comp, seen)
    assert dg.materialize([asset_def, consumer], resources={"io_manager": dg.InMemoryIOManager()}).success
    assert seen == [None]


def test_return_rows_needs_a_result_set(mod, db):
    comp = mod.SqlAssetComponent(
        asset_key="no_rs", connection_string_env_var="A1_SQL_URL", return_rows="all",
        sql="INSERT INTO log VALUES ('x', 'y')",
    )
    result = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)
    assert not result.success


def test_return_rows_and_expose_rows_as_output_are_exclusive(mod):
    with pytest.raises(ValueError, match="return_rows"):
        mod.SqlAssetComponent(asset_key="x", dry_run=True, sql="SELECT 1", return_rows="all",
                              fetch_last_statement_rows=True, expose_rows_as_output=True)


def test_script_variables_sqlplus_and_dollar_forms_with_template_tokens(mod, db):
    comp = mod.SqlAssetComponent.resolve_from_yaml(
        "asset_key: scripted\n"
        "connection_string_env_var: A1_SQL_URL\n"
        "partition_type: daily\n"
        "partition_start: '2026-01-01'\n"
        "script_variables:\n"
        "  tbl: log\n"
        "  REGION: EU\n"
        "  note: 'load {ds}'\n"
        "sql_statements:\n"
        "  - \"INSERT INTO &&tbl. (region, note) VALUES ('&region', '${note}')\"\n"
        "  - \"INSERT INTO &tbl (region, note) VALUES ('AT&T', '&unknown')\"\n"
    )
    assert dg.materialize(comp.build_defs(None).assets, partition_key="2026-01-03").success
    assert _rows(db, "SELECT region, note FROM log ORDER BY rowid") == [("EU", "load 2026-01-03"), ("AT&T", "&unknown")]


def test_script_variables_dot_terminator(mod):
    assert mod._substitute_script_variables("SELECT * FROM &schema..orders", {"schema": "SALES"}) == "SELECT * FROM SALES.orders"
    assert mod._substitute_script_variables("&schema_x", {"schema": "S"}) == "&schema_x"


def test_partition_rows_substitute_row_columns_into_sql_and_parameters(mod, db):
    comp = mod.SqlAssetComponent.resolve_from_yaml(
        "asset_key: per_region\n"
        "connection_string_env_var: A1_SQL_URL\n"
        "partition_rows:\n"
        "  - {key: '1', region: EU, note: first}\n"
        "  - {key: '2', region: US, note: second}\n"
        "sql: \"INSERT INTO log VALUES ('{partition.region}', :note)\"\n"
        "parameters: {note: '{partition.note}-{partition.key}'}\n"
    )
    (asset_def,) = comp.build_defs(None).assets
    assert asset_def.partitions_def.get_partition_keys() == ["1", "2"]
    assert dg.materialize([asset_def], partition_key="2").success
    assert _rows(db, "SELECT region, note FROM log") == [("US", "second-2")]


def test_partition_rows_unknown_column_fails_and_conflicting_shape_is_rejected(mod, db):
    comp = mod.SqlAssetComponent(
        asset_key="bad_col", connection_string_env_var="A1_SQL_URL",
        partition_rows=[{"key": "a", "region": "EU"}], sql="SELECT '{partition.nope}'",
    )
    assert not dg.materialize(comp.build_defs(None).assets, partition_key="a", raise_on_error=False).success
    with pytest.raises(ValueError, match="partition_rows"):
        mod.SqlAssetComponent(asset_key="x", dry_run=True, sql="SELECT 1", partition_type="daily",
                              partition_start="2026-01-01", partition_rows=[{"key": "a"}])
    with pytest.raises(ValueError, match="duplicate"):
        mod.SqlAssetComponent(asset_key="x", dry_run=True, sql="SELECT 1", partition_rows=[{"key": "a"}, {"key": "a"}])


def test_continue_on_failure_materializes_and_failure_check_warns(mod, db):
    comp = mod.SqlAssetComponent(
        asset_key="flaky", connection_string_env_var="A1_SQL_URL", continue_on_failure=True,
        failure_check="warn", sql="SELECT * FROM no_such_table",
    )
    defs = comp.build_defs(None)
    (check,) = defs.asset_checks
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize([*defs.assets, check], instance=instance)
    assert result.success
    md = result.asset_materializations_for_node(defs.assets[0].node_def.name)[0].metadata
    assert md["failed"].value is True
    assert "no_such_table" in md["failure_reason"].value
    (evaluation,) = result.get_asset_check_evaluations()
    assert evaluation.check_name == "tolerated_failure"
    assert evaluation.passed is False
    assert evaluation.severity == dg.AssetCheckSeverity.WARN


def test_failure_still_fails_by_default(mod, db):
    comp = mod.SqlAssetComponent(asset_key="f", connection_string_env_var="A1_SQL_URL", sql="SELECT * FROM no_such_table")
    defs = comp.build_defs(None)
    assert not defs.asset_checks
    assert not dg.materialize(defs.assets, raise_on_error=False).success


def test_dry_run_with_missing_sql_file_warns_instead_of_failing(mod, tmp_path):
    comp = mod.SqlAssetComponent(asset_key="d", dry_run=True, sql_file=str(tmp_path / "missing.sql"))
    result = dg.materialize(comp.build_defs(None).assets)
    assert result.success
    md = result.asset_materializations_for_node("d")[0].metadata
    assert md["sql_file_missing"].value is True
    assert md["dry_run"].value is True

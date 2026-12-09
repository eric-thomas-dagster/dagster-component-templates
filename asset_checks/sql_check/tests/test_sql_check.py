"""SqlCheckComponent: real SQLite execution (sqlite3/SQLAlchemy, no mocking), proving parity
with Airflow's real `SQLCheckOperator` semantics (confirmed against apache-airflow-providers-
common-sql 3.2.0's own source): the first returned row's values are evaluated for Python
truthiness; zero rows is always a failure; any falsy value (0, NULL, '', False) in the first
row fails the check."""
import os

from dagster import DailyPartitionsDefinition, StaticPartitionsDefinition, materialize

from .conftest import load_component_module

mod = load_component_module()
SqlCheckComponent = mod.SqlCheckComponent


def _materialize(comp, partition_key=None, partitions_def=None):
    import dagster as dg

    @dg.asset(key=dg.AssetKey.from_user_string(comp.asset_key), partitions_def=partitions_def)
    def upstream():
        return 1

    defs = comp.build_defs(None)
    return materialize(
        [upstream, *(defs.asset_checks or [])],
        partition_key=partition_key,
        raise_on_error=False,
    )


def _make_db(tmp_path, rows):
    """rows: list of (id, status, dt)."""
    import sqlite3

    db_path = tmp_path / "wh.sqlite3"
    conn = sqlite3.connect(str(db_path))
    conn.execute("CREATE TABLE orders (id INTEGER, status TEXT, dt TEXT)")
    conn.executemany("INSERT INTO orders VALUES (?, ?, ?)", rows)
    conn.commit()
    conn.close()
    return str(db_path)


def _comp(db_path, sql, env_var="SQL_CHECK_TEST_DB_URL", **kwargs):
    os.environ[env_var] = f"sqlite:///{db_path}"
    return SqlCheckComponent(
        asset_key="warehouse/orders",
        connection_string_env_var=env_var,
        sql=sql,
        **kwargs,
    )


def test_count_zero_passes_when_no_matching_rows(tmp_path):
    db_path = _make_db(tmp_path, [(1, "success", "2026-01-01"), (2, "success", "2026-01-02")])
    comp = _comp(db_path, "SELECT COUNT(*) = 0 FROM orders WHERE status = 'error'")
    result = _materialize(comp)
    assert result.success
    check_evals = [e for e in result.get_asset_check_evaluations() if e.check_name == "sql_check"]
    assert len(check_evals) == 1 and check_evals[0].passed


def test_count_nonzero_fails_the_check(tmp_path):
    db_path = _make_db(tmp_path, [(1, "error", "2026-01-01")])
    comp = _comp(db_path, "SELECT COUNT(*) = 0 FROM orders WHERE status = 'error'")
    result = _materialize(comp)
    check_evals = [e for e in result.get_asset_check_evaluations() if e.check_name == "sql_check"]
    assert len(check_evals) == 1 and not check_evals[0].passed


def test_null_value_in_first_row_fails(tmp_path):
    """Airflow's real SQLCheckOperator source: `not all(records)` -- NULL/None is falsy,
    same as 0/''/False."""
    db_path = _make_db(tmp_path, [(1, "success", "2026-01-01")])
    comp = _comp(db_path, "SELECT NULL FROM orders LIMIT 1")
    result = _materialize(comp)
    check_evals = [e for e in result.get_asset_check_evaluations() if e.check_name == "sql_check"]
    assert len(check_evals) == 1 and not check_evals[0].passed


def test_multiple_columns_all_must_be_truthy(tmp_path):
    db_path = _make_db(tmp_path, [(1, "success", "2026-01-01")])
    # id (1, truthy) and a falsy literal 0 in the same first row -- must fail overall.
    comp = _comp(db_path, "SELECT id, 0 FROM orders LIMIT 1")
    result = _materialize(comp)
    check_evals = [e for e in result.get_asset_check_evaluations() if e.check_name == "sql_check"]
    assert len(check_evals) == 1 and not check_evals[0].passed

    comp2 = _comp(db_path, "SELECT id, 1 FROM orders LIMIT 1", env_var="SQL_CHECK_TEST_DB_URL2")
    result2 = _materialize(comp2)
    check_evals2 = [e for e in result2.get_asset_check_evaluations() if e.check_name == "sql_check"]
    assert len(check_evals2) == 1 and check_evals2[0].passed


def test_zero_rows_returned_is_a_failure_not_a_pass(tmp_path):
    """Airflow's real source: `if not records: self._raise_exception('...returned zero rows...')`
    -- an empty result set is always a failure, never a silent pass or skip."""
    db_path = _make_db(tmp_path, [(1, "success", "2026-01-01")])
    comp = _comp(db_path, "SELECT 1 FROM orders WHERE id = 999")
    result = _materialize(comp)
    check_evals = [e for e in result.get_asset_check_evaluations() if e.check_name == "sql_check"]
    assert len(check_evals) == 1
    assert not check_evals[0].passed
    assert "zero rows" in check_evals[0].description.lower()


def test_partition_date_token_is_substituted(tmp_path):
    db_path = _make_db(tmp_path, [(1, "success", "2026-03-15"), (2, "error", "2026-03-16")])
    comp = _comp(
        db_path,
        "SELECT COUNT(*) = 0 FROM orders WHERE status = 'error' AND dt = '{partition_date}'",
    )
    partitions_def = DailyPartitionsDefinition(start_date="2026-03-01")

    # 2026-03-15 has no error rows -> passes.
    result = _materialize(comp, partition_key="2026-03-15", partitions_def=partitions_def)
    evals = [e for e in result.get_asset_check_evaluations() if e.check_name == "sql_check"]
    assert len(evals) == 1 and evals[0].passed

    # 2026-03-16 has an error row -> fails.
    result2 = _materialize(comp, partition_key="2026-03-16", partitions_def=partitions_def)
    evals2 = [e for e in result2.get_asset_check_evaluations() if e.check_name == "sql_check"]
    assert len(evals2) == 1 and not evals2[0].passed


def test_partition_key_token_is_substituted_for_static_partitions(tmp_path):
    db_path = _make_db(tmp_path, [(1, "success", "us-east"), (2, "error", "us-west")])
    comp = _comp(
        db_path,
        "SELECT COUNT(*) = 0 FROM orders WHERE status = 'error' AND dt = '{partition_key}'",
    )
    partitions_def = StaticPartitionsDefinition(["us-east", "us-west"])

    result = _materialize(comp, partition_key="us-east", partitions_def=partitions_def)
    evals = [e for e in result.get_asset_check_evaluations() if e.check_name == "sql_check"]
    assert len(evals) == 1 and evals[0].passed

    result2 = _materialize(comp, partition_key="us-west", partitions_def=partitions_def)
    evals2 = [e for e in result2.get_asset_check_evaluations() if e.check_name == "sql_check"]
    assert len(evals2) == 1 and not evals2[0].passed


def test_unpartitioned_run_leaves_tokens_unsubstituted_literally():
    """No partition context -- _partition_vars returns {} -- a literal '{partition_date}' in
    the SQL is left untouched (not substituted, not an error)."""
    assert mod._substitute_partition("{partition_date}", {}) == "{partition_date}"


def test_exactly_one_of_connection_string_env_var_or_resource_key_required():
    import pytest

    comp = SqlCheckComponent(asset_key="warehouse/orders", sql="SELECT 1")
    try:
        comp.build_defs(None)
        assert False, "expected a ValueError"
    except ValueError as e:
        assert "exactly one of" in str(e)

    comp2 = SqlCheckComponent(
        asset_key="warehouse/orders",
        sql="SELECT 1",
        connection_string_env_var="SOME_ENV_VAR",
        resource_key="some_resource",
    )
    try:
        comp2.build_defs(None)
        assert False, "expected a ValueError"
    except ValueError as e:
        assert "exactly one of" in str(e)


def test_no_tolerance_field_exists():
    """Airflow's real SQLCheckOperator has no tolerance/threshold parameter (that's a
    different operator, SQLValueCheckOperator) -- confirm this component doesn't invent one."""
    assert "tolerance" not in SqlCheckComponent.model_fields
    assert "threshold" not in SqlCheckComponent.model_fields


def test_severity_override_warn(tmp_path):
    db_path = _make_db(tmp_path, [(1, "error", "2026-01-01")])
    comp = _comp(
        db_path, "SELECT COUNT(*) = 0 FROM orders WHERE status = 'error'",
        severity_override="WARN",
    )
    result = _materialize(comp)
    evals = [e for e in result.get_asset_check_evaluations() if e.check_name == "sql_check"]
    assert len(evals) == 1 and not evals[0].passed
    from dagster import AssetCheckSeverity
    assert evals[0].severity == AssetCheckSeverity.WARN

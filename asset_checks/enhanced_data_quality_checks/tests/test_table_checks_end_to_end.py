"""Every check kind the asset check monitor's New check wizard writes, run for real against a DuckDB table through a
database resource (the wizard's "query a table" mode), from the same `assets:` config the wizard emits.

Two bugs this pinned down, both fixed in component.py:
- anomaly_detection failed every run: the configured method came back as the AnomalyDetectionMethod enum, went into
  check metadata, and Dagster refused to serialize it ("Can only serialize whitelisted Enums").
  `_get_check_config_value` now returns an Enum's plain value.
- pattern_matching in database mode ignored match_percentage and always required 95%: the database path called
  `_analyze_pattern_matching` without it.
"""
import importlib.util
import pathlib

import dagster as dg
import pytest

duckdb = pytest.importorskip("duckdb")
dagster_duckdb = pytest.importorskip("dagster_duckdb")

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("edqc_table_e2e", _HERE / "component.py")
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)


def _run(tmp_path, checks):
    db = tmp_path / "t.duckdb"
    con = duckdb.connect(str(db))
    con.execute("create table orders (id int, email text, amount double, status text)")
    con.execute("insert into orders values (1,'a@x.com',5,'paid'),(2,null,-1,'paid'),(2,'bad',7,'weird')")
    con.close()
    comp = _mod.EnhancedDataQualityChecks(assets={"orders": {"data_source_type": "database", "table_name": "main.orders",
                                                             "database_resource_key": "warehouse", **checks}})
    built = comp.build_defs(object())  # build_defs never reads the load context

    @dg.asset
    def orders():
        return None

    defs = dg.Definitions.merge(built, dg.Definitions(assets=[orders], resources={"warehouse": dagster_duckdb.DuckDBResource(database=str(db))}))
    out = defs.resolve_implicit_global_asset_job_def().execute_in_process(raise_on_error=False)
    failures = [e.step_key for e in out.all_events if e.event_type_value == "STEP_FAILURE"]
    assert not failures, failures
    return {e.check_name: e for e in out.get_asset_check_evaluations()}


def test_every_wizard_kind_runs_against_a_table(tmp_path):
    got = _run(tmp_path, {
        "row_count_check": [{"name": "k_row_count", "min_rows": 1}],
        "null_check": [{"name": "k_not_null", "columns": ["email"]}],
        "uniqueness_check": [{"name": "k_unique", "columns": [{"column": "id", "max_duplicates": 0}]}],
        "range_check": [{"name": "k_range", "columns": [{"column": "amount", "min_value": 0}]}],
        "value_set_validation": [{"name": "k_accepted", "column": "status", "allowed_values": ["paid", "refunded"], "min_pct": 100}],
        "pattern_matching": [{"name": "k_pattern", "column": "email", "preset": "email", "match_percentage": 30}],
        "distinct_check": [{"name": "k_distinct", "column": "status", "min_distinct_count": 1, "max_distinct_count": 5}],
        "static_threshold": [{"name": "k_threshold", "metric": "mean:amount", "min_value": 0, "max_value": 100}],
        "percent_delta": [{"name": "k_delta", "metric": "num_rows", "max_delta": 50, "history": 10}],
        "anomaly_detection": [{"name": "k_anomaly", "metric": "num_rows", "method": "z_score", "threshold": 3, "history": 10}],
        "custom_sql_check": [{"name": "k_sql", "sql_query": "SELECT COUNT(*) FROM main.orders WHERE amount < 0", "comparison": "equals", "expected_result": 0}],
    })
    passed = {n: e.passed for n, e in got.items()}
    assert passed == {"k_row_count": True, "k_not_null": False, "k_unique": False, "k_range": False, "k_accepted": False,
                      "k_pattern": True,  # 1 of 3 match = 33% >= the configured 30% (it used to demand 95%)
                      "k_distinct": True, "k_threshold": True, "k_delta": True, "k_anomaly": True, "k_sql": False}
    assert "required: 30.00%" in got["k_pattern"].description

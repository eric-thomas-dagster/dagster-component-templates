"""A failed range check says how many values were wrong, and which.

It used to say "Range validation: 1", which was the number of columns. Read as one bad row, by a person and by an AI
answering "was anything wrong with the file?", when there were four.
"""
import importlib.util
import pathlib

import dagster as dg
import pandas as pd
import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("edqc_range_says", _HERE / "component.py")
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)


def _on_a_dataframe(df, **check):
    comp = _mod.EnhancedDataQualityChecks(assets={"tickets": {"data_source_type": "dataframe", "range_check": [{"name": "k", **check}]}})

    @dg.asset
    def tickets():
        return df

    out = dg.Definitions.merge(comp.build_defs(object()), dg.Definitions(assets=[tickets])).resolve_implicit_global_asset_job_def().execute_in_process()
    return out.get_asset_check_evaluations()[0]


HOURS = pd.DataFrame({"hours": [3.0, -62.25, 8, -20.9, None, -5, -44], "kind": list("aabbbbb")})


@pytest.mark.parametrize("limits, says", [
    ({"min_value": 0}, "4 of 6 values in hours are below 0 (-62.25, -20.9, -5, -44)"),
    ({"max_value": 7}, "1 of 6 values in hours is above 7 (8)"),
    ({"min_value": 0, "max_value": 7}, "5 of 6 values in hours are outside 0 to 7 (-62.25, 8, -20.9, -5, -44)"),
])
def test_dataframe(limits, says):
    got = _on_a_dataframe(HOURS, column="hours", **limits)
    assert got.passed is False
    assert got.description == f"Range validation: {says}"


def test_dataframe_that_passes():
    got = _on_a_dataframe(HOURS, column="hours", min_value=-100)
    assert got.passed is True and "1/1 columns passed" in got.description


def test_groups_keep_their_own_message():
    got = _on_a_dataframe(HOURS, columns=[{"column": "hours", "min_value": 0}], group_by="kind")
    assert got.passed is False and "values in hours" not in got.description


def test_table(tmp_path):
    duckdb, dagster_duckdb = pytest.importorskip("duckdb"), pytest.importorskip("dagster_duckdb")
    db = str(tmp_path / "t.duckdb")
    with duckdb.connect(db) as con:
        con.execute("create table tickets as select * from (values (3.0), (-62.25), (-5)) t(hours)")
    comp = _mod.EnhancedDataQualityChecks(assets={"tickets": {
        "data_source_type": "database", "table_name": "main.tickets", "database_resource_key": "warehouse", "range_check": [{"name": "k", "column": "hours", "min_value": 0}]}})

    @dg.asset
    def tickets():
        return None

    defs = dg.Definitions.merge(comp.build_defs(object()), dg.Definitions(assets=[tickets], resources={"warehouse": dagster_duckdb.DuckDBResource(database=db)}))
    got = defs.resolve_implicit_global_asset_job_def().execute_in_process().get_asset_check_evaluations()[0]
    assert got.passed is False
    assert got.description == "Range validation: 2 of 3 values in hours are below 0"

"""Pipeline mode on real data, on Snowpark's local testing session (no Snowflake account): data steps stay lazy
Snowpark DataFrames, control flow runs in Python, writes become tables."""
import dagster as dg
import pandas as pd
import pytest

from .pipeline_helpers import failure_metadata, metadata, run


@pytest.fixture
def orders(local_session):
    local_session.create_dataframe(pd.DataFrame({
        "ORDER_ID": [1, 2, 3, 4, 5, 6],
        "REGION": ["EU", "US", "EU", "APAC", "US", "EU"],
        "AMOUNT": [120.0, 80.0, 40.0, 300.0, 15.0, 60.0],
    })).write.save_as_table("RAW_ORDERS", mode="overwrite")
    return local_session


def _c(mod, **attrs):
    return mod.SnowparkPipelineComponent(asset_name="p", connection={"local_testing": True}, **attrs)


def test_lookup_drives_a_foreach_of_data_and_write_steps(mod, orders):
    c = _c(mod, variables={"done": []}, steps=[
        {"id": "regions", "source": {"kind": "table", "table": "RAW_ORDERS"},
         "operations": [{"op": "select", "columns": ["REGION"]}, {"op": "distinct"}, {"op": "sort", "by": "REGION"}]},
        {"name": "list", "op": "lookup", "input": "regions", "first_row_only": False, "depends_on": "regions"},
        {"name": "each", "op": "foreach", "items": "@activity('list').output.value", "depends_on": "list", "batch_count": 3, "steps": [
            {"id": "totals", "source": {"kind": "table", "table": "RAW_ORDERS"},
             "operations": [{"op": "group_by", "group_by": ["REGION"], "aggregations": {"TOTAL": {"col": "AMOUNT", "agg": "sum"}}}]},
            {"name": "w", "op": "write", "from": "totals", "depends_on": "totals", "table": "OUT_@{item().REGION}",
             "mode": "overwrite", "asset_key": "region_totals"},
            {"name": "add", "op": "append_variable", "variable": "done", "value": "@item().REGION", "depends_on": "w"}]}])
    result = run(c)
    assert sorted(metadata(result, "p")["variables"]["done"]) == ["APAC", "EU", "US"]
    assert metadata(result, "region_totals")["writes"] == 3
    assert orders.table("OUT_EU").count() == 3                  # one row per region, written in Snowflake (here: locally)


def test_row_count_branch_and_kind_none_sink_returns_data(mod, orders):
    c = _c(mod, parameters={"limit": 2}, variables={"route": ""}, sinks=[{"from": "top", "kind": "none"}], steps=[
        {"id": "top", "source": {"kind": "table", "table": "RAW_ORDERS"},
         "operations": [{"op": "sort", "by": "AMOUNT", "descending": True}, {"op": "limit", "n": "@pipeline().parameters.limit"}]},
        {"name": "branch", "op": "if", "depends_on": "top", "condition": "@equals(activity('top').output.rowCount, 2)",
         "if_true": [{"name": "t", "op": "set_variable", "variable": "route", "value": "two"}]}])
    result = run(c)
    assert result.output_for_node("p", "result")["ORDER_ID"].tolist() == [4, 1]
    assert metadata(result)["variables"] == {"route": "two"}
    result = run(c, run_config={"ops": {"p": {"config": {"limit": 3}}}})
    assert len(result.output_for_node("p", "result")) == 3 and metadata(result)["variables"] == {"route": ""}


def test_sql_fields_get_sql_literals(mod, orders, monkeypatch):
    """Local testing cannot run SQL text, so check what reaches the op: '@{...}' in a predicate is a quoted literal."""
    seen = []

    def fake_apply(session, df, op, step_outputs):
        seen.append(op)
        return df

    monkeypatch.setattr(mod, "_apply_op", fake_apply)
    c = _c(mod, parameters={"region": "x' OR '1'='1"}, steps=[
        {"id": "o", "source": {"kind": "table", "table": "RAW_ORDERS"},
         "operations": [{"op": "filter", "predicate": "REGION = @{pipeline().parameters.region}"},
                        {"op": "limit", "n": "@pipeline().parameters.region"}]}])
    run(c)
    assert seen[0]["predicate"] == "REGION = 'x'' OR ''1''=''1'"
    assert seen[1]["n"] == "x' OR '1'='1"                       # a non-SQL field gets the plain value


def test_partition_key_chevrons_still_work(mod, orders):
    c = _c(mod, partition_type="static", partition_values="EU,US", variables={"t": ""}, steps=[
        {"id": "o", "source": {"kind": "table", "table": "RAW_ORDERS"}},
        {"name": "w", "op": "write", "from": "o", "depends_on": "o", "table": "SNAP_<<partition_key>>", "mode": "overwrite"},
        {"name": "s", "op": "set_variable", "variable": "t", "value": "@pipeline().partitionKey", "depends_on": "w"}])
    assets = c.build_defs(None).assets
    result = dg.materialize(assets, partition_key="US", resources={"io_manager": dg.InMemoryIOManager()})
    assert metadata(result)["variables"] == {"t": "US"}
    assert orders.table("SNAP_US").count() == 6


def test_failed_step_marks_the_run_failed_with_its_log(mod, orders):
    c = _c(mod, steps=[
        {"id": "o", "source": {"kind": "table", "table": "NO_SUCH_TABLE"}},
        {"name": "after", "op": "wait", "seconds": 0, "depends_on": "o"}])
    md = failure_metadata(run(c, raise_on_error=False))
    assert md["steps_failed"] == 1 and md["steps_skipped"] == 1


def test_legacy_shape_is_unchanged(mod):
    c = mod.SnowparkPipelineComponent(asset_name="p", connection={"local_testing": True},
                                      steps=[{"id": "o", "source": {"kind": "table", "table": "T"}}], sinks=[{"from": "o", "kind": "none"}])
    assert not c._engine_mode()

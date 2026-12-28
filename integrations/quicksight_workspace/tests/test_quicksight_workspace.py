"""QuickSightWorkspaceComponent against botocore's Stubber, which checks every request and answer against AWS's own API model.
No AWS account is called."""
import datetime

import dagster as dg
import pytest

from .conftest import load_component_module

boto3 = pytest.importorskip("boto3")
from botocore.stub import ANY, Stubber  # noqa: E402

mod = load_component_module()
ACCOUNT = "123456789012"
ARN = f"arn:aws:quicksight:us-east-1:{ACCOUNT}:"


@pytest.fixture
def aws(monkeypatch):
    client = boto3.client("quicksight", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="y")
    monkeypatch.setattr(mod, "_quicksight", lambda component: (client, ACCOUNT))
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    with Stubber(client) as stub:
        yield stub


def physical(kind, **body):
    return {"PhysicalTableMap": {"p": {kind: {"DataSourceArn": ARN + "datasource/wh", **body}}}}


COLUMNS = [{"Name": "id", "Type": "STRING"}]


def add_account(stub):
    stub.add_response("list_data_sources", {"DataSources": [{"Arn": ARN + "datasource/wh", "DataSourceId": "wh", "Name": "Warehouse", "Type": "REDSHIFT"}]}, {"AwsAccountId": ACCOUNT})
    summaries = [{"Arn": ARN + f"dataset/{i}", "DataSetId": i, "Name": n, "ImportMode": m} for i, n, m in (("d1", "Orders", "SPICE"), ("d2", "Live", "DIRECT_QUERY"), ("d3", "Orders wide", "SPICE"), ("d4", "Targets.csv", "SPICE"))]
    stub.add_response("list_data_sets", {"DataSetSummaries": summaries[:2], "NextToken": "more"}, {"AwsAccountId": ACCOUNT})
    stub.add_response("describe_data_set", {"DataSet": physical("RelationalTable", Schema="MARTS", Name="ORDERS", InputColumns=COLUMNS)}, {"AwsAccountId": ACCOUNT, "DataSetId": "d1"})
    stub.add_response("describe_data_set", {"DataSet": physical("CustomSql", Name="q", SqlQuery="select * from marts.stock")}, {"AwsAccountId": ACCOUNT, "DataSetId": "d2"})
    stub.add_response("list_data_sets", {"DataSetSummaries": summaries[2:]}, {"AwsAccountId": ACCOUNT, "NextToken": "more"})
    stub.add_response("describe_data_set", {"DataSet": {"LogicalTableMap": {"l": {"Alias": "o", "Source": {"DataSetArn": ARN + "dataset/d1"}}}}}, {"AwsAccountId": ACCOUNT, "DataSetId": "d3"})
    stub.add_client_error("describe_data_set", "InvalidParameterValueException", "The data set type is not supported through API yet", expected_params={"AwsAccountId": ACCOUNT, "DataSetId": "d4"})
    stub.add_response("list_dashboards", {"DashboardSummaryList": [{"DashboardId": "b1", "Name": "Sales"}, {"DashboardId": "b2", "Name": "Stock"}]}, {"AwsAccountId": ACCOUNT})
    for i, sets in (("b1", ["d3"]), ("b2", ["d2"])):
        stub.add_response("describe_dashboard", {"Dashboard": {"DashboardId": i, "Version": {"DataSetArns": [ARN + f"dataset/{s}" for s in sets]}}}, {"AwsAccountId": ACCOUNT, "DashboardId": i})


def make(**more):
    return mod.QuickSightWorkspaceComponent(**{"region": "us-east-1", **more})


def specs(defs):
    return {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}


def deps(spec):
    return {d.asset_key.to_user_string() for d in spec.deps}


def key(name):
    return dg.AssetKey(["quicksight", "dataset", name])


def refresh(status, **more):
    return {"Ingestion": {"Arn": "a", "IngestionStatus": status, "CreatedTime": datetime.datetime(2026, 10, 1), **more}}


def add_start(stub, i, kind="FULL_REFRESH"):
    stub.add_response("create_ingestion", {"IngestionId": "x", "IngestionStatus": "INITIALIZED"}, {"AwsAccountId": ACCOUNT, "DataSetId": i, "IngestionId": ANY, "IngestionType": kind})


def add_look(stub, i, *args, **kwargs):
    stub.add_response("describe_ingestion", refresh(*args, **kwargs), {"AwsAccountId": ACCOUNT, "DataSetId": i, "IngestionId": ANY})


def test_lineage(aws, defs_of):
    add_account(aws)
    defs, _ = defs_of(make())
    got = specs(defs)
    assert deps(got["quicksight/dataset/orders"]) == {"marts/orders"}
    assert deps(got["quicksight/dataset/live"]) == {"marts/stock"}
    assert deps(got["quicksight/dataset/orders_wide"]) == {"quicksight/dataset/orders"}
    assert deps(got["quicksight/dashboard/sales"]) == {"quicksight/dataset/orders_wide"}
    runnable = {k.path[-1] for a in defs.assets if isinstance(a, dg.AssetsDefinition) for k in a.keys}
    assert runnable == {"orders", "orders_wide"}  # not the direct query, not the uploaded file


def test_a_chosen_dashboard_brings_what_its_datasets_are_made_from(aws, defs_of):
    add_account(aws)
    got = specs(defs_of(make(include_dashboards=["Sales"]))[0])
    assert {k for k in got if k.startswith("quicksight/")} == {"quicksight/dataset/orders", "quicksight/dataset/orders_wide", "quicksight/dashboard/sales"}


def test_refreshes_wait_for_each_other_and_report_dropped_rows(aws, defs_of):
    add_account(aws)
    defs, _ = defs_of(make(incremental_datasets=["orders"], poll_interval_seconds=0))
    add_start(aws, "d1", "INCREMENTAL_REFRESH")  # d3 is made from d1, so it has to wait
    add_look(aws, "d1", "RUNNING")
    add_look(aws, "d1", "COMPLETED", RowInfo={"RowsIngested": 90, "RowsDropped": 10, "TotalRowsInDataset": 90}, IngestionTimeInSeconds=5)
    add_start(aws, "d3")
    add_look(aws, "d3", "COMPLETED", RowInfo={"RowsIngested": 90, "RowsDropped": 0, "TotalRowsInDataset": 90})
    result = defs.resolve_implicit_global_asset_job_def().execute_in_process()
    aws.assert_no_pending_responses()
    done = {m.asset_key.path[-1]: m.metadata for m in (e.materialization for e in result.get_asset_materialization_events())}
    assert done["orders"]["dagster/row_count"].value == 90 and done["orders"]["quicksight/rows_dropped"].value == 10
    assert {e.asset_key.path[-1]: e.passed for e in result.get_asset_check_evaluations()} == {"orders": False, "orders_wide": True}


def test_a_failed_refresh_fails_the_run_and_stops_what_depends_on_it(aws, defs_of):
    add_account(aws)
    defs, _ = defs_of(make(poll_interval_seconds=0))
    add_start(aws, "d1")
    add_look(aws, "d1", "FAILED", ErrorInfo={"Type": "SQL_TABLE_NOT_FOUND", "Message": "no such table"})
    result = defs.resolve_implicit_global_asset_job_def().execute_in_process(raise_on_error=False)
    aws.assert_no_pending_responses()
    failure = result.get_step_failure_events()[0].event_specific_data.user_failure_data
    assert "SQL_TABLE_NOT_FOUND no such table" in failure.metadata["Orders"].value
    assert "made from failed" in failure.metadata["Orders wide"].value


def test_a_refresh_that_takes_too_long_is_cancelled(aws, defs_of):
    add_account(aws)
    defs, _ = defs_of(make(refresh_timeout_minutes=-1))
    add_start(aws, "d1")
    add_look(aws, "d1", "RUNNING")
    aws.add_response("cancel_ingestion", {"Status": 200}, {"AwsAccountId": ACCOUNT, "DataSetId": "d1", "IngestionId": ANY})
    result = defs.resolve_implicit_global_asset_job_def().execute_in_process(raise_on_error=False, asset_selection=[key("orders")])
    aws.assert_no_pending_responses()
    assert not result.success


def test_sensor_reports_refreshes_dagster_did_not_start(aws, defs_of):
    add_account(aws)
    defs, _ = defs_of(make(include_datasets=["Orders"], refresh_sensor=True))
    sensor = defs.resolve_sensor_def("quicksight_refreshes")

    def ingestion(i, day, status="COMPLETED", **more):
        return {"Arn": "a", "IngestionId": i, "IngestionStatus": status, "CreatedTime": datetime.datetime(2026, 10, day, tzinfo=datetime.timezone.utc), "RequestSource": "SCHEDULED", **more}

    listed = {"AwsAccountId": ACCOUNT, "DataSetId": "d1", "MaxResults": 100}
    aws.add_response("list_ingestions", {"Ingestions": [ingestion("b", 2), ingestion("a", 1)]}, listed)
    first = sensor.evaluate_tick(dg.build_sensor_context())
    assert [e.metadata["quicksight/refresh_id"].value for e in first.asset_events] == ["b"]
    aws.add_response("list_ingestions", {"Ingestions": [ingestion("f", 6, "RUNNING"), ingestion("e", 5, "FAILED", ErrorInfo={"Type": "IAM_ROLE_NOT_AVAILABLE"}), ingestion("dagster-1", 4), ingestion("c", 3), ingestion("b", 2)]}, listed)
    second = sensor.evaluate_tick(dg.build_sensor_context(cursor=first.cursor))
    assert [(type(e).__name__, e.metadata["quicksight/refresh_id"].value) for e in second.asset_events] == [("AssetMaterialization", "c"), ("AssetObservation", "e")]


def test_a_missing_key_loads_without_assets(monkeypatch, defs_of):
    monkeypatch.delenv("NO_SUCH_KEY", raising=False)
    defs, state = defs_of(make(aws_access_key_id_env_var="NO_SUCH_KEY", aws_secret_access_key_env_var="NO_SUCH_KEY"))
    assert state == {} and not specs(defs)


def test_demo_mode_runs(defs_of):
    defs, _ = defs_of(make(demo_mode=True, poll_interval_seconds=0, refresh_sensor=True))
    assert defs.resolve_implicit_global_asset_job_def().execute_in_process().success

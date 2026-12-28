"""GoodDataWorkspaceComponent against made-up answers in the shapes of GoodData's published API client and its test recordings.
No GoodData is called."""
import json

import dagster as dg
import pytest
import requests

from .conftest import load_component_module

mod = load_component_module()


def ref(kind, i):
    return {"identifier": {"id": i, "type": kind}}


LDM = {"ldm": {"datasets": [
    {"id": "orders", "title": "Orders", "type": "NORMAL", "dataSourceTableId": {"dataSourceId": "wh", "id": "orders", "type": "dataSource", "path": ["MARTS", "ORDERS"]},
     "facts": [{"id": "orders.price", "title": "Price"}], "attributes": [{"id": "order_id", "title": "Order", "labels": [{"id": "order_id.label", "title": "Order"}]}]},
    {"id": "customers", "title": "Customers", "type": "NORMAL", "sql": {"dataSourceId": "crm", "statement": "select * from raw.customers"}, "facts": [],
     "attributes": [{"id": "region", "title": "Region", "labels": [{"id": "region.name", "title": "Region"}]}]},
    {"id": "unused", "title": "Unused", "type": "NORMAL", "dataSourceTableId": {"dataSourceId": "wh", "id": "unused", "type": "dataSource"}, "facts": [], "attributes": []},
    {"id": "helper", "title": "Helper", "type": "AUXILIARY"},
], "dateInstances": []}}
ANALYTICS = {"analytics": {
    "metrics": [
        {"id": "revenue", "title": "Revenue", "content": {"format": "$#,##0", "maql": "SELECT SUM({fact/orders.price})"}},
        {"id": "top_revenue", "title": "Top revenue", "content": {"maql": "SELECT {metric/revenue} WHERE TOP(10)"}},
    ],
    "visualizationObjects": [
        {"id": "trend", "title": "Revenue trend", "content": {"buckets": [{"items": [{"measure": {"definition": {"measureDefinition": {"item": ref("metric", "top_revenue")}}}}]}]}},
        {"id": "regions", "title": "Regions", "content": {"buckets": [{"items": [{"attribute": {"displayForm": ref("label", "region.name")}}]}]}},
    ],
    "analyticalDashboards": [
        {"id": "sales", "title": "Sales", "content": {"layout": {"sections": [{"items": [{"widget": {"insight": ref("visualizationObject", "trend"), "drills": [{"target": ref("visualizationObject", "regions")}]}}]}]}}},
        {"id": "geo", "title": "Geo", "content": {"filterContextRef": ref("filterContext", "f"), "layout": {"sections": [{"items": [{"widget": {"insight": ref("visualizationObject", "regions")}}]}]}}},
    ],
    "filterContexts": [{"id": "f", "title": "f", "content": {"filters": [{"attributeFilter": {"displayForm": ref("label", "order_id.label")}}]}}],
}}


class FakeGoodData:
    def __init__(self):
        self.calls, self.waits, self.workspace_status = [], 1, 204

    def request(self, session, method, url, **kwargs):
        assert session.headers["Authorization"] == "Bearer t0ken"
        path = url.split("/api/v1/")[1]
        self.calls.append((method, path, kwargs.get("json")))
        status, answer = self.answer(method, path)
        response = requests.Response()
        response.status_code, response._content = status, answer if isinstance(answer, bytes) else json.dumps(answer).encode()
        return response

    def answer(self, method, path):
        if path == "layout/workspaces/w/logicalModel":
            return 200, LDM
        if path == "layout/workspaces/w/analyticsModel":
            return 200, ANALYTICS
        if path == "layout/workspaces/w/automations":
            return 200, [{"id": "a1", "title": "Monday email"}]
        if path == "actions/workspaces/w/uploadNotification":
            return self.workspace_status, b""
        if method == "POST" and path.endswith(("/uploadNotification", "/trigger")):
            return 204, b""
        if method == "POST" and "/export/" in path:
            return 201, {"exportResult": "e1"}
        if path.endswith("/e1"):
            self.waits -= 1
            return (202, b"") if self.waits >= 0 else (200, b"file!")
        raise AssertionError((method, path))


@pytest.fixture
def gooddata(monkeypatch):
    fake = FakeGoodData()
    monkeypatch.setattr(requests.Session, "request", lambda self, method, url, **kw: fake.request(self, method, url, **kw))
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    monkeypatch.setenv("GD_TOKEN", "t0ken")
    return fake


def make(**more):
    return mod.GoodDataWorkspaceComponent(**{"base_url": "https://acme.gooddata.example", "workspace_id": "w", "api_token_env_var": "GD_TOKEN", **more})


def specs(defs):
    return {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}


def deps(spec):
    return {d.asset_key.to_user_string() for d in spec.deps}


def test_lineage_goes_through_metrics_labels_and_filters(gooddata, defs_of):
    got = specs(defs_of(make())[0])
    assert deps(got["gooddata/dataset/orders"]) == {"marts/orders"}
    assert deps(got["gooddata/dataset/customers"]) == {"raw/customers"}
    assert deps(got["gooddata/dataset/unused"]) == {"unused"}
    assert deps(got["gooddata/dashboard/sales"]) == {"gooddata/dataset/orders"}  # a drill's target isn't on the dashboard
    assert deps(got["gooddata/dashboard/geo"]) == {"gooddata/dataset/orders", "gooddata/dataset/customers"}
    assert "gooddata/dataset/helper" not in got


def test_charts_between_datasets_and_dashboards(gooddata, defs_of):
    got = specs(defs_of(make(include_charts=True, include_dashboards=["Geo"]))[0])
    assert deps(got["gooddata/dashboard/geo"]) == {"gooddata/chart/regions", "gooddata/dataset/orders"}  # orders only through the filter
    assert "gooddata/chart/revenue_trend" not in got and "gooddata/dataset/unused" not in got


def test_running_datasets_tells_each_data_source_once_then_starts_automations(gooddata, defs_of):
    defs, _ = defs_of(make(automations=["Monday email"]))
    gooddata.calls.clear()
    assert defs.resolve_implicit_global_asset_job_def().execute_in_process().success
    assert gooddata.calls == [
        ("POST", "actions/dataSources/crm/uploadNotification", None), ("POST", "actions/dataSources/wh/uploadNotification", None), ("POST", "actions/workspaces/w/automations/a1/trigger", None),
    ]


def test_one_workspace_only(gooddata, defs_of):
    defs, _ = defs_of(make(clear_scope="workspace"))
    gooddata.calls.clear()
    job = defs.resolve_implicit_global_asset_job_def()
    assert job.execute_in_process(asset_selection=[dg.AssetKey(["gooddata", "dataset", "orders"])]).success
    assert gooddata.calls == [("POST", "actions/workspaces/w/uploadNotification", {"dataSourceIds": ["wh"]})]
    gooddata.workspace_status = 404
    with pytest.raises(dg.Failure, match="clear_scope"):
        job.execute_in_process()


def test_exports_wait_for_the_file(gooddata, defs_of, tmp_path):
    defs, _ = defs_of(make(exports=[{"dashboard": "Sales"}, {"chart": "trend", "format": "xlsx"}], export_folder=str(tmp_path / "out"), export_file_name="{name}"))
    got = specs(defs)
    assert deps(got["gooddata/export/sales_pdf"]) == {"gooddata/dataset/orders"}
    gooddata.calls.clear()
    result = defs.resolve_implicit_global_asset_job_def().execute_in_process(asset_selection=[dg.AssetKey(["gooddata", "export", "sales_pdf"]), dg.AssetKey(["gooddata", "export", "revenue_trend_xlsx"])])
    assert result.success
    assert {p.name: p.read_bytes() for p in (tmp_path / "out").iterdir()} == {"sales.pdf": b"file!", "revenue_trend.xlsx": b"file!"}
    asked = [(p, b) for m, p, b in gooddata.calls if m == "POST"]
    assert ("actions/workspaces/w/export/visual", {"fileName": "sales", "dashboardId": "sales"}) in asked
    assert ("actions/workspaces/w/export/tabular", {"fileName": "revenue_trend", "visualizationObject": "trend", "format": "XLSX"}) in asked


@pytest.mark.parametrize("export", [{"dashboard": "Sales", "format": "CSV"}, {"chart": "trend", "dashboard": "Sales"}, {"board": "Sales"}, {"chart": "nope"}])
def test_exports_that_cannot_work_are_refused_at_load(gooddata, defs_of, export):
    with pytest.raises(ValueError):
        defs_of(make(exports=[export]))


def test_a_missing_token_loads_without_assets(monkeypatch, defs_of):
    monkeypatch.delenv("GD_TOKEN", raising=False)
    defs, state = defs_of(make())
    assert state == {} and not specs(defs)


def test_demo_mode_runs(defs_of, tmp_path):
    defs, _ = defs_of(make(demo_mode=True, include_charts=True, automations=["Monday email"], exports=[{"dashboard": "Sales overview"}], export_folder=str(tmp_path)))
    assert defs.resolve_implicit_global_asset_job_def().execute_in_process().success

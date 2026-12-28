"""SupersetWorkspaceComponent against made-up answers in the shapes of Superset's published OpenAPI file. No Superset is called."""
import json

import dagster as dg
import pytest
import requests

from .conftest import load_component_module

mod = load_component_module()

DATASETS = [
    {"id": 1, "table_name": "ORDERS", "schema": "MARTS", "catalog": "PROD", "database": {"id": 1, "database_name": "wh"}, "sql": None, "kind": "physical", "changed_on_utc": "2026-10-01T00:00:00", "explore_url": "/explore/?ds=1"},
    {"id": 2, "table_name": "by region", "schema": None, "catalog": None, "database": {"id": 1, "database_name": "wh"}, "kind": "virtual", "changed_on_utc": "2026-10-01T00:00:00",
     "sql": "WITH o AS (SELECT * FROM marts.orders WHERE d > '{{ from_dttm }}') SELECT * FROM o JOIN marts.customers c ON c.id = o.c {% if x %} {% endif %}"},
    {"id": 3, "table_name": "unused", "schema": "tmp", "catalog": None, "database": {"id": 1, "database_name": "wh"}, "sql": "", "changed_on_utc": "2026-10-01T00:00:00"},
]
CHARTS = [
    {"id": 11, "slice_name": "Orders", "datasource_id": 1, "datasource_type": "table", "dashboards": [{"id": 21, "dashboard_title": "Sales"}, {"id": 22, "dashboard_title": "Ops"}], "changed_on_utc": "a"},
    {"id": 12, "slice_name": "Regions", "datasource_id": 2, "datasource_type": "table", "dashboards": [{"id": 21, "dashboard_title": "Sales"}], "changed_on_utc": "a"},
    {"id": 13, "slice_name": "Loose", "datasource_id": 3, "datasource_type": "table", "dashboards": [], "changed_on_utc": "a"},
]
DASHBOARDS = [
    {"id": 21, "dashboard_title": "Sales", "url": "/superset/dashboard/21/", "published": True, "changed_on_utc": "a"},
    {"id": 22, "dashboard_title": "Ops", "url": "/superset/dashboard/22/", "published": True, "changed_on_utc": "a"},
]


class FakeSuperset:
    def __init__(self):
        self.calls, self.broken, self.changed = [], set(), {}

    def request(self, session, method, url, **kwargs):
        path = url.split("/api/v1/")[-1]
        self.calls.append((method, url, kwargs.get("json"), dict(session.headers)))
        answer = self.answer(method, path, url, kwargs)
        response = requests.Response()
        response.status_code, response._content = 200, json.dumps(answer).encode()
        return response

    def answer(self, method, path, url, kwargs):
        if url == "https://api.app.preset.io/v1/auth/":
            return {"payload": {"access_token": "preset-jwt"}}
        if path == "security/login":
            return {"access_token": "jwt"}
        if path == "security/csrf_token/":
            return {"result": "csrf"}
        for name, rows in (("dataset/", DATASETS), ("chart/", CHARTS), ("dashboard/", DASHBOARDS)):
            if path == name:
                rows = [{**r, "changed_on_utc": self.changed.get((name, r["id"]), r["changed_on_utc"])} for r in rows]
                page = int(kwargs["params"]["q"].split("page:")[1].split(",")[0])
                return {"count": len(rows), "result": rows[page * 2:page * 2 + 2]}  # two a page, so paging is used
        if path == "chart/warm_up_cache":
            i = kwargs["json"]["chart_id"]
            return {"result": [{"chart_id": i, "viz_status": None if i in self.broken else "success", "viz_error": "column | gone" if i in self.broken else None}]}
        if path.startswith("dataset/") and path.endswith("/refresh"):
            return {"message": "OK"}
        if path == "chart/12/data/":
            return {"result": [{"data": [{"region": "north", "n": 3}], "colnames": ["region", "n"], "error": None, "rowcount": 1}]}
        raise AssertionError((method, url))


@pytest.fixture
def superset(monkeypatch):
    fake = FakeSuperset()
    monkeypatch.setattr(requests.Session, "request", lambda self, method, url, **kw: fake.request(self, method, url, **kw))
    monkeypatch.setenv("S_USER", "u")
    monkeypatch.setenv("S_PASS", "p")
    return fake


def make(**more):
    return mod.SupersetWorkspaceComponent(**{"base_url": "https://bi.example/", "username_env_var": "S_USER", "password_env_var": "S_PASS", **more})


def specs(defs):
    return {s.key.to_user_string(): s for s in defs.resolve_all_asset_specs()}


def deps(spec):
    return {d.asset_key.to_user_string() for d in spec.deps}


def test_lineage_from_table_to_dashboard(superset, defs_of):
    got = specs(defs_of(make())[0])
    assert deps(got["superset/dataset/orders"]) == {"marts/orders"}
    assert deps(got["superset/dataset/by_region"]) == {"marts/orders", "marts/customers"}  # not the CTE
    assert deps(got["superset/dashboard/sales"]) == {"superset/dataset/orders", "superset/dataset/by_region"}
    assert "superset/dataset/unused" in got


def test_only_what_the_chosen_dashboards_use(superset, defs_of):
    got = specs(defs_of(make(include_dashboards=["op*"], include_charts=True))[0])
    assert {k for k in got if k.startswith("superset/")} == {"superset/dataset/orders", "superset/chart/orders", "superset/dashboard/ops"}
    assert deps(got["superset/dashboard/ops"]) == {"superset/chart/orders"}


def test_table_keys_and_single_asset_changes(superset, defs_of):
    got = specs(defs_of(make(table_keys={"marts.orders": "dbt/fct_orders"}, table_key_template="{database}/{schema}/{table}",
                             assets_by_name={"ORDERS": {"key": "bi/orders", "owners": ["team:data"], "deps": ["other"]}}))[0])
    assert deps(got["bi/orders"]) == {"dbt/fct_orders", "other"}
    assert got["bi/orders"].owners == ["team:data"]
    assert "bi/orders" in deps(got["superset/dashboard/sales"])
    with pytest.raises(ValueError, match="kind_"):
        defs_of(make(assets_by_name={"ORDERS": {"kind_": 1}}))


def test_running_a_dataset_syncs_columns_and_loads_each_chart_per_dashboard(superset, defs_of):
    defs, _ = defs_of(make())
    superset.calls.clear()
    superset.broken = {12}
    result = defs.resolve_implicit_global_asset_job_def().execute_in_process(asset_selection=[dg.AssetKey(["superset", "dataset", "orders"]), dg.AssetKey(["superset", "dataset", "by_region"])])
    assert result.success
    puts = [(u.split("/api/v1/")[1], b) for m, u, b, h in superset.calls if m == "PUT"]
    assert puts == [
        ("dataset/1/refresh", None), ("chart/warm_up_cache", {"chart_id": 11, "dashboard_id": 21}), ("chart/warm_up_cache", {"chart_id": 11, "dashboard_id": 22}),
        ("dataset/2/refresh", None), ("chart/warm_up_cache", {"chart_id": 12, "dashboard_id": 21}),
    ]
    assert all(h["X-CSRFToken"] == "csrf" and h["Referer"] == "https://bi.example" and h["Authorization"] == "Bearer jwt" for m, u, b, h in superset.calls if m == "PUT")
    checks = {e.asset_key.path[-1]: e for e in result.get_asset_check_evaluations()}
    assert checks["orders"].passed and not checks["by_region"].passed
    assert "column / gone" in checks["by_region"].metadata["charts"].value


def test_chart_data_is_a_table(superset, defs_of):
    pytest.importorskip("pandas")
    defs, _ = defs_of(make(chart_data=["Regions"]))
    key = dg.AssetKey(["superset", "chart_data", "regions"])
    result = defs.resolve_implicit_global_asset_job_def().execute_in_process(asset_selection=[key])
    assert result.output_for_node("superset__chart_data__regions").to_dict("records") == [{"region": "north", "n": 3}]
    assert deps(specs(defs)["superset/chart_data/regions"]) == {"superset/dataset/by_region"}
    with pytest.raises(ValueError, match="No chart has the id or name 'Nope'"):
        defs_of(make(chart_data=["Nope"]))


def test_preset_sign_in(superset, defs_of, monkeypatch):
    monkeypatch.setenv("P_NAME", "name")
    monkeypatch.setenv("P_SECRET", "secret")
    defs_of(mod.SupersetWorkspaceComponent(base_url="https://x.us1a.app.preset.io", preset_token_env_var="P_NAME", preset_secret_env_var="P_SECRET"))
    assert superset.calls[0][:3] == ("POST", "https://api.app.preset.io/v1/auth/", {"name": "name", "secret": "secret"})
    assert superset.calls[1][3]["Authorization"] == "Bearer preset-jwt"


def test_change_sensor(superset, defs_of):
    defs, _ = defs_of(make(change_sensor=True))
    sensor = defs.resolve_sensor_def("superset_changes")
    first = sensor.evaluate_tick(dg.build_sensor_context())
    assert not first.asset_events
    superset.changed[("dashboard/", 21)] = "b"
    second = sensor.evaluate_tick(dg.build_sensor_context(cursor=first.cursor))
    assert [e.asset_key.to_user_string() for e in second.asset_events] == ["superset/dashboard/sales"]


def test_a_missing_login_loads_without_assets(monkeypatch, defs_of):
    monkeypatch.delenv("S_USER", raising=False)
    defs, state = defs_of(make())
    assert state == {} and not specs(defs)


def test_a_refusal_is_reported(superset, monkeypatch, defs_of):
    def refuse(self, method, url, **kw):
        r = requests.Response()
        r.status_code, r._content = 401, b'{"message": "Not authorized"}'
        return r
    monkeypatch.setattr(requests.Session, "request", refuse)
    with pytest.raises(RuntimeError, match="401.*Not authorized"):
        defs_of(make())


def test_demo_mode_runs(defs_of):
    defs, _ = defs_of(make(demo_mode=True, include_charts=True, change_sensor=True))
    assert defs.resolve_implicit_global_asset_job_def().execute_in_process().success

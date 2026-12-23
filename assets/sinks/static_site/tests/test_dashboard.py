"""site_type dashboard: config validation, the data the page gets (only what tiles can use, typed), and the page itself."""
import json
from pathlib import Path
import re

import pandas as pd
import pytest


def _runs():
    return pd.DataFrame({
        "run_id": ["a", "b", "c", "d"],
        "job": ["etl", "etl", "ml", None],
        "status": ["SUCCESS", "FAILURE", "SUCCESS", "FAILURE"],
        "started_at": pd.to_datetime(["2026-12-01 10:00", "2026-12-02 11:30", "2026-12-02 12:00", None], utc=True),
        "credits": [1.5, 2.0, None, 4.0],
        "ok": [True, False, True, False],
        "notes": ["x" * 500, "", "", ""],
    })


def _dash(mod, tmp_path, **dashboard):
    dashboard.setdefault("tiles", [{"title": "Runs per day", "kind": "bar", "x": "started_at", "group": "status"}])
    return mod.StaticSiteComponent(asset_name="ops", site_type="dashboard", upstream_asset_key="runs", output_dir=str(tmp_path / "site"),
                                   dashboard=dashboard)


def _page(tmp_path):
    html = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    grab = lambda i: json.loads(re.search(rf'id="{i}">(.*?)</script>', html, re.S).group(1))  # noqa: E731
    return html, grab("dashcfg"), grab("dashdata")


def test_page_gets_typed_rows_for_the_tiles(mod, tmp_path):
    _dash(mod, tmp_path, time_column="started_at", default_range="30d", filters=[{"column": "job"}],
          tiles=[{"title": "Runs", "kind": "number", "trend": True},
                 {"title": "Credits by job", "kind": "pie", "x": "job", "value": "credits"},
                 {"title": "Failures", "kind": "table", "where": {"status": "FAILURE"}, "columns": ["run_id", "job"]}]).write(_runs())
    html, cfg, data = _page(tmp_path)
    assert "dashcfg" in html and "function rowsFor" in html and "dgrid" in html
    assert cfg["time_column"] == "started_at" and cfg["default_range"] == "30d" and "max_rows" not in cfg
    assert cfg["tiles"][2]["where"] == {"status": "FAILURE"}
    types = data["types"]
    assert types["started_at"] == "time" and types["credits"] == "number" and types["job"] == "text" and types["ok"] == "text"
    assert "notes" not in data["columns"]  # long free text isn't sent
    rows = [dict(zip(data["columns"], r)) for r in data["rows"]]
    assert rows[0]["started_at"] == "2026-12-01T10:00:00Z" and rows[3]["started_at"] is None
    assert rows[2]["credits"] is None and rows[3]["job"] is None and rows[1]["ok"] == "false"


def test_iso_strings_count_as_time(mod, tmp_path):
    df = pd.DataFrame({"day": ["2026-12-01", "2026-12-02"], "n": [3, 4]})
    _dash(mod, tmp_path, time_column="day", tiles=[{"title": "n", "kind": "line", "x": "day", "value": "n"}]).write(df)
    assert _page(tmp_path)[2]["types"] == {"day": "time", "n": "number"}


def test_clear_errors(mod, tmp_path):
    with pytest.raises(ValueError, match="not in the upstream rows"):
        _dash(mod, tmp_path, tiles=[{"title": "x", "kind": "bar", "x": "nope"}]).write(_runs())
    with pytest.raises(ValueError, match="max_rows"):
        _dash(mod, tmp_path, max_rows=2).write(_runs())
    with pytest.raises(ValueError, match="isn't a date/time column"):
        _dash(mod, tmp_path, time_column="job").write(_runs())
    with pytest.raises(ValueError, match="default_range"):
        _dash(mod, tmp_path, default_range="last month")
    with pytest.raises(ValueError, match="lat and lon"):
        _dash(mod, tmp_path, tiles=[{"title": "m", "kind": "map"}])
    with pytest.raises(ValueError, match="upstream_asset_key"):
        mod.StaticSiteComponent(asset_name="ops", site_type="dashboard", output_dir=str(tmp_path), dashboard={"tiles": [{"title": "t"}]})


def test_materializes_in_dagster(mod, tmp_path):
    import dagster as dg

    @dg.asset(name="runs")
    def runs():
        return _runs()

    comp = _dash(mod, tmp_path)
    defs = comp.build_defs(None)
    res = dg.materialize([runs, *defs.assets], resources={})
    assert res.success and (tmp_path / "site" / "index.html").exists()


def test_component_schema_resolves_like_dg(mod):
    """`dg check defs` builds the component's YAML model through the components resolver, which rejects some pydantic
    field options (e.g. Field(ge=..)) that plain construction accepts. Building it here catches that before a deploy."""
    mod.StaticSiteComponent.model()


ALL_KINDS = {
    "line": {"x": "started_at"}, "bar": {"x": "job", "horizontal": True, "value2": "credits"}, "area": {"x": "started_at", "facet": "job"},
    "pie": {"x": "job", "donut": True}, "scatter": {"x": "credits", "y": "credits"}, "bubble": {"x": "credits", "y": "credits", "size": "credits"},
    "heatmap": {"x": "started_at", "bucket": "hour_of_day", "y": "started_at", "y_bucket": "weekday"}, "number": {}, "table": {},
    "pivot": {"rows": ["job"], "cols": ["status"]}, "map": {"region": "job", "geojson": "us_states"}, "sankey": {"path": ["job", "status"]},
    "graph": {"source": "job", "target": "status"}, "chord": {"source": "job", "target": "status"}, "tree": {"path": ["job"]},
    "treemap": {"path": ["job", "status"]}, "sunburst": {"path": ["job"]}, "rose": {"x": "job"}, "polar": {"x": "job"},
    "radar": {"columns": ["credits"]}, "gauge": {"value": "credits", "bands": [1, 2]}, "bullet": {"x": "job", "goal": 3},
    "spiral": {"x": "started_at"}, "windrose": {"x": "credits"}, "venn": {"sets": ["ok", "ok"]}, "gantt": {"x": "started_at", "end": "started_at", "y": "job"},
    "fan": {"x": "started_at", "value": "credits"}, "histogram": {"value": "credits"}, "density": {"value": "credits"}, "box": {"value": "credits"},
    "violin": {"value": "credits", "x": "job"}, "candlestick": {"value": "credits"}, "stream": {"x": "started_at", "group": "job"},
    "waterfall": {"x": "job"}, "funnel": {"x": "status"}, "waffle": {"x": "job"}, "marimekko": {"x": "job", "group": "status"},
    "parallel": {"columns": ["credits", "job"]}, "arc": {"source": "job", "target": "status"}, "org": {"item": "run_id", "parent": "job"},
    "text": {"text": "## Notes"}, "markdown": {"text": "*hi*"},
}


def test_every_kind_builds_and_the_page_draws_it(mod, tmp_path):
    tiles = [dict(title=k, kind=k, tab="A" if n % 2 else "B", **kw) for n, (k, kw) in enumerate(ALL_KINDS.items())]
    _dash(mod, tmp_path, tiles=tiles).write(_runs())
    html, cfg, _ = _page(tmp_path)
    assert {t["kind"] for t in cfg["tiles"]} == set(mod.DashboardTile.model_fields["kind"].annotation.__args__)
    for k in ALL_KINDS:  # the page has a renderer for every kind it accepts
        assert f'k === "{k}"' in html or f"{k}: 1" in html, k
    assert "function drawTabs" in html and 'p.set("tab"' in html


@pytest.mark.parametrize("tile, msg", [
    ({"kind": "scatter", "x": "credits"}, "needs y"),
    ({"kind": "sankey", "path": ["job"]}, "path"),
    ({"kind": "treemap"}, "path"),
    ({"kind": "pivot"}, "rows and/or cols"),
    ({"kind": "venn", "sets": ["ok"]}, "2-3 sets"),
    ({"kind": "gantt", "x": "started_at"}, "end, y"),
    ({"kind": "candlestick"}, "open, high, low and close"),
    ({"kind": "parallel", "columns": ["credits"]}, "two or more columns"),
    ({"kind": "map", "map_style": "flows", "lat": "credits", "lon": "credits"}, "lat2"),
    ({"kind": "map", "region": "job", "geojson": "http://x"}, "https"),
    ({"kind": "fan", "x": "started_at", "value": "credits", "lower": "credits"}, "both lower and upper"),
])
def test_new_kinds_explain_what_they_need(mod, tmp_path, tile, msg):
    with pytest.raises(ValueError, match=msg):
        _dash(mod, tmp_path, tiles=[{"title": "t", **tile}])


def test_columns_named_by_new_fields_are_sent(mod, tmp_path):
    df = _runs().assign(dest="x", parent="y", lo=1.0, hi=2.0)
    _dash(mod, tmp_path, tiles=[{"title": "o", "kind": "org", "item": "dest", "parent": "parent"},
                                {"title": "f", "kind": "fan", "x": "started_at", "value": "credits", "lower": "lo", "upper": "hi"}]).write(df)
    assert {"dest", "parent", "lo", "hi"} <= set(_page(tmp_path)[2]["columns"])
    with pytest.raises(ValueError, match="not in the upstream rows"):
        _dash(mod, tmp_path, tiles=[{"title": "s", "kind": "sankey", "path": ["job", "nope"]}]).write(_runs())


def _live(mod, tmp_path, live, **kw):
    return mod.StaticSiteComponent(asset_name="ops", site_type="dashboard", output_dir=str(tmp_path / "site"),
                                   dashboard={"time_column": "started_at", "filters": [{"column": "job"}], "live": live,
                                              "tiles": [{"title": "Runs", "kind": "bar", "x": "started_at", "group": "status"}]}, **kw)


def test_live_dashboard_writes_the_function_and_embeds_no_rows(mod, tmp_path):
    out = _live(mod, tmp_path, {"table": "analytics.runs", "db_url_env_var": "RUNS_DB_URL", "refresh_seconds": 60, "columns": ["team"]}).write(None)
    assert {"api/_dashsql.js", "api/dash.js", "netlify/functions/dash.mjs", "package.json"} <= set(out["files"])
    html, cfg, data = _page(tmp_path)
    assert data == {"columns": [], "types": {}, "rows": []}
    assert cfg["live"] == {"endpoint": "api/dash", "refresh_seconds": 60, "max_rows": 50000}
    assert "analytics.runs" not in html and "RUNS_DB_URL" not in html  # what to query and where stays on the server
    core = (tmp_path / "site" / "api" / "_dashsql.js").read_text(encoding="utf-8")
    conf = json.loads(re.search(r"const CONFIG = (\{.*?\n\});", core, re.S).group(1))
    assert conf["table"] == "analytics.runs" and conf["connection"] == {"url_env_var": "RUNS_DB_URL"} and conf["time_column"] == "started_at"
    assert set(conf["columns"]) == {"started_at", "status", "job", "team"}
    assert "BEGIN READ ONLY" in core and "statement_timeout" in core and "__CONFIG__" not in core
    assert json.loads((tmp_path / "site" / "package.json").read_text(encoding="utf-8"))["dependencies"]["pg"]
    assert 'path: "/api/dash"' in (tmp_path / "site" / "netlify" / "functions" / "dash.mjs").read_text(encoding="utf-8")


def test_live_dashboard_checks_columns_against_upstream_rows_when_given(mod, tmp_path):
    comp = _live(mod, tmp_path, {"table": "runs"}, upstream_asset_key="runs")
    comp.write(_runs())
    assert _page(tmp_path)[2]["rows"] == []  # the sample is only for checking, never embedded
    with pytest.raises(ValueError, match="not in the upstream rows"):
        _live(mod, tmp_path, {"table": "runs", "columns": ["nope"]}, upstream_asset_key="runs").write(_runs())


@pytest.mark.parametrize("live, msg", [
    ({}, "exactly one of table or query"),
    ({"table": "runs", "query": "select 1"}, "exactly one of table or query"),
    ({"table": "runs; drop table x"}, "plain name"),
    ({"query": "select * from runs; delete from runs"}, "single SELECT"),
    ({"query": "delete from runs"}, "single SELECT"),
    ({"table": "runs", "db_url_env_var": "postgres://u:p@host/db"}, "env var NAME"),
    ({"table": "runs", "refresh_seconds": 3}, "at least 10"),
])
def test_live_config_is_checked(mod, tmp_path, live, msg):
    with pytest.raises(ValueError, match=msg):
        _live(mod, tmp_path, live)


def test_dashboard_needs_rows_or_live(mod, tmp_path):
    with pytest.raises(ValueError, match="upstream_asset_key .* or dashboard.live"):
        mod.StaticSiteComponent(asset_name="ops", site_type="dashboard", output_dir=str(tmp_path),
                                dashboard={"tiles": [{"title": "n", "kind": "number"}]})


def test_live_page_fetches_and_reloads_by_date_range(mod, tmp_path):
    _live(mod, tmp_path, {"query": "select * from runs where env = 'prod'"}).write(None)
    html = _page(tmp_path)[0]
    assert "function liveFetch" in html and "setData(d)" in html and "refresh_seconds" in html


WAREHOUSES = {
    "snowflake": {"snowflake": {"account": "myorg-myaccount", "user": "dash_reader", "warehouse": "DASH_WH", "role": "DASH_RO",
                                "database": "ANALYTICS", "schema_name": "PUBLIC"}},
    "bigquery": {"bigquery": {"project": "my-proj", "location": "US", "max_bytes_billed": 2000000000}},
    "databricks": {"databricks": {"host": "dbc-1234.cloud.databricks.com", "warehouse_id": "wh123", "catalog": "main", "schema_name": "ops"}},
    "databricks_m2m": {"databricks": {"host": "dbc-1234.cloud.databricks.com", "warehouse_id": "wh123",
                                      "client_id_env_var": "DBX_CLIENT_ID", "client_secret_env_var": "DBX_CLIENT_SECRET"}},
    "clickhouse": {"clickhouse": {"url": "https://ch.example.com:8443", "user": "dash"}},
}


def _warehouse_site(mod, root, name, conn):
    dialect = name.split("_")[0]
    return mod.StaticSiteComponent(
        asset_name="d", site_type="dashboard", output_dir=str(root / name),
        dashboard={"time_column": "started_at", "live": {"dialect": dialect, "table": "my-proj.ops.runs" if dialect == "bigquery" else "ops.runs",
                                                         "max_rows": 5000, **conn},
                   "tiles": [{"title": "Runs", "kind": "bar", "x": "started_at", "group": "job"},
                             {"title": "T", "kind": "table", "columns": ["started_at", "job", "status", "credits"]}]}).write(None)


@pytest.mark.parametrize("name", list(WAREHOUSES))
def test_each_warehouse_gets_only_its_adapter_and_no_secrets(mod, tmp_path, name):
    out = _warehouse_site(mod, tmp_path, name, WAREHOUSES[name])
    core = (tmp_path / name / "api" / "_dashsql.js").read_text(encoding="utf-8")
    dialect = name.split("_")[0]
    assert f"Warehouse: {dialect}." in core and "__ADAPTER__" not in core and "__JWT__" not in core
    others = {"snowflake": "/api/v2/statements", "bigquery": "bigquery/v2/projects", "databricks": "/api/2.0/sql/statements",
              "clickhouse": "X-ClickHouse-User", "postgres": 'require("pg")'}
    assert [d for d, marker in others.items() if marker in core] == [dialect]
    assert ("package.json" in out["files"]) is False  # only postgres needs a dependency
    conf = json.loads(re.search(r"const CONFIG = (\{.*?\n\});", core, re.S).group(1))
    assert not any(k.endswith(("key", "token", "password", "secret")) for k in conf["connection"])  # env var names only
    html = (tmp_path / name / "index.html").read_text(encoding="utf-8")
    assert "ops.runs" not in html and "dbc-1234" not in html and "myorg" not in html


@pytest.mark.skipif(not __import__("shutil").which("node"), reason="needs node")
def test_warehouse_adapters_speak_each_documented_protocol(mod, tmp_path):
    """The generated functions against mocks of the Snowflake SQL API, BigQuery jobs.query and Databricks Statement Execution:
    signed JWTs, async polling, partitions / pages / chunks, OAuth M2M, value decoding."""
    import subprocess
    for name, conn in WAREHOUSES.items():
        if name != "clickhouse":
            _warehouse_site(mod, tmp_path, name, conn)
    script = Path(__file__).with_name("live_warehouse_mocks.js")
    r = subprocess.run(["node", str(script), str(tmp_path)], capture_output=True, text=True, timeout=120, encoding="utf-8", errors="replace")
    assert "ALL MOCK CHECKS PASSED" in r.stdout, r.stdout + r.stderr


@pytest.mark.parametrize("live, msg", [
    ({"dialect": "snowflake", "table": "runs"}, "needs a dashboard.live.snowflake block"),
    ({"dialect": "snowflake", "table": "runs", "snowflake": {"account": "a", "user": "u", "private_key_env_var": "-----BEGIN PRIVATE KEY-----"}}, "env var NAME"),
    ({"dialect": "clickhouse", "table": "runs", "clickhouse": {"url": "http://ch.example.com:8123"}}, "https"),
    ({"dialect": "databricks", "table": "runs", "databricks": {"host": "h", "warehouse_id": "w", "client_id_env_var": "CID"}}, "both client_id_env_var"),
])
def test_warehouse_config_is_checked(mod, tmp_path, live, msg):
    with pytest.raises(ValueError, match=msg):
        _live(mod, tmp_path, live)


def test_preview_assets_match_the_component(mod):
    """dashboard.js and dashboard_defaults.json beside the template are what the DCC agent's browser preview loads.
    Regenerate: for n, t in mod.dashboard_preview_assets().items(): (static_site dir / n).write_text(t, encoding='utf-8', newline='\\n')"""
    here = Path(__file__).resolve().parents[1]
    for name, text in mod.dashboard_preview_assets().items():
        assert (here / name).read_text(encoding="utf-8") == text, f"{name} is stale; regenerate it from dashboard_preview_assets()"


def test_table_links(mod, tmp_path):
    rows = pd.DataFrame({"started_at": pd.to_datetime(["2026-01-02T10:00:00Z", "2026-01-03T10:00:00Z"]), "jobName": ["etl", "ml"],
                         "runId": ["a1", "b2"], "status": ["FAILURE", "FAILURE"]})
    tiles = [{"title": "Failures", "kind": "table", "columns": ["started_at", "jobName", "status"],
              "links": {"jobName": "https://acme.dagster.cloud/prod/runs/{runId}"}},
             {"title": "By job", "kind": "table", "x": "jobName", "links": {"jobName": "https://acme.dagster.cloud/prod/jobs/{jobName}"}}]
    comp = mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="runs", output_dir=str(tmp_path / "s"),
                                   dashboard={"time_column": "started_at", "tiles": tiles})
    assert "runId" in comp._dashboard_columns()  # a column used only by a link template still reaches the page
    comp.write(rows)
    html = (tmp_path / "s" / "index.html").read_text(encoding="utf-8")
    assert '"runId"' in html and "dlink" in html
    with pytest.raises(ValueError, match="http"):
        mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="runs", output_dir=str(tmp_path / "x"),
                                dashboard={"tiles": [{"title": "T", "kind": "table", "links": {"a": "javascript:alert(1)//{a}"}}]})
    with pytest.raises(ValueError, match="only use"):
        mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="runs", output_dir=str(tmp_path / "y"),
                                dashboard={"tiles": [{"title": "T", "kind": "table", "x": "jobName", "links": {"jobName": "https://h/{runId}"}}]})


def test_table_sort_by_accepts_a_one_item_list(mod, tmp_path):
    """sort_by is one column; `sort_by: [started_at]` (the shape the component-level sort_by list suggests) means that column,
    both in `dg check defs`' JSON-schema pass and at load. A longer list is still an error."""
    from jsonschema import Draft202012Validator
    tile = {"title": "Failing", "kind": "table", "columns": ["run_id", "started_at"], "sort_by": ["started_at"]}
    attrs = {"asset_name": "ops", "site_type": "dashboard", "upstream_asset_key": "runs", "output_dir": str(tmp_path / "site"),
             "dashboard": {"tiles": [tile]}}
    assert list(Draft202012Validator(mod.StaticSiteComponent.get_model_cls().model_json_schema()).iter_errors(attrs)) == []
    _dash(mod, tmp_path, tiles=[tile]).write(_runs())
    _, cfg, _ = _page(tmp_path)
    assert cfg["tiles"][0]["sort_by"] == "started_at"
    wb = mod.WorkbookConfig(sort_by=["started_at"])
    assert wb.sort_by == "started_at"
    with pytest.raises(Exception, match="one column"):
        _dash(mod, tmp_path, tiles=[{**tile, "sort_by": ["started_at", "run_id"]}])

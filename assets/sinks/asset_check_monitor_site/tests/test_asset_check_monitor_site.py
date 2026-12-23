"""asset_check_monitor_site: the files it writes, what stays server-side, and its Vercel functions under node against a mocked
Dagster+ GraphQL API (assetNodes with assetChecksOrError, aliased assetCheckExecutions, launchRun; shapes from Dagster 1.13)."""
import json
import shutil
import subprocess

import dagster as dg
import pytest

NOW = 1_800_000_000.0
NODE = shutil.which("node")
needs_node = pytest.mark.skipif(not NODE, reason="node not installed")


def _site(mod, tmp_path, **kw):
    attrs = dict(asset_name="dq_site", output_dir=str(tmp_path / "site"), graphql_url="https://acme.dagster.cloud/prod/graphql",
                 token_env_var="DAGSTER_CHAT_API_TOKEN")
    attrs.update(kw)
    return mod.AssetCheckMonitorSiteComponent(**attrs)


def test_writes_page_and_functions_and_keeps_the_token_on_the_host(mod, tmp_path, monkeypatch):
    monkeypatch.setenv("DAGSTER_CHAT_API_TOKEN", "secret-token")
    out = _site(mod, tmp_path).write()
    assert sorted(out["files"]) == sorted(["index.html", "api/_config.json", "api/_dagster.js", "api/state.js", "api/check.js", "api/run.js",
                                           "package.json", "vercel.json"])
    site = tmp_path / "site"
    assert "secret-token" not in "".join((site / f).read_text(encoding="utf-8") for f in out["files"])
    page = (site / "index.html").read_text(encoding="utf-8")
    assert "DAGSTER_CHAT_API_TOKEN" not in page and "graphql" not in page
    cfg = json.loads((site / "api" / "_config.json").read_text(encoding="utf-8"))
    assert cfg["token_env_var"] == "DAGSTER_CHAT_API_TOKEN" and cfg["ui_url"] == "https://acme.dagster.cloud/prod"
    assert out["snapshot"] and "api/run.js" in out["snapshot"]


@pytest.mark.parametrize("bad", [dict(token_env_var="user:abc-123"), dict(graphql_url="acme/graphql"), dict(history=0)])
def test_rejects_malformed_settings(mod, tmp_path, bad):
    with pytest.raises(Exception):
        _site(mod, tmp_path, **bad)


def test_asset_writes_the_site(mod, tmp_path):
    res = dg.materialize(list(_site(mod, tmp_path).build_defs(None).assets))
    assert res.success and "index.html" in res.output_for_node("dq_site")["files"]


MOCK_JS = r"""
const CALLS = [];
global.fetch = async (url, opts) => {
  const body = JSON.parse(opts.body);
  CALLS.push({ url, headers: opts.headers, body });
  const reply = (data) => ({ ok: true, status: 200, text: async () => JSON.stringify({ data }) });
  const q = body.query;
  if (q.includes("CheckNodes")) return reply({ assetNodes: FX.nodes });
  if (q.includes("CheckHistory")) {
    const data = {};
    for (const m of q.matchAll(/(c\d+): assetCheckExecutions\(assetKey: \{ path: (\[[^\]]*\]) \}, checkName: ("[^"]*")/g))
      data[m[1]] = FX.hist[JSON.parse(m[2]).join("/") + ":" + JSON.parse(m[3])] || [];
    return reply(data);
  }
  if (q.includes("CheckLaunch")) return reply({ launchRun: { __typename: "LaunchRunSuccess", run: { runId: "abcd1234-0000", status: "QUEUED" } } });
  return { ok: false, status: 400, text: async () => JSON.stringify({ errors: [{ message: "unexpected query" }] }) };
};
const out = (o) => console.log(JSON.stringify(o));
const res = () => { const r = { headers: {}, setHeader(k, v) { r.headers[k] = v; }, status(c) { r.code = c; return r; }, json(b) { r.body = b; return r; } }; return r; };
"""


def _node(site, script):
    test = site / "api" / "_test.js"
    test.write_text(MOCK_JS + "\nconst FX = " + json.dumps(_fixtures()) + ";\n" + script, encoding="utf-8")
    r = subprocess.run([NODE, str(test)], capture_output=True, text=True, timeout=60, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout.strip().splitlines()[-1])


def _fixtures():
    def node(key, checks, group="raw"):
        return {"assetKey": {"path": key.split("/")}, "groupName": group, "kinds": ["duckdb"], "tags": [], "jobNames": ["__ASSET_JOB"],
                "isMaterializable": True, "repository": {"name": "__repository__", "location": {"name": "bot"}},
                "assetChecksOrError": {"__typename": "AssetChecks", "checks": checks}}

    def check(name, blocking=False, alone=True, desc=None):
        return {"name": name, "description": desc, "blocking": blocking, "jobNames": ["__ASSET_JOB"],
                "canExecuteIndividually": "CAN_EXECUTE_INDIVIDUALLY" if alone else "REQUIRES_MATERIALIZATION"}

    def ex(i, status, ts, severity="ERROR", success=True, meta=None):
        entries = [{"label": k, "__typename": "FloatMetadataEntry" if isinstance(v, float) else "IntMetadataEntry",
                    **({"floatValue": v} if isinstance(v, float) else {"intValue": v})} for k, v in (meta or {}).items()]
        evaluation = None if status in ("IN_PROGRESS", "EXECUTION_FAILED") else {
            "severity": severity, "success": success, "timestamp": ts, "description": None, "targetMaterialization": None, "metadataEntries": entries}
        return {"id": str(i), "runId": f"run-{i}", "status": status, "timestamp": ts, "stepKey": "s", "evaluation": evaluation}

    nodes = [
        node("raw/orders", [check("orders_row_count", blocking=True), check("orders_null_check"), check("custom_freshness", alone=False)]),
        node("raw/users", [check("users_uniqueness"), check("users_crashes")]),
        node("marts/revenue", [check("revenue_range_check")], group="marts"),
    ]
    hist = {
        "raw/orders:orders_row_count": [ex(1, "FAILED", NOW - 60, success=False, meta={"current_value": 90, "threshold": 100, "expected_min": 100}),
                                        ex(2, "SUCCEEDED", NOW - 86400, meta={"current_value": 140, "threshold": 100}),
                                        ex(3, "SUCCEEDED", NOW - 86400 * 30, meta={"current_value": 150, "threshold": 100})],
        "raw/orders:orders_null_check": [ex(4, "FAILED", NOW - 120, severity="WARN", success=False, meta={"null_percentage": 7.5, "max_null_percentage": 5.0})],
        "raw/orders:custom_freshness": [],
        "raw/users:users_uniqueness": [ex(5, "IN_PROGRESS", NOW - 10), ex(6, "SUCCEEDED", NOW - 3600, meta={"duplicate_count": 0})],
        "raw/users:users_crashes": [ex(7, "EXECUTION_FAILED", NOW - 30)],
    }
    return {"nodes": nodes, "hist": hist}


@needs_node
def test_state_classifies_every_outcome(mod, tmp_path):
    _site(mod, tmp_path, selection={"groups": ["raw"]}).write()
    got = _node(tmp_path / "site", f"""process.env.DAGSTER_CHAT_API_TOKEN = "tok";
      require("./_dagster.js").loadState({NOW}).then((s) => out({{ s, calls: CALLS }}));""")
    s = got["s"]
    by = {c["id"]: c for c in s["checks"]}
    assert set(by) == {"raw/orders:orders_row_count", "raw/orders:orders_null_check", "raw/orders:custom_freshness",
                       "raw/users:users_uniqueness", "raw/users:users_crashes"}  # the marts check is outside the selection
    rc = by["raw/orders:orders_row_count"]
    assert (rc["status"], rc["severity"], rc["blocking"], rc["type"], rc["value"]) == ("failing", "ERROR", True, "row_count", 90)
    assert rc["thresholds"] == {"threshold": 100, "expected_min": 100} and abs(rc["pass_rate"] - 2 / 3) < 1e-9
    nc = by["raw/orders:orders_null_check"]
    assert (nc["status"], nc["severity"], nc["value"], nc["type"]) == ("warning", "WARN", 7.5, "null_check")
    assert nc["thresholds"] == {"max_null_percentage": 5.0}
    assert by["raw/orders:custom_freshness"]["status"] == "never" and by["raw/orders:custom_freshness"]["individually"] is False
    assert by["raw/users:users_uniqueness"]["status"] == "running" and by["raw/users:users_crashes"]["status"] == "errored"
    assert by["raw/users:users_crashes"]["type"] == "custom"
    sm = s["summary"]
    assert (sm["checks"], sm["assets"], sm["passing"], sm["failing"], sm["warning"], sm["errored"], sm["running"], sm["never"]) == (5, 2, 0, 1, 1, 1, 1, 1)
    assert sm["blocking"] == 1 and sm["blocking_failures"] == 1
    # inside the 7-day lookback: row_count fail + pass, null warn, uniqueness pass -> 2 of 4
    assert sm["evaluations"] == 4 and sm["pass_rate"] == 0.5
    assert [f["check"] for f in s["recent_failures"]] == ["raw/orders:orders_row_count", "raw/orders:orders_null_check"]
    assert all(c["url"] == "https://acme.dagster.cloud/prod/graphql" and c["headers"]["Dagster-Cloud-Api-Token"] == "tok" for c in got["calls"])


@needs_node
def test_name_patterns_and_exclusions(mod, tmp_path):
    _site(mod, tmp_path, selection={"name_patterns": ["_check$", "row_count"], "exclude_checks": ["marts/revenue:revenue_range_check"]}).write()
    got = _node(tmp_path / "site", """require("./_dagster.js").selectedChecks().then((xs) => out(xs.map((x) => x.check.name)));""")
    assert got == ["orders_row_count", "orders_null_check"]


@needs_node
def test_check_detail_includes_metadata(mod, tmp_path):
    _site(mod, tmp_path).write()
    got = _node(tmp_path / "site", """const r = res();
      require("./check.js")({ method: "GET", query: { asset: "raw/orders", name: "orders_row_count" } }, r).then(() => out(r));""")
    assert got["code"] == 200
    assert got["body"]["check"]["blocking"] is True and len(got["body"]["evaluations"]) == 3
    assert {m["label"] for m in got["body"]["evaluations"][0]["metadata"]} == {"current_value", "threshold", "expected_min"}


@needs_node
def test_run_now_executes_only_monitored_checks_and_needs_same_origin(mod, tmp_path):
    _site(mod, tmp_path, selection={"groups": ["raw"]}).write()
    got = _node(tmp_path / "site", """
      const run = require("./run.js");
      const hdr = { origin: "https://dq.vercel.app", host: "dq.vercel.app" };
      const launches = () => CALLS.filter((c) => c.body.query.includes("CheckLaunch"));
      (async () => {
        const alone = res(); await run({ method: "POST", headers: hdr, body: { asset_key: "raw/orders", check_name: "orders_row_count" } }, alone);
        const withAsset = res(); await run({ method: "POST", headers: hdr, body: { asset_key: "raw/orders", check_name: "custom_freshness" } }, withAsset);
        const outside = res(); await run({ method: "POST", headers: hdr, body: { asset_key: "marts/revenue", check_name: "revenue_range_check" } }, outside);
        const cross = res(); await run({ method: "POST", headers: { origin: "https://evil.example", host: "dq.vercel.app" }, body: { asset_key: "raw/orders", check_name: "orders_row_count" } }, cross);
        out({ alone, withAsset, outside, cross, sels: launches().map((c) => c.body.variables.p.selector) });
      })();""")
    assert got["alone"]["code"] == 200 and got["alone"]["body"]["run_url"] == "https://acme.dagster.cloud/prod/runs/abcd1234-0000"
    assert got["alone"]["body"]["with_asset"] is False and got["withAsset"]["body"]["with_asset"] is True
    assert got["sels"][0] == {"repositoryLocationName": "bot", "repositoryName": "__repository__", "jobName": "__ASSET_JOB", "assetSelection": [],
                              "assetCheckSelection": [{"assetKey": {"path": ["raw", "orders"]}, "name": "orders_row_count"}]}
    assert got["sels"][1]["assetSelection"] == [{"path": ["raw", "orders"]}]
    assert got["outside"]["code"] == 403 and got["cross"]["code"] == 403 and len(got["sels"]) == 2


@needs_node
def test_functions_and_page_script_parse(mod, tmp_path):
    out = _site(mod, tmp_path).write()
    for f in out["files"]:
        if f.endswith(".js"):
            r = subprocess.run([NODE, "--check", str(tmp_path / "site" / f)], capture_output=True, text=True, encoding="utf-8", errors="replace")
            assert r.returncode == 0, (f, r.stderr)
    script = (tmp_path / "site" / "index.html").read_text(encoding="utf-8").split("<script>", 1)[1].split("</script>", 1)[0]
    (tmp_path / "page.js").write_text(script, encoding="utf-8")
    r = subprocess.run([NODE, "--check", str(tmp_path / "page.js")], capture_output=True, text=True, encoding="utf-8", errors="replace")
    assert r.returncode == 0, r.stderr


# ---- New check ----------------------------------------------------------------------------------------------------------
NEW_CHECK = {"repo": "acme/data", "defs_path": "src/acme/defs", "registry_url": "https://reg.example",
             "vendor": {"components_path": "src/acme/components", "module": "acme.components"}}

NC_MOCK_JS = r"""
const CALLS = [];
const FILES = { "src/acme/components/__init__.py": "from .other import Other\n__all__ = [\"Other\"]\n" };
const json = (status, data) => ({ ok: status < 300, status, text: async () => JSON.stringify(data), json: async () => data });
global.fetch = async (url, opts) => {
  opts = opts || {};
  const body = opts.body ? JSON.parse(opts.body) : null;
  CALLS.push({ url, method: opts.method || "GET", headers: opts.headers || {}, body });
  if (url === "https://reg.example/manifest.json") return json(200, { components: [
    { id: "enhanced_data_quality_checks", component_type: "dagster_community_components.EnhancedDataQualityChecks", path: "asset_checks/enhanced_data_quality_checks" },
    { id: "cron_schedule", component_type: "dagster_community_components.CronScheduleComponent", path: "schedules/cron_schedule" },
    { id: "postgres_resource", component_type: "dagster_community_components.PostgresResourceComponent", path: "resources/postgres_resource", dependencies: { pip: ["psycopg2-binary"] } },
    { id: "snowflake_resource", component_type: "dagster_community_components.SnowflakeResourceComponent", path: "resources/snowflake_resource", dependencies: { pip: ["dagster-snowflake"] } }] });
  if (url.startsWith("https://reg.example/")) return { ok: true, status: 200, text: async () => "# " + url.split("/").pop() + "\n" };
  if (url.startsWith("https://api.github.com")) {
    const p = url.replace("https://api.github.com/repos/acme/data", "");
    if (p.startsWith("/git/ref/heads/")) return json(200, { object: { sha: "base123" } });
    if (p === "/git/refs") return json(201, {});
    if (p === "/pulls" && global.PR_FORBIDDEN) return json(403, { message: "Resource not accessible by personal access token" });
    if (p === "/pulls") return json(201, { html_url: "https://github.com/acme/data/pull/9", number: 9 });
    if (p.startsWith("/contents/")) {
      const path = decodeURIComponent(p.slice(10).split("?")[0]);
      if ((opts.method || "GET") === "GET") return FILES[path] ? json(200, { sha: "s1", content: Buffer.from(FILES[path]).toString("base64") }) : json(404, { message: "Not Found" });
      FILES[path] = Buffer.from(body.content, "base64").toString("utf8");
      return json(201, {});
    }
  }
  const q = body && body.query;
  const reply = (data) => json(200, { data });
  if (q && q.includes("NewCheckAssets")) return reply({ assetNodes: [
    { assetKey: { path: ["raw", "orders"] }, groupName: "raw", kinds: ["duckdb"], isMaterializable: true, isPartitioned: false,
      repository: { name: "__repository__", location: { name: "bot" } }, assetChecksOrError: { checks: [{ name: "orders_row_count" }] } },
    { assetKey: { path: ["events"] }, groupName: "raw", kinds: ["python"], isMaterializable: true, isPartitioned: true,
      repository: { name: "__repository__", location: { name: "bot" } }, assetChecksOrError: { checks: [] } },
    { assetKey: { path: ["ext"] }, groupName: null, kinds: [], isMaterializable: false, isPartitioned: false, repository: null, assetChecksOrError: {} }] });
  if (q && q.includes("NewCheckResources")) return reply({ repositoriesOrError: { nodes: [{ name: "__repository__", location: { name: "bot" },
    allTopLevelResourceDetails: [{ name: "duckdb", resourceType: "dagster_duckdb.DuckDBResource" }, { name: "io_manager", resourceType: "x.IOManager" }] }] } });
  if (q && q.includes("NewCheckColumns")) return reply({ assetNodes: [{ assetKey: { path: ["raw", "orders"] }, metadataEntries: [],
    assetMaterializations: [{ metadataEntries: [{ label: "dagster/column_schema", schema: { columns: [{ name: "id", type: "int" }, { name: "email", type: "str" }] } }] }] }] });
  return json(400, { errors: [{ message: "unexpected " + url }] });
};
const out = (o) => console.log(JSON.stringify(o));
const res = () => { const r = { headers: {}, setHeader(k, v) { r.headers[k] = v; }, status(c) { r.code = c; return r; }, json(b) { r.body = b; return r; } }; return r; };
const HDR = { origin: "https://dq.vercel.app", host: "dq.vercel.app" };
"""


def _nc_node(site, script, env=None):
    import os
    test = site / "api" / "_nctest.js"
    test.write_text(NC_MOCK_JS + script, encoding="utf-8")
    r = subprocess.run([NODE, str(test)], capture_output=True, text=True, timeout=60, env={**os.environ, **(env or {})}, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout.strip().splitlines()[-1])


def test_new_check_is_off_unless_configured_and_keeps_the_github_token_on_the_host(mod, tmp_path, monkeypatch):
    monkeypatch.setenv("GITHUB_TOKEN", "ghp-secret")
    assert "api/new_check.js" not in _site(mod, tmp_path).write()["files"]
    out = _site(mod, tmp_path, output_dir=str(tmp_path / "s2"), new_check=NEW_CHECK).write()
    assert "api/new_check.js" in out["files"]
    text = "".join((tmp_path / "s2" / f).read_text(encoding="utf-8") for f in out["files"])
    assert "ghp-secret" not in text
    page = (tmp_path / "s2" / "index.html").read_text(encoding="utf-8")
    assert "GITHUB_TOKEN" not in page and "reg.example" not in page and "acme/data" in page
    with pytest.raises(Exception):
        _site(mod, tmp_path, new_check={**NEW_CHECK, "github_token_env_var": "ghp_abc-123"})


@needs_node
def test_new_check_lists_assets_resources_and_columns(mod, tmp_path):
    _site(mod, tmp_path, new_check=NEW_CHECK).write()
    got = _nc_node(tmp_path / "site", """
      const h = require("./new_check.js");
      (async () => { const a = res(); await h({ method: "GET", headers: HDR, query: {} }, a);
                     const c = res(); await h({ method: "GET", headers: HDR, query: { asset: "raw/orders" } }, c); out({ a: a.body, c: c.body }); })();""")
    assets = {a["key"]: a for a in got["a"]["assets"]}
    assert sorted(assets) == ["events", "raw/orders"]  # not the external asset
    assert assets["raw/orders"]["table_like"] is True and assets["events"]["table_like"] is False and assets["events"]["partitioned"]
    assert got["a"]["resources"] == {"bot/__repository__": [{"name": "duckdb", "type": "DuckDBResource"}]}
    assert {k["id"] for k in got["a"]["kinds"]} >= {"row_count", "not_null", "unique", "range", "accepted_values", "pattern", "custom_sql"}
    assert got["c"]["columns"] == [{"name": "id", "type": "int"}, {"name": "email", "type": "str"}]


@needs_node
def test_new_check_validates_and_previews_yaml(mod, tmp_path):
    import yaml
    _site(mod, tmp_path, new_check=NEW_CHECK).write()
    got = _nc_node(tmp_path / "site", """
      const N = require("./new_check.js");
      (async () => out({
        good: await N.handle({ asset_key: "raw/orders", kind: "unique", name: "orders_id_unique", severity: "ERROR", blocking: true, preview: true,
                               params: { column: "id", max_duplicates: "0" }, schedule: { cron: "0 7 * * *", timezone: "America/New_York" } }),
        table: await N.handle({ asset_key: "raw/orders", kind: "not_null", preview: true, params: { columns: "id, email" },
                                source: { type: "database", table_name: "main.orders", database_resource_key: "duckdb" } }),
        warnBlock: await N.handle({ asset_key: "raw/orders", kind: "row_count", severity: "WARN", blocking: true, preview: true, params: { min_rows: 5 } }),
        dup: await N.handle({ asset_key: "raw/orders", kind: "row_count", name: "orders_row_count", preview: true, params: { min_rows: 1 } }),
        missing: await N.handle({ asset_key: "raw/orders", kind: "range", preview: true, params: { column: "amount" } }),
        badAsset: await N.handle({ asset_key: "ext", kind: "row_count", preview: true, params: { min_rows: 1 } }),
        partSched: await N.handle({ asset_key: "events", kind: "row_count", preview: true, params: { min_rows: 1 }, schedule: { cron: "0 7 * * *" } }),
        badSql: await N.handle({ asset_key: "raw/orders", kind: "custom_sql", preview: true, params: { sql_query: "select 1" }, source: { table_name: "x;drop", database_resource_key: "duckdb" } }),
        badWho: await N.handle({ asset_key: "raw/orders", kind: "row_count", preview: true, params: { min_rows: 1 }, requested_by: { github: "not a user!" } }),
        github: CALLS.filter((c) => c.url.includes("api.github.com")).length }))();""")
    code, body = got["good"]
    assert code == 200, body
    docs = list(yaml.safe_load_all(body["yaml"]))
    assert docs[0]["type"] == "acme.components.EnhancedDataQualityChecks"
    assert docs[0]["attributes"]["assets"]["raw/orders"] == {"data_source_type": "dataframe", "uniqueness_check": [
        {"name": "orders_id_unique", "columns": [{"column": "id", "max_duplicates": 0}], "severity": "ERROR", "blocking": True}]}
    assert docs[1]["type"] == "acme.components.CronScheduleComponent"
    assert docs[1]["attributes"] == {"schedule_name": "orders_id_unique_schedule", "asset_check_keys": ["raw/orders:orders_id_unique"],
                                     "cron_expression": "0 7 * * *", "execution_timezone": "America/New_York", "default_status": "RUNNING"}
    assert body["path"] == "src/acme/defs/orders_id_unique/defs.yaml"
    t = yaml.safe_load(got["table"][1]["yaml"])["attributes"]["assets"]["raw/orders"]
    assert t["data_source_type"] == "database" and t["table_name"] == "main.orders" and t["database_resource_key"] == "duckdb"
    assert t["null_check"][0]["columns"] == ["id", "email"] and t["null_check"][0]["name"] == "orders_not_null"
    wb = yaml.safe_load(got["warnBlock"][1]["yaml"])["attributes"]["assets"]["raw/orders"]["row_count_check"][0]
    assert wb["severity"] == "WARN" and wb["blocking"] is False  # a warning never blocks
    assert wb["name"] == "orders_row_count_2"  # the generated name skips the existing orders_row_count
    assert got["dup"][0] == 400 and "already has a check" in got["dup"][1]["error"]
    assert got["missing"][0] == 400 and "minimum" in got["missing"][1]["error"]
    assert got["badAsset"][0] == 400 and got["partSched"][0] == 400 and "partitioned" in got["partSched"][1]["error"]
    assert got["badSql"][0] == 400 and "Table" in got["badSql"][1]["error"]
    assert got["badWho"][0] == 400 and "GitHub username" in got["badWho"][1]["error"]
    assert got["github"] == 0


@needs_node
def test_new_check_opens_a_pr_vendoring_the_components_and_needs_same_origin(mod, tmp_path):
    _site(mod, tmp_path, new_check=NEW_CHECK).write()
    got = _nc_node(tmp_path / "site", """
      const h = require("./new_check.js");
      const body = { asset_key: "raw/orders", kind: "pattern", name: "orders_email_format", params: { column: "email", preset: "email" }, schedule: { cron: "0 * * * *" },
                     requested_by: { github: "@octo-cat", note: "finance asked" } };
      (async () => {
        const cross = res(); await h({ method: "POST", headers: { origin: "https://evil.example", host: "dq.vercel.app" }, body }, cross);
        const r = res(); await h({ method: "POST", headers: HDR, body }, r);
        out({ cross, r, files: Object.keys(FILES), pr: CALLS.find((c) => c.url.endsWith("/pulls")).body, init: FILES["src/acme/components/__init__.py"],
              auth: [...new Set(CALLS.filter((c) => c.url.includes("api.github.com")).map((c) => c.headers.Authorization))] });
      })();""", env={"GITHUB_TOKEN": "ghp-test"})
    assert got["cross"]["code"] == 403
    assert got["r"]["code"] == 200, got["r"]
    assert got["r"]["body"]["pr_url"] == "https://github.com/acme/data/pull/9"
    assert "src/acme/defs/orders_email_format/defs.yaml" in got["files"]
    assert "src/acme/components/enhanced_data_quality_checks/component.py" in got["files"]
    assert "src/acme/components/cron_schedule/component.py" in got["files"]
    assert "from .enhanced_data_quality_checks import EnhancedDataQualityChecks" in got["init"]
    assert "from .cron_schedule import CronScheduleComponent" in got["init"] and '"EnhancedDataQualityChecks"' in got["init"]
    assert got["auth"] == ["Bearer ghp-test"]
    assert "**Requested by**: @octo-cat (typed into the form; not verified)\n> finance asked" in got["pr"]["body"]


@needs_node
def test_new_check_falls_back_to_a_create_link_when_the_token_cannot_open_prs(mod, tmp_path):
    _site(mod, tmp_path, new_check=NEW_CHECK).write()
    got = _nc_node(tmp_path / "site", """
      global.PR_FORBIDDEN = true;
      const h = require("./new_check.js");
      const body = { asset_key: "raw/orders", kind: "pattern", name: "orders_email_format", params: { column: "email", preset: "email" } };
      (async () => { const r = res(); await h({ method: "POST", headers: HDR, body }, r); out({ r, files: Object.keys(FILES) }); })();""", env={"GITHUB_TOKEN": "ghp-test"})
    b = got["r"]["body"]
    assert got["r"]["code"] == 200 and b["pr_url"] is None and "personal access token" in b["pr_error"]
    assert "src/acme/defs/orders_email_format/defs.yaml" in got["files"]
    assert "/compare/" in b["compare_url"] and b["branch"] in b["compare_url"] and "expand=1" in b["compare_url"]


@needs_node
def test_new_check_can_add_a_connection(mod, tmp_path):
    import yaml
    _site(mod, tmp_path, new_check=NEW_CHECK).write()
    got = _nc_node(tmp_path / "site", """
      const N = require("./new_check.js"), h = N;
      const conn = (x) => Object.assign({ type: "postgres", resource_key: "warehouse",
        fields: { host: "db.example.com", port: "6543", database: "analytics", username: "dq", password_env_var: "WAREHOUSE_PASSWORD" } }, x);
      const req = (c, preview) => ({ asset_key: "raw/orders", kind: "not_null", preview, params: { columns: ["email"] },
                                     source: { type: "database", table_name: "public.orders", new_connection: c } });
      (async () => {
        const ok = await N.handle(req(conn(), true));
        const clash = await N.handle(req(conn({ resource_key: "duckdb" }), true));
        const pw = await N.handle(req(conn({ fields: { host: "h", database: "d", username: "u", password_env_var: "hunter2!" } }), true));
        const kind = await N.handle(req({ type: "oracle", resource_key: "w" }, true));
        const r = res(); await require("./new_check.js")({ method: "POST", headers: HDR, body: req(conn(), false) }, r);
        out({ ok, clash, pw, kind, r, files: Object.keys(FILES), pr: (CALLS.find((c) => c.url.endsWith("/pulls")) || {}).body });
      })();""", env={"GITHUB_TOKEN": "ghp-test"})
    code, body = got["ok"]
    assert code == 200, body
    docs = list(yaml.safe_load_all(body["yaml"]))
    assert docs[0]["attributes"]["assets"]["raw/orders"]["database_resource_key"] == "warehouse"
    assert docs[1]["type"] == "acme.components.PostgresResourceComponent"
    assert docs[1]["attributes"] == {"resource_key": "warehouse", "host": "db.example.com", "port": 6543, "database": "analytics", "username": "dq",
                                     "password_env_var": "WAREHOUSE_PASSWORD"}
    assert got["clash"][0] == 400 and "already has a resource named duckdb" in got["clash"][1]["error"]
    assert got["pw"][0] == 400 and "not the password" in got["pw"][1]["error"]
    assert got["kind"][0] == 400
    assert got["r"]["code"] == 200, got["r"]
    assert "src/acme/components/postgres_resource/component.py" in got["files"]
    assert "- `WAREHOUSE_PASSWORD`" in got["pr"]["body"] and "`psycopg2-binary`" in got["pr"]["body"]


def test_new_check_can_add_a_snowflake_connection(mod, tmp_path):
    import importlib.util
    import yaml
    from pathlib import Path
    _site(mod, tmp_path, new_check=NEW_CHECK).write()
    got = _nc_node(tmp_path / "site", """
      const N = require("./new_check.js");
      const conn = (f) => ({ type: "snowflake", resource_key: "warehouse", fields: Object.assign({ account: "xy12345.us-east-1",
        user_env_var: "SNOWFLAKE_USER", password_env_var: "SNOWFLAKE_PASSWORD", warehouse: "COMPUTE_WH", database: "ANALYTICS",
        schema_name: "PUBLIC" }, f) });
      const req = (c) => ({ asset_key: "raw/orders", kind: "not_null", preview: true, params: { columns: ["email"] },
                            source: { type: "database", table_name: "PUBLIC.ORDERS", new_connection: c } });
      (async () => {
        out({ ok: await N.handle(req(conn({}))), secret: await N.handle(req(conn({ password_env_var: "p@ss w0rd" }))),
              missing: await N.handle(req(conn({ warehouse: "" }))) });
      })();""", env={"GITHUB_TOKEN": "ghp-test"})
    code, body = got["ok"]
    assert code == 200, body
    docs = list(yaml.safe_load_all(body["yaml"]))
    assert docs[0]["attributes"]["assets"]["raw/orders"]["database_resource_key"] == "warehouse"
    assert docs[1]["type"] == "acme.components.SnowflakeResourceComponent"
    attrs = docs[1]["attributes"]
    assert attrs == {"resource_key": "warehouse", "account": "xy12345.us-east-1", "user_env_var": "SNOWFLAKE_USER",
                     "password_env_var": "SNOWFLAKE_PASSWORD", "warehouse": "COMPUTE_WH", "database": "ANALYTICS", "schema_name": "PUBLIC"}
    assert got["secret"][0] == 400 and "not the password" in got["secret"][1]["error"]
    assert got["missing"][0] == 400 and "Warehouse is required" in got["missing"][1]["error"]
    # The attributes the wizard writes are ones snowflake_resource accepts.
    path = Path(mod.__file__).resolve().parents[3] / "resources" / "snowflake_resource" / "component.py"
    spec = importlib.util.spec_from_file_location("_sf_res_for_wizard", path)
    sf = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sf)
    sf.SnowflakeResourceComponent(**attrs)


# One filled-in form per check type. A new type needs an entry here: the test below checks the YAML it writes against
# enhanced_data_quality_checks' own config models.
SAMPLE_PARAMS = {
    "row_count": {"min_rows": 1, "max_rows": 100},
    "anomaly": {"metric": "num_rows", "method": "isolation_forest"},
    "percent_delta": {"metric": "num_rows", "max_delta": 20},
    "predicted_range": {"metric": "mean:amount", "method": "linear_regression"},
    "distribution_change": {"metric": "mean:amount", "method": "chi_square"},
    "not_null": {"columns": ["id"]},
    "unique": {"column": "id"},
    "range": {"column": "amount", "min_value": 0},
    "accepted_values": {"column": "status", "allowed_values": "paid, open"},
    "pattern": {"column": "email", "preset": "email"},
    "distinct": {"column": "status", "max_distinct_pct": 5},
    "unique_together": {"columns": ["id", "email"]},
    "near_target": {"column": "amount", "target_value": 100, "tolerance_pct": 5, "tolerance_check_type": "geq_to"},
    "data_type": {"column": "id", "expected_type": "integer"},
    "metric_threshold": {"metric": "null_pct:email", "max_value": 1},
    "custom_sql": {"sql_query": "SELECT COUNT(*) FROM {table} WHERE amount < 0", "expected_result": "0"},
    "correlation": {"column_x": "amount", "column_y": "tax", "min_correlation": 0.5},
    "entropy": {"column": "status", "min_entropy": 0.5},
    "benford": {"column": "amount", "digit_position": "12"},
    "duration_anomaly": {"direction": "both"},
    "cross_table": {"source_table": "raw.orders", "join_columns": "id", "validation_type": "aggregate", "aggregate_column": "amount"},
    "dataframe_query": {"query": "len(df[df['amount'] < 0])", "expected_result": "0"},
    "custom_python": {"python_code": "result = int(df.duplicated().sum())", "expected_result": "0"},
}


@needs_node
def test_every_check_type_writes_yaml_the_check_component_accepts(mod, tmp_path):
    import importlib.util
    import typing
    from pathlib import Path

    import yaml
    assert sorted(SAMPLE_PARAMS) == sorted(i for i, _ in mod.CHECK_KINDS)
    path = Path(__file__).resolve().parents[4] / "asset_checks" / "enhanced_data_quality_checks" / "component.py"
    spec = importlib.util.spec_from_file_location("edqc_for_wizard_test", path)
    edqc = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(edqc)
    _site(mod, tmp_path, new_check=NEW_CHECK).write()
    got = _nc_node(tmp_path / "site", "const N = require('./new_check.js'); const P = " + json.dumps(SAMPLE_PARAMS) + """;
      (async () => { const r = {}; for (const k of Object.keys(P)) r[k] = await N.handle({ asset_key: "raw/orders", kind: k, preview: true, params: P[k],
        source: { type: "database", table_name: "main.orders", database_resource_key: "duckdb" } }); out(r); })();""")
    for kind_id, key in mod.CHECK_KINDS:
        code, body = got[kind_id]
        assert code == 200, (kind_id, body)
        a = yaml.safe_load_all(body["yaml"]).__next__()["attributes"]["assets"]["raw/orders"]
        (entry,) = a[key]
        model = typing.get_args(typing.get_args(edqc.EnhancedDataQualityChecks.model_fields[key].annotation)[0])[0]
        model.model_validate(entry)  # raises if the wizard wrote a shape the component rejects
        if kind_id in ("dataframe_query", "custom_python", "duration_anomaly"):
            assert a["data_source_type"] == "dataframe", kind_id  # never queries a table, whatever the form sent
        if kind_id in ("custom_sql", "cross_table"):
            assert a["data_source_type"] == "database", kind_id


@needs_node
def test_new_check_offers_only_the_allowed_checks_and_connections(mod, tmp_path):
    with pytest.raises(Exception, match="unknown check type"):
        _site(mod, tmp_path, new_check={**NEW_CHECK, "checks": ["not_null", "nope"]})
    with pytest.raises(Exception, match="connections"):
        _site(mod, tmp_path, new_check={**NEW_CHECK, "connections": ["oracle"]})
    _site(mod, tmp_path, new_check={**NEW_CHECK, "checks": ["not_null", "range_check"], "connections": []}).write()
    got = _nc_node(tmp_path / "site", """
      const h = require("./new_check.js"), N = h;
      (async () => { const a = res(); await h({ method: "GET", headers: HDR, query: {} }, a);
        out({ list: a.body,
              off: await N.handle({ asset_key: "raw/orders", kind: "custom_python", preview: true, params: { python_code: "result = 1" } }),
              on: await N.handle({ asset_key: "raw/orders", kind: "near_target", preview: true, params: { column: "amount", target_value: 1, tolerance_pct: 1 } }),
              conn: await N.handle({ asset_key: "raw/orders", kind: "not_null", preview: true, params: { columns: "id" },
                                     source: { type: "database", table_name: "t", new_connection: { type: "postgres", resource_key: "wh" } } }) }); })();""")
    assert [k["id"] for k in got["list"]["kinds"]] == ["not_null", "range", "near_target"]
    assert got["list"]["connections"] == []
    assert got["off"][0] == 400 and "aren't offered" in got["off"][1]["error"]
    assert got["on"][0] == 200
    assert got["conn"][0] == 400 and "doesn't add connections" in got["conn"][1]["error"]


@needs_node
def test_check_values_get_an_expected_band_across_past_runs(mod, tmp_path):
    _site(mod, tmp_path, selection={"groups": ["raw"]}, expected_band={"window": 5, "sigmas": 2, "min_points": 2}).write()
    got = _node(tmp_path / "site", f"""process.env.DAGSTER_CHAT_API_TOKEN = "tok";
      require("./_dagster.js").loadState({NOW}).then((s) => out({{ s }}));""")
    by = {c["id"]: c for c in got["s"]["checks"]}
    rc = by["raw/orders:orders_row_count"]  # 150, 140, then 90: the band from the two before it is 145 +/- 2 sd
    assert rc["value_flag"] == "low" and 130 < rc["value_band"]["lo"] < 132 and 158 < rc["value_band"]["hi"] < 160
    assert by["raw/orders:orders_null_check"]["value_band"] is None  # one evaluation: no history to judge it by
    assert got["s"]["summary"]["values_off"] == 1


@needs_node
def test_expected_band_rule(mod, tmp_path):
    _site(mod, tmp_path).write()
    got = _node(tmp_path / "site", """const D = require("./_dagster.js"), o = { window: 3, sigmas: 2, min_points: 3 };
      out({ few: D.expectedBand([1, 2], 2, o), flat: D.expectedBand([50, 50, 50, 50], 3, o), win: D.expectedBand([1000, 10, 11, 12, 99], 4, o),
            zero: D.expectedBand([0, 0, 5, 0], 3, o), off: D.expectedBand([1, 2, 3], 3, null), v: [D.bandVerdict(9, { lo: 10, hi: 20 }), D.bandVerdict(15, { lo: 10, hi: 20 }), D.bandVerdict(null, { lo: 1, hi: 2 })] });""")
    assert got["few"] is None and got["off"] is None
    assert got["flat"]["lo"] == 49.5 and got["flat"]["hi"] == 50.5  # no spread: at least 1% of the mean
    assert got["win"]["n"] == 3 and got["win"]["mean"] == 11  # only the window before the point, not the 1000
    assert got["zero"]["lo"] == 0  # never below zero for values that never were
    assert got["v"] == ["low", "ok", None]


def test_loads_from_yaml_as_dg_resolves_it(mod, tmp_path):
    # dg builds a YAML model of the component; nested models can't carry ge/le constraints there (only Python construction
    # did, which is why the other tests missed it once).
    mod.AssetCheckMonitorSiteComponent.model()
    with pytest.raises(Exception, match="expected_band"):
        _site(mod, tmp_path, expected_band={"window": 1})


# ---------------------------------------------------------------------------------------------------------------------
# Other hosts: static_site_publish lays the site out for netlify, cloudflare_pages, aws_lambda, azure_static_web_apps and
# cloud_run with one adapter per
# function. Every function, run through each adapter under node, gives the same response as the Vercel path.
# ---------------------------------------------------------------------------------------------------------------------

def _publish_mod():
    import importlib.util
    from pathlib import Path
    path = Path(__file__).resolve().parents[2] / "static_site_publish" / "component.py"
    spec = importlib.util.spec_from_file_location("static_site_publish_for_hosts", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


HOSTS_DRIVER_JS = r"""
const { pathToFileURL } = require("url");
const path = require("path");
const imp = (rel) => import(pathToFileURL(path.join(__dirname, rel)).href);
const ORIGIN = "https://mon.example";
process.env.SITE_PASSWORD = "a long site password";  // the Lambda's password gate is on: requests carry the password
const strip = (o) => JSON.parse(JSON.stringify(o === undefined ? null : o, (k, v) => (k === "generated_at" ? undefined : v)));
const http = require("http");
const local = (port, method, p, headers, body) => new Promise((ok, fail) => {
  const r = http.request({ host: "127.0.0.1", port, method, path: p, headers }, (res) => {
    const parts = []; res.on("data", (c) => parts.push(c)); res.on("end", () => ok({ status: res.statusCode, body: Buffer.concat(parts).toString("utf8") }));
  });
  r.on("error", fail); if (body) r.write(body); r.end();
});
(async () => {
  const srv = require("./server.js").server;
  await new Promise((ok) => srv.listen(0, "127.0.0.1", ok));
  const results = [];
  for (const c of HOST_CALLS) {
    const qs = new URLSearchParams(c.query || {}).toString();
    const url = "/api/" + c.fn + (qs ? "?" + qs : "");
    const text = c.body ? JSON.stringify(c.body) : undefined;
    const v = res();
    await require("./_src/api/" + c.fn + ".js")({ method: c.method, url, headers: { origin: ORIGIN, host: "mon.example" }, query: c.query || {}, body: c.body }, v);
    const mk = () => new Request(ORIGIN + url, { method: c.method, body: text,
      headers: Object.assign({ origin: ORIGIN }, text ? { "content-type": "application/json" } : {}) });
    const n = await (await imp("netlify/functions/api__" + c.fn + ".mjs")).default(mk(), { waitUntil() {} });
    const w = await (await imp("functions/api/" + c.fn + ".js")).onRequest({ request: mk(), env: { DAGSTER_CHAT_API_TOKEN: "from-cf-binding" }, waitUntil() {} });
    const l = await require("./index.js").handler({ rawPath: "/api/" + c.fn, rawQueryString: qs, body: text, isBase64Encoded: false,
      headers: Object.assign({ origin: ORIGIN, host: "mon.example", authorization: "Basic " + Buffer.from("ops:a long site password").toString("base64") },
                             text ? { "content-type": "application/json" } : {}), requestContext: { http: { method: c.method } } });
    require("./api/functions/api__" + c.fn + ".js");
    const a = await AZ["api__" + c.fn].handler(mk(), {});
    const r = await local(srv.address().port, c.method, url, Object.assign({ origin: ORIGIN, host: "mon.example",
      authorization: "Basic " + Buffer.from("ops:a long site password").toString("base64") }, text ? { "content-type": "application/json" } : {}), text);
    results.push({ fn: c.fn, method: c.method, vercel: { code: v.code, body: strip(v.body) }, netlify: { code: n.status, body: strip(await n.json()) },
                   cloudflare: { code: w.status, body: strip(await w.json()) }, lambda: { code: l.statusCode, body: strip(JSON.parse(l.body)) },
                   azure: { code: a.status, body: strip(JSON.parse(a.body.toString("utf8"))) }, cloud_run: { code: r.status, body: strip(JSON.parse(r.body)) } });
  }
  srv.close();
  const tokens = [...new Set(CALLS.filter((c) => c.headers && c.headers["Dagster-Cloud-Api-Token"]).map((c) => c.headers["Dagster-Cloud-Api-Token"]))];
  console.log(JSON.stringify({ results, tokens }));
})().catch((e) => { console.error(e && e.stack || e); process.exit(1); });
"""


def _run_on_hosts(site_dir, build, prelude, calls):
    """Build every host's layout from the written site into one folder and drive each call through each adapter."""
    pub = _publish_mod()
    files = sorted(str(p.relative_to(site_dir)).replace("\\", "/") for p in site_dir.rglob("*") if p.is_file())
    layout = {}
    for host in pub.FUNCTION_HOSTS:
        layout.update(pub.host_layout(str(site_dir), files, host, protection="password", project="mon"))
    layout["api/node_modules/@azure/functions/index.js"] = b"exports.app = { http(n, o) { (global.AZ = global.AZ || {})[n] = o; } };\n"
    for rel, data in layout.items():
        p = build / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    assert not [k for k in layout if k.startswith("public/api/")]  # functions and _config.json are never static files
    drive = build / "_drive.js"
    drive.write_text(prelude + "\nconst HOST_CALLS = " + json.dumps(calls) + ";\n" + HOSTS_DRIVER_JS, encoding="utf-8")
    r = subprocess.run([NODE, str(drive)], capture_output=True, text=True, timeout=120, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout.strip().splitlines()[-1])


def _assert_same_on_every_host(got, calls):
    assert [r["fn"] for r in got["results"]] == [c["fn"] for c in calls]
    for r in got["results"]:
        assert r["vercel"]["code"] in (200, 201), r
        for host in ("netlify", "cloudflare", "lambda", "azure", "cloud_run"):
            assert r[host] == r["vercel"], (r["fn"], r["method"], host)


@needs_node
def test_every_function_answers_the_same_on_every_function_host(mod, tmp_path):
    _site(mod, tmp_path, selection={"groups": ["raw"]}).write()
    calls = [
        {"fn": "state", "method": "GET"},
        {"fn": "check", "method": "GET", "query": {"asset": "raw/orders", "name": "orders_row_count"}},
        {"fn": "run", "method": "POST", "body": {"asset_key": "raw/orders", "check_name": "orders_row_count"}},
    ]
    prelude = MOCK_JS + "\nconst FX = " + json.dumps(_fixtures()) + ";\n"
    got = _run_on_hosts(tmp_path / "site", tmp_path / "hosts", prelude, calls)
    _assert_same_on_every_host(got, calls)
    assert got["results"][2]["vercel"]["body"]["run_url"] == "https://acme.dagster.cloud/prod/runs/abcd1234-0000"
    assert "from-cf-binding" in got["tokens"]


# ---------------------------------------------------------------------------------------------------------------------
# Flaky checks and incidents
# ---------------------------------------------------------------------------------------------------------------------

def _node_fx(site, script, fx):
    test = site / "api" / "_test.js"
    tags_js = r"""
const _base = global.fetch;
global.fetch = async (url, opts) => {
  const b = JSON.parse(opts.body);
  if (b.query.includes("CheckRunTags")) {
    CALLS.push({ url, headers: opts.headers, body: b });
    const ids = JSON.parse(b.query.match(/runIds: (\[[^\]]*\])/)[1]);
    const data = { runsOrError: { __typename: "Runs", results: ids.map((id) => ({ runId: id, tags: FX.tags[id] || [] })) } };
    return { ok: true, status: 200, text: async () => JSON.stringify({ data }) };
  }
  return _base(url, opts);
};
"""
    test.write_text(MOCK_JS + "\nconst FX = " + json.dumps(fx) + ";\n" + tags_js + script, encoding="utf-8")
    r = subprocess.run([NODE, str(test)], capture_output=True, text=True, timeout=60, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout.strip().splitlines()[-1])


def _flaky_fixtures():
    fx = _fixtures()
    def ex(i, ok, ts, severity="ERROR"):
        return {"id": str(i), "runId": f"run-{i}", "status": "SUCCEEDED" if ok else "FAILED", "timestamp": ts, "stepKey": "s",
                "evaluation": {"severity": severity, "success": ok, "timestamp": ts, "description": None, "targetMaterialization": None, "metadataEntries": []}}
    H = 3600
    # newest first, as Dagster returns them. orders_row_count: pass fail pass fail pass (oldest first) = 4 flips
    fx["hist"]["raw/orders:orders_row_count"] = [ex(15, True, NOW - H), ex(14, False, NOW - 2 * H), ex(13, True, NOW - 3 * H), ex(12, False, NOW - 4 * H), ex(11, True, NOW - 5 * H)]
    # users_uniqueness: always passes (stable); revenue_range_check: failing twice in a row, 10 min after orders failed
    fx["hist"]["raw/users:users_uniqueness"] = [ex(21, True, NOW - H), ex(22, True, NOW - 2 * H)]
    fx["hist"]["marts/revenue:revenue_range_check"] = [ex(32, False, NOW - 4 * H + 900), ex(31, False, NOW - 4 * H + 600), ex(30, True, NOW - 10 * H)]
    fx["tags"] = {"run-13": [{"key": "dagster/schedule_name", "value": "hourly"}],
                  "run-15": [{"key": "dagster/parent_run_id", "value": "run-14"}, {"key": "dagster/retry_number", "value": "1"}]}
    return fx


@needs_node
def test_flaky_checks_are_ranked_by_flips(mod, tmp_path):
    _site(mod, tmp_path).write()
    got = _node_fx(tmp_path / "site", f"""require("./_dagster.js").loadState({NOW}).then((s) => out(s));""", _flaky_fixtures())
    by = {c["id"]: c for c in got["checks"]}
    assert by["raw/orders:orders_row_count"]["flaky"] == {"flips": 4, "flip_rate": 1.0, "evaluated": 5, "fails": 2, "fail_share": 0.4}
    assert by["raw/users:users_uniqueness"]["flaky"]["flips"] == 0
    assert by["marts/revenue:revenue_range_check"]["flaky"]["flips"] == 1
    assert got["flaky_checks"] == 1  # min_flips 2


@needs_node
def test_check_incidents_group_failures_and_say_what_fixed_them(mod, tmp_path):
    _site(mod, tmp_path).write()
    got = _node_fx(tmp_path / "site", f"""require("./_dagster.js").loadState({NOW}).then((s) => out({{ s, q: CALLS.map((c) => c.body.query) }}));""", _flaky_fixtures())
    inc = got["s"]["incidents"]
    # orders_row_count fails at -4h (fixed by run-13, a schedule) and at -2h (fixed by run-15, a retry); revenue fails at -4h+10m
    # and -4h+15m and never recovers -> it joins the -4h incident (within 30 min). orders_null_check (WARN) is not a failure here.
    # users_crashes errored once (EXECUTION_FAILED) and never passed since: an open incident of its own.
    four = [i for i in inc if "marts/revenue:revenue_range_check" in i["targets"]][0]
    assert set(four["targets"]) == {"raw/orders:orders_row_count", "marts/revenue:revenue_range_check"} and four["open"] and four["duration"] is None
    two = [i for i in inc if i["targets"] == ["raw/orders:orders_row_count"]][0]
    assert two["resolved_by"]["run_id"] == "run-15" and two["resolved_by"]["trigger"]["kind"] == "retry" and two["duration"] == 3600
    assert [r["trigger"]["label"] for r in four["resolutions"] if r] == ["schedule hourly"]
    assert not any("orders_null_check" in t for i in inc for t in i["targets"])
    assert any(i["targets"] == ["raw/users:users_crashes"] and i["open"] for i in inc)
    tag_q = [q for q in got["q"] if "CheckRunTags" in q]
    assert len(tag_q) == 1 and "run-13" in tag_q[0] and "run-21" not in tag_q[0]  # only failing runs and the runs that fixed them


@needs_node
def test_warnings_can_count(mod, tmp_path):
    _site(mod, tmp_path, incidents={"include_warnings": True}, flaky={"warnings_pass": True, "min_flips": 1}).write()
    got = _node_fx(tmp_path / "site", f"""require("./_dagster.js").loadState({NOW}).then((s) => out(s));""", _flaky_fixtures())
    assert any("raw/orders:orders_null_check" in i["targets"] for i in got["incidents"])
    assert got["flaky_checks"] == 2  # orders_row_count and revenue_range_check (1 flip)


def test_flaky_and_incidents_turn_off(mod, tmp_path):
    site = _site(mod, tmp_path, flaky=None, incidents=None)
    assert site.config()["flaky"] is None and site.page_config()["incidents"] is None
    site.write()
    page = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    assert "function flakyView" in page  # the code ships; the tabs only show when the config has them
    with pytest.raises(Exception):
        _site(mod, tmp_path, flaky={"min_flips": 0})


@needs_node
def test_history_queries_stay_under_the_ten_alias_limit(mod, tmp_path):
    # Dagster+ refuses "Field assetCheckExecutions appears more than limit of 10 times": 21 checks -> 3 queries of at most 10.
    fx = _fixtures()
    fx["nodes"][0]["assetChecksOrError"]["checks"] = [dict(fx["nodes"][0]["assetChecksOrError"]["checks"][0], name=f"c{i}") for i in range(18)]
    fx["tags"] = {}
    _site(mod, tmp_path).write()
    got = _node_fx(tmp_path / "site", f"""require("./_dagster.js").loadState({NOW}).then((s) => out({{ n: s.checks.length, q: CALLS.map((c) => c.body.query) }}));""", fx)
    hq = [q for q in got["q"] if "CheckHistory" in q]
    assert got["n"] == 21 and len(hq) == 3 and max(q.count("assetCheckExecutions(") for q in hq) == 10


# ---- Notify me (subscriptions) ------------------------------------------------------------------------------------------
SUBS = {"repo": "acme/data", "defs_path": "src/acme/defs/", "channels": {
    "data_alerts": {"label": "#data-alerts", "slack": {"webhook_url_env_var": "SLACK_ALERTS_WEBHOOK_URL", "mention": "<!here>"}},
    "me": {"label": "Email me", "ask_email": True, "email": {"from_addr": "alerts@acme.com", "provider": "resend"}}},
    "allowed_email_domains": ["acme.com"]}

SUB_MOCK_JS = r"""
const FILES = { "src/acme/defs/notify_raw_orders_data_alerts_taken/defs.yaml": "x" };
const CALLS = [];
const json = (status, data) => ({ ok: status < 300, status, text: async () => JSON.stringify(data), json: async () => data });
global.fetch = async (url, opts) => {
  opts = opts || {};
  const body = opts.body ? JSON.parse(opts.body) : null;
  CALLS.push({ url, method: opts.method || "GET", auth: (opts.headers || {}).Authorization, body });
  const p = url.replace("https://api.github.com/repos/acme/data", "");
  if (p.startsWith("/git/ref/heads/")) return json(200, { object: { sha: "base123" } });
  if (p === "/git/refs") return json(201, {});
  if (p === "/pulls" && global.PR_FORBIDDEN) return json(403, { message: "Resource not accessible by personal access token" });
  if (p === "/pulls") return json(201, { html_url: "https://github.com/acme/data/pull/9", number: 9 });
  if (p.startsWith("/contents/")) {
    const path = decodeURIComponent(p.slice(10).split("?")[0]);
    if ((opts.method || "GET") === "GET") return FILES[path] ? json(200, { sha: "s1" }) : json(404, { message: "Not Found" });
    FILES[path] = Buffer.from(body.content, "base64").toString("utf8");
    return json(201, {});
  }
  return json(400, { message: "unexpected " + url });
};
const out = (o) => console.log(JSON.stringify(o));
const res = () => { const r = { headers: {}, setHeader(k, v) { r.headers[k] = v; }, status(c) { r.code = c; return r; }, json(b) { r.body = b; return r; } }; return r; };
const HDR = { origin: "https://mon.vercel.app", host: "mon.vercel.app" };
const h = require("./subscribe.js");
const call = async (method, body, headers) => { const r = res(); await h({ method, headers: headers || HDR, body }, r); return { code: r.code, body: r.body }; };
"""


def _sub_node(site, script):
    import os
    test = site / "api" / "_subtest.js"
    test.write_text(SUB_MOCK_JS + script, encoding="utf-8")
    r = subprocess.run([NODE, str(test)], capture_output=True, text=True, timeout=60, env={**os.environ, "GITHUB_TOKEN": "ghp-test"}, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout.strip().splitlines()[-1])


def _alert_component():
    import importlib.util
    from pathlib import Path
    p = Path(__file__).resolve().parents[4] / "sensors" / "failure_alert_sensor" / "component.py"
    spec = importlib.util.spec_from_file_location("failure_alert_sensor_for_site_tests", p)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m.FailureAlertSensorComponent


def test_notify_me_is_off_unless_configured_and_refuses_secrets(mod, tmp_path, monkeypatch):
    monkeypatch.setenv("GITHUB_TOKEN", "ghp-secret")
    out = _site(mod, tmp_path).write()
    assert "api/subscribe.js" not in out["files"]
    assert '"subscriptions": null' in (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    out = _site(mod, tmp_path, output_dir=str(tmp_path / "s2"), subscriptions=SUBS).write()
    assert "api/subscribe.js" in out["files"] and "api/subscribe.js" in json.loads((tmp_path / "s2" / "vercel.json").read_text(encoding="utf-8"))["functions"]
    page = (tmp_path / "s2" / "index.html").read_text(encoding="utf-8")
    assert "#data-alerts" in page and "SLACK_ALERTS_WEBHOOK_URL" not in page and "GITHUB_TOKEN" not in page
    assert "ghp-secret" not in "".join((tmp_path / "s2" / f).read_text(encoding="utf-8") for f in out["files"])
    for bad in [{**SUBS, "github_token_env_var": "ghp_abc-123"},
                {**SUBS, "channels": {"x": {"label": "x", "slack": {"webhook_url": "https://hooks.slack.com/T/B/x"}}}},
                {**SUBS, "channels": {"x": {"label": "x", "slack": {"webhook_url_env_var": "https://hooks.slack.com/x"}}}},
                {**SUBS, "channels": {"x": {"label": "x"}}},
                {**SUBS, "channels": {"x": {"label": "x", "ask_email": True}}},
                {**SUBS, "channels": {}}, {**SUBS, "repo": "nope"}]:
        with pytest.raises(Exception):
            _site(mod, tmp_path, output_dir=str(tmp_path / "s3"), subscriptions=bad)


@needs_node
def test_notify_me_opens_a_pull_request_the_alert_sensor_loads(mod, tmp_path):
    import yaml
    _site(mod, tmp_path, subscriptions=SUBS).write()
    got = _sub_node(tmp_path / "site", """(async () => {
      const list = await call("GET");
      const pre = await call("POST", { kind: "__KIND__", asset: "raw/orders", check: "orders_row_count", channel: "data_alerts", preview: true,
                                       requested_by: { github: "pat" } });
      const n = CALLS.length;
      const open = await call("POST", { kind: "__KIND__", asset: "raw/orders", check: "orders_row_count", channel: "data_alerts", notify_on_recovery: false,
                                        requested_by: { github: "pat", note: "on call this week" } });
      const mail = await call("POST", { kind: "__KIND__", asset: "raw/orders", check: "orders_row_count", channel: "me", email: "pat@acme.com", preview: true });
      out({ list, pre, previewCalls: n, open, mail, files: FILES, calls: CALLS.map((c) => [c.method, c.url.replace("https://api.github.com/repos/acme/data", ""), c.auth]) });
    })();""".replace("__KIND__", "check"))
    assert got["list"]["code"] == 200 and [c["id"] for c in got["list"]["body"]["channels"]] == ["data_alerts", "me"]
    assert got["list"]["body"]["channels"][1] == {"id": "me", "label": "Email me", "ask_email": True, "kinds": ["email"]}
    assert got["previewCalls"] == 0                                   # preview never touches GitHub
    pre = got["pre"]["body"]
    assert pre["path"].startswith("src/acme/defs/notify_raw_orders") and pre["path"].endswith("_data_alerts_pat/defs.yaml")
    doc = yaml.safe_load(pre["yaml"])
    assert doc["type"] == "dagster_community_components.FailureAlertSensorComponent"
    attrs = doc["attributes"]
    assert attrs["slack"] == {"webhook_url_env_var": "SLACK_ALERTS_WEBHOOK_URL", "mention": "<!here>"} and attrs["notify_on_recovery"] is True
    assert attrs["requested_by"] == "@pat" and attrs["ui_url"] == "https://acme.dagster.cloud/prod"
    assert attrs["checks"] == ["raw/orders:orders_row_count"]
    _alert_component()(**attrs)                                        # the YAML it writes is what failure_alert_sensor accepts
    op = got["open"]["body"]
    assert got["open"]["code"] == 200 and op["pr_url"] == "https://github.com/acme/data/pull/9"
    written = got["files"][op["path"]]
    assert yaml.safe_load(written)["attributes"]["notify_on_recovery"] is False
    assert all(a == "Bearer ghp-test" for _, _, a in got["calls"])
    assert ["PUT", "/contents/" + op["path"], "Bearer ghp-test"] in got["calls"] and op["branch"].startswith("notify/")
    mail = yaml.safe_load(got["mail"]["body"]["yaml"])["attributes"]
    assert mail["email"] == {"from_addr": "alerts@acme.com", "provider": "resend", "to": ["pat@acme.com"]} and "requested_by" not in mail
    _alert_component()(**mail)


@needs_node
def test_notify_me_validates_and_refuses_cross_origin(mod, tmp_path):
    _site(mod, tmp_path, subscriptions=SUBS).write()
    got = _sub_node(tmp_path / "site", """(async () => {
      const base = { kind: "check", asset: "raw/orders", check: "orders_row_count" };
      out({
        cross: await call("POST", { ...base, channel: "data_alerts" }, { origin: "https://evil.example", host: "mon.vercel.app" }),
        badKey: await call("POST", { ...base, asset: "raw/orders\\ntype: evil", channel: "data_alerts", preview: true }),
        noChannel: await call("POST", { ...base, channel: "nope", preview: true }),
        noEmail: await call("POST", { ...base, channel: "me", preview: true }),
        otherDomain: await call("POST", { ...base, channel: "me", email: "pat@gmail.com", preview: true }),
        badUser: await call("POST", { ...base, channel: "data_alerts", requested_by: { github: "not a user!" }, preview: true }),
        taken: await call("POST", { kind: "asset", asset: "raw/orders", channel: "data_alerts", requested_by: { github: "taken" } }),
        put: await call("PUT", {}),
        calls: CALLS.length,
      });
    })();""")
    assert got["cross"]["code"] == 403
    assert got["badKey"]["code"] == 400 and "asset key" in got["badKey"]["body"]["error"]
    assert got["noChannel"]["code"] == 400 and "channel" in got["noChannel"]["body"]["error"]
    assert got["noEmail"]["code"] == 400 and "email" in got["noEmail"]["body"]["error"]
    assert got["otherDomain"]["code"] == 400 and "acme.com" in got["otherDomain"]["body"]["error"]
    assert got["badUser"]["code"] == 400
    assert got["taken"]["code"] == 409 and "Already subscribed" in got["taken"]["body"]["error"]
    assert got["put"]["code"] == 405


def test_setup_placeholders_load(mod, tmp_path):
    # __ASK_*__ placeholders (listed in SETUP_TODO.md by the DCC agent) pass load-time format checks.
    _site(mod, tmp_path, graphql_url="__ASK_DAGSTER_GRAPHQL_URL__")
    # ... also when the placeholder is only part of the value
    _site(mod, tmp_path, graphql_url="__ASK_DAGSTER_UI_URL__/graphql")
    _site(mod, tmp_path, graphql_url="__ASK_DAGSTER_UI_URL__/prod/graphql", ui_url="__ASK_DAGSTER_UI_URL__/prod")
    with pytest.raises(Exception, match="graphql_url must be an http"):
        _site(mod, tmp_path, graphql_url="acme.dagster.cloud")

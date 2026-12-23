"""ingestion_monitor_site: the files it writes, what they keep server-side, and its Vercel functions run under node against
a mocked Dagster+ GraphQL API, registry and GitHub API (the response shapes are the ones Dagster 1.13 returned in a live
probe: assetNodes, assetsLatestInfo, runsOrError, logsForRun, launchRun)."""
import json
import shutil
import subprocess
import time

import dagster as dg
import pytest

NOW = 1_800_000_000.0
NODE = shutil.which("node")
needs_node = pytest.mark.skipif(not NODE, reason="node not installed")


def _site(mod, tmp_path, **kw):
    attrs = dict(asset_name="ingestion_site", output_dir=str(tmp_path / "site"), graphql_url="https://acme.dagster.cloud/prod/graphql",
                 token_env_var="DAGSTER_CHAT_API_TOKEN")
    attrs.update(kw)
    return mod.IngestionMonitorSiteComponent(**attrs)


NEW_PIPELINE = {"repo": "acme/data", "base_branch": "sandbox", "defs_path": "projects/p/src/p/defs",
                "vendor": {"components_path": "projects/p/src/p/components", "module": "p.components"}}


def test_writes_page_and_functions_and_keeps_secrets_on_the_host(mod, tmp_path, monkeypatch):
    for k in ("DAGSTER_CHAT_API_TOKEN", "GITHUB_TOKEN", "ANTHROPIC_API_KEY"):
        monkeypatch.setenv(k, f"secret-{k}")
    out = _site(mod, tmp_path, new_pipeline=NEW_PIPELINE).write()
    assert sorted(out["files"]) == sorted(["index.html", "api/_config.json", "api/_dagster.js", "api/state.js", "api/asset.js", "api/run.js",
                                           "api/_registry.js", "api/catalog.js", "api/pipeline.js", "api/pipeline_agent.js",
                                           "package.json", "vercel.json"])
    site = tmp_path / "site"
    every = "".join((site / f).read_text(encoding="utf-8") for f in out["files"])
    assert "secret-" not in every
    page = (site / "index.html").read_text(encoding="utf-8")
    # The page never learns which env vars hold the keys, nor the GraphQL URL: only the functions read them.
    assert "DAGSTER_CHAT_API_TOKEN" not in page and "GITHUB_TOKEN" not in page and "graphql" not in page
    cfg = json.loads((site / "api" / "_config.json").read_text(encoding="utf-8"))
    assert cfg["token_env_var"] == "DAGSTER_CHAT_API_TOKEN" and cfg["new_pipeline"]["github_token_env_var"] == "GITHUB_TOKEN"
    assert cfg["ui_url"] == "https://acme.dagster.cloud/prod"
    assert json.loads((site / "package.json").read_text(encoding="utf-8"))["dependencies"] == {"@anthropic-ai/sdk": "^1.20.0"}
    assert set(json.loads((site / "vercel.json").read_text(encoding="utf-8"))["functions"]) == {
        "api/state.js", "api/asset.js", "api/run.js", "api/catalog.js", "api/pipeline.js", "api/pipeline_agent.js"}
    assert out["snapshot"] and "api/run.js" in out["snapshot"]


def test_without_new_pipeline_there_is_no_github_or_agent_code(mod, tmp_path):
    out = _site(mod, tmp_path).write()
    assert not any(f in out["files"] for f in ("api/pipeline.js", "api/pipeline_agent.js", "api/catalog.js"))
    assert json.loads((tmp_path / "site" / "package.json").read_text(encoding="utf-8"))["dependencies"] == {}


@pytest.mark.parametrize("bad", [dict(token_env_var="dagster_cloud_user_abc123-XYZ"), dict(graphql_url="acme.dagster.cloud/graphql"),
                                 dict(new_pipeline=dict(NEW_PIPELINE, repo="not-a-repo")),
                                 dict(new_pipeline=dict(NEW_PIPELINE, github_token_env_var="ghp_abc-def"))])
def test_rejects_secrets_and_malformed_settings(mod, tmp_path, bad):
    with pytest.raises(Exception):
        _site(mod, tmp_path, **bad)


def test_asset_writes_the_site(mod, tmp_path):
    comp = _site(mod, tmp_path)
    defs = comp.build_defs(None)
    res = dg.materialize(list(defs.assets))
    assert res.success
    value = res.output_for_node("ingestion_site")
    assert value["output_dir"].endswith("site") and "index.html" in value["files"]


# ---------------------------------------------------------------------------------------------------------------------
# The functions, under node
# ---------------------------------------------------------------------------------------------------------------------

def _node(site, script, fixtures):
    test = site / "api" / "_test.js"
    test.write_text(MOCK_JS + "\nconst FX = " + json.dumps(fixtures) + ";\n" + script, encoding="utf-8")
    r = subprocess.run([NODE, str(test)], capture_output=True, text=True, timeout=60, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout.strip().splitlines()[-1])


MOCK_JS = r"""
// Routes fetch() to fixtures and records every call (url, headers, parsed body).
const CALLS = [];
global.fetch = async (url, opts) => {
  opts = opts || {};
  const body = opts.body ? JSON.parse(opts.body) : null;
  CALLS.push({ url, method: opts.method || "GET", headers: opts.headers || {}, body });
  const reply = (status, data) => ({ ok: status < 300, status, text: async () => JSON.stringify(data), json: async () => data });
  if (url.endsWith("/graphql")) {
    const q = body.query;
    if (q.includes("MonitorNodes") || q.includes("MonitorGraph")) return reply(200, { data: { assetNodes: FX.nodes } });
    if (q.includes("MonitorLatest")) return reply(200, { data: { assetsLatestInfo: FX.latest } });
    if (q.includes("MonitorRuns")) return reply(200, { data: { runsOrError: { __typename: "Runs", results: FX.runs } } });
    if (q.includes("MonitorAsset(")) return reply(200, { data: { assetOrError: { __typename: "Asset", assetMaterializations: FX.mats } } });
    if (q.includes("MonitorRunErrors")) return reply(200, { data: { logsForRun: { __typename: "EventConnection", events: FX.events } } });
    if (q.includes("MonitorRunStatus")) return reply(200, { data: { runOrError: { __typename: "Run", status: "STARTED", startTime: 1, endTime: null } } });
    if (q.includes("MonitorRunLogs")) return reply(200, { data: { logsForRun: { __typename: "EventConnection", cursor: (body.variables.after || "0") + "+2", hasMore: false, events: [
      { __typename: "ExecutionStepStartEvent", message: "Started execution of step", timestamp: "1700000000000", level: "INFO", stepKey: "raw__hubspot", eventType: "STEP_START" },
      { __typename: "LogMessageEvent", message: "noisy", timestamp: "1700000000001", level: "DEBUG", stepKey: null, eventType: null },
      { __typename: "RunEnqueuedEvent", message: "", timestamp: "1700000000001", level: "DEBUG", stepKey: null, eventType: "RUN_ENQUEUED" },
      { __typename: "MaterializationEvent", message: "Materialized value raw/hubspot.", timestamp: "1700000000001", level: "DEBUG", stepKey: "raw__hubspot", eventType: "ASSET_MATERIALIZATION" },
      { __typename: "LogMessageEvent", message: "fetched 12 rows", timestamp: "1700000000002", level: "INFO", stepKey: "raw__hubspot", eventType: null }] } } });
    if (q.includes("MonitorLaunch")) return reply(200, { data: { launchRun: { __typename: "LaunchRunSuccess", run: { runId: "abcd1234-0000", status: "QUEUED" } } } });
    return reply(400, { errors: [{ message: "unexpected query" }] });
  }
  if (url.endsWith("/manifest.json")) return reply(200, FX.manifest);
  if (url.endsWith("/schema.json")) return reply(200, (FX.schemas && FX.schemas[url.split("/").slice(-2)[0]]) || FX.schema);
  if (url.includes("raw.example") ) return reply(200, "# file\n");
  if (url.startsWith("https://api.github.com")) {
    const p = url.replace("https://api.github.com", "");
    if (p.includes("/git/ref/heads/")) return reply(200, { object: { sha: "base123" } });
    if (p.includes("/git/refs")) return reply(201, { ref: body.ref });
    if (opts.method === "GET" && p.includes("/contents/") && p.includes("__init__.py")) return reply(200, { sha: "init1", content: Buffer.from(FX.init).toString("base64") });
    if (opts.method === "GET" && p.includes("/contents/")) return reply(404, { message: "Not Found" });
    if (opts.method === "PUT" && p.includes("/contents/")) return reply(201, { content: {} });
    if (p.endsWith("/pulls") && global.PR_FORBIDDEN) return reply(403, { message: "Resource not accessible by personal access token" });
    if (p.endsWith("/pulls")) return reply(201, { html_url: "https://github.com/acme/data/pull/7", number: 7 });
  }
  return reply(404, { message: "no route for " + url });
};
const out = (o) => console.log(JSON.stringify(o));
const res = () => { const r = { headers: {}, setHeader(k, v) { r.headers[k] = v; }, status(c) { r.code = c; return r; }, json(b) { r.body = b; return r; } }; return r; };
"""


def _node_def(key, *, group="ingestion", kinds=("dlt",), deps=(), down=(), jobs=("__ASSET_JOB",), instigators=(), mat=None, materializable=True):
    return {"assetKey": {"path": key.split("/")}, "groupName": group, "kinds": list(kinds), "description": None, "jobNames": list(jobs),
            "isMaterializable": materializable, "isPartitioned": False, "tags": [{"key": f"dagster/kind/{k}", "value": ""} for k in kinds],
            "owners": [{"__typename": "TeamAssetOwner", "team": "data"}], "repository": {"name": "__repository__", "location": {"name": "bot"}},
            "dependedByKeys": [{"path": d.split("/")} for d in down], "dependencyKeys": [{"path": d.split("/")} for d in deps],
            "automationCondition": None, "targetingInstigators": list(instigators),
            "assetMaterializations": [mat] if mat else []}


def _fixtures():
    sched = {"__typename": "Schedule", "name": "stripe_daily", "cronSchedule": "0 6 * * *", "executionTimezone": "UTC",
             "scheduleState": {"status": "RUNNING"}, "futureTicks": {"results": [{"timestamp": NOW + 3600}]}}
    sensor = {"__typename": "Sensor", "name": "hubspot_sensor", "sensorType": "STANDARD", "minIntervalSeconds": 300,
              "sensorState": {"status": "STOPPED", "nextTick": None}}
    mat = lambda ts, rows, run: {"runId": run, "timestamp": str(int(ts * 1000)),
                                 "metadataEntries": [{"label": "dagster/row_count", "__typename": "IntMetadataEntry", "intValue": rows}]}
    nodes = [
        _node_def("raw/stripe", down=["marts/revenue"], instigators=[sched], mat=mat(NOW - 600, 250, "r-ok")),
        _node_def("raw/hubspot", kinds=("python",), down=["marts/revenue"], jobs=("__ASSET_JOB", "hubspot_job"), instigators=[sensor],
                  mat=mat(NOW - 7200, 42, "r-old")),
        _node_def("raw/zendesk"),
        _node_def("raw/salesforce"),
        _node_def("marts/revenue", group="marts", kinds=(), deps=["raw/stripe", "raw/hubspot"]),
        _node_def("raw/observed_only", materializable=False),
    ]
    latest = [
        {"assetKey": {"path": ["raw", "stripe"]}, "unstartedRunIds": [], "inProgressRunIds": [],
         "latestRun": {"id": "r-ok", "status": "SUCCESS", "startTime": NOW - 660, "endTime": NOW - 600}, "latestMaterialization": {"timestamp": str(int((NOW - 600) * 1000)), "runId": "r-ok"}},
        {"assetKey": {"path": ["raw", "hubspot"]}, "unstartedRunIds": [], "inProgressRunIds": [],
         "latestRun": {"id": "r-bad", "status": "FAILURE", "startTime": NOW - 300, "endTime": NOW - 290}, "latestMaterialization": {"timestamp": str(int((NOW - 7200) * 1000)), "runId": "r-old"}},
        {"assetKey": {"path": ["raw", "zendesk"]}, "unstartedRunIds": [], "inProgressRunIds": ["r-now"], "latestRun": None, "latestMaterialization": None},
        {"assetKey": {"path": ["raw", "salesforce"]}, "unstartedRunIds": [], "inProgressRunIds": [], "latestRun": None, "latestMaterialization": None},
    ]
    run = lambda rid, status, start, sel, job="__ASSET_JOB": {"runId": rid, "status": status, "startTime": start, "endTime": start + 60,
                                                              "creationTime": start - 1, "jobName": job, "tags": [],
                                                              "assetSelection": [{"path": k.split("/")} for k in sel] if sel is not None else None}
    runs = [run("r-bad", "FAILURE", NOW - 300, ["raw/hubspot"]), run("r-ok", "SUCCESS", NOW - 660, ["raw/stripe"]),
            run("r-job", "SUCCESS", NOW - 3000, None, job="hubspot_job"), run("r-mart", "SUCCESS", NOW - 100, ["marts/revenue"]),
            run("r-old2", "SUCCESS", NOW - 86400 * 2, ["raw/stripe", "raw/hubspot"])]
    events = [{"__typename": "ExecutionStepStartEvent"},
              {"__typename": "ExecutionStepFailureEvent", "stepKey": "raw__hubspot", "timestamp": "1",
               "error": {"message": "dagster._core.errors.DagsterExecutionStepExecutionError: Error occurred while executing op", "className": "DagsterExecutionStepExecutionError",
                         "cause": {"message": "Exception: HubSpot API returned 429 Too Many Requests\n", "className": "Exception", "cause": None}}}]
    manifest = {"components": [
        {"id": "stripe_ingestion", "name": "Stripe Ingestion", "path": "assets/ingestion/stripe_ingestion", "component_type": "dagster_community_components.StripeIngestionComponent",
         "description": "Ingest Stripe charges, customers and invoices", "tags": ["stripe", "payments"], "readme_url": "https://raw.example/stripe/README.md",
         "dependencies": {"pip": ["dlt>=1.0"]}},
        {"id": "hubspot_ingestion", "name": "HubSpot Ingestion", "path": "assets/ingestion/hubspot_ingestion", "component_type": "dagster_community_components.HubspotIngestionComponent",
         "description": "Ingest HubSpot CRM", "tags": ["crm"]},
        {"id": "static_site", "name": "Static Site", "path": "assets/sinks/static_site", "component_type": "dagster_community_components.StaticSiteComponent",
         "description": "Stripe-like website builder", "tags": ["stripe"]},
        {"id": "cron_schedule", "name": "Cron Schedule", "path": "schedules/cron_schedule", "component_type": "dagster_community_components.CronScheduleComponent",
         "description": "Run assets on a cron", "tags": ["schedule"]},
    ]}
    schema = {"attributes": {
        "asset_name": {"type": "string", "required": True, "description": "Asset name"},
        "api_key": {"type": "string", "required": False, "description": "Stripe key"},
        "api_key_env_var": {"type": "string", "required": False, "description": "Env var with the Stripe key"},
        "resources": {"type": "array", "items": {"type": "string"}, "required": False},
        "incremental": {"type": "boolean", "required": False, "default": True},
        "mode": {"type": "string", "enum": ["append", "replace"], "required": False},
        "asset_tags": {"type": "object", "required": False},
        "partition_type": {"type": "string", "enum": ["none", "daily", "hourly", "weekly", "monthly", "static"], "required": False},
        "partition_start": {"type": "string", "required": False}}}
    init = ('# BEGIN dagster-component managed re-exports\nfrom .cron_schedule import CronScheduleComponent\n'
            '__all__ = ["CronScheduleComponent"]\n# END dagster-component managed re-exports\n')
    return {"nodes": nodes, "latest": latest, "runs": runs, "events": events, "manifest": manifest, "schema": schema, "init": init,
            "mats": [mat(NOW - 600, 250, "r-ok")]}


@needs_node
def test_state_classifies_assets_and_computes_the_overview(mod, tmp_path):
    _site(mod, tmp_path, selection={"groups": ["ingestion"]}).write()
    got = _node(tmp_path / "site", f"""
      process.env.DAGSTER_CHAT_API_TOKEN = "tok-123";
      require("./_dagster.js").loadState({NOW}).then((s) => out({{ s, calls: CALLS }}));""", _fixtures())
    s = got["s"]
    by = {a["key"]: a for a in s["assets"]}
    assert set(by) == {"raw/stripe", "raw/hubspot", "raw/zendesk", "raw/salesforce"}  # marts/revenue and the unmaterializable one are out
    assert by["raw/stripe"]["status"] == "healthy" and by["raw/hubspot"]["status"] == "failing"
    assert by["raw/zendesk"]["status"] == "syncing" and by["raw/salesforce"]["status"] == "never"
    assert by["raw/stripe"]["next_tick"] == NOW + 3600 and by["raw/stripe"]["rows"] == 250
    assert by["raw/hubspot"]["next_tick"] is None  # its sensor is stopped
    assert by["raw/hubspot"]["instigators"][0] == {"type": "sensor", "name": "hubspot_sensor", "sensor_type": "STANDARD",
                                                    "interval_seconds": 300, "status": "STOPPED", "next_tick": None}
    # hubspot: r-bad (failure), r-job (its own job, assetSelection null), r-old2 (both assets) -> 2 of 3 succeeded
    assert by["raw/hubspot"]["runs"] == 3 and abs(by["raw/hubspot"]["success_rate"] - 2 / 3) < 1e-9
    sm = s["summary"]
    assert (sm["assets"], sm["healthy"], sm["failing"], sm["syncing"], sm["never"]) == (4, 1, 1, 1, 1)
    assert sm["runs"] == 4 and sm["succeeded"] == 3 and sm["rows"] == 292 and sm["scheduled"] == 1
    assert sum(d["success"] + d["failure"] for d in s["per_day"]) == 4
    assert [r["id"] for r in s["recent_failures"]] == ["r-bad"]
    # The token goes to the GraphQL endpoint only, in the Dagster+ header.
    assert all(c["url"] == "https://acme.dagster.cloud/prod/graphql" and c["headers"]["Dagster-Cloud-Api-Token"] == "tok-123" for c in got["calls"])


@needs_node
def test_default_selection_is_the_roots_of_the_graph(mod, tmp_path):
    _site(mod, tmp_path).write()
    got = _node(tmp_path / "site", f"""
      const D = require("./_dagster.js");
      out(FX.nodes.filter((n) => D.matchesSelection(n, D.CFG.selection)).map((n) => D.keyStr(n.assetKey.path)));""", _fixtures())
    assert got == ["raw/stripe", "raw/hubspot", "raw/zendesk", "raw/salesforce"]


@needs_node
@pytest.mark.parametrize("sel,want", [
    ({"keys": ["raw/stripe", "raw/zendesk"]}, ["raw/stripe", "raw/zendesk"]),  # only keys: exactly those
    ({"key_prefixes": ["raw"], "exclude_keys": ["raw/hubspot"]}, None),
])
def test_keys_alone_select_exactly_those_assets(mod, tmp_path, sel, want):
    _site(mod, tmp_path, selection=sel).write()
    got = _node(tmp_path / "site", """
      const D = require("./_dagster.js");
      out(FX.nodes.filter((n) => D.matchesSelection(n, D.CFG.selection)).map((n) => D.keyStr(n.assetKey.path)));""", _fixtures())
    if want is not None:
        assert got == want
    else:
        assert "raw/hubspot" not in got and "raw/stripe" in got


@needs_node
def test_asset_detail_reads_the_root_cause_and_lineage(mod, tmp_path):
    _site(mod, tmp_path, selection={"key_prefixes": ["raw"]}).write()
    got = _node(tmp_path / "site", """
      const r = res();
      require("./asset.js")({ method: "GET", query: { key: "raw/hubspot" } }, r).then(() => out(r));""", _fixtures())
    assert got["code"] == 200, got
    b = got["body"]
    assert b["failures"][0]["error"]["message"] == "Exception: HubSpot API returned 429 Too Many Requests"
    assert b["failures"][0]["error"]["step"] == "raw__hubspot"
    assert [n["key"] for n in b["downstream"]] == ["marts/revenue"] and b["upstream"] == []
    assert b["materializations"][0]["rows"] == 250


@needs_node
def test_run_now_launches_only_monitored_assets_and_needs_same_origin(mod, tmp_path):
    _site(mod, tmp_path, selection={"groups": ["ingestion"]}).write()
    got = _node(tmp_path / "site", """
      const run = require("./run.js");
      const hdr = { origin: "https://mon.vercel.app", host: "mon.vercel.app" };
      (async () => {
        const ok = res(); await run({ method: "POST", headers: hdr, body: { asset_key: "raw/hubspot" } }, ok);
        const launch = CALLS.find((c) => c.body && c.body.query.includes("MonitorLaunch"));
        const mart = res(); await run({ method: "POST", headers: hdr, body: { asset_key: "marts/revenue" } }, mart);
        const cross = res(); await run({ method: "POST", headers: { origin: "https://evil.example", host: "mon.vercel.app" }, body: { asset_key: "raw/hubspot" } }, cross);
        out({ ok, launch: launch.body.variables, mart, cross, launches: CALLS.filter((c) => c.body && c.body.query.includes("MonitorLaunch")).length });
      })();""", _fixtures())
    assert got["ok"]["code"] == 200 and got["ok"]["body"]["run_url"] == "https://acme.dagster.cloud/prod/runs/abcd1234-0000"
    sel = got["launch"]["p"]["selector"]
    assert sel == {"repositoryLocationName": "bot", "repositoryName": "__repository__", "jobName": "__ASSET_JOB",
                   "assetSelection": [{"path": ["raw", "hubspot"]}]}
    assert got["mart"]["code"] == 403 and got["cross"]["code"] == 403 and got["launches"] == 1


@needs_node
def test_run_status_streams_the_log_after_the_cursor(mod, tmp_path):
    _site(mod, tmp_path, selection={"groups": ["ingestion"]}).write()
    got = _node(tmp_path / "site", """
      const run = require("./run.js");
      (async () => {
        const first = res(); await run({ method: "GET", headers: {}, query: { run_id: "abcd1234-0000" } }, first);
        const next = res(); await run({ method: "GET", headers: {}, query: { run_id: "abcd1234-0000", after: first.body.log.cursor } }, next);
        const bad = res(); await run({ method: "GET", headers: {}, query: { run_id: "abcd1234-0000", after: "x y" } }, bad);
        out({ first: first.body, next: next.body, bad: bad.code,
              afters: CALLS.filter((c) => c.body && c.body.query.includes("MonitorRunLogs")).map((c) => c.body.variables.after) });
      })();""", _fixtures())
    assert got["first"]["status"] == "STARTED"
    assert [e["msg"] for e in got["first"]["log"]["events"]] == ["Started execution of step", "Run enqueued", "Materialized value raw/hubspot.", "fetched 12 rows"]  # plain DEBUG lines dropped, structured events kept
    assert got["first"]["log"]["events"][0]["step"] == "raw__hubspot"
    assert got["afters"] == [None, "0+2"] and got["next"]["log"]["cursor"] == "0+2+2"
    assert got["bad"] == 400


@needs_node
def test_new_pipeline_validates_against_the_schema_and_writes_yaml(mod, tmp_path):
    _site(mod, tmp_path, new_pipeline=dict(NEW_PIPELINE, registry_url="https://raw.example/reg")).write()
    got = _node(tmp_path / "site", """
      const P = require("./pipeline.js");
      (async () => {
        const good = await P.handle({ component_id: "stripe_ingestion", folder: "Stripe Charges!", preview: true,
          attributes: { asset_name: "stripe_charges", api_key: "{{ env.STRIPE_API_KEY }}", resources: ["charges", "customers"],
                        incremental: false, mode: "append", asset_tags: { team: "finance", "odd:key": "yes: no" } } });
        const secret = await P.handle({ component_id: "stripe_ingestion", folder: "s", preview: true, attributes: { asset_name: "a", api_key: "sk_live_123" } });
        const envval = await P.handle({ component_id: "stripe_ingestion", folder: "s", preview: true, attributes: { asset_name: "a", api_key_env_var: "sk_live_123-xyz" } });
        const missing = await P.handle({ component_id: "stripe_ingestion", folder: "s", preview: true, attributes: { bogus: 1 } });
        const scoped = await P.handle({ component_id: "static_site", folder: "s", preview: true, attributes: {} }).catch((e) => [e.status, e.message]);
        out({ good, secret, envval, missing, scoped, github: CALLS.filter((c) => c.url.includes("api.github.com")).length });
      })();""", _fixtures())
    code, body = got["good"]
    assert code == 200, body
    assert body["path"] == "projects/p/src/p/defs/stripe_charges/defs.yaml"
    assert body["yaml"].splitlines()[1:] == [
        "type: p.components.StripeIngestionComponent", "attributes:", "  asset_name: stripe_charges", '  api_key: "{{ env.STRIPE_API_KEY }}"',
        "  resources:", "    - charges", "    - customers", "  incremental: false", "  mode: append", "  asset_tags:", "    team: finance",
        '    "odd:key": "yes: no"']
    assert got["secret"][0] == 400 and "looks like a secret" in got["secret"][1]["error"]
    assert got["envval"][0] == 400 and "names an environment variable" in got["envval"][1]["error"]
    assert got["missing"][0] == 400 and "bogus is not a field" in got["missing"][1]["error"] and "asset_name is required" in got["missing"][1]["error"]
    assert got["scoped"] == [400, "static_site is not an ingestion component in the registry"]
    assert got["github"] == 0  # previews never touch GitHub


@needs_node
def test_yaml_round_trips(mod, tmp_path):
    yaml = pytest.importorskip("yaml")
    _site(mod, tmp_path, new_pipeline=NEW_PIPELINE).write()
    value = {"a": "plain", "b": "with: colon", "c": "123", "d": "true", "e": 5, "f": 1.5, "g": False, "h": None, "i": "-dash", "j": "", "q": "2026-01-01", "r": "2026-01-01T00:00:00",
             "k": ["x", 1, {"n": "y", "m": ["z"]}], "l": {"nested": {"deep": "#hash"}}, "m": [], "n": {}, "o": "multi\nline", "p": "{{ env.X }}"}
    got = _node(tmp_path / "site", f"""const R = require("./_registry.js"); out("x:" + R.yaml({json.dumps(value)}, 2));""", _fixtures())
    assert yaml.safe_load(got) == {"x": value}


@needs_node
def test_open_pr_writes_defs_vendors_the_component_and_exports_it(mod, tmp_path):
    _site(mod, tmp_path, new_pipeline=dict(NEW_PIPELINE, registry_url="https://raw.example/reg")).write()
    got = _node(tmp_path / "site", """
      process.env.GITHUB_TOKEN = "ghp-secret";
      const run = require("./pipeline.js");
      const r = res();
      run({ method: "POST", headers: { origin: "https://m.vercel.app", host: "m.vercel.app" },
            body: { component_id: "stripe_ingestion", folder: "stripe", attributes: { asset_name: "stripe", api_key_env_var: "STRIPE_API_KEY" },
                    requested_by: { github: "octocat" }, schedule: { cron: "0 6 * * *", timezone: "UTC" } } }, r)
        .then(() => out({ r, calls: CALLS.filter((c) => c.url.includes("api.github.com")).map((c) => ({ m: c.method, url: c.url, body: c.body, auth: c.headers.Authorization })) }));
    """, _fixtures())
    assert got["r"]["code"] == 200, got["r"]
    assert got["r"]["body"]["pr_url"] == "https://github.com/acme/data/pull/7"
    calls = got["calls"]
    assert all(c["auth"] == "Bearer ghp-secret" for c in calls)
    puts = {c["url"].split("/contents/")[1].split("?")[0]: c["body"] for c in calls if c["m"] == "PUT"}
    assert "projects/p/src/p/defs/stripe/defs.yaml" in puts and "projects/p/src/p/components/stripe_ingestion/component.py" in puts
    import base64
    init = base64.b64decode(puts["projects/p/src/p/components/__init__.py"]["content"]).decode()
    assert "from .stripe_ingestion import StripeIngestionComponent\n# END dagster-component managed re-exports" in init
    assert '__all__ = ["CronScheduleComponent", "StripeIngestionComponent"]' in init
    assert all(b["branch"].startswith("new-pipeline/stripe-") for b in puts.values())
    pr = next(c for c in calls if c["url"].endswith("/pulls"))
    assert pr["body"]["base"] == "sandbox" and "STRIPE_API_KEY" in pr["body"]["body"] and "dlt>=1.0" in pr["body"]["body"]
    assert "**Requested by**: @octocat (typed into the form; not verified)" in pr["body"]["body"]
    assert "cron_schedule" in pr["body"]["body"] and "CronScheduleComponent" in base64.b64decode(puts["projects/p/src/p/defs/stripe/defs.yaml"]["content"]).decode()


@needs_node
def test_open_pr_falls_back_to_a_create_link_when_the_token_cannot_open_prs(mod, tmp_path):
    _site(mod, tmp_path, new_pipeline=dict(NEW_PIPELINE, registry_url="https://raw.example/reg")).write()
    got = _node(tmp_path / "site", """
      process.env.GITHUB_TOKEN = "ghp-secret"; global.PR_FORBIDDEN = true;
      const run = require("./pipeline.js");
      const r = res();
      run({ method: "POST", headers: { origin: "https://m.vercel.app", host: "m.vercel.app" },
            body: { component_id: "stripe_ingestion", folder: "stripe", attributes: { asset_name: "stripe", api_key_env_var: "STRIPE_API_KEY" },
                    requested_by: { github: "octocat" } } }, r).then(() => out({ r }));
    """, _fixtures())
    b = got["r"]["body"]
    assert got["r"]["code"] == 200 and b["pr_url"] is None and "personal access token" in b["pr_error"]
    assert b["branch"].startswith("new-pipeline/stripe-") and "projects/p/src/p/defs/stripe/defs.yaml" in b["files"]
    assert b["compare_url"].startswith("https://github.com/acme/data/compare/sandbox..." + b["branch"] + "?expand=1&title=Add+stripe")
    assert "%40octocat" in b["compare_url"]  # the PR body (with Requested by) rides along


@needs_node
def test_schedule_doc_follows_the_partitions(mod, tmp_path):
    yaml = pytest.importorskip("yaml")
    _site(mod, tmp_path, new_pipeline=dict(NEW_PIPELINE, registry_url="https://raw.example/reg")).write()
    got = _node(tmp_path / "site", """
      const P = require("./pipeline.js");
      const base = { component_id: "stripe_ingestion", folder: "stripe", preview: true };
      const a = (x) => Object.assign({ asset_name: "stripe", api_key_env_var: "STRIPE_API_KEY" }, x);
      (async () => out({
        daily: await P.handle(Object.assign({}, base, { attributes: a({ partition_type: "daily", partition_start: "2026-01-01" }), schedule: { cron: "0 6 * * *", timezone: "America/New_York" } })),
        plain: await P.handle(Object.assign({}, base, { attributes: a({}), schedule: { cron: "30 * * * *", timezone: "UTC", status: "STOPPED" } })),
        mismatch: await P.handle(Object.assign({}, base, { attributes: a({ partition_type: "daily", partition_start: "2026-01-01" }), schedule: { cron: "0 * * * *" } })),
        badCron: await P.handle(Object.assign({}, base, { attributes: a({}), schedule: { cron: "every day" } })),
        badWho: await P.handle(Object.assign({}, base, { attributes: a({}), requested_by: { github: "-nope-" } })),
      }))();""", _fixtures())
    code, body = got["daily"]
    assert code == 200, body
    docs = list(yaml.safe_load_all(body["yaml"]))
    assert docs[0]["attributes"]["partition_start"] == "2026-01-01"  # quoted, so it stays a string
    assert docs[1]["type"].endswith("CronScheduleComponent")
    assert docs[1]["attributes"] == {"schedule_name": "stripe_schedule", "asset_keys": ["stripe"], "cron_expression": "0 6 * * *", "default_status": "RUNNING",
                                     "partition_type": "daily", "partition_start": "2026-01-01", "partition_timezone": "America/New_York"}
    plain = list(yaml.safe_load_all(got["plain"][1]["yaml"]))[1]["attributes"]
    assert plain["execution_timezone"] == "UTC" and plain["default_status"] == "STOPPED" and "partition_type" not in plain
    assert got["mismatch"][0] == 400 and got["badCron"][0] == 400 and got["badWho"][0] == 400


@needs_node
def test_agent_only_sees_ingestion_components(mod, tmp_path):
    _site(mod, tmp_path, new_pipeline=dict(NEW_PIPELINE, registry_url="https://raw.example/reg")).write()
    (tmp_path / "site" / "node_modules" / "@anthropic-ai" / "sdk").mkdir(parents=True)
    (tmp_path / "site" / "node_modules" / "@anthropic-ai" / "sdk" / "index.js").write_text("module.exports = function () {};", encoding="utf-8")
    got = _node(tmp_path / "site", """require("./pipeline_agent.js").search("stripe payments").then(out);""", _fixtures())
    assert [c["id"] for c in got] == ["stripe_ingestion"]


@needs_node
def test_functions_parse(mod, tmp_path):
    out = _site(mod, tmp_path, new_pipeline=NEW_PIPELINE).write()
    for f in out["files"]:
        if f.endswith(".js"):
            r = subprocess.run([NODE, "--check", str(tmp_path / "site" / f)], capture_output=True, text=True, encoding="utf-8", errors="replace")
            assert r.returncode == 0, (f, r.stderr)
    page = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    script = page.split("<script>", 1)[1].split("</script>", 1)[0]
    (tmp_path / "page.js").write_text(script, encoding="utf-8")
    r = subprocess.run([NODE, "--check", str(tmp_path / "page.js")], capture_output=True, text=True, encoding="utf-8", errors="replace")
    assert r.returncode == 0, r.stderr
    assert time.time() > 0


@needs_node
def test_new_pipeline_holds_the_form_to_the_allowed_destinations_and_starts_it_with_the_defaults(mod, tmp_path):
    with pytest.raises(Exception, match="defaults.destination_credentials_env_var"):
        _site(mod, tmp_path, new_pipeline=dict(NEW_PIPELINE, defaults={"destination_credentials_env_var": "snowflake://u:p@acct"}))
    with pytest.raises(Exception, match="looks like a secret"):
        _site(mod, tmp_path, new_pipeline=dict(NEW_PIPELINE, defaults={"api_key": "sk_live_1"}))
    _site(mod, tmp_path, new_pipeline=dict(NEW_PIPELINE, registry_url="https://raw.example/reg", destinations=["snowflake"],
                                           defaults={"destination_credentials_env_var": "SNOWFLAKE_URL", "not_a_field": 1})).write()
    fx = _fixtures()
    dest = {"type": "string", "enum": ["snowflake", "bigquery", "duckdb"], "required": False}
    fx["schemas"] = {
        "stripe_ingestion": {"attributes": dict(fx["schema"]["attributes"], destination=dest,
                                                destination_credentials_env_var={"type": "string", "required": False})},
        "hubspot_ingestion": {"attributes": dict(fx["schema"]["attributes"])},  # no destination field: can't load into Snowflake
    }
    got = _node(tmp_path / "site", """
      const C = require("./catalog.js"), P = require("./pipeline.js");
      (async () => {
        const list = res(); await C({ method: "GET", query: {} }, list);
        const sch = res(); await C({ method: "GET", query: { id: "stripe_ingestion" } }, sch);
        const hub = res(); await C({ method: "GET", query: { id: "hubspot_ingestion" } }, hub);
        const base = { asset_name: "s", destination_credentials_env_var: "SNOWFLAKE_URL" };
        out({ list: list.body, sch: sch.body, hub: [hub.code, hub.body],
              ok: await P.handle({ component_id: "stripe_ingestion", folder: "s", preview: true, attributes: Object.assign({ destination: "snowflake" }, base) }),
              other: await P.handle({ component_id: "stripe_ingestion", folder: "s", preview: true, attributes: Object.assign({ destination: "duckdb" }, base) }),
              none: await P.handle({ component_id: "stripe_ingestion", folder: "s", preview: true, attributes: base }) });
      })();""", fx)
    assert [c["id"] for c in got["list"]["components"]] == ["stripe_ingestion"] and got["list"]["destinations"] == ["snowflake"]
    sch = got["sch"]
    assert sch["attributes"]["destination"]["enum"] == ["snowflake"] and sch["attributes"]["destination"]["required"] is True
    assert sch["defaults"] == {"destination_credentials_env_var": "SNOWFLAKE_URL", "destination": "snowflake"}
    assert sch["allow_no_destination"] is False
    assert got["hub"][0] == 400 and "can't load into snowflake" in got["hub"][1]["error"]
    assert got["ok"][0] == 200 and "destination: snowflake" in got["ok"][1]["yaml"]
    assert got["other"][0] == 400 and "destination must be one of snowflake" in got["other"][1]["error"]
    assert got["none"][0] == 400 and "destination is required" in got["none"][1]["error"]


@needs_node
def test_new_pipeline_destinations_can_allow_no_destination(mod, tmp_path):
    _site(mod, tmp_path, new_pipeline=dict(NEW_PIPELINE, registry_url="https://raw.example/reg", destinations=["snowflake", "none"])).write()
    fx = _fixtures()
    fx["schemas"] = {"hubspot_ingestion": {"attributes": dict(fx["schema"]["attributes"])}}
    got = _node(tmp_path / "site", """
      const C = require("./catalog.js");
      (async () => { const l = res(); await C({ method: "GET", query: {} }, l); const h = res(); await C({ method: "GET", query: { id: "hubspot_ingestion" } }, h);
                     out({ ids: l.body.components.map((c) => c.id), hub: h.body }); })();""", fx)
    assert got["ids"] == ["stripe_ingestion", "hubspot_ingestion"]  # neither has a destination field; asset output is allowed
    assert got["hub"]["allow_no_destination"] is True and "destination" not in got["hub"]["defaults"]


@needs_node
def test_row_counts_get_a_trend_and_an_expected_band(mod, tmp_path):
    _site(mod, tmp_path, selection={"groups": ["ingestion"]}, expected_band={"window": 5, "sigmas": 2, "min_points": 4}).write()
    fx = _fixtures()
    mat = lambda i, rows: {"runId": f"r{i}", "timestamp": str(int((NOW - 3600 * (10 - i)) * 1000)),
                           "metadataEntries": [{"label": "dagster/row_count", "__typename": "IntMetadataEntry", "intValue": rows}]}
    steady = [100, 102, 98, 101, 99, 100]
    by = {"/".join(n["assetKey"]["path"]): n for n in fx["nodes"]}
    # newest first, as Dagster returns them
    by["raw/stripe"]["assetMaterializations"] = [mat(i, r) for i, r in enumerate(steady + [10])][::-1]
    by["raw/zendesk"]["assetMaterializations"] = [mat(i, r) for i, r in enumerate(steady + [101])][::-1]
    by["raw/salesforce"]["assetMaterializations"] = [mat(i, r) for i, r in enumerate([5, 6])][::-1]  # too little history
    got = _node(tmp_path / "site", f"""
      process.env.DAGSTER_CHAT_API_TOKEN = "tok-123";
      require("./_dagster.js").loadState({NOW}).then((s) => out({{ s, calls: CALLS }}));""", fx)
    a = {x["key"]: x for x in got["s"]["assets"]}
    stripe, zen, sf = a["raw/stripe"], a["raw/zendesk"], a["raw/salesforce"]
    assert [p["v"] for p in stripe["rows_trend"]] == steady + [10]  # oldest first
    assert stripe["rows_flag"] == "low" and 95 < stripe["rows_band"]["lo"] < 100 < stripe["rows_band"]["hi"] < 105
    assert stripe["rows_band"]["n"] == 5  # the window, not the whole history
    assert zen["rows_flag"] == "ok"
    assert sf["rows_band"] is None and sf["rows_flag"] is None
    assert got["s"]["summary"]["rows_off"] == 1
    q = next(c for c in got["calls"] if c["body"] and "MonitorNodes" in c["body"]["query"])["body"]["query"]
    assert "assetMaterializations(limit: 20)" in q


def test_expected_band_can_be_turned_off(mod, tmp_path):
    out = _site(mod, tmp_path, expected_band=None).write()
    cfg = json.loads((tmp_path / "site" / "api" / "_config.json").read_text(encoding="utf-8"))
    assert cfg["band"] is None and '"band": null' in (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    assert out["files"]


def test_loads_from_yaml_as_dg_resolves_it(mod, tmp_path):
    # dg builds a YAML model of the component; nested models can't carry ge/le constraints there (only Python construction
    # did, which is why the other tests missed it once).
    mod.IngestionMonitorSiteComponent.model()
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
    _site(mod, tmp_path, selection={"groups": ["ingestion"]},
          new_pipeline=dict(NEW_PIPELINE, registry_url="https://raw.example/reg", agent=False)).write()
    calls = [
        {"fn": "state", "method": "GET"},
        {"fn": "asset", "method": "GET", "query": {"key": "raw/hubspot"}},
        {"fn": "run", "method": "POST", "body": {"asset_key": "raw/hubspot"}},
        {"fn": "run", "method": "GET", "query": {"run_id": "abcd1234-0000", "after": "0"}},
        {"fn": "catalog", "method": "GET"},
        {"fn": "catalog", "method": "GET", "query": {"id": "stripe_ingestion"}},
        {"fn": "pipeline", "method": "POST", "body": {"component_id": "stripe_ingestion", "folder": "Stripe Charges", "preview": True,
                                                      "attributes": {"asset_name": "stripe_charges", "api_key": "{{ env.STRIPE_API_KEY }}",
                                                                     "resources": ["charges"]}}},
    ]
    prelude = MOCK_JS + "\nconst FX = " + json.dumps(_fixtures()) + ";\n"
    got = _run_on_hosts(tmp_path / "site", tmp_path / "hosts", prelude, calls)
    _assert_same_on_every_host(got, calls)
    assert got["results"][2]["vercel"]["body"]["run_url"].endswith("/runs/abcd1234-0000")
    assert got["results"][6]["vercel"]["body"]["path"].endswith("/stripe_charges/defs.yaml")
    assert "from-cf-binding" in got["tokens"]  # on Cloudflare the token comes from the env binding


def test_asset_page_leads_with_row_counts_and_hides_previews(mod, tmp_path):
    site = _site(mod, tmp_path)
    site.write()
    page = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    assert page.index("Row count per sync") < page.index("<h2>Recent runs</h2>")
    assert "function shownMeta" in page and "shown.map(" in page


def test_preview_metadata_is_opt_in(mod, tmp_path):
    assert _site(mod, tmp_path).page_config()["show_previews"] is False
    assert _site(mod, tmp_path, show_preview_metadata=True).page_config()["show_previews"] is True
    mod.IngestionMonitorSiteComponent.model()


def test_preview_renders_as_a_table_when_turned_on(mod, tmp_path):
    import json, subprocess
    site = _site(mod, tmp_path, show_preview_metadata=True)
    site.write()
    page = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    script = page[page.index("function previewCard"):page.index("  function metaValue(e)")]
    js = ("var CFG={show_previews:true};function esc(s){return String(s)};function metaValue(e){return 'raw'};" + script +
          "var md={label:'preview',__typename:'MarkdownMetadataEntry',mdStr:'| a | b |\\n|---|---|\\n| 1 | 2 |\\n| 3 | 4 |'};"
          "var js={label:'dagster/preview',__typename:'JsonMetadataEntry',jsonString:JSON.stringify([{x:1},{x:2,y:'z'}])};"
          "console.log(JSON.stringify([previewCard([md,{label:'rows'}]), previewTable(js)]));")
    out = json.loads(subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True, encoding="utf-8").stdout)
    assert "<th>a</th><th>b</th>" in out[0] and "2 rows" in out[0] and "rows</h2>" not in out[0]
    assert "<th>x</th><th>y</th>" in out[1] and "2 rows" in out[1]


# ---------------------------------------------------------------------------------------------------------------------
# Freshness & SLA, incidents, rows and cost per run
# ---------------------------------------------------------------------------------------------------------------------

EXTRA_GQL_JS = r"""
const _base = global.fetch;
global.fetch = async (url, opts) => {
  const b = opts && opts.body ? JSON.parse(opts.body) : null;
  const reply = (data) => ({ ok: true, status: 200, text: async () => JSON.stringify({ data }), json: async () => ({ data }) });
  if (b && b.query.includes("MonitorMats")) {
    CALLS.push({ url, method: "POST", headers: opts.headers, body: b });
    const data = {};
    (b.query.match(/a\d+: assetOrError\(assetKey: \{ path: (\[[^\]]*\]) \}/g) || []).forEach((m) => {
      const alias = m.split(":")[0], path = JSON.parse(m.match(/path: (\[[^\]]*\])/)[1]).join("/");
      data[alias] = { __typename: "Asset", assetMaterializations: (FX.allMats[path] || []) };
    });
    return reply(data);
  }
  if (b && b.query.includes("MonitorPolicies")) { CALLS.push({ url, method: "POST", headers: opts.headers, body: b }); return reply({ assetNodes: FX.policies }); }
  return _base(url, opts);
};
"""


def _mat(ts, rows=None, run="r", cost=None):
    md = []
    if rows is not None:
        md.append({"label": "dagster/row_count", "__typename": "IntMetadataEntry", "intValue": rows})
    if cost is not None:
        md.append({"label": "cost_usd", "__typename": "FloatMetadataEntry", "floatValue": cost})
    return {"runId": run, "timestamp": str(int(ts * 1000)), "metadataEntries": md}


def _views_fixtures():
    fx = _fixtures()
    H = 3600
    # stripe: synced hourly-ish by its daily schedule's two ticks a day apart -> a daily cadence; last sync 10 min ago.
    fx["nodes"][0]["targetingInstigators"][0]["futureTicks"] = {"results": [{"timestamp": NOW + H}, {"timestamp": NOW + H + 86400}]}
    fx["allMats"] = {
        "raw/stripe": [_mat(NOW - 600, 250, "r-ok", 1.25), _mat(NOW - 86400 * 2, 240, "r-old2", 1.0), _mat(NOW - 86400 * 3, 230, "r-3", 0.75)],
        # hubspot: no schedule running, a 1 h freshness policy, last synced 2 h ago -> late.
        "raw/hubspot": [_mat(NOW - 2 * H, 42, "r-old"), _mat(NOW - 3 * H, 40, "r-h2"), _mat(NOW - 4 * H, 41, "r-h3")],
        # zendesk: no policy or schedule; syncs every 6 h by history, the last one 1 h ago -> on time.
        "raw/zendesk": [_mat(NOW - H - 6 * H * i) for i in range(5)],
    }
    fx["policies"] = [{"assetKey": {"path": ["raw", "hubspot"]}, "freshnessPolicy": None,
                       "internalFreshnessPolicy": {"__typename": "TimeWindowFreshnessPolicy", "failWindowSeconds": H, "warnWindowSeconds": None}}]
    return fx


@needs_node
def test_fixed_freshness_targets_override_the_derived_cadence(mod, tmp_path):
    _site(mod, tmp_path, selection={"groups": ["ingestion"]},
          freshness={"target_minutes": 30, "targets": {"raw/zendesk": 600}}).write()
    got = _node(tmp_path / "site", EXTRA_GQL_JS + f"""
      require("./_dagster.js").loadState({NOW}).then((s) => out(s));""", _views_fixtures())
    by = {a["key"]: a["freshness"] for a in got["assets"]}
    st, hub, zen = by["raw/stripe"], by["raw/hubspot"], by["raw/zendesk"]
    # global 30 min wins over stripe's schedule and hubspot's 1 h policy; zendesk's own 600 min wins over the global one
    assert st["cadence"] == {"source": "target", "expected": 1800, "allowed": 1800} and st["status"] == "on_time"
    assert hub["cadence"]["source"] == "target" and hub["status"] == "late" and abs(hub["late_by"] - 5400) < 1
    assert zen["cadence"] == {"source": "target", "expected": 36000, "allowed": 36000} and zen["status"] == "on_time"


def test_fixed_freshness_targets_are_off_by_default_and_validated(mod, tmp_path):
    cfg = _site(mod, tmp_path).freshness
    assert cfg.target_minutes is None and cfg.targets is None
    for bad in ({"target_minutes": 0}, {"targets": {"raw/x": -5}}):
        with pytest.raises(Exception):
            _site(mod, tmp_path, freshness=bad)


@needs_node
def test_freshness_incidents_and_volume_from_live_shapes(mod, tmp_path):
    _site(mod, tmp_path, selection={"groups": ["ingestion"]}).write()
    fx = _views_fixtures()
    # hubspot fails twice in a row (the second a retry), then a manual run fixes it; stripe fails 10 minutes after hubspot.
    tag = lambda **kw: [{"key": k.replace("__", "/"), "value": v} for k, v in kw.items()]
    def run(rid, status, start, sel, tags):
        return {"runId": rid, "status": status, "startTime": start, "endTime": start + 60, "creationTime": start, "jobName": "__ASSET_JOB",
                "tags": tags, "assetSelection": [{"path": k.split("/")} for k in sel]}
    fx["runs"] = [
        run("fix", "SUCCESS", NOW - 3000, ["raw/hubspot"], tag(user="ana@acme.com", dagster__from_ui="true")),
        run("f2", "FAILURE", NOW - 5000, ["raw/hubspot"], tag(dagster__parent_run_id="f1", dagster__retry_number="1")),
        run("s1", "FAILURE", NOW - 5400, ["raw/stripe"], tag(dagster__schedule_name="stripe_daily")),
        run("f1", "FAILURE", NOW - 6000, ["raw/hubspot"], tag(dagster__sensor_name="hubspot_sensor")),
        run("ok0", "SUCCESS", NOW - 9000, ["raw/hubspot"], tag(dagster__sensor_name="hubspot_sensor")),
    ]
    got = _node(tmp_path / "site", EXTRA_GQL_JS + f"""
      require("./_dagster.js").loadState({NOW}).then((s) => out(s));""", fx)
    by = {a["key"]: a for a in got["assets"]}
    st, hub, zen = by["raw/stripe"]["freshness"], by["raw/hubspot"]["freshness"], by["raw/zendesk"]["freshness"]
    assert st["cadence"]["source"] == "schedule" and st["cadence"]["expected"] == 86400 and st["status"] == "on_time"
    assert hub["cadence"]["source"] == "freshness policy" and hub["status"] == "late" and abs(hub["late_by"] - 3600) < 1
    assert hub["breaches"][0]["end"] is None  # still late
    assert zen["cadence"]["source"] == "history" and zen["cadence"]["expected"] == 6 * 3600 and zen["status"] == "on_time"
    assert zen["on_time_share"] == 1.0 and zen["syncs"] == 4
    # stripe: gaps of 1 day (on time) and ~2 days (> 1.5 days: a breach)
    assert st["syncs"] == 2 and st["on_time"] == 1 and len(st["breaches"]) == 1
    assert got["freshness"]["late"] == 1 and got["freshness"]["on_time"] >= 2
    # One incident: hubspot's two failures and stripe's failure 10 minutes later; hubspot fixed by a manual run.
    inc = got["incidents"]
    assert len(inc) == 1, inc
    i = inc[0]
    assert set(i["targets"]) == {"raw/hubspot", "raw/stripe"} and i["failures"] == 3 and i["retries"] == 1
    assert i["open"] is True  # stripe never succeeded after its failure
    hub_fix = [r for r in i["resolutions"] if r and r["target"] == "raw/hubspot"][0]
    assert hub_fix["run_id"] == "fix" and hub_fix["trigger"] == {"kind": "manual", "label": "manual run", "by": "ana@acme.com"}
    # Rows and cost per run; per day totals in the window.
    vol = by["raw/stripe"]["volume"]
    assert vol[0]["run_id"] == "r-ok" and vol[0]["rows"] == 250 and vol[0]["cost"] == 1.25
    assert got["volume"]["rows"] == 250 + 240 + 230 + 42 + 40 + 41 and abs(got["volume"]["cost"] - 3.0) < 1e-9
    assert "notes" not in got


@needs_node
def test_views_degrade_when_dagster_lacks_the_fields(mod, tmp_path):
    # The base fixtures answer neither MonitorMats nor MonitorPolicies (HTTP 400): the page still loads, minus those views.
    _site(mod, tmp_path, selection={"groups": ["ingestion"]}).write()
    got = _node(tmp_path / "site", f"""require("./_dagster.js").loadState({NOW}).then((s) => out(s));""", _fixtures())
    assert got["summary"]["assets"] == 4 and got["volume"] is None and got["freshness"] is None
    assert any("materialization history" in n for n in got["notes"]) and got["incidents"] is not None


@needs_node
def test_views_turn_off(mod, tmp_path):
    _site(mod, tmp_path, selection={"groups": ["ingestion"]}, freshness=None, incidents=None, volume=None).write()
    got = _node(tmp_path / "site", f"""require("./_dagster.js").loadState({NOW}).then((s) => out({{ s, q: CALLS.map((c) => c.body.query.slice(0, 20)) }}));""", _fixtures())
    assert got["s"]["incidents"] is None and got["s"]["freshness"] is None and "notes" not in got["s"]
    assert not any("MonitorMats" in q or "MonitorPolicies" in q for q in got["q"])
    page = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    assert '"freshness": null' in page and '"incidents": null' in page


@needs_node
def test_incident_grouping_rules(mod, tmp_path):
    _site(mod, tmp_path).write()
    got = _node(tmp_path / "site", """
      const D = require("./_dagster.js");
      const e = (target, t, ok, run_id) => ({ target, t, ok, run_id });
      out({
        // a fails twice and recovers; b fails 2 h later: two incidents (gap 30 min)
        two: D.incidentsOf([e("a", 0, false, "1"), e("a", 600, false, "2"), e("a", 1200, true, "3"), e("b", 8400, false, "4"), e("b", 9000, true, "5")], 1800, 10000),
        // c fails inside a's span (overlap): one incident, closed when both recovered
        overlap: D.incidentsOf([e("a", 0, false, "1"), e("c", 300, false, "2"), e("c", 500, true, "3"), e("a", 4000, true, "4")], 60, 10000),
        trig: [D.triggerOf([{ key: "dagster/schedule_name", value: "nightly" }]), D.triggerOf([{ key: "dagster/backfill", value: "abc" }]), D.triggerOf([])],
      });""", _fixtures())
    assert [len(got["two"]), got["two"][1]["duration"], got["two"][1]["resolved_by"]["run_id"]] == [2, 1200, "3"]
    o = got["overlap"]
    assert len(o) == 1 and o[0]["end"] == 4000 and o[0]["resolved_by"]["run_id"] == "4" and set(o[0]["targets"]) == {"a", "c"}
    assert [t["kind"] for t in got["trig"]] == ["schedule", "backfill", "other"]


def test_new_tabs_and_options(mod, tmp_path):
    site = _site(mod, tmp_path, freshness={"tolerance": 2}, incidents={"gap_minutes": 10}, volume={"cost_keys": ["credits"], "cost_label": "Credits"})
    cfg, pc = site.config(), site.page_config()
    assert cfg["freshness"]["tolerance"] == 2 and cfg["incidents"]["gap_minutes"] == 10 and cfg["volume"]["cost_keys"] == ["credits"]
    assert pc["volume"] == {"cost_label": "Credits"} and "cost_keys" not in json.dumps(pc)
    site.write()
    page = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    assert '"#/freshness", "Freshness"' in page and '"#/incidents", "Incidents"' in page
    for bad in (dict(freshness={"tolerance": 0.5}), dict(incidents={"gap_minutes": 0})):
        with pytest.raises(Exception):
            _site(mod, tmp_path, **bad)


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
    })();""".replace("__KIND__", "asset"))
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
    assert attrs["assets"] == ["raw/orders"]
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
      const base = { kind: "asset", asset: "raw/orders", check: "orders_row_count" };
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

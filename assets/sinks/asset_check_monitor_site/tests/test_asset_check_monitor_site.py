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
    cfg = json.loads((site / "api" / "_config.json").read_text())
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
    r = subprocess.run([NODE, str(test)], capture_output=True, text=True, timeout=60)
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
            r = subprocess.run([NODE, "--check", str(tmp_path / "site" / f)], capture_output=True, text=True)
            assert r.returncode == 0, (f, r.stderr)
    script = (tmp_path / "site" / "index.html").read_text(encoding="utf-8").split("<script>", 1)[1].split("</script>", 1)[0]
    (tmp_path / "page.js").write_text(script, encoding="utf-8")
    r = subprocess.run([NODE, "--check", str(tmp_path / "page.js")], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr

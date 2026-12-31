"""site_type tool: a form whose submit starts one Dagster run (usually a skill_run asset) and a run view that follows it.

The build writes the page plus api/tool.js; the function is run under node with the Dagster API (fetch) and
@vercel/blob faked: upload -> launch (fields checked, secrets encrypted, upload must be the caller's own) -> status
(only for the same owner) -> download."""
import base64
import datetime as dt
import hashlib
import json
import shutil
import subprocess

import pytest

NOW = dt.datetime(2026, 12, 12, 9, 0)
node = shutil.which("node")
needs_node = pytest.mark.skipif(not node, reason="node not installed")

TOOL = {
    "graphql_url": "https://o.dagster.cloud/prod/graphql", "location_name": "loc", "asset_key": "pipeline_migration",
    "run_url_base": "https://o.dagster.cloud/prod",
    "fields": [
        {"name": "upload", "type": "file", "required": True, "accept": ".zip"},
        {"name": "repo_url", "type": "url", "required": True},
        {"name": "tool", "type": "select", "default": "auto", "options": ["auto|Detect it", "airflow|Apache Airflow"]},
        {"name": "project_name", "type": "text", "default": "migrated"},
        {"name": "github_token", "type": "secret"},
    ],
}


def _write(mod, tmp_path, **tool):
    c = mod.StaticSiteComponent(asset_name="site", output_dir=str(tmp_path / "site"), site_type="tool", site_title="Migrate",
                                tool={**TOOL, **tool})
    return c.write(now=NOW), tmp_path / "site"


def test_tool_site_files_and_form(mod, tmp_path):
    out, site = _write(mod, tmp_path)
    assert {"index.html", "api/tool.js", "api/_tool.js", "package.json", "vercel.json"} <= set(out["files"])
    assert "api/_limit.js" not in out["files"] and "data.json" not in out["files"]
    assert json.loads((site / "package.json").read_text(encoding="utf-8"))["dependencies"].keys() == {"@vercel/blob"}
    html = (site / "index.html").read_text(encoding="utf-8")
    assert 'id="toolform"' in html and 'type="password" id="f_github_token"' in html and 'accept=".zip"' in html
    assert '<option value="auto" selected>Detect it</option>' in html and 'id="newrun"' in html
    for secret in ("DAGSTER_API_TOKEN", "BLOB_READ_WRITE_TOKEN", "SKILL_RUN_SECRET_KEY"):
        assert secret not in html                      # env var names stay in the functions
    cfg = (site / "api/_tool.js").read_text(encoding="utf-8")
    assert '"pipeline_migration"' in cfg and '"auto"' in cfg and "Detect it" not in cfg


def test_tool_limits_add_pg_and_limit_module(mod, tmp_path):
    out, site = _write(mod, tmp_path, daily_runs_per_person=3)
    assert "api/_limit.js" in out["files"]
    assert "pg" in json.loads((site / "package.json").read_text(encoding="utf-8"))["dependencies"]


def test_tool_needs_its_block(mod, tmp_path):
    with pytest.raises(ValueError):
        mod.StaticSiteComponent(asset_name="site", output_dir=str(tmp_path / "s"), site_type="tool").write(now=NOW)


FAKES = r"""
const fs = require("fs"), path = require("path");
fs.mkdirSync("node_modules/@vercel/blob", { recursive: true });
fs.writeFileSync("node_modules/@vercel/blob/index.js", `
const store = global.__store = global.__store || {};
exports.put = async (p, body, o) => { if (o.access !== "private") throw new Error("public"); store[p] = Buffer.from(body); return { pathname: p }; };
exports.get = async (p, o) => store[p] ? { statusCode: 200, stream: new ReadableStream({ start(c) { c.enqueue(store[p]); c.close(); } }) } : null;
exports.del = async (p) => { delete store[p]; };`);
process.env.SKILL_RUN_SECRET_KEY = "k".repeat(32);
process.env.DAGSTER_API_TOKEN = "tok";
const calls = [];
let runTags = [];
global.fetch = async (url, opts) => {
  const b = JSON.parse(opts.body);
  calls.push({ url, headers: opts.headers, body: b });
  let data;
  if (b.query.includes("launchRun")) {
    runTags = b.variables.p.executionMetadata.tags;
    data = { launchRun: { __typename: "LaunchRunSuccess", run: { runId: "11111111-2222-3333-4444-555555555555" } } };
  } else {
    data = { runOrError: { __typename: "Run", status: "SUCCESS", tags: runTags,
      assetMaterializations: [{ assetKey: { path: ["pipeline_migration"] }, metadataEntries: [
        { label: "report", jsonString: JSON.stringify({ counts: { converted: 2 } }) },
        { label: "skill_commit", text: "abc" },
        { label: "result_pathname", text: "tool/out/1111/result.zip" }] }],
      eventConnection: { cursor: "c1", events: [{ __typename: "LogMessageEvent", message: "hello", level: "INFO", timestamp: "1" },
                                                { __typename: "LogMessageEvent", message: "noise", level: "DEBUG", timestamp: "2" }] } } };
  }
  return { status: 200, text: async () => JSON.stringify({ data }) };
};
const h = require("./api/tool.js");
function call(req) {
  return new Promise((resolve) => {
    const res = { code: 200, headers: {}, chunks: [], setHeader(k, v) { this.headers[k] = v; }, status(c) { this.code = c; return this; },
      json(o) { resolve([this.code, o]); }, write(b) { this.chunks.push(Buffer.from(b)); }, end() { resolve([this.code, Buffer.concat(this.chunks).toString()]); } };
    h(Object.assign({ headers: { "x-real-ip": "1.2.3.4" }, query: {} }, req), res);
  });
}
(async () => {
  const out = {};
  out.upload = await call({ method: "POST", query: { op: "upload" }, headers: { "x-real-ip": "1.2.3.4", "x-filename": "my dags.zip" }, body: Buffer.from("PK") });
  const input = out.upload[1].input;
  out.badSelect = await call({ method: "POST", body: { input, fields: { tool: "nope" } } });
  out.notMine = await call({ method: "POST", headers: { "x-real-ip": "9.9.9.9" }, body: { input, fields: {} } });
  out.noInput = await call({ method: "POST", body: { fields: { tool: "auto" } } });
  out.launch = await call({ method: "POST", body: { input, fields: { tool: "airflow", project_name: "acme", github_token: "ghp_secret" } } });
  out.launchBody = calls.find((c) => c.body.query.includes("launchRun"));
  out.status = await call({ method: "GET", query: { run_id: "11111111-2222-3333-4444-555555555555" } });
  out.otherStatus = await call({ method: "GET", headers: { "x-real-ip": "9.9.9.9" }, query: { run_id: "11111111-2222-3333-4444-555555555555" } });
  global.__store["tool/out/1111/result.zip"] = Buffer.from("ZIPDATA");
  out.download = await call({ method: "GET", query: { download: "11111111-2222-3333-4444-555555555555" } });
  out.del = await call({ method: "POST", query: { op: "delete" }, body: { run_id: "11111111-2222-3333-4444-555555555555" } });
  out.storeAfter = Object.keys(global.__store);
  process.stdout.write(JSON.stringify(out));
})();
"""


@needs_node
def test_tool_function_flow(mod, tmp_path):
    _, site = _write(mod, tmp_path)
    r = subprocess.run([node, "-e", FAKES], cwd=site, capture_output=True, text=True, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout)
    code, up = out["upload"]
    assert code == 200 and up["input"].startswith("tool/in/") and up["input"].endswith("/my_dags.zip")
    assert out["badSelect"][0] == 400 and out["notMine"][0] == 403 and out["noInput"][0] == 400
    assert out["launch"] == [200, {"run_id": "11111111-2222-3333-4444-555555555555"}]
    p = out["launchBody"]["body"]["variables"]["p"]
    assert out["launchBody"]["headers"]["Dagster-Cloud-Api-Token"] == "tok"
    assert p["selector"]["assetSelection"] == [{"path": ["pipeline_migration"]}]
    cfg = p["runConfigData"]["ops"]["pipeline_migration"]["config"]
    assert cfg["input"] == up["input"] and json.loads(cfg["fields"]) == {"repo_url": "", "tool": "airflow", "project_name": "acme"}
    assert "ghp_secret" not in json.dumps(p) and cfg["requested_by"].startswith("ip:")
    tags = {t["key"]: t["value"] for t in p["executionMetadata"]["tags"]}
    assert tags["tool/source"] == "web" and tags["tool/owner"] == cfg["requested_by"]
    code, st = out["status"]
    assert code == 200 and st["status"] == "SUCCESS" and [l["msg"] for l in st["logs"]] == ["hello"]
    assert st["report"] == {"counts": {"converted": 2}} and st["skill_commit"] == "abc" and st["result"]["name"] == "result.zip"
    assert st["run_url"] == "https://o.dagster.cloud/prod/runs/11111111-2222-3333-4444-555555555555"
    assert out["otherStatus"][0] == 404                    # someone else's run is invisible
    assert out["download"] == [200, "ZIPDATA"]
    assert out["del"] == [200, {"deleted": True}] and "tool/out/1111/result.zip" not in out["storeAfter"]
    # The run (skill_run) decrypts the secrets with the shared key: same scheme in Python.
    aead = pytest.importorskip("cryptography.hazmat.primitives.ciphers.aead")
    raw = base64.urlsafe_b64decode(cfg["secrets"] + "=" * (-len(cfg["secrets"]) % 4))
    key = hashlib.sha256(b"k" * 32).digest()
    assert json.loads(aead.AESGCM(key).decrypt(raw[:12], raw[12:], None)) == {"github_token": "ghp_secret"}


def test_routes_validation(mod, tmp_path):
    with pytest.raises(ValueError, match="go together"):
        _write(mod, tmp_path, route_field="tool")
    with pytest.raises(ValueError, match="not options"):
        _write(mod, tmp_path, route_field="tool", asset_routes={"adf": "adf_migration"})
    with pytest.raises(ValueError, match="select field"):
        _write(mod, tmp_path, route_field="project_name", asset_routes={"x": "y"})


@needs_node
def test_route_field_picks_the_asset(mod, tmp_path):
    _, site = _write(mod, tmp_path, route_field="tool", asset_routes={"airflow": "airflow_migration"})
    r = subprocess.run([node, "-e", FAKES], cwd=site, capture_output=True, text=True, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    p = json.loads(r.stdout)["launchBody"]["body"]["variables"]["p"]
    assert p["selector"]["assetSelection"] == [{"path": ["airflow_migration"]}]
    assert list(p["runConfigData"]["ops"]) == ["airflow_migration"]
    assert {t["key"]: t["value"] for t in p["executionMetadata"]["tags"]}["tool/asset"] == "airflow_migration"


@needs_node
def test_chain_of_assets_and_step_progress(mod, tmp_path):
    _, site = _write(mod, tmp_path, asset_keys=["upload_result", "notify"])
    r = subprocess.run([node, "-e", FAKES], cwd=site, capture_output=True, text=True, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout)
    p = out["launchBody"]["body"]["variables"]["p"]
    assert p["selector"]["assetSelection"] == [{"path": ["pipeline_migration"]}, {"path": ["upload_result"]}, {"path": ["notify"]}]
    assert list(p["runConfigData"]["ops"]) == ["pipeline_migration"]          # the request's config goes to the first
    assert out["status"][1]["steps"] == {"done": 0, "total": 3}
    html = (site / "index.html").read_text(encoding="utf-8")
    assert 'id="pbar"' in html and "progress:" in html


def test_page_is_not_tied_to_one_job(mod, tmp_path):
    """The run view draws any job's report (title, summary, counts, checks, status table); nothing job-specific."""
    _, site = _write(mod, tmp_path, fields=[{"name": "data", "type": "file", "required": True}])
    html = (site / "index.html").read_text(encoding="utf-8")
    assert "dg check" not in html and "converted" not in html.split("var TONES", 1)[0]
    assert "rep.checks" in html and "rep.summary" in html and "status_tones" in html
    note = html.split('class="toolnote">', 2)[-1]
    assert "Credentials" not in note.split("</div>", 1)[0]          # no secret field, no credentials line


OPTION_FIELDS = TOOL["fields"] + [
    {"name": "mapping", "type": "select", "required": True, "default": "graph", "options": ["graph", "partitions"],
     "show_when": {"tool": ["airflow"]}, "group": "Options"},
    {"name": "expand", "type": "checkbox", "default": "true", "show_when": {"tool": ["airflow"]}, "group": "Options"},
    {"name": "start", "type": "text", "show_when": {"tool": ["airflow"], "expand": ["false"]}, "group": "Options"},
    {"name": "note", "type": "text"},
]


def test_option_fields_go_in_a_collapsed_group_and_show_per_choice(mod, tmp_path):
    _, site = _write(mod, tmp_path, fields=OPTION_FIELDS)
    html = (site / "index.html").read_text(encoding="utf-8")
    form = html.split('id="toolform"', 1)[1].split("</form>", 1)[0]
    assert form.count('<details class="tfgroup">') == 1 and "<summary>Options</summary>" in form
    group = form.split('<details class="tfgroup">', 1)[1].split("</details>", 1)[0]
    assert all(f'id="tf_{n}"' in group for n in ("mapping", "expand", "start")) and 'id="tf_note"' not in group
    assert form.index('id="tf_github_token"') < form.index("tfgroup") < form.index('id="tf_note"')   # where its first field was
    cfg = json.loads(html.split('id="toolcfg">', 1)[1].split("</script>", 1)[0])
    assert {f["name"]: f["show_when"] for f in cfg["fields"]}["start"] == {"tool": ["airflow"], "expand": ["false"]}
    assert "function shown(f)" in html and "!shown(f)) return" in html


def test_show_when_must_name_a_select_or_checkbox_value(mod, tmp_path):
    for bad, msg in (({"nope": ["x"]}, "must be another select"), ({"project_name": ["x"]}, "must be another select"),
                     ({"tool": ["adf"]}, "not among")):
        with pytest.raises(ValueError, match=msg):
            _write(mod, tmp_path, fields=TOOL["fields"] + [{"name": "o", "type": "text", "show_when": bad}])


@needs_node
def test_hidden_fields_are_dropped_by_the_function(mod, tmp_path):
    _, site = _write(mod, tmp_path, fields=OPTION_FIELDS)
    script = FAKES.replace(
        'out.launchBody = calls.find((c) => c.body.query.includes("launchRun"));',
        'out.auto = await call({ method: "POST", body: { input, fields: { tool: "auto", mapping: "partitions", start: "2024", note: "n" } } });\n'
        '  out.noMapping = await call({ method: "POST", body: { input, fields: { tool: "airflow", mapping: "" } } });\n'
        '  out.launches = calls.filter((c) => c.body.query.includes("launchRun")).map((c) => JSON.parse(c.body.variables.p.runConfigData.ops.pipeline_migration.config.fields));\n'
        '  out.launchBody = calls.find((c) => c.body.query.includes("launchRun"));')
    script = script.replace('fields: { tool: "airflow", project_name: "acme", github_token: "ghp_secret" }',
                            'fields: { tool: "airflow", project_name: "acme", mapping: "partitions", expand: "false", start: "2024-06-01" }')
    r = subprocess.run([node, "-e", script], cwd=site, capture_output=True, text=True, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout)
    assert out["launch"][0] == 200 and out["auto"][0] == 200
    assert out["noMapping"][0] == 400 and "mapping" in out["noMapping"][1]["error"]   # required while shown
    airflow, auto = out["launches"]
    assert airflow["mapping"] == "partitions" and airflow["start"] == "2024-06-01"
    assert auto == {"repo_url": "", "tool": "auto", "project_name": "", "note": "n"}  # hidden values never reach the run


def test_tool_field_scalars_become_text(mod):
    # YAML reads a checkbox's `default: false` as a bool; the page compares text.
    f = mod.ToolField(name="use_claude", type="checkbox", default=False)
    assert f.default == "false"
    g = mod.ToolField(name="major", type="select", default=2, options=[2, 3], show_when={"use_claude": [True]})
    assert g.default == "2" and g.options == ["2", "3"] and g.show_when == {"use_claude": ["true"]}


APP = {
    "graphql_url": "https://o.dagster.cloud/prod/graphql", "location_name": "loc", "asset_key": "orders_report",
    "fields_as": "run_config", "rows_from": "app_rows", "total_from": "app_total",
    "fields": [
        {"name": "from_date", "label": "From", "type": "date", "default": "today-30"},
        {"name": "status", "type": "select", "options": ["|Any", "late|Late"]},
        {"name": "least", "type": "number"},
        {"name": "open_only", "type": "checkbox"},
        {"name": "customer", "type": "text"},
    ],
}
APP_FLOW = FAKES.split("(async () => {")[0].replace('{ label: "skill_commit", text: "abc" },', """
        { label: "pandas/outputs", jsonString: JSON.stringify({ app_rows: [{ id: "0012", amount: 1234567.89 }], app_total: 7 }) },""") \
    .replace('path: ["pipeline_migration"]', 'path: ["orders_report"]').replace('status: "SUCCESS"', "status: global.__status") + r"""
(async () => {
  const out = {}, id = "11111111-2222-3333-4444-555555555555", post = (fields) => call({ method: "POST", body: { fields } });
  out.badDate = await post({ from_date: "2026-02-31x" });
  out.badNumber = await post({ least: "lots" });
  out.badChoice = await post({ status: "x' OR 1=1" });
  out.sent = await post({ from_date: "2026-12-01", status: "", least: "0", open_only: "false", customer: " O'Brien ", extra: "no" });
  out.config = calls.find((c) => c.body.query.includes("launchRun")).body.variables.p.runConfigData;
  global.__status = "STARTED"; out.running = await call({ method: "GET", query: { run_id: id } });
  global.__status = "SUCCESS"; out.done = await call({ method: "GET", query: { run_id: id } });
  out.other = await call({ method: "GET", headers: { "x-real-ip": "9.9.9.9" }, query: { run_id: id } });
  process.stdout.write(JSON.stringify(out));
})();
"""


@needs_node
def test_a_form_runs_any_step_with_run_config_and_gets_its_own_rows(mod, tmp_path):
    _, site = _write(mod, tmp_path, **APP)
    r = subprocess.run([node, "-e", APP_FLOW], cwd=site, capture_output=True, text=True, encoding="utf-8")
    assert r.returncode == 0, r.stderr
    out = json.loads(r.stdout)
    assert [out[k][0] for k in ("badDate", "badNumber", "badChoice", "other")] == [400, 400, 400, 404]
    # Typed, only the form's own fields, and an empty one is left to the asset's default.
    assert out["config"] == {"ops": {"orders_report": {"config": {"from_date": "2026-12-01", "least": 0, "open_only": False, "customer": "O'Brien"}}}}
    assert "rows" not in out["running"][1]
    assert out["done"][1]["rows"] == [{"id": "0012", "amount": 1234567.89}] and out["done"][1]["total"] == 7


def test_a_run_config_form_needs_no_store_and_says_what_is_kept(mod, tmp_path):
    _, site = _write(mod, tmp_path, **APP)
    assert json.loads((site / "package.json").read_text(encoding="utf-8"))["dependencies"] == {}
    html = (site / "index.html").read_text(encoding="utf-8")
    assert 'type="date"' in html and 'data-day="today-30"' in html and 'type="number"' in html
    assert "Each use is a run in Dagster" in html and '"file_name": "migrate.csv"' in html


@pytest.mark.parametrize("field, says", [
    ({"name": "upload", "type": "file"}, "file field"), ({"name": "key", "type": "secret"}, "secret field"),
    ({"name": "day", "type": "date", "default": "last week"}, "today-30")])
def test_a_run_config_form_refuses_what_it_cannot_send(mod, tmp_path, field, says):
    with pytest.raises(ValueError, match=says):
        _write(mod, tmp_path, **{**APP, "fields": [field]})


def test_a_date_written_bare_in_yaml_is_a_starting_day(mod):
    assert mod.ToolField(name="day", type="date", default=dt.date(2026, 1, 31)).default == "2026-01-31"


def test_the_page_gets_the_columns_in_the_order_asked_for(mod, tmp_path):
    _, site = _write(mod, tmp_path, **APP, result_columns=["id", "amount"])
    html = (site / "index.html").read_text(encoding="utf-8")
    assert '"columns": ["id", "amount"]' in html and '"rows": true' in html


def test_page_waits_for_the_table_it_reads(mod, tmp_path):
    import dagster as dg

    @dg.asset
    def orders():
        return [1]

    comp = mod.StaticSiteComponent(asset_name="site", output_dir=str(tmp_path / "site"), site_type="tool", site_title="Orders", tool={**TOOL, "source_asset_keys": ["orders"]})
    site = list(comp.build_defs(None).assets)[0]
    with dg.DagsterInstance.ephemeral() as instance:
        r = dg.materialize([orders, site], selection=[site], instance=instance, raise_on_error=False)
        assert not r.success and not (tmp_path / "site").exists()
        assert "orders has never been made here" in str(r.filter_events(lambda e: e.is_step_failure)[0].event_specific_data)
        assert dg.materialize([orders, site], instance=instance).success      # together: the table goes first
        assert dg.materialize([orders, site], selection=[site], instance=instance).success
        made = instance.get_latest_materialization_event(dg.AssetKey("site")).asset_materialization.metadata
        assert made["site_type"].value == "tool" and made["site_title"].value == "Orders"


def test_a_failed_run_offers_no_download(mod, tmp_path):
    _, site = _write(mod, tmp_path)
    html = (site / "index.html").read_text(encoding="utf-8")
    assert ".runactions[hidden]{display:none}" in html and "s.result && !cfg.rows" in html

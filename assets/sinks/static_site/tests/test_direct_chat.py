"""site_type chat, backend direct: the page's own Vercel function answers from the pgvector knowledge base.

The function is JavaScript, so it can't share the Python receipt writers. These tests pin what it writes to the
receipt store's own schema and outcome format, so the web page's receipts and votes stay readable by
context_engineering_pipeline's receipts: policy (the same guard knowledge_search_server has)."""
import datetime as dt
import importlib.util
import json
import re
import sqlite3
from pathlib import Path

import pytest

NOW = dt.datetime(2026, 12, 10, 9, 0)
STORE_PY = Path(__file__).resolve().parents[4] / "resources" / "context_receipt_store" / "component.py"
DIRECT = {"backend": "direct", "welcome": "Ask about **Dagster**.", "examples": ["What is an asset?"],
          "direct": {"table": "public.askdagster_docs_kb",
                     "receipts": {"schema": "public", "table_prefix": "askdagster_", "context_name": "docs_kb"}}}


def _site(mod, tmp_path, chat):
    return mod.StaticSiteComponent(asset_name="site", output_dir=str(tmp_path / "site"), site_type="chat", site_title="Ask", chat=chat)


def _store_module():
    spec = importlib.util.spec_from_file_location("context_receipt_store_for_direct_chat", STORE_PY)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_direct_chat_writes_functions_and_keeps_keys_on_the_host(mod, tmp_path, monkeypatch):
    for k in ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "KB_DATABASE_URL"):
        monkeypatch.setenv(k, f"secret-{k}")
    out = _site(mod, tmp_path, DIRECT).write(now=NOW)
    assert sorted(out["files"]) == ["api/_kb.js", "api/ask.js", "api/feedback.js", "api/share.js", "index.html", "package.json", "vercel.json"]
    site = tmp_path / "site"
    every = "".join((site / f).read_text(encoding="utf-8") for f in out["files"])
    assert "secret-" not in every
    kb = (site / "api/_kb.js").read_text(encoding="utf-8")
    cfg = json.loads(kb.split("const CFG = ", 1)[1].split(";\n", 1)[0])
    assert cfg["table"] == ["public", "askdagster_docs_kb"] and cfg["db_url_env_var"] == "KB_DATABASE_URL"
    assert cfg["model"] == "claude-opus-5-5" and cfg["receipts"] == {"schema": "public", "prefix": "askdagster_", "context_name": "docs_kb", "log_answers": False, "contexts": ["docs_kb"]}
    html = (site / "index.html").read_text(encoding="utf-8")
    page = json.loads(html.split('id="chatcfg">', 1)[1].split("</script>", 1)[0])
    assert page["backend"] == "direct" and page["feedback"] is True and "api/feedback" in html
    ask = (site / "api/ask.js").read_text(encoding="utf-8")
    assert "feedback_quarantined" in ask  # downvoted chunks the rebuild flagged are never served
    assert json.loads((site / "package.json").read_text(encoding="utf-8"))["dependencies"].keys() == {"@anthropic-ai/sdk", "pg"}


def test_direct_chat_without_receipts_has_no_feedback(mod, tmp_path):
    chat = {**DIRECT, "direct": {"table": "kb"}}
    out = _site(mod, tmp_path, chat).write(now=NOW)
    assert "api/feedback.js" not in out["files"]
    html = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    assert json.loads(html.split('id="chatcfg">', 1)[1].split("</script>", 1)[0])["feedback"] is False


@pytest.mark.parametrize("chat, msg", [
    ({"backend": "direct"}, "needs chat.direct"),
    ({"backend": "direct", "direct": {"table": "kb; drop table x"}}, "table or schema.table"),
    ({"backend": "direct", "direct": {"table": "kb", "receipts": {"schema": "a-b", "context_name": "kb"}}}, "letters, digits"),
    ({"graphql_url": "https://x/graphql"}, "graphql_url, location_name and asset_key"),
])
def test_direct_chat_validation(mod, tmp_path, chat, msg):
    with pytest.raises(ValueError, match=re.escape(msg)):
        _site(mod, tmp_path, chat)


def _insert_columns(js: str, table: str) -> set:
    m = re.search(r'receiptTable\("' + table + r'"\)\} \(([^)]*)\)', js)
    assert m, f"no INSERT into {table}"
    return {c.strip() for c in m.group(1).split(",")}


def test_receipt_writes_match_the_receipt_store_schema(mod, tmp_path):
    files = _site(mod, tmp_path, DIRECT).direct_chat_files()
    js = files["api/ask.js"] + files["api/feedback.js"]
    store_mod = _store_module()
    db = str(tmp_path / "r.sqlite3")
    store = store_mod.ContextReceiptStore(db)
    rid = store.record_retrieval(context_name="kb", items=[{"item_id": "c1"}])  # the first write creates the canonical tables
    store.record_outcome(rid, signal="thumbs_up")
    con = sqlite3.connect(db)
    for table in ("context_receipts", "context_receipt_items", "context_receipt_events"):
        cols = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
        required = {r[1] for r in con.execute(f"PRAGMA table_info({table})") if r[3] and r[4] is None}
        written = _insert_columns(js, table)
        assert written <= cols, (table, written - cols)
        assert required <= written, (table, required - written)


def test_votes_use_the_receipt_store_outcome_format(mod, tmp_path):
    fb = _site(mod, tmp_path, DIRECT).direct_chat_files()["api/feedback.js"]
    signals = _store_module().OUTCOME_SIGNALS
    values = dict(re.findall(r"(thumbs_up|thumbs_down): (-?[0-9.]+)", fb))
    assert {k: float(v) for k, v in values.items()} == {k: float(signals[k]) for k in ("thumbs_up", "thumbs_down")}
    keys = set(re.findall(r"(\w+)[,:]", re.sub(r"`[^`]*`|\"[^\"]*\"", "", re.search(r"JSON\.stringify\(\{(.*?)\}\);", fb).group(1))))
    assert keys == {"outcome_ref", "signal", "source", "value"}  # the payload slack_reply and the search servers write


def test_agent_tools_bundle_the_skill_and_dagster_plus(mod, tmp_path):
    skill = tmp_path / "defs" / "dagster-expert"
    (skill / "references").mkdir(parents=True)
    (skill / "SKILL.md").write_text("---\nname: dagster-expert\ndescription: d\n---\nGuide body\n", encoding="utf-8")
    (skill / "references" / "a.md").write_text("Ref A", encoding="utf-8")
    c = mod.StaticSiteComponent(asset_name="s", site_type="chat", output_dir=str(tmp_path / "out"), site_title="Ask",
        chat={"backend": "direct", "direct": {"table": "public.kb",
              "receipts": {"schema": "public", "table_prefix": "p_", "context_name": "docs_kb"},
              "knowledge_bases": [{"name": "github", "table": "public.gh", "description": "repo", "context_name": "github_kb"}],
              "skill_dir": str(skill), "dagster_plus": {"organization": "acme", "token_env_var": "DP_TOKEN"}, "charts": True}})
    files = c.direct_chat_files()
    assert {"api/_agent.js", "api/_skill.json"} <= set(files)
    bundled = json.loads(files["api/_skill.json"])
    assert bundled["name"] == "dagster-expert" and bundled["body"] == "Guide body" and bundled["files"] == {"references/a.md": "Ref A"}
    assert "@modelcontextprotocol/sdk" in json.loads(files["package.json"])["dependencies"]
    cfg = files["api/_kb.js"]
    assert '"agent": true' in cfg and '"contexts": [\n      "docs_kb",\n      "github_kb"\n    ]' in cfg
    assert "DP_TOKEN" in cfg and "user:" not in cfg  # the env var name, never a token


def test_no_agent_files_without_agent_tools(mod, tmp_path):
    c = mod.StaticSiteComponent(asset_name="s", site_type="chat", output_dir=str(tmp_path / "out"), site_title="Ask",
        chat={"backend": "direct", "direct": {"table": "public.kb"}})
    files = c.direct_chat_files()
    assert "api/_agent.js" not in files and '"agent": false' in files["api/_kb.js"]


def _page_cfg(html):
    return json.loads(html.split('id="chatcfg">', 1)[1].split("</script>", 1)[0])


def test_share_links_on_by_default_and_can_be_turned_off(mod, tmp_path):
    out = _site(mod, tmp_path / "a", DIRECT).write(now=NOW)
    site = tmp_path / "a" / "site"
    assert "api/share.js" in out["files"]
    kb = (site / "api/_kb.js").read_text(encoding="utf-8")
    cfg = json.loads(kb.split("const CFG = ", 1)[1].split(";\n", 1)[0])
    assert cfg["share_table"] == ["public", "static_site_chat_shares"]
    assert "api/share.js" in json.loads((site / "vercel.json").read_text(encoding="utf-8"))["functions"]
    html = (site / "index.html").read_text(encoding="utf-8")
    assert _page_cfg(html)["share"] is True and 'id="sharebtn"' in html and 'id="copymd"' in html
    share = (site / "api/share.js").read_text(encoding="utf-8")
    assert "delete_token_sha256" in share and "randomBytes(16)" in share  # 128-bit ids; only the token's hash is stored

    off = {**DIRECT, "direct": {**DIRECT["direct"], "share_links": False}}
    out = _site(mod, tmp_path / "b", off).write(now=NOW)
    site = tmp_path / "b" / "site"
    assert "api/share.js" not in out["files"]
    html = (site / "index.html").read_text(encoding="utf-8")
    assert _page_cfg(html)["share"] is False and 'id="sharebtn"' not in html and 'id="copymd"' in html  # Markdown stays


def test_share_table_is_validated(mod, tmp_path):
    bad = {**DIRECT, "direct": {**DIRECT["direct"], "share_table": "public.x; drop table y"}}
    with pytest.raises(ValueError, match="share_table"):
        _site(mod, tmp_path, bad)


def test_dagster_backend_gets_markdown_but_no_share_link(mod, tmp_path):
    chat = {"backend": "dagster", "graphql_url": "https://o.dagster.cloud/prod/graphql", "location_name": "l", "asset_key": "a"}
    out = _site(mod, tmp_path, chat).write(now=NOW)
    html = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    assert "api/share.js" not in out["files"] and _page_cfg(html)["share"] is False
    assert 'id="copymd"' in html and 'id="sharebtn"' not in html


@pytest.mark.skipif(not __import__("shutil").which("node"), reason="node not installed")
def test_page_script_and_share_function_parse(mod, tmp_path):
    import subprocess
    _site(mod, tmp_path, DIRECT).write(now=NOW)
    site = tmp_path / "site"
    html = (site / "index.html").read_text(encoding="utf-8")
    scripts = re.findall(r"<script>(.*?)</script>", html, re.S)
    (tmp_path / "page.js").write_text("\n;\n".join(scripts), encoding="utf-8")
    for f in (tmp_path / "page.js", site / "api/share.js"):
        r = subprocess.run(["node", "--check", str(f)], capture_output=True, text=True, encoding="utf-8", errors="replace")
        assert r.returncode == 0, r.stderr


def test_asset_value_carries_a_snapshot_of_the_site(mod, tmp_path):
    import base64
    out = _site(mod, tmp_path, DIRECT).write(now=NOW)
    snap = out["snapshot"]
    assert set(out["files"]) <= set(snap)
    assert base64.b64decode(snap["index.html"]) == (tmp_path / "site" / "index.html").read_bytes()


def test_chat_page_renders_markdown_tables(mod, tmp_path):
    """An answer with a Markdown table renders as a table, not one run-together paragraph."""
    import shutil
    import subprocess

    node = shutil.which("node")
    if not node:
        pytest.skip("node not installed")
    _site(mod, tmp_path, DIRECT).write(now=NOW)
    html = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    js = html[html.index("function esc(t)"):html.index("function add(cls, html)")]
    answer = ("8 runs failed today:\n\n"
              "| Time (UTC) | Run ID | Location | Launched by |\n"
              "|---|---|:---:|---:|\n"
              "| 18:53 | `31001693` | **ask_dagster_bot** | UI |\n"
              "| 03:48 | `c1a22bc0` | ask-dagster-bot | sensor <x> |\n"
              "\nPatterns:\n\n* all manual")
    script = js + "\nprocess.stdout.write(md(" + json.dumps(answer) + "));"
    out = subprocess.run([node, "-e", script], capture_output=True, text=True, check=True, encoding="utf-8", errors="replace").stdout
    assert '<div class="tbl"><table><thead><tr><th>Time (UTC)</th>' in out
    assert out.count("<tr>") == 3 and out.count("<td") == 8
    assert '<td style="text-align:center"><strong>ask_dagster_bot</strong></td>' in out
    assert '<td style="text-align:right">sensor &lt;x&gt;</td>' in out  # escaped, never raw HTML
    assert "<code>31001693</code>" in out
    assert out.index("</table>") < out.index("<p>Patterns:</p>") and "<ul><li>all manual</li></ul>" in out


def _mcp_site(mod, tmp_path, servers, **direct):
    return mod.StaticSiteComponent(asset_name="s", site_type="chat", output_dir=str(tmp_path / "out"), site_title="Ask Acme",
        chat={"backend": "direct", "direct": {"table": "public.kb", "mcp_servers": servers, **direct}})


def _kb_cfg(files):
    kb = files["api/_kb.js"]
    return json.loads(kb.split("const CFG = ", 1)[1].split(";\n", 1)[0])


def test_any_mcp_server_by_config(mod, tmp_path, monkeypatch):
    """A remote MCP server is just config: the function gets the URL and header templates, never the secret."""
    monkeypatch.setenv("GITHUB_TOKEN", "ghp_secret_value")
    files = _mcp_site(mod, tmp_path, [{"name": "github", "url": "https://api.githubcopilot.com/mcp/x/pull_requests/readonly",
                                      "label": "GitHub", "headers": {"Authorization": "Bearer ${GITHUB_TOKEN}"},
                                      "instructions": "Recent pull requests."}]).direct_chat_files()
    cfg = _kb_cfg(files)
    assert cfg["agent"] is True and cfg["mcp_servers"] == [{
        "name": "github", "url": "https://api.githubcopilot.com/mcp/x/pull_requests/readonly", "label": "GitHub",
        "read_only": True, "allow": [], "headers": {"Authorization": "Bearer ${GITHUB_TOKEN}"}, "instructions": "Recent pull requests."}]
    assert "ghp_secret_value" not in "".join(files.values())
    assert "@modelcontextprotocol/sdk" in json.loads(files["package.json"])["dependencies"]
    assert cfg["system_prompt"].startswith("You are the assistant on 'Ask Acme'.") and "Dagster" not in cfg["system_prompt"]


def test_dagster_plus_is_shorthand_for_an_mcp_server(mod, tmp_path):
    files = _mcp_site(mod, tmp_path, [{"name": "github", "url": "https://x.example/mcp"}],
                      dagster_plus={"organization": "acme", "token_env_var": "DP_TOKEN", "deployment": "prod"}).direct_chat_files()
    servers = {s["name"]: s for s in _kb_cfg(files)["mcp_servers"]}
    assert set(servers) == {"dagster_plus", "github"}
    assert servers["dagster_plus"]["headers"] == {"Authorization": "Bearer ${DP_TOKEN}", "Dagster-Cloud-Organization": "acme"}
    assert "acme" in servers["dagster_plus"]["instructions"] and "prod" in servers["dagster_plus"]["instructions"]


@pytest.mark.parametrize("server,msg", [
    ({"name": "Git-Hub", "url": "https://x.example/mcp"}, "lowercase"),
    ({"name": "gh", "url": "http://x.example/mcp"}, "https"),
    ({"name": "gh", "url": "https://x.example/mcp", "headers": {"Authorization": "Bearer ghp_literal"}}, "looks secret"),
    ({"name": "dagster_plus", "url": "https://x.example/mcp"}, "used twice"),
])
def test_mcp_server_validation(mod, tmp_path, server, msg):
    with pytest.raises(Exception, match=msg):
        _mcp_site(mod, tmp_path, [server], dagster_plus={"organization": "acme"})


def test_mcp_read_only_filter_and_header_expansion(mod, tmp_path):
    """The function's own readOnly() and expandHeaders(), run in node."""
    import shutil
    import subprocess

    node = shutil.which("node")
    if not node:
        pytest.skip("node not installed")
    files = _mcp_site(mod, tmp_path, [{"name": "svc", "url": "https://x.example/mcp", "allow": ["peek_*"]}]).direct_chat_files()
    fn = tmp_path / "fn"
    for k, v in files.items():
        (fn / k).parent.mkdir(parents=True, exist_ok=True)
        (fn / k).write_text(v, encoding="utf-8")
    script = """
const a = require("./api/_agent.js");
const srv = {read_only: true, allow: ["peek_*"]};
const names = ["list_prs", "get_pr", "merge_pr", "create_issue", "peek_queue", "delete_branch", "frobnicate"];
const exposed = names.filter((n) => a.readOnly({name: n}, srv));
exposed.push(a.readOnly({name: "frobnicate", annotations: {readOnlyHint: true}}, srv) ? "frobnicate(hint)" : "-");
exposed.push(a.readOnly({name: "merge_pr"}, {read_only: false}) ? "merge_pr(read_only off)" : "-");
process.env.TOK = "abc";
let missing = ""; try { a.expandHeaders({X: "${NOT_SET_XYZ}"}); } catch (e) { missing = e.message; }
console.log(JSON.stringify({exposed, headers: a.expandHeaders({Authorization: "Bearer ${TOK}", Plain: "v"}), missing}));
"""
    out = json.loads(subprocess.run([node, "-e", script], cwd=fn, capture_output=True, text=True, check=True, encoding="utf-8").stdout)
    assert out["exposed"] == ["list_prs", "get_pr", "peek_queue", "frobnicate(hint)", "merge_pr(read_only off)"]
    assert out["headers"] == {"Authorization": "Bearer abc", "Plain": "v"}
    assert out["missing"] == "NOT_SET_XYZ is not set on the host"


def test_chart_helpers_work_on_any_tool_output(mod, tmp_path):
    """parseRecords finds the records in any JSON shape; charts bucket by time (with from/to) or count per category."""
    import shutil
    import subprocess

    node = shutil.which("node")
    if not node:
        pytest.skip("node not installed")
    files = _mcp_site(mod, tmp_path, [{"name": "svc", "url": "https://x.example/mcp"}], charts=True).direct_chat_files()
    fn = tmp_path / "fn"
    for k, v in files.items():
        (fn / k).parent.mkdir(parents=True, exist_ok=True)
        (fn / k).write_text(v, encoding="utf-8")
    script = r"""
const a = require("./api/_agent.js");
const runs = {data: {runs: {results: [
  {runId: "a", job: {name: "etl"}, status: "FAILURE", startTime: 1767225600, credits: 2},
  {runId: "b", job: {name: "etl"}, status: "FAILURE", startTime: 1767312000, credits: 3},
  {runId: "c", job: {name: "ml"},  status: "SUCCESS", startTime: 1767312000, credits: 1},
  {runId: "d", job: {name: "ml"},  status: "FAILURE", startTime: 1767484800, credits: 4}], cursor: "next-123"}}};
const p = a.parseRecords(JSON.stringify(runs));
const daily = a.bucketRecords(p.records, "startTime", "job.name", "day", null, {status: "FAILURE"});
const byJob = a.categoryCounts(p.records, "job.name", null, null, {status: "FAILURE"});
const credits = a.categoryCounts(p.records, "job.name", null, "credits");
const issues = [{number: 1, created_at: "2025-12-30T10:00:00Z", labels: [{name: "bug"}, {name: "ui"}]},
                {number: 2, created_at: "2026-01-02T10:00:00Z", labels: [{name: "bug"}]},
                {number: 3, created_at: "2026-02-20T10:00:00Z", labels: []}];
const monthly = a.bucketRecords(issues, "created_at", null, "month", null, null, "2026-01-01", "2026-03-31");
const labels = a.categoryCounts(issues, "labels.name");
const text = "header line\n" + JSON.stringify([{id: 7, x: 1}]);
console.log(JSON.stringify({n: p.records.length, cursor: a.findCursor(p.docs), daily, byJob, credits, monthly, labels,
                            loose: a.parseRecords(text).records.length}));
"""
    out = json.loads(subprocess.run([node, "-e", script], cwd=fn, capture_output=True, text=True, check=True, encoding="utf-8").stdout)
    assert out["n"] == 4 and out["cursor"] == "next-123"
    assert out["daily"]["labels"] == ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"]  # the empty day is 0
    assert {s["name"]: s["values"] for s in out["daily"]["series"]} == {"etl": [1, 1, 0, 0], "ml": [0, 0, 0, 1]}
    assert out["byJob"] == {"labels": ["etl", "ml"], "series": [{"name": "count", "values": [2, 1]}]}
    assert out["credits"]["labels"] == ["etl", "ml"] and out["credits"]["series"][0]["values"] == [5, 5]
    assert out["monthly"] == {"labels": ["2026-01", "2026-02", "2026-03"], "series": [{"name": "count", "values": [1, 1, 0]}]}
    assert out["labels"]["labels"][0] == "bug" and out["labels"]["series"][0]["values"][0] == 2
    assert out["loose"] == 1


def test_chart_data_for_page_controls(mod, tmp_path):
    """The page gets the charted records trimmed to fields worth regrouping by, and the same helpers to redraw."""
    import shutil
    import subprocess

    node = shutil.which("node")
    if not node:
        pytest.skip("node not installed")
    files = _mcp_site(mod, tmp_path, [{"name": "svc", "url": "https://x.example/mcp"}], charts=True).direct_chat_files()
    fn = tmp_path / "fn"
    for k, v in files.items():
        (fn / k).parent.mkdir(parents=True, exist_ok=True)
        (fn / k).write_text(v, encoding="utf-8")
    script = r"""
const a = require("./api/_agent.js");
const recs = [];
for (let i = 0; i < 60; i++) recs.push({number: i, title: "t".repeat(120), body: "x".repeat(500), state: i % 3 ? "OPEN" : "CLOSED",
  created_at: new Date(Date.UTC(2026, 0, 1 + i)).toISOString(), user: {login: "u" + (i % 7)}, comments: i % 5,
  labels: i % 4 === 0 ? [] : [{name: i % 2 ? "bug" : "ui"}]});
const d = a.chartData(recs, {x: "created_at", x_time: true, bucket: "week", group: "state", value: "", from: "", to: ""});
const again = a.bucketRecords(d.records, "created_at", "user.login", "month");
console.log(JSON.stringify({fields: d.fields, first: d.records[1], months: again.labels, users: again.series.length,
                            bytes: JSON.stringify(d).length}));
"""
    out = json.loads(subprocess.run([node, "-e", script], cwd=fn, capture_output=True, text=True, check=True, encoding="utf-8").stdout)
    assert out["fields"]["time"] == ["created_at"]
    assert set(out["fields"]["category"]) == {"state", "user.login", "labels.name"}
    assert out["fields"]["number"] == ["comments"]  # "number" is an id, not a measure
    assert "title" not in out["first"] and "body" not in out["first"] and out["first"]["user.login"] == "u1"
    assert out["months"] == ["2026-01", "2026-02", "2026-03"] and out["users"] == 7
    assert out["bytes"] < 20000


def test_chat_page_ships_chart_helpers(mod, tmp_path):
    site = _mcp_site(mod, tmp_path, [{"name": "svc", "url": "https://x.example/mcp"}], charts=True)
    site.write()
    html = (Path(site.output_dir) / "index.html").read_text(encoding="utf-8")
    assert "window.ChartData" in html and "function bucketRecords" in html and "chartctl" in html
    plain = _mcp_site(mod, tmp_path / "plain", [{"name": "svc", "url": "https://x.example/mcp"}])
    plain.write()
    assert "window.ChartData = (" not in (Path(plain.output_dir) / "index.html").read_text(encoding="utf-8")


def test_daily_question_limits(mod, tmp_path):
    """api/_limit.js in node: per-person and site-wide daily caps, a signed-in email as the person, IPs hashed."""
    import shutil
    import subprocess

    node = shutil.which("node")
    if not node:
        pytest.skip("node not installed")
    assert "api/_limit.js" not in _site(mod, tmp_path / "off", DIRECT).direct_chat_files()
    chat = {**DIRECT, "direct": {**DIRECT["direct"], "daily_questions_per_person": 2, "daily_questions_total": 3}}
    files = _site(mod, tmp_path, chat).direct_chat_files()
    assert "require(\"./_limit.js\").charge(req)" in files["api/ask.js"]
    fn = tmp_path / "fn"
    for k, v in files.items():
        (fn / k).parent.mkdir(parents=True, exist_ok=True)
        (fn / k).write_text(v, encoding="utf-8")
    script = r"""
const crypto = require("crypto");
const counts = {};
const kb = require("./api/_kb.js");
kb.db = () => ({ query: async (sql, params) => {
  if (/^CREATE/.test(sql)) return { rows: [] };
  const k = params[0];
  if (/^INSERT/.test(sql)) { counts[k] = (counts[k] || 0) + 1; return { rows: [{ questions: counts[k] }] }; }
  if (/^UPDATE/.test(sql)) { counts[k] -= 1; return { rows: [] }; }
  throw new Error("unexpected " + sql);
}});
const L = require("./api/_limit.js");
process.env.SIGNIN_SESSION_SECRET = "s".repeat(40);
const cookie = (e, x, secret) => { const p = Buffer.from(JSON.stringify({ e, x })).toString("base64url");
  return "__Host-signin=" + p + "." + crypto.createHmac("sha256", secret || process.env.SIGNIN_SESSION_SECRET).update(p).digest("base64url"); };
const later = Math.floor(Date.now() / 1000) + 600;
const ann = { headers: { cookie: cookie("Ann@Example.com", later) } };
const bob = { headers: { cookie: cookie("bob@example.com", later) } };
const forged = { headers: { cookie: cookie("ann@example.com", later, "x".repeat(40)), "x-forwarded-for": "9.9.9.9, 10.0.0.1" } };
const expired = { headers: { cookie: cookie("ann@example.com", 1), "x-real-ip": "8.8.8.8" } };
(async () => {
  const r = [];
  for (const q of [ann, ann, ann, bob, bob]) r.push(await L.charge(q));
  console.log(JSON.stringify({ r: r.map((x) => x ? x.slice(0, 20) : null), counts,
    whoForged: L.who(forged), whoExpired: L.who(expired), whoAnn: L.who(ann) }));
})();
"""
    out = json.loads(subprocess.run([node, "-e", script], cwd=fn, capture_output=True, text=True, check=True, encoding="utf-8").stdout)
    # ann: 2 allowed, 3rd refused (her cap); bob: 1st allowed (site total reaches 3), 2nd refused by the site total
    assert out["r"] == [None, None, "You've used your 2 q", None, "This site has answer"]
    assert out["counts"] == {"ann@example.com": 2, "*": 3, "bob@example.com": 1}
    assert out["whoAnn"] == "ann@example.com"
    assert out["whoForged"].startswith("ip:") and "9.9.9.9" not in out["whoForged"]
    assert out["whoExpired"].startswith("ip:") and out["whoExpired"] != out["whoForged"]


def test_answer_log_keeps_question_answer_and_who_asked(mod, tmp_path):
    """api/ask.js in node, with Claude, the embedding API and Postgres faked: one answer_log row per question."""
    import shutil
    import subprocess

    node = shutil.which("node")
    if not node:
        pytest.skip("node not installed")
    assert "api/_who.js" not in _site(mod, tmp_path / "off", DIRECT).direct_chat_files()
    chat = {**DIRECT, "direct": {**DIRECT["direct"], "receipts": {**DIRECT["direct"]["receipts"], "log_answers": True}}}
    files = _site(mod, tmp_path, chat).direct_chat_files()
    fn = tmp_path / "fn"
    for k, v in files.items():
        (fn / k).parent.mkdir(parents=True, exist_ok=True)
        (fn / k).write_text(v, encoding="utf-8")
    sdk = fn / "node_modules" / "@anthropic-ai" / "sdk"
    sdk.mkdir(parents=True)
    (sdk / "index.js").write_text(r"""
module.exports = class { constructor() { this.beta = { messages: { stream: () => {
  const evs = ["Use a ", "partitions_def."].map((t) => ({ type: "content_block_delta", delta: { type: "text_delta", text: t } }));
  return { [Symbol.asyncIterator]: async function* () { yield* evs; }, finalMessage: async () => ({ model: "claude-x", stop_reason: "end_turn" }) };
} } }; } };
""", encoding="utf-8")
    script = r"""
const crypto = require("crypto");
const writes = [];
const kb = require("./api/_kb.js");
const fake = { query: async (sql, params) => {
  writes.push([sql.replace(/\s+/g, " ").trim(), params || []]);
  if (/embedding <=>/.test(sql)) return { rows: [{ chunk_id: "c1", document: "doc", metadata: { url: "u" }, distance: 0.1 }] };
  return { rows: [] };
}, connect: async () => ({ query: fake.query, release: () => {} }) };
kb.db = () => fake;
global.fetch = async () => ({ ok: true, json: async () => ({ data: [{ embedding: [0.1, 0.2] }] }) });
process.env.OPENAI_API_KEY = "k"; process.env.SIGNIN_SESSION_SECRET = "s".repeat(40);
const p = Buffer.from(JSON.stringify({ e: "Ann@Example.com", x: Math.floor(Date.now() / 1000) + 600 })).toString("base64url");
const cookie = "__Host-signin=" + p + "." + crypto.createHmac("sha256", process.env.SIGNIN_SESSION_SECRET).update(p).digest("base64url");
const req = { method: "POST", headers: { cookie, origin: "https://chat.example.com" }, body: { question: "How do I partition?" } };
const res = { out: "", setHeader() {}, writeHead() {}, write(s) { this.out += s; }, end() { this.ended = true; },
  status() { return { json: (o) => { throw new Error(JSON.stringify(o)); } }; } };
require("./api/ask.js")(req, res).then(() => {
  const row = writes.find(([sql]) => /INSERT INTO "public"."askdagster_answer_log"/.test(sql));
  console.log(JSON.stringify({ ended: res.ended, created: writes.some(([sql]) => /CREATE TABLE IF NOT EXISTS "public"."askdagster_answer_log"/.test(sql)),
    params: row && row[1] }));
});
"""
    out = json.loads(subprocess.run([node, "-e", script], cwd=fn, capture_output=True, text=True, check=True, encoding="utf-8").stdout)
    assert out["ended"] and out["created"]
    answer_id, asked_by, question, answer, receipt_ids, model, error, ms, ref = out["params"]
    assert answer_id.startswith("web-") and asked_by == "ann@example.com"
    assert (question, answer, model, error, ref) == ("How do I partition?", "Use a partitions_def.", "claude-x", None, "https://chat.example.com")
    assert len(json.loads(receipt_ids)) == 1 and isinstance(ms, int)

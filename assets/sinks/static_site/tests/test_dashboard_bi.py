"""site_type dashboard, BI features: period over period, text tiles, conditional formatting, top N + Other."""
import json
import re

import pandas as pd
import pytest


def _rows():
    return pd.DataFrame({
        "day": pd.date_range("2026-10-01", periods=60, freq="D", tz="UTC"),
        "product": [f"P{i % 9}" for i in range(60)],
        "revenue": [float(i) for i in range(60)],
        "status": ["ok", "refunded"] * 30,
    })


def _build(mod, tmp_path, tiles, **dash):
    dash.setdefault("time_column", "day")
    comp = mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                                   dashboard={"tiles": tiles, **dash})
    comp.write(_rows())
    html = (tmp_path / "s" / "index.html").read_text(encoding="utf-8")
    return html, json.loads(re.search(r'id="dashcfg">(.*?)</script>', html, re.S).group(1))


def test_existing_tiles_get_no_new_settings(mod, tmp_path):
    _, cfg = _build(mod, tmp_path, [{"title": "Revenue", "kind": "number", "value": "revenue"}, {"title": "By product", "kind": "bar", "x": "product"}])
    for t in cfg["tiles"]:
        assert not {"compare", "compare_window", "good", "format_rules", "top_n", "text"} & set(t)


def test_bi_settings_reach_the_page(mod, tmp_path):
    tiles = [{"title": "Notes", "kind": "text", "text": "## Hi\n- **bold**"},
             {"title": "Revenue", "kind": "number", "value": "revenue", "compare": "previous_period", "good": "down", "compare_window": "month",
              "format_rules": [{"op": ">", "value": 100, "color": "bad", "background": "#fde2e1"}]},
             {"title": "Per day", "kind": "line", "x": "day", "value": "revenue", "compare": "1y"},
             {"title": "Top products", "kind": "bar", "x": "product", "top_n": 3},
             {"title": "Rows", "kind": "table", "format_rules": [{"column": "status", "op": "=", "value": "refunded", "color": "warn"}]}]
    html, cfg = _build(mod, tmp_path, tiles)
    t = cfg["tiles"]
    assert t[0]["text"].startswith("## Hi") and t[1]["compare"] == "previous_period" and t[1]["good"] == "down"
    assert t[1]["format_rules"][0] == {"op": ">", "value": 100.0, "color": "bad", "background": "#fde2e1"}
    assert t[2]["compare"] == "1y" and t[3]["top_n"] == 3 and t[4]["format_rules"][0]["value"] == "refunded"
    for fn in ("function compareOf", "function changeOf", "function ruleFor", "function otherLabel", "function mdHtml"):
        assert fn in html


@pytest.mark.parametrize("tile, dash, msg", [
    ({"kind": "text"}, {}, "needs text"),
    ({"kind": "pie", "x": "product", "compare": "1y"}, {}, "number, line, bar and area"),
    ({"kind": "number", "compare": "lastweek"}, {}, "previous_period or an offset"),
    ({"kind": "number", "compare": "7d"}, {"time_column": None}, "needs dashboard.time_column"),
    ({"kind": "bar", "x": "product", "compare": "7d"}, {}, "needs x: day"),
    ({"kind": "bar", "x": "product", "top_n": 0}, {}, "top_n is 1-100"),
    ({"kind": "number", "format_rules": [{"op": ">", "value": 1, "color": "red; background:url(x)"}]}, {}, "good, bad, warn"),
    ({"kind": "number", "format_rules": [{"op": "between", "value": 1}]}, {}, "needs value2"),
    ({"kind": "number", "format_rules": [{"op": ">", "value": "abc"}]}, {}, "numeric value"),
])
def test_bi_settings_are_checked(mod, tmp_path, tile, dash, msg):
    dash = {"time_column": "day", **dash}
    with pytest.raises(ValueError, match=msg):
        mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                                dashboard={"tiles": [{"title": "t", **tile}], **{k: v for k, v in dash.items() if v is not None}})


def test_format_rule_columns_are_sent(mod, tmp_path):
    comp = mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                                   dashboard={"tiles": [{"title": "t", "kind": "table", "columns": ["day"],
                                                         "format_rules": [{"column": "status", "op": "=", "value": "ok", "color": "good"}]}]})
    assert "status" in comp._dashboard_columns()


def test_drill_and_cascading_filters_reach_the_page(mod, tmp_path):
    html, cfg = _build(mod, tmp_path, [{"title": "By product", "kind": "bar", "x": "product"}], drill=True,
                       filters=[{"column": "status"}, {"column": "product", "depends_on": ["status", "day"]}])
    assert cfg["drill"] is True and cfg["filters"][1]["depends_on"] == ["status", "day"] and "depends_on" not in cfg["filters"][0]
    for fn in ("function drillMenu", "function showRows", "function drillBy", "function cascadeValues", "var CLICK = "):
        assert fn in html


def test_drill_is_off_unless_asked(mod, tmp_path):
    _, cfg = _build(mod, tmp_path, [{"title": "By product", "kind": "bar", "x": "product"}], filters=[{"column": "status"}])
    assert "drill" not in cfg and "depends_on" not in cfg["filters"][0]


@pytest.mark.parametrize("filters", [
    [{"column": "product", "depends_on": ["product"]}],
    [{"column": "product", "depends_on": ["status"]}],
])
def test_depends_on_names_other_filters(mod, tmp_path, filters):
    with pytest.raises(ValueError, match="depends_on"):
        mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                                dashboard={"time_column": "day", "filters": filters, "tiles": [{"title": "t", "kind": "number"}]})


def test_editable_page_gets_the_tile_schema(mod, tmp_path):
    html, cfg = _build(mod, tmp_path, [{"title": "By product", "kind": "bar", "x": "product"}], editable=True)
    assert cfg["editable"] is True and "compare" in cfg["tile_keys"] and "text" in cfg["tile_kinds"] and cfg["tile_defaults"]["width"] == 2
    for fn in ("function setEditing", "function commitLayout", "function tilesYaml", "function cleanTile", 'p.set("L"'):
        assert fn in html
    _, plain = _build(mod, tmp_path, [{"title": "By product", "kind": "bar", "x": "product"}])
    assert "editable" not in plain and "tile_keys" not in plain


@pytest.mark.skipif(not __import__("shutil").which("node"), reason="needs node")
def test_export_yaml_round_trips(mod, tmp_path):
    """Export YAML (the page's tilesYaml) reads back as the same tiles, and the component accepts them."""
    import subprocess
    import yaml
    js = mod.DASHBOARD_JS
    code = js[js.index("  function yScalar"):js.index("  function exportYaml")]
    tiles = [{"title": "Revenue: total", "kind": "number", "value": "revenue", "compare": "1y", "width": 1,
              "format_rules": [{"op": ">", "value": 0.5, "color": "bad"}]},
             {"title": "yes", "kind": "bar", "x": "product", "top_n": 3, "where": {"status": ["ok", "no"]}, "bucket": "day"},
             {"title": "Notes", "kind": "text", "text": "## Hi\n- one: two\n- **three** #4"}]
    script = tmp_path / "y.js"
    script.write_text("var C = {tile_defaults: {bucket: 'day', width: 2, kind: 'bar'}};\n" + code +
                      f"\nprocess.stdout.write(tilesYaml({json.dumps(tiles)}));\n", encoding="utf-8")
    out = subprocess.run(["node", str(script)], capture_output=True, text=True, timeout=60, check=True, encoding="utf-8").stdout
    back = yaml.safe_load(out)["tiles"]
    tiles[1].pop("bucket")  # equal to its default, so left out
    assert back == tiles
    mod.StaticSiteComponent(asset_name="d", site_type="dashboard", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                            dashboard={"time_column": "day", "tiles": back})


# ---- Ask: a question in plain English -> a tile, through api/dash_ask with the host's key

def test_ask_is_off_unless_set(mod, tmp_path):
    _, cfg = _build(mod, tmp_path, [{"title": "Revenue", "kind": "number", "value": "revenue"}])
    assert "ask" not in cfg and "editable" not in cfg and "tile_keys" not in cfg
    assert not (tmp_path / "s" / "api").exists() and not (tmp_path / "s" / "package.json").exists()


def test_ask_writes_the_function_and_keeps_the_key_off_the_page(mod, tmp_path):
    html, cfg = _build(mod, tmp_path, [{"title": "Revenue", "kind": "number", "value": "revenue"}],
                       ask={"anthropic_api_key_env_var": "DASH_ANTHROPIC_KEY", "placeholder": "Ask me"})
    assert cfg["ask"] == {"endpoint": "api/dash_ask", "placeholder": "Ask me", "max_question_chars": 500}
    assert cfg["editable"] is True and "kind" in cfg["tile_keys"]
    assert "DASH_ANTHROPIC_KEY" not in html and "claude-opus" not in html and "function cleanTile" in html
    s = tmp_path / "s"
    core = (s / "api" / "_dashask.js").read_text(encoding="utf-8")
    conf = json.loads(re.search(r"const CFG = (\{.*?\n\});", core, re.S).group(1))
    assert conf["anthropic_api_key_env_var"] == "DASH_ANTHROPIC_KEY" and conf["model"] == "claude-opus-5-5" and conf["effort"] == "low"
    assert sorted(conf["columns"]) == ["day", "product", "revenue", "status"] and "links" not in conf["tile_keys"]
    assert "- product (text): values P0, P1" in conf["system"] and "- revenue (number): from 0.0 to 59.0" in conf["system"]
    assert "use x: day with bucket" in conf["system"] and "- top_n (integer)" in conf["system"]
    assert (s / "api" / "dash_ask.js").exists() and (s / "netlify" / "functions" / "dash_ask.mjs").exists()
    assert json.loads((s / "package.json").read_text(encoding="utf-8"))["dependencies"] == {"@anthropic-ai/sdk": "^1.20.0"}
    assert json.loads((s / "vercel.json").read_text(encoding="utf-8"))["functions"]["api/dash_ask.js"]["maxDuration"] == 60


@pytest.mark.parametrize("ask,dash,msg", [
    ({"anthropic_api_key_env_var": "sk-ant-abc123"}, {}, "env var NAME"),
    ({"max_tokens": 10}, {}, "max_tokens"),
    ({}, {"editable": False}, "leave editable unset"),
])
def test_ask_settings_are_checked(mod, tmp_path, ask, dash, msg):
    with pytest.raises(ValueError, match=msg):
        _build(mod, tmp_path, [{"title": "Revenue", "kind": "number", "value": "revenue"}], ask=ask, **dash)


def test_ask_on_a_subpage_is_refused(mod, tmp_path):
    dash = {"tiles": [{"title": "Revenue", "kind": "number", "value": "revenue"}], "ask": {}}
    with pytest.raises(ValueError, match="home page"):
        mod.StaticSiteComponent(asset_name="d", site_type="pages", upstream_asset_key="rows", output_dir=str(tmp_path / "s"),
                                pages=[{"path": "", "label": "Home", "site_type": "workbook"},
                                       {"path": "dash", "label": "Dash", "site_type": "dashboard", "dashboard": dash}])


def test_ask_shares_package_json_with_live(mod, tmp_path):
    comp = mod.StaticSiteComponent(asset_name="d", site_type="dashboard", output_dir=str(tmp_path / "s"),
                                   dashboard={"tiles": [{"title": "Revenue", "kind": "number", "value": "revenue"}], "time_column": "day",
                                              "live": {"table": "sales"}, "ask": {}})
    files = comp.dashboard_function_files()
    assert json.loads(files["package.json"])["dependencies"] == {"pg": "^8.13.0", "@anthropic-ai/sdk": "^1.20.0"}
    assert {"api/dash.js", "api/dash_ask.js", "api/_dashask.js"} <= set(files)


_FAKE_SDK = r"""
const calls = [];
class Anthropic {
  constructor(o) { this.beta = { messages: { create: async (req) => { calls.push(req); return reply(req); } } }; }
}
function reply(req) {
  const q = String(req.messages[0].content), retry = req.messages.length > 1;
  const say = (t) => ({ model: req.model, stop_reason: "end_turn", content: [{ type: "thinking", thinking: "" }, { type: "text", text: JSON.stringify(t) }] });
  if (q.includes("weather")) return say({ error: "No weather here." });
  if (q.includes("refuse")) return { model: req.model, stop_reason: "refusal", content: [] };
  if (q.includes("bogus") && !retry) return say({ title: "By colour", kind: "bar", x: "colour", link: 1 });
  if (q.includes("twice")) return say({ title: "By colour", kind: "bar", x: "colour" });
  return say({ title: "Revenue by product", kind: "bar", x: "product", value: "revenue", agg: "sum", where: { status: "ok" }, width: 9 });
}
module.exports = Anthropic; module.exports.calls = calls;
"""


@pytest.mark.skipif(not __import__("shutil").which("node"), reason="needs node")
def test_ask_function_checks_the_tile(mod, tmp_path):
    import subprocess
    _build(mod, tmp_path, [{"title": "Revenue", "kind": "number", "value": "revenue"}], ask={})
    s = tmp_path / "s"
    sdk = s / "node_modules" / "@anthropic-ai" / "sdk"
    sdk.mkdir(parents=True)
    (sdk / "index.js").write_text(_FAKE_SDK, encoding="utf-8")
    script = s / "run.js"
    script.write_text(r"""
process.env.ANTHROPIC_API_KEY = "k";
const handler = require("./api/dash_ask.js"), calls = require("@anthropic-ai/sdk").calls;
const call = (method, body, headers) => new Promise((resolve) => {
  const res = { headers: {}, setHeader(k, v) { this.headers[k] = v; }, end(b) { resolve({ status: this.statusCode, body: JSON.parse(b) }); } };
  handler({ method, body, headers: Object.assign({ host: "site.test" }, headers || {}) }, res);
});
(async () => {
  const out = {};
  out.ok = await call("POST", { question: "revenue by product" }, { origin: "https://site.test" });
  out.retry = await call("POST", { question: "bogus" });
  out.twice = await call("POST", { question: "twice" });
  out.declined = await call("POST", { question: "weather" });
  out.refused = await call("POST", { question: "refuse" });
  out.empty = await call("POST", { question: " " });
  out.long = await call("POST", { question: "x".repeat(501) });
  out.other_site = await call("POST", { question: "revenue" }, { origin: "https://evil.test" });
  out.get = await call("GET", {});
  out.first_call = { system_cached: calls[0].system[0].cache_control.type, effort: calls[0].output_config.effort, fallbacks: calls[0].fallbacks,
                     retry_kept_thinking: calls[2].messages[1].content[0].type, retry_says: calls[2].messages[2].content };
  console.log(JSON.stringify(out));
})();
""", encoding="utf-8")
    out = json.loads(subprocess.run(["node", str(script)], capture_output=True, text=True, timeout=60, check=True, cwd=s, encoding="utf-8").stdout)
    assert out["ok"]["status"] == 200
    assert out["ok"]["body"]["tile"] == {"title": "Revenue by product", "kind": "bar", "x": "product", "value": "revenue", "agg": "sum",
                                         "where": {"status": "ok"}, "width": 4}
    assert out["retry"]["status"] == 200 and out["retry"]["body"]["tile"]["x"] == "product"
    assert out["twice"]["status"] == 502 and "is not a column" in out["twice"]["body"]["error"]
    assert out["declined"] == {"status": 422, "body": {"error": "No weather here."}}
    assert out["refused"]["status"] == 422 and out["empty"]["status"] == 400 and out["long"]["status"] == 400
    assert out["other_site"]["status"] == 403 and out["get"]["status"] == 405
    fc = out["first_call"]
    assert fc["system_cached"] == "ephemeral" and fc["effort"] == "low" and fc["fallbacks"] == "default"
    assert fc["retry_kept_thinking"] == "thinking" and "unknown setting link" in fc["retry_says"] and "colour" in fc["retry_says"]

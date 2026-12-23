"""Rendering, merging the document with per-item rows and charts, history, and a real Dagster materialization."""
import datetime as dt
import json

import pandas as pd
import pytest

DOC = {
    "title": "META & NVDA Daily Insights",
    "summary": "Both names **up** on AI capex news.",
    "headline_metrics": [{"label": "Market mood", "value": "Risk-on", "delta": "+0.8%"}],
    "items": [
        {"key": "META", "title": "Meta Platforms", "badge": "HOLD", "summary": "Strong ads, rich valuation.",
         "sections": [{"heading": "Analyst recommendations", "body": "Consensus Buy, PT $780.",
                       "bullets": ["MS raised PT", "[Reuters](https://www.reuters.com/x)"]},
                      {"heading": "Social sentiment", "body": "Mostly bullish."}],
         "sources": [{"url": "https://www.reuters.com/x"}]},
        {"key": "nvda", "title": "NVIDIA", "badge": "BUY", "sections": [{"heading": "Emerging trends", "bullets": ["Blackwell ramp"]}]},
    ],
    "footer": "Not financial advice.",
}


def _png(tmp_path, name):
    import base64
    p = tmp_path / name
    p.write_bytes(base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg=="))
    return str(p)


def test_parse_document_shapes(mod):
    assert mod.parse_document(DOC)["title"] == DOC["title"]
    assert mod.parse_document({"text": "```json\n" + json.dumps(DOC) + "\n```"})["items"][0]["key"] == "META"
    assert mod.parse_document({"text": "x", "extracted": {"items": []}}) == {"items": []}
    with pytest.raises(ValueError, match="extract"):
        mod.parse_document("no json here")


def test_render_merges_rows_charts_and_escapes(mod, tmp_path):
    rows = pd.DataFrame([
        {"symbol": "META", "close": 712.3, "change_pct": 1.234, "signal": "bullish", "rsi": 61.2, "chart_path": _png(tmp_path, "m.png")},
        {"symbol": "NVDA", "close": 181.9, "change_pct": -0.5, "signal": "neutral", "rsi": 48.0, "chart_path": None},
        {"symbol": "AAPL", "close": 230.0, "change_pct": 0.0, "signal": "neutral", "rsi": 50.0, "chart_path": None},
    ])
    doc = json.loads(json.dumps(DOC))
    doc["items"][0]["summary"] = "<script>alert(1)</script>"
    c = mod.HtmlDashboardComponent(asset_name="d", output_dir=str(tmp_path / "site"), content_asset_key="a",
                                   item_data={"upstream_asset_key": "bars", "metrics_columns": ["close", "change_pct", "signal", "rsi"],
                                              "metric_labels": {"change_pct": "Change"}},
                                   tables=[{"upstream_asset_key": "bars", "title": "Signals", "columns": ["symbol", "signal"]}])
    out = c.write(doc, rows, [rows], now=dt.datetime(2026, 12, 10, 9, 0))
    html = (tmp_path / "site" / "index.html").read_text(encoding="utf-8")
    assert out["items"] == 3 and out["files"] == ["index.html", "archive/2026-12-10.html", "data.json"]
    assert "META &amp; NVDA Daily Insights" in html and "<strong>up</strong>" in html
    assert "&lt;script&gt;" in html and "<script>alert" not in html
    assert 'class="badge tone-neutral">HOLD' in html and 'class="badge tone-positive">BUY' in html
    assert "+1.23%" in html and "Change" in html and "data:image/png;base64," in html
    assert '<a href="https://www.reuters.com/x" target="_blank" rel="noopener">Reuters</a>' in html
    assert ">reuters.com<" in html  # source without a title shows its host
    assert "AAPL" in html  # a row with no document item still gets a card
    assert "<th>signal</th>" in html and "Not financial advice." in html
    data = json.loads((tmp_path / "site" / "data.json").read_text(encoding="utf-8"))
    assert "chart" not in data["items"][0] and data["items"][0]["data_metrics"][0]["value"] == "712.30"


def test_same_layout_every_day_and_history_links(mod, tmp_path):
    c = mod.HtmlDashboardComponent(asset_name="d", output_dir=str(tmp_path), content_asset_key="a", history_links=2)
    pages = []
    for day in (8, 9, 10):
        c.write(DOC, now=dt.datetime(2026, 12, day, 9, 0))
        pages.append((tmp_path / "index.html").read_text(encoding="utf-8"))
    strip = lambda h: h.split("<header>")[0]  # noqa: E731 -- the <style> block is the look
    assert strip(pages[0]) == strip(pages[2])
    assert 'href="archive/2026-12-09.html"' in pages[2] and 'href="archive/2026-12-08.html"' in pages[2]
    assert 'href="archive/2026-12-10.html"' not in pages[2]
    archived = (tmp_path / "archive" / "2026-12-10.html").read_text(encoding="utf-8")
    assert 'href="2026-12-09.html"' in archived


def test_custom_template_and_validation(mod, tmp_path):
    tpl = tmp_path / "t.html.j2"
    tpl.write_text("<h1>{{ title }}</h1>{% for i in items %}<p>{{ i.title }}:{{ i.badge }}</p>{% endfor %}", encoding="utf-8")
    c = mod.HtmlDashboardComponent(asset_name="d", output_dir=str(tmp_path / "o"), content_asset_key="a",
                                   template_path=str(tpl), keep_history=False, write_json=False)
    c.write(DOC)
    assert (tmp_path / "o" / "index.html").read_text(encoding="utf-8") == "<h1>META &amp; NVDA Daily Insights</h1><p>Meta Platforms:HOLD</p><p>NVIDIA:BUY</p>"
    with pytest.raises(Exception, match="at least one"):
        mod.HtmlDashboardComponent(asset_name="d", output_dir="x")


def test_materializes_from_upstream_assets(mod, tmp_path):
    import dagster as dg

    @dg.asset(name="analysis")
    def analysis():
        return {"text": json.dumps(DOC)}

    @dg.asset(name="technicals")
    def technicals():
        return pd.DataFrame([{"symbol": "META", "close": 700.0, "change_pct": 0.4, "chart_path": None}])

    comp = mod.HtmlDashboardComponent(asset_name="dashboard", output_dir=str(tmp_path / "site"), content_asset_key="analysis",
                                      item_data={"upstream_asset_key": "technicals"})
    defs = comp.build_defs(None)
    result = dg.materialize([analysis, technicals, *defs.assets], resources={"io_manager": dg.mem_io_manager})
    assert result.success
    value = result.output_for_node("dashboard")
    assert value["items"] == 2 and (tmp_path / "site" / "index.html").exists()


def test_template_file_is_the_builtin_template(mod):
    import pathlib
    published = pathlib.Path(mod.__file__).resolve().parent / "template.html.j2"
    assert published.read_text(encoding="utf-8") == mod.BUILTIN_TEMPLATE, "regenerate template.html.j2 from BUILTIN_TEMPLATE"


def test_style_overrides_and_interactive_series(mod, tmp_path):
    bars = pd.DataFrame([{"symbol": "META", "timestamp": pd.Timestamp("2026-12-01") + pd.Timedelta(days=i), "close": 700 + i,
                          "sma_20": 690 + i / 2} for i in range(5)])
    c = mod.HtmlDashboardComponent(asset_name="d", output_dir=str(tmp_path), content_asset_key="a", theme="light",
                                   colors={"bg": "#0a1f44", "accent": "#ff6600"}, font_family='"IBM Plex Sans", sans-serif',
                                   custom_css=".card{border-radius:4px}",
                                   item_series={"upstream_asset_key": "bars", "y_columns": ["close", "sma_20"], "last_n": 3})
    c.write(DOC, series_rows=bars)
    html = (tmp_path / "index.html").read_text(encoding="utf-8")
    assert "--bg:#0a1f44" in html and "--accent:#ff6600" in html and "--panel:#ffffff" in html  # light theme + overrides
    assert '--font:"IBM Plex Sans", sans-serif' in html and ".card{border-radius:4px}" in html
    assert "chart.umd.min.js" in html and 'data-series-id="series-1"' in html
    payload = html.split('id="series-1">')[1].split("</script>")[0]
    series = json.loads(payload)
    assert series["labels"] == ["2026-12-03", "2026-12-04", "2026-12-05"] and [d["label"] for d in series["datasets"]] == ["Close", "SMA 20"]
    with pytest.raises(Exception, match="unknown colors"):
        mod.HtmlDashboardComponent(asset_name="d", output_dir="x", content_asset_key="a", colors={"background": "#000"})
    with pytest.raises(Exception, match="can't contain"):
        mod.HtmlDashboardComponent(asset_name="d", output_dir="x", content_asset_key="a", custom_css="</style><script>")


def test_template_url_fetched_each_run(mod, tmp_path, monkeypatch):
    seen = []

    def fake(url, token_env_var=None):
        seen.append((url, token_env_var))
        return "<p>{{ title }} from GitHub</p>"

    monkeypatch.setattr(mod, "fetch_template", fake)
    c = mod.HtmlDashboardComponent(asset_name="d", output_dir=str(tmp_path), content_asset_key="a", keep_history=False,
                                   template_url="https://raw.githubusercontent.com/me/site/main/template.html.j2",
                                   template_token_env_var="GITHUB_TOKEN")
    c.write(DOC)
    assert (tmp_path / "index.html").read_text(encoding="utf-8") == "<p>META &amp; NVDA Daily Insights from GitHub</p>"
    assert seen == [("https://raw.githubusercontent.com/me/site/main/template.html.j2", "GITHUB_TOKEN")]
    with pytest.raises(Exception, match="https"):
        mod.HtmlDashboardComponent(asset_name="d", output_dir="x", content_asset_key="a", template_url="http://x/t.j2")


def test_theme_auto_toggle_and_layouts(mod, tmp_path):
    c = mod.HtmlDashboardComponent(asset_name="d", output_dir=str(tmp_path), content_asset_key="a", theme="auto", theme_toggle=True,
                                   colors={"bg": "#0a1630"}, alt_colors={"bg": "#fdfaf3"}, layout="columns")
    c.write(DOC)
    html = (tmp_path / "index.html").read_text(encoding="utf-8")
    root = html.split(":root{")[1].split("}")[0]
    assert "--bg:#0a1630" in root  # auto starts dark, with colors applied
    assert 'html[data-theme="light"]{--bg:#fdfaf3' in html and "prefers-color-scheme: light" in html
    assert 'id="theme-btn"' in html and 'localStorage.getItem("dashboard-theme")' in html and "(true && window" in html
    assert "grid-template-columns:repeat(2,minmax(0,1fr))" in html
    assert "&#34;" not in html.split("<script>")[-1]  # nothing escaped inside the page script

    c2 = mod.HtmlDashboardComponent(asset_name="d", output_dir=str(tmp_path / "s"), content_asset_key="a", layout="stack")
    c2.write(DOC)
    html2 = (tmp_path / "s" / "index.html").read_text(encoding="utf-8")
    assert ".grid .card-body{display:grid" in html2 and 'id="theme-btn"' not in html2 and "prefers-color-scheme" not in html2
    with pytest.raises(Exception, match="unknown colors"):
        mod.HtmlDashboardComponent(asset_name="d", output_dir="x", content_asset_key="a", alt_colors={"background": "#000"})


def test_records_reads_polars_and_pandas_alike(mod):
    pl = pytest.importorskip("polars")
    data = {"region": ["North", "South"], "revenue": [10.5, 7.0]}
    assert mod._records(pl.DataFrame(data)) == mod._records(pd.DataFrame(data))

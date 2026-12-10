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

import importlib.util
import pathlib

import pandas as pd
import pytest

HERE = pathlib.Path(__file__).resolve().parent.parent


@pytest.fixture(scope="module")
def mod():
    spec = importlib.util.spec_from_file_location("pdf_report_component", HERE / "component.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


DOC = {
    "title": "Q3 Vendor Review", "subtitle": "Prepared for Finance",
    "summary": "Spend rose **12%**; two vendors drove most of it.",
    "metrics": [{"label": "Spend", "value": "$1.2M", "delta": "+12%", "tone": "negative"}],
    "sections": [{"heading": "Findings", "body": "See [the dashboard](https://example.com/x).", "bullets": ["Acme up 30%"]},
                 {"heading": "Appendix", "page_break": True, "table": {"columns": ["a"], "rows": [["1"]]}}],
    "footer": "Internal only.",
}
DF = pd.DataFrame({"vendor": ["Acme", "Globex", "<script>"], "spend": [500000.0, 250000.5, 1.0]})


def test_template_file_is_the_builtin_template(mod):
    assert (HERE / "template.html.j2").read_text(encoding="utf-8") == mod.REPORT_TEMPLATE


def test_report_html_from_document_and_dataframe(mod):
    c = mod.PdfReportComponent(asset_name="r", upstream_asset_key="spend", file_path="x.pdf", template="report",
                               content_asset_key="doc", accent="#ff6600", colors={"panel": "#fff7ed"},
                               font_family="Georgia, serif", table_title="Spend by vendor", max_table_rows=2, page_size="A4")
    html = c.report_html(DF, {"text": "```json\n" + __import__("json").dumps(DOC) + "\n```"})
    assert "<h1>Q3 Vendor Review</h1>" in html and "eyebrow\">Prepared for Finance" in html
    assert "<strong>12%</strong>" in html and '<a href="https://example.com/x">the dashboard</a>' in html
    assert 'kpi' in html and 'tone-negative">+12%' in html
    assert 'class="sec break"' in html and "size:A4" in html and "max-width:210mm" in html
    assert "--accent:#ff6600" in html and "--panel:#fff7ed" in html and "--font:Georgia, serif" in html
    assert "<h2>Spend by vendor</h2>" in html and "500,000.00" in html and "Showing 2 of 3 rows." in html
    assert "<script>" not in html.split("<body>")[1]  # cell values are escaped
    assert "Internal only." in html and 'counter(pages)' in html


def test_report_without_content_uses_fields(mod):
    c = mod.PdfReportComponent(asset_name="r", upstream_asset_key="spend", file_path="x.pdf", template="report",
                               title="Daily spend", summary="Plain summary.", include_table=False)
    html = c.report_html(DF)
    assert "<h1>Daily spend</h1>" in html and "Plain summary." in html and "<table>" not in html


def test_validation(mod):
    base = dict(asset_name="r", upstream_asset_key="s", file_path="x.pdf")
    for bad, msg in [({"template": "fancy"}, "template must be"), ({"template": "template_html"}, "needs html_template"),
                     ({"template": "report", "colors": {"bg": "#000"}}, "unknown colors"),
                     ({"template": "report", "custom_css": "</style>"}, "can't contain"),
                     ({"template": "report", "template_url": "http://x"}, "https"),
                     ({"content_asset_key": "d"}, "only used with template='report'")]:
        with pytest.raises(Exception, match=msg):
            mod.PdfReportComponent(**base, **bad)


def test_template_url_is_fetched(mod, monkeypatch):
    seen = []
    monkeypatch.setattr(mod, "fetch_template", lambda url, tok=None: seen.append((url, tok)) or "<p>{{ title }}|{{ accent }}</p>")
    c = mod.PdfReportComponent(asset_name="r", upstream_asset_key="s", file_path="x.pdf", template="report",
                               template_url="https://raw.githubusercontent.com/o/r/main/report.html.j2", template_token_env_var="GITHUB_TOKEN")
    assert c.report_html(DF) == "<p>Report|#4f46e5</p>"
    assert seen == [("https://raw.githubusercontent.com/o/r/main/report.html.j2", "GITHUB_TOKEN")]


def test_materialize_with_content_input(mod, tmp_path, monkeypatch):
    import dagster as dg
    written = {}
    monkeypatch.setattr(mod, "_write_pdf_from_html", lambda html, path: written.update(html=html, path=path))

    @dg.asset
    def spend():
        return DF

    @dg.asset
    def doc():
        return {"text": "ignored", "extracted": DOC}

    c = mod.PdfReportComponent(asset_name="report", upstream_asset_key="spend", content_asset_key="doc",
                               file_path=str(tmp_path / "r.pdf"), template="report")
    defs = c.build_defs(None)
    res = dg.materialize([spend, doc, *defs.assets])
    assert res.success and written["path"].endswith("r.pdf") and "Q3 Vendor Review" in written["html"]

    only_doc = mod.PdfReportComponent(asset_name="memo", upstream_asset_key="", content_asset_key="doc",
                                      file_path=str(tmp_path / "m.pdf"), template="report")
    res = dg.materialize([doc, *only_doc.build_defs(None).assets])
    assert res.success and "Findings" in written["html"]

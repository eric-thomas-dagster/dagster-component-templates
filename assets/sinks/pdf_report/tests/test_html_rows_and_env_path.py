"""pdf_report: ${VAR} in file_path and template='html_rows' (Alteryx Render to PDF, one PDF per row).
weasyprint's own rendering is stubbed: these tests check which HTML goes to which path."""
import importlib.util
import pathlib

import dagster as dg
import pandas as pd

HERE = pathlib.Path(__file__).resolve().parent.parent


def _mod(monkeypatch, written):
    spec = importlib.util.spec_from_file_location("pdf_report_rows", HERE / "component.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    monkeypatch.setattr(m, "_write_pdf_from_html", lambda html, path: written.append((html, path)))
    return m


def _run(m, **kwargs):
    @dg.asset(name="src")
    def src():
        return pd.DataFrame({"id": [7, 8], "html": ["<p>a</p>", "<p>b</p>"], "out": ["x.pdf", "/abs/y.pdf"]})

    comp = m.PdfReportComponent(asset_name="pdfs", upstream_asset_key="src", template="html_rows", html_column="html", **kwargs)
    r = dg.materialize([src, *comp.build_defs(None).assets], resources={"io_manager": dg.InMemoryIOManager()})
    assert r.success
    return r.output_for_node("pdfs")


def test_one_pdf_per_row_from_template_with_env_var(monkeypatch):
    written = []
    m = _mod(monkeypatch, written)
    monkeypatch.setenv("PDF_OUT", "/reports")
    assert _run(m, file_path="${PDF_OUT}/inv_{id}.pdf") == ["/reports/inv_7.pdf", "/reports/inv_8.pdf"]
    assert written == [("<p>a</p>", "/reports/inv_7.pdf"), ("<p>b</p>", "/reports/inv_8.pdf")]


def test_path_from_column(monkeypatch):
    written = []
    m = _mod(monkeypatch, written)
    assert _run(m, file_path="/base/ignored.pdf", output_path_column="out") == ["/base/x.pdf", "/abs/y.pdf"]


def test_html_rows_needs_html_column(monkeypatch):
    m = _mod(monkeypatch, [])
    try:
        m.PdfReportComponent(asset_name="p", upstream_asset_key="s", file_path="a.pdf", template="html_rows")
    except Exception as e:
        assert "html_column" in str(e)
    else:
        raise AssertionError("expected a validation error")

"""The look of charts and files: brand color, readable colors, and pictures that hold together with awkward data."""
import importlib.util
import json
import sys
from pathlib import Path

import pytest

pytest.importorskip("matplotlib")


@pytest.fixture(scope="module")
def mod():
    spec = importlib.util.spec_from_file_location("report_tools_look", Path(__file__).parents[1] / "component.py")
    m = importlib.util.module_from_spec(spec)
    sys.modules["report_tools_look"] = m
    spec.loader.exec_module(m)
    return m


def _pixels(mod, tools, result):
    from PIL import Image
    path = mod.lookup_report_file(tools.files_dir, None, result["file_id"])["path"]
    im = Image.open(path).convert("RGB")
    return {"#%02x%02x%02x" % c for _, c in im.getcolors(maxcolors=10_000_000)}


def test_a_chart_is_drawn_in_the_accent_color(mod, tmp_path):
    tools = mod.ReportTools(str(tmp_path), accent_color="#b73")
    seen = _pixels(mod, tools, tools.call("make_chart", {"labels": ["a", "b"], "values": [3, 2]}))
    assert "#bb7733" in seen and "#4136d1" not in seen


def test_colors_asked_for_win_and_a_wrong_one_is_a_clear_error(mod, tmp_path):
    tools = mod.ReportTools(str(tmp_path))
    assert "#16a34a" in _pixels(mod, tools, tools.call("make_chart", {"labels": ["a"], "values": [3], "colors": ["#16a34a"]}))
    assert "not a color code" in tools.call("make_chart", {"labels": ["a"], "values": [3], "colors": ["greenish"]})["error"]
    with pytest.raises(ValueError, match="accent_color"):
        mod.ReportTools(str(tmp_path), accent_color="blue-ish")


@pytest.mark.parametrize("accent", ["#4136d1", "#b87333", "#dc2626", "#16a34a", "#f2a600", "#db2777"])
def test_neighbouring_colors_stay_apart_for_color_blind_readers(mod, accent):
    palette = mod._chart_palette(accent)
    assert palette[0] == accent and len(palette) >= 6
    assert min(mod._apart(a, b) for a, b in zip(palette[:4], palette[1:4])) >= 8


def test_outcomes_get_red_and_green_and_other_names_do_not(mod):
    assert mod._status_colors(["failed", "success"]) == [mod._BAD, mod._GOOD]
    assert mod._status_colors(["failed", "orders"]) is None and mod._status_colors(["failed"]) is None


@pytest.mark.parametrize("value, unit, text", [
    (48210, None, "48,210"), (39120.5, "$", "$39,120.50"), (-4.2, "%", "-4.2%"), (1234567, None, "1.2M"), (0, None, "0"), (12.0, None, "12")])
def test_numbers_read_like_numbers(mod, value, unit, text):
    assert mod._show_number(value, unit) == text


def test_sizes_are_not_read_as_times(mod):
    """30 and 45 used to become 00:30 and 00:45 on 1 January 1970."""
    flats = [{"name": "Flats", "x": [30, 45, 60], "y": [1, 2, 3]}]
    assert mod._resolve_chart_series("scatter", flats, None, None, None, None, None)[3] is False
    seconds = [{"name": "Runs", "x": [1735689600, 1735693200], "y": [1, 2]}]
    assert mod._resolve_chart_series("auto", seconds, None, None, None, None, None)[3] is True


@pytest.mark.parametrize("args", [
    {"kind": "line", "series": [{"name": "a", "x": ["Jan", "Feb", "Mar"], "y": [1, None, 3]}, {"name": "b", "x": ["Jan", "Feb", "Mar"], "y": [2, 2, None]}]},
    {"kind": "line", "series": [{"name": f"team {i}", "x": ["a", "b"], "y": [i, i + 1]} for i in range(12)]},
    {"kind": "line", "series": [{"name": "one", "x": ["2026-12-01"], "y": [5]}]},
    {"kind": "bar", "labels": ["a", "b"], "values": [0, 0]},
    {"kind": "barh", "labels": ["a", "b"], "values": [-3, -8.5]},
    {"kind": "bar", "labels": [f"A department {i}" for i in range(15)], "values": list(range(15)), "x_label": "x"},
    {"kind": "bar_grouped", "series": [{"name": n, "x": ["Q1", "Q2"], "y": [1, -2]} for n in "ab"]},
    {"kind": "heatmap", "series": [{"name": "n", "x": ["a", "b"], "y": [5, -3]}, {"name": "s", "x": ["a", "c"], "y": [None, 2]}]},
    {"kind": "pie", "labels": ["a", "$5 & <b>"], "values": [5, 0.001], "title": "A long title " * 12, "subtitle": "and more " * 30},
])
def test_awkward_charts_are_drawn(mod, tmp_path, args):
    assert "error" not in mod.ReportTools(str(tmp_path)).call("make_chart", args)


@pytest.mark.parametrize("kind, items", [
    ("tiles", [{"label": "Revenue", "value": 148230, "unit": "$", "change": 14.2, "trend": [1, 2, 3]}, {"label": "State", "value": "Good", "note": "all week"}]),
    ("progress", [{"label": "Customers", "value": 820, "target": 1000}, {"label": "Nothing yet", "value": 0}]),
    ("funnel", [{"label": "Visited", "value": 500}, {"label": "Ordered", "value": 0}]),
    ("waterfall", [{"label": "Nov", "value": 10}, {"label": "Lost", "value": -14}, {"label": "Dec", "value": -4, "total": True}]),
    ("timeline", [{"label": "Build", "start": "2027-01-04", "end": "2027-02-01T10:00:00Z", "group": "a"}, {"label": "Open", "start": "2027-02-03", "group": "b"}]),
])
def test_infographics_are_drawn_and_fit_in_a_document(mod, tmp_path, kind, items):
    tools = mod.ReportTools(str(tmp_path))
    made = tools.call("make_infographic", {"kind": kind, "items": items, "title": "T", "subtitle": "S"})
    assert made.get("kind_used") == kind, made
    assert "error" not in tools.call("make_docx", {"sections": [{"chart_file_id": made["file_id"]}]})


@pytest.mark.parametrize("args, says", [
    ({"kind": "donut", "items": [{"label": "a", "value": 1}]}, "kind must be one of"),
    ({"kind": "tiles", "items": []}, "non-empty list"),
    ({"kind": "funnel", "items": [{"label": "a", "value": "many"}]}, "needs a number"),
    ({"kind": "timeline", "items": [{"label": "a", "start": "2027-02-01", "end": "2027-01-01"}]}, "ends before it starts"),
    ({"kind": "tiles", "items": [{"label": str(i), "value": 1} for i in range(9)]}, "at most 8"),
])
def test_infographic_mistakes_are_explained(mod, tmp_path, args, says):
    assert says in mod.ReportTools(str(tmp_path)).call("make_infographic", args)["error"]


def test_documents_wear_the_accent_color_and_the_logo(mod, tmp_path):
    for m in ("docx", "openpyxl", "pptx", "reportlab"):
        pytest.importorskip(m)
    from docx import Document
    from openpyxl import load_workbook
    from PIL import Image
    from pptx import Presentation
    logo = tmp_path / "logo.png"
    Image.new("RGB", (300, 80), "#123456").save(logo)
    tools = mod.ReportTools(str(tmp_path / "f"), accent_color="#b87333", logo_path=str(logo))

    def path(r):
        assert "error" not in r, r
        return mod.lookup_report_file(tools.files_dir, None, r["file_id"])["path"]
    table = {"columns": ["Product", "Revenue"], "rows": [["Lamp", "$48,210"], ["a < b & c", "$7"]]}
    path(tools.call("make_pdf", {"title": "T <b", "sections": [{"text": "1 < 2 & 3", "table": table}], "footer": "F"}))
    doc = Document(path(tools.call("make_docx", {"title": "T", "sections": [{"table": table}], "footer": "F"})))
    assert "b87333" in doc.element.xml and len(doc.inline_shapes) == 1 and doc.sections[0].footer.paragraphs[0].text == "F"
    ws = load_workbook(path(tools.call("make_xlsx", {"sheets": [{"name": "S", "columns": ["Order id", "Revenue"], "rows": [[12345, 48210]]}]})))["S"]
    assert ws["A1"].fill.fgColor.rgb.endswith("B87333") and ws.freeze_panes == "A2"
    assert ws["B2"].number_format == "#,##0" and ws["A2"].number_format == "General"  # an id is not an amount
    deck = Presentation(path(tools.call("make_pptx", {"title": "T", "slides": [{"title": "N", "table": table}]})))
    assert deck.slide_width > deck.slide_height * 1.7  # widescreen
    assert str(deck.slides[0].background.fill.fore_color.rgb) == "B87333"


def test_a_missing_logo_costs_nobody_their_report(mod, tmp_path):
    assert "error" not in mod.ReportTools(str(tmp_path), logo_path="/nowhere/logo.png").call("make_docx", {"title": "T"})


def test_the_settings_reach_the_tool_server(mod, tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "_this_module_name", lambda: "x")
    c = mod.ReportToolsServerComponent(files_dir=str(tmp_path), mcp_server_resource_key="files", accent_color="#B73", chart_colors=["#123456", "#abcdef"], logo_path="/l.png")
    env = c.build_defs(None).resources["files"].env
    made = {}
    monkeypatch.setattr(mod, "build_mcp_server", lambda tools: made.update(t=tools) or type("S", (), {"run": lambda self, transport: None})())
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    mod.main()
    assert (made["t"].accent_color, made["t"].chart_colors, made["t"].logo_path) == ("#bb7733", ["#123456", "#abcdef"], "/l.png")
    with pytest.raises(ValueError, match="accent_color"):
        mod.ReportToolsServerComponent(files_dir=str(tmp_path), accent_color="nice blue").build_defs(None)


def test_schema_has_the_new_settings():
    attributes = json.loads((Path(__file__).parents[1] / "schema.json").read_text(encoding="utf-8"))["attributes"]
    assert {"accent_color", "chart_colors", "logo_path"} <= set(attributes)


def test_the_companys_font_files_are_used_in_charts_and_pdfs(mod, tmp_path):
    import re
    import zlib

    matplotlib = pytest.importorskip("matplotlib")
    pytest.importorskip("reportlab")
    from matplotlib import font_manager

    for name in ("DejaVuSerif.ttf", "DejaVuSerif-Bold.ttf", "DejaVuSerif-Italic.ttf"):
        (tmp_path / name).write_bytes((Path(matplotlib.get_data_path()) / "fonts" / "ttf" / name).read_bytes())
    files = [str(tmp_path / n) for n in ("DejaVuSerif-Bold.ttf", "DejaVuSerif-Italic.ttf", "DejaVuSerif.ttf")]
    tools = mod.ReportTools(str(tmp_path / "out"), font_family="DejaVu Serif", font_files=files)
    made = tools.call("make_pdf", {"title": "Spring", "sections": [{"heading": "Sales", "text": "Up <b>a lot</b>."}]})
    data = Path(mod.lookup_report_file(tools.files_dir, None, made["file_id"])["path"]).read_bytes()
    assert b"DejaVuSerif-Bold" in data and re.search(rb"\+DejaVuSerif\b(?!-)", data) and b"DejaVuSerif-Italic" not in data
    assert "error" not in tools.call("make_chart", {"labels": ["a", "b"], "values": [3, 2]})
    assert files[2] in {f.fname for f in font_manager.fontManager.ttflist}


def test_a_font_file_that_cannot_be_read_costs_nobody_their_pdf(mod, tmp_path):
    pytest.importorskip("reportlab")
    (tmp_path / "Brand.ttf").write_bytes(b"not a font")
    made = mod.ReportTools(str(tmp_path / "out"), font_files=[str(tmp_path / "Brand.ttf"), str(tmp_path / "gone.ttf")]).call("make_pdf", {"title": "x", "sections": [{"text": "y"}]})
    assert "error" not in made

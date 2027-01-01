"""Your own PowerPoint, Word, Excel and letterhead files, filled in."""
import importlib.util
import json
import zipfile
from pathlib import Path

import pytest

pytest.importorskip("pptx")

spec = importlib.util.spec_from_file_location("report_tools_templates", Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def deck(path):
    """Two title pages, a chart page, a table page and a page with a picture box and {{markers}}."""
    from pptx import Presentation
    from pptx.chart.data import CategoryChartData
    from pptx.dml.color import RGBColor
    from pptx.enum.chart import XL_CHART_TYPE
    from pptx.util import Inches, Pt

    prs = Presentation()
    for name, color in (("Dark title", "1F2A44"), ("Light title", "F4E9DD")):
        s = prs.slides.add_slide(prs.slide_layouts[0])
        s.background.fill.solid()
        s.background.fill.fore_color.rgb = RGBColor.from_string(color)
        s.shapes.title.text, s.placeholders[1].text = name, "Example subtitle"
        run = s.shapes.title.text_frame.paragraphs[0].runs[0]
        run.font.bold, run.font.size, run.font.color.rgb = True, Pt(40), RGBColor.from_string("B4532A")
    s = prs.slides.add_slide(prs.slide_layouts[5])
    s.shapes.title.text = "Chart page"
    data = CategoryChartData()
    data.categories = ["A", "B"]
    data.add_series("Example", (1, 2))
    s.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(1), Inches(2), Inches(8), Inches(4), data)
    s.notes_slide.notes_text_frame.text = "For one measure over a few months"
    s = prs.slides.add_slide(prs.slide_layouts[5])
    s.shapes.title.text = "Table page"
    table = s.shapes.add_table(3, 2, Inches(1), Inches(2), Inches(8), Inches(2)).table
    for r, row in enumerate((("Item", "Sold"), ("x", "1"), ("y", "2"))):
        for c, v in enumerate(row):
            table.cell(r, c).text = v
    s = prs.slides.add_slide(prs.slide_layouts[6])
    box = s.shapes.add_textbox(Inches(1), Inches(1), Inches(6), Inches(1))
    p = box.text_frame.paragraphs[0]
    for piece in ("Hello {{cli", "ent na", "me}}, welcome"):  # PowerPoint cuts words up like this
        p.add_run().text = piece
    s.shapes.add_textbox(Inches(1), Inches(3), Inches(6), Inches(3)).text_frame.text = "{{chart}}"
    s.shapes.add_textbox(Inches(1), Inches(6.5), Inches(4), Inches(0.5)).text_frame.text = "Confidential"
    prs.save(path)
    return str(path)


def as_template(path, new):
    """The same file saved as a .potx, .dotx or .xltx."""
    with zipfile.ZipFile(path) as src, zipfile.ZipFile(new, "w") as dst:
        for name in src.namelist():
            data = src.read(name)
            if name == "[Content_Types].xml":
                for a, b in ((b"presentation.main", b"template.main"), (b"document.main", b"template.main"), (b"sheet.main", b"template.main")):
                    data = data.replace(a, b)
            dst.writestr(name, data)
    return str(new)


@pytest.fixture
def made(tmp_path):
    def run(tool, settings=None, **args):
        tools = mod.ReportTools(str(tmp_path / "out"), **(settings or {}))
        result = tools.call(tool, args)
        assert "error" not in result, result
        entry = mod.lookup_report_file(tools.files_dir, None, result["file_id"])
        return entry["path"], result
    return run


def refused(tmp_path, tool, settings, **args):
    return mod.ReportTools(str(tmp_path / "out"), **settings).call(tool, args)["error"]


def words(slide):
    return [s.text_frame.text for s in mod._pptx_shapes(slide.shapes) if s.has_text_frame]


def test_ready_made_slides_are_listed(tmp_path):
    out = mod.ReportTools(str(tmp_path / "o"), pptx_templates={"default": deck(tmp_path / "d.pptx"), "gone": "/nope.pptx"}).call("list_templates")
    slides = out["pptx"][0]["slides"]
    assert [s["name"] for s in slides] == ["Dark title", "Light title", "Chart page", "Table page", "Blank"]
    assert slides[2]["charts"] == ["column_clustered"] and slides[2]["about"] == "For one measure over a few months"
    assert slides[3]["tables"] == [["Item", "Sold"]]
    assert set(slides[4]["fields"]) >= {"client name", "chart"}
    assert "not found" in out["pptx"][1]["error"]  # one lost file doesn't hide the others


def test_slides_are_picked_and_filled(made, tmp_path):
    from pptx import Presentation

    chart = lambda n: {"labels": ["Oct", "Nov", "Dec"], "series": [{"name": "Orders", "values": [n, n + 1, n + 2]}]}  # noqa: E731
    path, result = made("make_pptx", {"pptx_templates": {"default": as_template(deck(tmp_path / "d.pptx"), tmp_path / "d.potx")}}, slides=[
        {"use": "Light title", "title": "December", "fill": {"Subtitle 2": "How we did"}},
        {"use": 3, "title": "Orders", "chart": chart(10), "notes": "Say hello"},
        {"use": "chart page", "title": "Returns", "chart": chart(1)},
        {"use": 4, "title": "Best sellers", "table": {"columns": ["Item", "Sold", "Left"], "rows": [["Mug", 5, 1], ["Bowl", 4, 2], ["Cup", 3, 3], ["Jug", 2, 4]]}},
        {"use": 5, "fill": {"client name": "Ana"}},
        {"title": "Next", "bullets": ["One"]},
    ])
    prs = Presentation(path)
    slides = list(prs.slides)
    assert len(slides) == result["slides"] == 6  # the template's own slides are gone
    assert words(slides[0]) == ["December", "How we did"]
    run = slides[0].shapes.title.text_frame.paragraphs[0].runs[0]
    assert run.font.bold and str(run.font.color.rgb) == "B4532A"  # the template's look
    assert str(slides[0].background.fill.fore_color.rgb) == "F4E9DD"
    charts = [mod._pptx_visuals(s)[0][0].chart for s in slides[1:3]]
    assert [list(c.plots[0].series[0].values) for c in charts] == [[10, 11, 12], [1, 2, 3]]  # two copies, each with its own numbers
    books = [c.part.chart_workbook.xlsx_part for c in charts]
    assert books[0].partname != books[1].partname and books[0].blob != books[1].blob
    assert slides[1].notes_slide.notes_text_frame.text == "Say hello"
    table = mod._pptx_visuals(slides[3])[1][0].table
    assert [[c.text for c in r.cells] for r in table.rows][::4] == [["Item", "Sold", "Left"], ["Jug", "2", "4"]]
    assert words(slides[4]) == ["Hello Ana, welcome", "Confidential"]  # the box nothing was given for is gone
    assert any("chart" in w for w in result["warnings"])
    assert slides[5].shapes.title.text == "Next"


def test_a_drawn_chart_goes_into_the_picture_box(made, tmp_path):
    from pptx import Presentation

    settings = {"pptx_templates": {"default": deck(tmp_path / "d.pptx")}}
    _, chart = made("make_chart", settings, labels=["a", "b"], values=[1, 2])
    path, _ = made("make_pptx", settings, slides=[{"use": 5, "fill": {"client name": "Ana"}, "chart_file_id": chart["file_id"]}])
    slide = Presentation(path).slides[0]
    assert sum(s.shape_type == 13 for s in slide.shapes) == 1 and words(slide) == ["Hello Ana, welcome", "Confidential"]


@pytest.mark.parametrize("slide, says", [
    ({"use": "Pie page"}, "1: Dark title"), ({"use": 3, "title": "x"}, "has a chart of its own"), ({"use": 1, "fill": {"Nope": "x"}}, "no field 'Nope'"),
    ({"use": 3, "chart": {"labels": ["a"], "series": [{"name": "s", "values": [1, 2]}]}}, "2 values for 1 labels"), ({"title": "x", "fill": {"a": 1}}, "go with 'use'"),
])
def test_what_cannot_be_filled_says_why(tmp_path, slide, says):
    assert says in refused(tmp_path, "make_pptx", {"pptx_templates": {"default": deck(tmp_path / "d.pptx")}}, slides=[slide])


def letter(path, marked=True):
    from docx import Document

    doc = Document()
    doc.sections[0].header.paragraphs[0].text = "Copper & Clay {{year}}" if marked else "Copper & Clay"
    doc.styles["Title"].font.name = "Georgia"
    if marked:
        doc.add_paragraph("{{title}}", style="Title")
        p = doc.add_paragraph()
        for piece in ("Dear {", "{client}", "},"):
            p.add_run(piece)
        doc.add_paragraph("{{content}}")
        doc.add_paragraph("Kind regards")
    else:
        doc.add_paragraph("Example text to be replaced")
    doc.save(path)
    return str(path)


SECTIONS = [{"heading": "Orders", "text": "Up again.", "bullets": ["Mugs"], "table": {"columns": ["Item", "Sold"], "rows": [["Mug", 5]]}}]


def test_word_markers_are_filled(made, tmp_path):
    from docx import Document

    path, result = made("make_docx", {"docx_templates": {"default": as_template(letter(tmp_path / "l.docx"), tmp_path / "l.dotx")}},
                        title="December", sections=SECTIONS, fields={"client": "Ana"})
    doc = Document(path)
    text = [p.text for p in doc.paragraphs]
    assert text[:2] == ["December", "Dear Ana,"] and text[-1] == "Kind regards" and "Up again." in text
    assert [p.text for p in doc.paragraphs if p.style.name == "Heading 1"] == ["Orders"]
    assert len(doc.tables) == 1 and "{{" not in doc.sections[0].header.paragraphs[0].text
    assert result["template"] == "default" and "warnings" not in result
    left = made("make_docx", {"docx_templates": {"default": str(tmp_path / "l.docx")}}, sections=SECTIONS)[1]
    assert left["warnings"] == ["nothing was given for client"]


def test_word_template_without_markers_gives_its_style(made, tmp_path):
    from docx import Document

    settings = {"docx_templates": {"default": letter(tmp_path / "l.docx", marked=False)}, "footer": "Handmade"}
    doc = Document(made("make_docx", settings, title="December", sections=SECTIONS)[0])
    assert doc.paragraphs[0].text == "December" and doc.paragraphs[0].style.font.name == "Georgia"
    assert "Example text" not in "".join(p.text for p in doc.paragraphs)
    assert doc.sections[0].header.paragraphs[0].text == "Copper & Clay" and doc.sections[0].footer.paragraphs[0].text == "Handmade"
    assert "has no {{client}}" in refused(tmp_path, "make_docx", settings, sections=SECTIONS, fields={"client": "x"})


def book(path, totals=False):
    import openpyxl
    from openpyxl.chart import BarChart, Reference
    from openpyxl.styles import Font
    from openpyxl.workbook.defined_name import DefinedName
    from openpyxl.worksheet.table import Table

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Sales"
    ws["A1"], ws["E1"], ws["E2"] = "Report for {{month}}", "{{goal}}", "=SUM(Orders[Total])"
    for r, row in enumerate([("Item", "Sold", "Price", "Total"), ("x", 1, 2.5, "=B4*C4"), ("y", 2, 3.5, "=B5*C5")], 3):
        for c, v in enumerate(row, 1):
            ws.cell(r, c, v)
    ws["C4"].number_format, ws["A4"].font = '"$"0.00', Font(bold=True)
    ws.add_table(Table(displayName="Orders", ref="A3:D5"))
    chart = BarChart()
    chart.add_data(Reference(ws, min_col=2, min_row=3, max_row=5), titles_from_data=True)
    chart.set_categories(Reference(ws, min_col=1, min_row=4, max_row=5))
    ws.add_chart(chart, "G2")
    wb.defined_names["Goal"] = DefinedName("Goal", attr_text="Sales!$F$1")
    if totals:
        ws["A7"] = "Checked by"
    wb.save(path)
    return str(path)


ROWS = [["Mug", 5, 12], ["Bowl", 4, 20], ["Jug", 1, 30]]


def test_a_workbook_is_filled_in(made, tmp_path):
    import openpyxl

    path, _ = made("make_xlsx", {"xlsx_templates": {"sales": as_template(book(tmp_path / "b.xlsx"), tmp_path / "b.xltx")}}, template="sales",
                   sheets=[{"name": "sales", "columns": ["item", "sold", "price"], "rows": ROWS, "cells": {"Goal": 99}}], fields={"month": "December", "goal": 100})
    ws = openpyxl.load_workbook(path)["Sales"]
    assert ws["A1"].value == "Report for December" and ws["E1"].value == 100 and ws["F1"].value == 99
    assert [c.value for c in ws[6]][:4] == ["Jug", 1, 30, "=B6*C6"]  # the formula goes on
    assert ws["C6"].number_format == '"$"0.00' and ws["A6"].font.bold
    assert ws.tables["Orders"].ref == "A3:D6" and ws["E2"].value == "=SUM(Orders[Total])"
    series = ws._charts[0].ser[0]
    assert series.val.numRef.f.endswith("$6") and series.cat.numRef.f.endswith("$6")


def test_rows_never_run_over_the_rest_of_a_workbook(tmp_path):
    settings = {"xlsx_templates": {"sales": book(tmp_path / "b.xlsx", totals=True)}}
    many = [{"columns": ["Item", "Sold"], "rows": [["a", 1]] * 6}]
    assert "don't fit" in refused(tmp_path, "make_xlsx", settings, template="sales", sheets=many)
    assert "no line with the column names" in refused(tmp_path, "make_xlsx", settings, template="sales", sheets=[{"columns": ["Nope"], "rows": [[1]]}])


def test_fewer_rows_leave_no_example_rows(made, tmp_path):
    import openpyxl

    path, _ = made("make_xlsx", {"xlsx_templates": {"s": book(tmp_path / "b.xlsx")}}, template="s", sheets=[{"columns": ["Item", "Sold"], "rows": [["a", 1]]}])
    ws = openpyxl.load_workbook(path)["Sales"]
    assert [c.value for c in ws[5]][:4] == [None] * 4 and ws.tables["Orders"].ref == "A3:D4"


def test_a_picture_letterhead(made, tmp_path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig = plt.figure(figsize=(8.5, 11))
    fig.text(0.1, 0.94, "Copper & Clay", size=22)
    fig.savefig(tmp_path / "paper.png")
    plt.close(fig)
    _, plain = made("make_pdf", sections=SECTIONS)
    path, out = made("make_pdf", {"letterhead_path": str(tmp_path / "paper.png"), "letterhead_top": 2}, sections=SECTIONS)
    assert out["pages"] == 1 and b"/Image" in Path(path).read_bytes() and out["bytes"] > plain["bytes"]


def test_a_pdf_letterhead(made, tmp_path):
    pypdf = pytest.importorskip("pypdf")
    from reportlab.pdfgen import canvas

    paper = canvas.Canvas(str(tmp_path / "paper.pdf"), pagesize=(595, 842))
    for words_ in ("First sheet", "Other sheets"):
        paper.drawString(60, 790, words_)
        paper.showPage()
    paper.save()
    path, out = made("make_pdf", {"letterhead_path": str(tmp_path / "paper.pdf")}, sections=[{"text": "word " * 400}] * 6)
    pages = pypdf.PdfReader(path).pages
    assert out["pages"] == len(pages) >= 3 and round(float(pages[0].mediabox.width)) == 595
    assert "First sheet" in pages[0].extract_text() and "word" in pages[0].extract_text()
    assert all("Other sheets" in p.extract_text() for p in pages[1:])


def test_the_settings_reach_the_server(tmp_path, monkeypatch):
    """The agent's tools run as a program of their own; the style goes there in one variable."""
    seen = {}
    monkeypatch.setattr(mod, "build_mcp_server", lambda tools: seen.update(tools=tools) or type("S", (), {"run": lambda self, transport: None})())
    monkeypatch.setenv("REPORT_TOOLS_FILES_DIR", str(tmp_path))
    monkeypatch.setenv("REPORT_TOOLS_STYLE", json.dumps({"font_family": "'Georgia', serif", "footer": "Hi", "docx_templates": {"default": "a.docx"}, "letterhead_top": 2}))
    mod.main([])
    assert seen["tools"].font == "Georgia" and seen["tools"].docx_templates == {"default": "a.docx"} and seen["tools"].letterhead["letterhead_top"] == 2.0


def google_template(path):
    """A template the way Google Slides saves one: plain boxes with made-up names, no layouts, notes saying what each slide is for."""
    from pptx import Presentation
    from pptx.util import Inches, Pt

    prs = Presentation()
    blank = prs.slide_layouts[6]
    for layout in prs.slide_layouts:
        for ph in list(layout.placeholders):
            ph._element.getparent().remove(ph._element)
    for about, boxes in (("Cover. Use it once.", [("Title goes here", 8, 44)]),
                         ("KPI cards. Two at most.", [("Headline title", 4, 24), ("METRIC LABEL", 3, 10), ("00%", 2, 30), ("Lorem ipsum dolor sit amet", 3, 10), ("METRIC LABEL", 3, 10), ("→", 1, 10), ("Our address", 3, 10)])):
        s = prs.slides.add_slide(blank)
        for n, (words, width, size) in enumerate(boxes):
            box = s.shapes.add_textbox(Inches(0.5), Inches(0.5 + n), Inches(width), Inches(0.6))
            box.name = f"Google Shape;{n + 20};p1"
            run = box.text_frame.paragraphs[0].add_run()
            run.text, run.font.size = words, Pt(size)
        s.notes_slide.notes_text_frame.text = about
    prs.save(path)
    return str(path)


def test_a_google_slides_template_is_named_by_what_it_says(tmp_path):
    tools = mod.ReportTools(str(tmp_path), pptx_templates={"default": google_template(tmp_path / "g.pptx")})
    slides = tools.call("list_templates", {})["pptx"][0]["slides"]
    assert [s["name"] for s in slides] == ["Cover", "KPI cards"]
    assert list(slides[1]["fields"]) == ["Headline title", "METRIC LABEL", "00%", "text", "METRIC LABEL 2", "Our address"]  # the arrow isn't for filling in


def test_example_words_nobody_replaced_leave_a_google_slides_template(tmp_path):
    from pptx import Presentation

    tools = mod.ReportTools(str(tmp_path), pptx_templates={"default": google_template(tmp_path / "g.pptx")})
    made = tools.call("make_pptx", {"title": "Spring", "slides": [{"use": "KPI cards", "fill": {"Headline title": "Spring in numbers", "METRIC LABEL": "ORDERS", "00%": "12%"}}]})
    prs = Presentation(mod.lookup_report_file(tools.files_dir, None, made["file_id"])["path"])
    assert len(prs.slides) == 1 and prs.core_properties.title == "Spring"  # no empty opening slide
    assert [s.text_frame.text for s in prs.slides[0].shapes] == ["Spring in numbers", "ORDERS", "12%", "→", "Our address"]
    assert len(made["warnings"]) == 2


def test_words_too_long_for_a_plain_box_are_told(tmp_path):
    tools = mod.ReportTools(str(tmp_path), pptx_templates={"default": google_template(tmp_path / "g.pptx")})
    made = tools.call("make_pptx", {"slides": [{"use": "Cover", "fill": {"Title goes here": "A very long title that will never fit on the one line this box has"}}]})
    assert "has room for about" in made["warnings"][0]
    assert "warnings" not in tools.call("make_pptx", {"slides": [{"use": "Cover", "fill": {"Title goes here": "Spring in numbers"}}]})


def test_headshots_go_in_their_round_spots_in_order(tmp_path):
    from pptx import Presentation
    from pptx.enum.shapes import MSO_SHAPE
    from pptx.util import Inches

    def png(name, w, h):
        import struct
        import zlib

        chunk = lambda kind, data: struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))  # noqa: E731
        (tmp_path / name).write_bytes(b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)) + chunk(b"IDAT", zlib.compress((b"\0" + bytes([w % 250, h % 250, 9]) * w) * h)) + chunk(b"IEND", b""))
        return str(tmp_path / name)

    prs = Presentation()
    s = prs.slides.add_slide(prs.slide_layouts[6])
    for left in (5, 1):
        s.shapes.add_picture(png("grey.png", 10, 10), Inches(left), Inches(2), Inches(2), Inches(2)).auto_shape_type = MSO_SHAPE.OVAL
    prs.save(tmp_path / "t.pptx")
    tools = mod.ReportTools(str(tmp_path), pptx_templates={"default": str(tmp_path / "t.pptx")}, pictures={"Ana": png("ana.png", 20, 40), "Bo": png("bo.png", 40, 20)})
    assert tools.call("list_templates", {})["pptx"][0]["slides"][0]["picture_spots"] == 2

    def made(**slide):
        out = tools.call("make_pptx", {"slides": [{"use": 1, **slide}]})
        return out, None if "error" in out else list(Presentation(mod.lookup_report_file(tools.files_dir, None, out["file_id"])["path"]).slides[0].shapes)

    _, both = made(pictures=["Ana", "Bo"])
    ana, bo = sorted(both, key=lambda p: p.left)
    assert ana.image.size == (20, 40) and bo.image.size == (40, 20)
    assert ana.auto_shape_type == MSO_SHAPE.OVAL
    assert round(ana.crop_top + ana.crop_bottom, 3) == 0.5 and round(bo.crop_left, 3) == 0.25  # filled, not squashed
    assert len(made(pictures=["Ana"])[1]) == 1  # no grey stand-in left
    assert "room for 2 pictures" in made(pictures=["Ana", "Bo", "Ana"])[0]["error"]
    assert "no headshot" in made()[0]["warnings"][0]

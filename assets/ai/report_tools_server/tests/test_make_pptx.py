"""make_pptx with real python-pptx: the default template, a company template (.pptx and .potx), layout resolution,
charts placed without cropping, speaker notes, and the limits."""
import json
import zipfile

import pytest

pptx = pytest.importorskip("pptx")
from pptx import Presentation  # noqa: E402


def _open(mod, files_dir, result, run_id=None):
    assert "error" not in result, result
    return Presentation(mod.lookup_report_file(files_dir, run_id, result["file_id"])["path"])


def _texts(slide):
    return [sh.text_frame.text for sh in slide.shapes if sh.has_text_frame and sh.text_frame.text.strip()]


@pytest.fixture
def company_template(tmp_path):
    """A 'company' template: renamed layouts (as brand templates usually have) plus a sample slide that must not
    leak into generated decks. Returns (pptx_path, potx_path)."""
    prs = Presentation()
    names = {"Title Slide": "Acme Cover", "Title and Content": "Acme Content", "Two Content": "Acme Split"}
    for lo in prs.slide_layouts:
        if lo.name in names:
            lo.name = names[lo.name]
    sample = prs.slides.add_slide(prs.slide_layouts[0])
    sample.shapes.title.text = "SAMPLE - delete me"
    pptx_path = tmp_path / "acme.pptx"
    prs.save(pptx_path)

    potx_path = tmp_path / "acme.potx"
    with zipfile.ZipFile(pptx_path) as src, zipfile.ZipFile(potx_path, "w", zipfile.ZIP_DEFLATED) as dst:
        for item in src.infolist():
            data = src.read(item.filename)
            if item.filename == "[Content_Types].xml":
                data = data.replace(b"presentationml.presentation.main+xml", b"presentationml.template.main+xml")
            dst.writestr(item, data)
    return str(pptx_path), str(potx_path)


def test_default_template_builds_title_and_content_slides(mod, files_dir):
    tools = mod.ReportTools(files_dir)
    result = tools.call("make_pptx", {
        "title": "Q3 Review", "subtitle": "Prepared by the data team",
        "slides": [
            {"title": "Highlights", "bullets": ["Revenue up 12%", {"text": "EMEA led", "level": 1}], "notes": "Say it slowly"},
            {"title": "By region", "table": {"columns": ["region", "revenue"], "rows": [["EMEA", 120], ["NA", 95]]}},
        ],
    })
    assert result["slides"] == 3 and result["template"] == "built-in default"
    assert result["media_type"].endswith("presentationml.presentation")
    prs = _open(mod, files_dir, result)
    cover, highlights, region = prs.slides
    assert _texts(cover) == ["Q3 Review", "Prepared by the data team"]
    body = [sh for sh in highlights.shapes if sh.has_text_frame and "Revenue" in sh.text_frame.text][0]
    assert [(p.text, p.level) for p in body.text_frame.paragraphs] == [("Revenue up 12%", 0), ("EMEA led", 1)]
    assert highlights.notes_slide.notes_text_frame.text == "Say it slowly"
    table = [sh for sh in region.shapes if sh.has_table][0].table
    assert table.cell(0, 1).text == "revenue" and table.cell(2, 0).text == "NA"
    # no empty "Click to add text" placeholders left on any slide
    for slide in prs.slides:
        assert all(sh.text_frame.text.strip() for sh in slide.placeholders if sh.has_text_frame)


def test_chart_is_fitted_not_cropped_next_to_bullets(mod, files_dir):
    tools = mod.ReportTools(files_dir)
    chart = tools.call("make_chart", {"labels": ["a", "b"], "values": [1, 2]})
    result = tools.call("make_pptx", {"slides": [
        {"title": "Mix", "bullets": ["b is double a"], "chart_file_id": chart["file_id"]}]})
    prs = _open(mod, files_dir, result)
    (slide,) = prs.slides                                         # no title -> no cover slide
    pics = [sh for sh in slide.shapes if sh.shape_type == 13]     # MSO_SHAPE_TYPE.PICTURE
    assert len(pics) == 1
    pic = pics[0]
    assert pic.crop_left == pic.crop_right == pic.crop_top == pic.crop_bottom == 0
    assert pic.left + pic.width <= prs.slide_width and pic.top + pic.height <= prs.slide_height
    text_shape = [sh for sh in slide.shapes if sh.has_text_frame and "double" in sh.text_frame.text][0]
    assert text_shape.left + text_shape.width <= pic.left        # text on the left, chart on the right


@pytest.mark.parametrize("which", [0, 1], ids=["pptx", "potx"])
def test_company_template_layouts_and_masters_are_used(mod, files_dir, company_template, which):
    tools = mod.ReportTools(files_dir, pptx_templates={"default": company_template[which]})
    result = tools.call("make_pptx", {"title": "Board update", "slides": [
        {"title": "Plan", "bullets": ["Hire 2"]},
        {"title": "Explicit", "layout": "acme split", "bullets": ["x"]},
    ]})
    assert result["template"] == "default"
    prs = _open(mod, files_dir, result)
    assert [s.slide_layout.name for s in prs.slides] == ["Acme Cover", "Acme Content", "Acme Split"]
    assert all("SAMPLE" not in t for s in prs.slides for t in _texts(s))  # template's sample slide dropped


def test_keep_template_slides(mod, files_dir, company_template):
    tools = mod.ReportTools(files_dir, pptx_templates={"default": company_template[0]}, keep_template_slides=True)
    prs = _open(mod, files_dir, tools.call("make_pptx", {"slides": [{"title": "Plan", "bullets": ["x"]}]}))
    assert _texts(prs.slides[0]) == ["SAMPLE - delete me"] and len(prs.slides) == 2


def test_named_templates_and_errors(mod, files_dir, company_template):
    tools = mod.ReportTools(files_dir, pptx_templates={"board": company_template[0]})
    ok = tools.call("make_pptx", {"template": "board", "slides": [{"title": "x", "bullets": ["y"]}]})
    assert ok["template"] == "board"
    assert "unknown template" in tools.call("make_pptx", {"template": "sales", "slides": [{"title": "x"}]})["error"]
    err = tools.call("make_pptx", {"slides": [{"title": "x", "layout": "Hexagon Party"}]})["error"]
    assert "unknown layout" in err and "Acme Content" in err      # tells the model the template's real names
    assert "non-empty list" in tools.call("make_pptx", {})["error"]
    too_many = tools.call("make_pptx", {"slides": [{"title": "t", "table": {"columns": ["a"], "rows": [[i] for i in range(30)]}}]})
    assert "split it across slides" in too_many["error"]
    missing = mod.ReportTools(files_dir, pptx_templates={"default": "/nope/brand.potx"})
    assert "template was not found" in missing.call("make_pptx", {"slides": [{"title": "x"}]})["error"]


def test_component_passes_templates_to_the_mcp_server_env(mod, files_dir, company_template):
    c = mod.ReportToolsServerComponent(files_dir=files_dir, pptx_template_path=company_template[1],
                                       pptx_templates={"sales": company_template[0]}, mcp_server_resource_key="reports_mcp")
    env = c.build_defs(None).resources["reports_mcp"].model_dump()["env"]
    assert json.loads(env["REPORT_TOOLS_PPTX_TEMPLATES"]) == {"sales": company_template[0], "default": company_template[1]}
    assert "make_pptx" in mod.ALL_TOOLS

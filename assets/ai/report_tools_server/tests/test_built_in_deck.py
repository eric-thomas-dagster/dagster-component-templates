"""The ready-made slides every project gets in its own colors, and pictures behind slides."""
import importlib.util
import struct
import zlib
from pathlib import Path

import pytest

pytest.importorskip("pptx")
from pptx import Presentation  # noqa: E402

spec = importlib.util.spec_from_file_location("report_tools_built_in", Path(__file__).parents[1] / "component.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def png(path, w, h):
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    rows = b"".join(b"\0" + b"\x80\x40\x20" * w for _ in range(h))
    path.write_bytes(b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)) + chunk(b"IDAT", zlib.compress(rows)) + chunk(b"IEND", b""))
    return str(path)


def build(tools, slides):
    made = tools.call("make_pptx", {"slides": slides})
    assert "error" not in made, made
    return made, Presentation(mod.lookup_report_file(tools.files_dir, None, made["file_id"])["path"])


def words(slide):
    return " | ".join(s.text_frame.text for s in mod._pptx_shapes(slide.shapes) if s.has_text_frame)


def test_the_list_offers_the_built_in_slides_when_there_is_no_template(tmp_path):
    listed = mod.ReportTools(str(tmp_path)).call("list_templates", {})["pptx"][0]
    names = [s["name"] for s in listed["slides"]]
    assert listed["template"] is None and {"Opening, dark", "Three numbers", "Shares", "Picture", "Closing"} <= set(names)
    assert len(names) == len(set(names))


def test_every_built_in_slide_can_be_used_and_leaves_no_marker(tmp_path):
    tools = mod.ReportTools(str(tmp_path), accent_color="#ffd400", company_name="Acme")
    chart = {"labels": ["a", "b", "c", "d", "e"], "series": [{"name": "s", "values": [5, 4, 3, 2, 1]}]}
    slides = []
    for s in tools.call("list_templates", {})["pptx"][0]["slides"]:
        slide = {"use": s["name"], "title": "A title"}
        if s["name"] in ("Bars with a takeaway", "Line with a takeaway", "Ranking", "Shares"):
            slide["chart"] = chart
        if s["name"] == "Table":
            slide["table"] = {"columns": ["a", "b"], "rows": [["x", 1]] * 8}
        slides.append(slide)
    _, deck = build(tools, slides)
    assert len(deck.slides) == len(slides)
    for slide in deck.slides:
        assert "{{" not in words(slide) and "A title" in words(slide)


def test_cards_nobody_filled_in_go(tmp_path):
    _, deck = build(mod.ReportTools(str(tmp_path)), [{"use": "Three numbers", "title": "T", "fill": {"label 1": "Sales", "number 1": "12"}}])
    assert len([s for s in deck.slides[0].shapes if s.shape_type == 6]) == 1


def test_every_slice_of_a_ring_gets_its_own_color(tmp_path):
    _, deck = build(mod.ReportTools(str(tmp_path)), [
        {"use": "Shares", "title": "T", "chart": {"labels": list("abcdef"), "series": [{"name": "s", "values": [6, 5, 4, 3, 2, 1]}]}}])
    chart = next(s.chart for s in deck.slides[0].shapes if s.has_chart)
    assert len({p.format.fill.fore_color.theme_color for p in (chart.plots[0].series[0].points[i] for i in range(6))}) == 6


@pytest.mark.parametrize("w,h,cut", [(160, 90, set()), (200, 90, {"l", "r"}), (90, 160, {"t", "b"})])
def test_a_picture_fills_the_slide_and_is_never_stretched(tmp_path, w, h, cut):
    tools = mod.ReportTools(str(tmp_path / "out"), pictures={"workshop": png(tmp_path / "p.png", w, h)})
    assert tools.call("list_templates", {})["pictures"] == ["workshop"]
    _, deck = build(tools, [{"use": "Picture", "title": "T", "background": "workshop"}])
    bg = deck.slides[0]._element.cSld[0]
    crop = next(el for el in bg.iter() if el.tag.endswith("}srcRect"))
    assert bg.tag.endswith("}bg") and {k for k in crop.attrib if int(crop.get(k)) > 30} == cut
    shown_w = w * (1 - 2 * int(crop.get("l", 0)) / 100000)
    shown_h = h * (1 - 2 * int(crop.get("t", 0)) / 100000)
    assert shown_w / shown_h == pytest.approx(deck.slide_width / deck.slide_height, rel=0.01)


def test_a_picture_is_named_never_a_path(tmp_path):
    secret = png(tmp_path / "secret.png", 16, 9)
    made = mod.ReportTools(str(tmp_path / "out")).call("make_pptx", {"slides": [{"use": "Picture", "title": "T", "background": secret}]})
    assert "no picture" in str(made.get("error"))


def test_speaker_notes_are_named_where_programs_look_for_them(tmp_path):
    _, prs = build(mod.ReportTools(str(tmp_path)), [{"use": "Closing", "fill": {"title": "Thanks"}, "notes": "Say goodbye"}])
    names = prs.part._element.find("{http://schemas.openxmlformats.org/presentationml/2006/main}notesMasterIdLst")
    assert names is not None and prs.part.rels[names[0].get("{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id")].reltype.endswith("/notesMaster")

"""One branding for everything a project sends or shows: each step takes from it what it doesn't say itself."""
import importlib.util
import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent.parent
STEPS = {
    "assets/sinks/smtp_send_asset": ("SmtpSendAssetComponent", dict(asset_name="a", upstream_asset_key="u", to_template="x@example.com", subject_template="Hi",
                                                                    body_template="Hello", sender="me@example.com", host="localhost", text_format="markdown")),
    "assets/sinks/static_site": ("StaticSiteComponent", dict(asset_name="a", site_type="directory", output_dir="out", upstream_asset_key="u", columns={"title": "name"})),
    "assets/sinks/pdf_report": (None, dict(asset_name="a", file_path="a.pdf", upstream_asset_key="", template="report", content_asset_key="c")),
    "assets/sinks/html_dashboard": ("HtmlDashboardComponent", dict(asset_name="a", output_dir="out", content_asset_key="c")),
    "assets/sinks/asset_check_monitor_site": (None, dict(asset_name="a", output_dir="out", graphql_url="https://x.dagster.cloud/prod/graphql")),
    "assets/sinks/ingestion_monitor_site": (None, dict(asset_name="a", output_dir="out", graphql_url="https://x.dagster.cloud/prod/graphql")),
    "assets/sinks/scheduled_report_delivery": ("ScheduledReportDeliveryComponent", dict(asset_name="a", title="T", output_dir="out", page_url="https://example.com", render="none",
                                               email=dict(to=["x@example.com"], from_addr="me@example.com", smtp_host="localhost"))),
    "assets/sinks/static_site_publish": ("StaticSitePublishComponent", dict(asset_name="a", source_dir="out", target="netlify", site_id="x")),
}
PNG = bytes.fromhex("89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4890000000d49444154789c6360f8cfc000000301010018dd8db00000000049454e44ae426082")


def load(path):
    spec = importlib.util.spec_from_file_location("branding_" + path.split("/")[-1], ROOT / path / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def project(tmp_path):
    defs = tmp_path / "defs"
    (defs / "branding").mkdir(parents=True)
    (defs / "branding" / "logo.png").write_bytes(PNG)
    (defs / "branding" / "defs.yaml").write_text("""type: dagster_community_components.BrandingResourceComponent
attributes:
  resource_key: branding
  accent_color: "#b4532a"
  logo_path: branding/logo.png
  font_family: Georgia, serif
  footer: Copper & Clay
""", encoding="utf-8")
    (defs / "step").mkdir()
    return SimpleNamespace(path=defs / "step")


@pytest.mark.parametrize("path", STEPS)
def test_a_step_takes_what_it_does_not_say_itself(path, project):
    mod, (cls, settings) = load(path), STEPS[path]
    cls = getattr(mod, cls or re.search(r"^class (\w+Component)\(", (ROOT / path / "component.py").read_text(encoding="utf-8"), re.M).group(1))
    color = "accent_color" if "accent_color" in cls.model_fields else "accent"
    filled = {}
    use = mod._use_connection

    def recorded(*args, **kwargs):
        filled[kwargs.get("key", "resource_key")] = out = use(*args, **kwargs)
        return out
    mod._use_connection = recorded

    cls(**settings, branding_key="branding").build_defs(project)
    got = filled.pop("branding_key")
    assert getattr(got, color) == "#b4532a"
    for field, want in (("font_family", "Georgia, serif"), ("footer", "Copper & Clay"), ("footer_template", "Copper & Clay"), ("logo_path", "branding/logo.png")):
        if field in cls.model_fields:
            assert getattr(got, field) == want

    cls(**settings, branding_key="branding", **{color: "#00aa55"}).build_defs(project)
    assert getattr(filled.pop("branding_key"), color) == "#00aa55"
    with pytest.raises(ValueError, match="doesn't name a connection"):
        cls(**settings, branding_key="brandin").build_defs(project)
    cls(**settings).build_defs(project)  # and without one everything stays as it was


def test_the_logo_travels_in_the_page(project):
    mod = load("assets/sinks/static_site")
    page = mod.StaticSiteComponent(**STEPS["assets/sinks/static_site"][1], branding_key="branding")
    branded = mod._settle_brand(page, mod._use_connection(page, project, {"logo_path": "logo_path"}, key="branding_key"), project)
    assert branded.logo_path == str(project.path.parent / "branding" / "logo.png")  # wherever the project runs
    assert mod._logo_data_url(branded.logo_path).startswith("data:image/png;base64,iVBOR")
    own = page.model_copy(update={"logo_url": "https://example.com/own.png"})
    branded = mod._settle_brand(own, mod._use_connection(own, project, {"logo_path": "logo_path"}, key="branding_key"), project)
    assert branded.logo_url and not branded.logo_path


def test_the_logo_travels_in_the_email(project, monkeypatch):
    import dagster as dg
    import pandas as pd

    mod, sent = load("assets/sinks/smtp_send_asset"), []

    class Server:
        def __init__(self, *a, **k): pass
        def __enter__(self): return self
        def __exit__(self, *a): pass
        def send_message(self, m, *a, **k): sent.append(m)
        def __getattr__(self, name): return lambda *a, **k: None
    monkeypatch.setattr(mod.smtplib, "SMTP", Server)
    defs = mod.SmtpSendAssetComponent(**STEPS["assets/sinks/smtp_send_asset"][1], branding_key="branding").build_defs(project)

    @dg.asset
    def u():
        return pd.DataFrame({"n": [1]})
    assert dg.materialize([u, *defs.assets]).success
    parts = {p.get_content_type(): p for p in sent[0].walk()}
    html = parts["text/html"].get_content()
    assert 'src="cid:logo"' in html and "#b4532a" in html and "Copper &amp; Clay" in html
    assert parts["image/png"]["Content-ID"] == "<logo>" and parts["image/png"].get_content() == PNG
    assert "text/plain" in parts


def test_report_tools_take_the_templates(project):
    mod = load("assets/ai/report_tools_server")
    yaml = project.path.parent / "branding" / "defs.yaml"
    yaml.write_text(yaml.read_text(encoding="utf-8") + "  docx_template_path: branding/letter.docx\n  letterhead_top: 2\n  chart_colors: ['#b4532a', '#226688']\n", encoding="utf-8")
    (yaml.parent / "letter.docx").write_bytes(b"x")
    defs = mod.ReportToolsServerComponent(files_dir="f", branding_key="branding", mcp_server_resource_key="files", resource_key="tools").build_defs(project)
    env = defs.resources["files"].env
    style = json.loads(env["REPORT_TOOLS_STYLE"])
    assert env["REPORT_TOOLS_ACCENT_COLOR"] == "#b4532a" and env["REPORT_TOOLS_CHART_COLORS"] == "#b4532a,#226688"
    assert env["REPORT_TOOLS_LOGO_PATH"] == str(yaml.parent / "logo.png") and style["docx_templates"] == {"default": str(yaml.parent / "letter.docx")}
    assert style["letterhead_top"] == 2 and style["font_family"] == "Georgia, serif"


def test_the_branding_itself(project):
    mod = load("resources/branding_resource")
    defs = mod.BrandingResourceComponent(accent_color="#b4532a", footer="Hi").build_defs(project)
    assert defs.resources["branding"].accent_color == "#b4532a" and defs.resources["branding"].logo_path is None
    with pytest.raises(ValueError, match="isn't a color"):
        mod.BrandingResourceComponent(accent_color="brown")
    assert set(mod.BrandingResourceComponent.model_fields) - {"resource_key"} == set(mod.BrandingResource.model_fields)


NORTH = """type: dagster_community_components.BrandingResourceComponent
attributes:
  resource_key: branding
  company_name: Northlight
  accent_color: "#ffc83d"
  chart_colors: ["#12305c", "#ffc83d"]
  logo_path: branding/gone.png
  font_family: Courier New
"""


@pytest.fixture
def light(project):
    """A light main color, another first chart color, and a logo that isn't there."""
    (project.path.parent / "branding" / "defs.yaml").write_text(NORTH, encoding="utf-8")
    return project


def _page(path, project, tmp_path, rows=None, **settings):
    import dagster as dg
    import pandas as pd

    mod, (cls, known) = load(path), STEPS[path]
    cls = getattr(mod, cls or re.search(r"^class (\w+Component)\(", (ROOT / path / "component.py").read_text(encoding="utf-8"), re.M).group(1))
    out = tmp_path / "out"

    @dg.asset
    def u():
        return pd.DataFrame({"name": ["Mug"]})

    @dg.asset
    def c():
        return {"title": "T", "summary": "S"}
    step = cls(**{**known, "output_dir": str(out), **settings})
    assert dg.materialize([u, c, *step.build_defs(project).assets]).success
    return (out / "index.html").read_text(encoding="utf-8")


@pytest.mark.parametrize("path", [p for p in STEPS if p.endswith(("static_site", "html_dashboard", "monitor_site"))])
def test_pages_stay_readable_and_go_on_without_a_missing_logo(path, light, tmp_path, caplog):
    page = _page(path, light, tmp_path, branding_key="branding")
    assert "gone.png of the branding 'branding' isn't there" in caplog.text and "#ffc83d" in page and "Courier New" in page
    readable = load(path)._accent_words("#ffc83d")
    assert readable != "#ffc83d" and readable in page and not re.search(r"(?<![-\w])color:var\(--accent\)", page.replace(".cta-band .btn{background:var(--on-accent);color:var(--accent)}", ""))
    if "dashboard" not in path:
        assert "#0b0b0b" in page  # words on the yellow
    with pytest.raises(ValueError, match="isn't there"):
        _page(path, light, tmp_path, branding_key="branding", logo_path="mine.png")


def test_charts_on_pages_take_the_chart_colors(light, tmp_path):
    page = _page("assets/sinks/static_site", light, tmp_path, branding_key="branding")
    assert 'window.SITE_COLORS=["#12305c", "#ffc83d"' in page and "window.SITE_RAMP=" in page
    assert "window.SITE_COLORS=" not in _page("assets/sinks/static_site", light, tmp_path, accent="#ffc83d")  # without a branding: as before
    page = _page("assets/sinks/html_dashboard", light, tmp_path, branding_key="branding", theme_toggle=True)
    assert 'var palette = ["#12305c", "#ffc83d"' in page


def test_the_name_goes_where_the_logo_says_it(project, tmp_path):
    yaml = project.path.parent / "branding" / "defs.yaml"
    yaml.write_text(yaml.read_text(encoding="utf-8") + "  company_name: Copper & Clay\n", encoding="utf-8")
    alone = _page("assets/sinks/static_site", project, tmp_path, branding_key="branding", site_title="Copper & Clay")
    assert 'alt="Copper &amp; Clay"></a>' in alone
    assert "<span>The shop</span></a>" in _page("assets/sinks/static_site", project, tmp_path, branding_key="branding", site_title="The shop")


@pytest.mark.parametrize("main", ["#b4532a", "#ffc83d", "#12305c", "#111111", "#4136d1", "#dc2626", "#16a34a", "#ffffff"])
def test_companions_come_from_the_main_color(main):
    mod = load("assets/ai/report_tools_server")
    colors = mod._brand_palette(main)
    assert colors[0] == main and len(set(colors)) == 8 and not set(colors[1:]) & set(mod._SERIES)
    assert min(mod._apart(a, b) for i, a in enumerate(colors) for b in colors[:i]) >= 5
    assert mod._brand_palette(main, colors) == colors


def test_a_fifth_line_gets_a_tone_of_the_chosen_colors():
    mod = load("assets/ai/report_tools_server")
    chosen = ["#b4532a", "#d9a441", "#4c5f58", "#8e3b22"]
    fifth = mod._chart_palette(chosen[0], chosen, branded=True)[4]
    assert fifth in [mod._mix(c, toward, share) for c in chosen for toward, share in (("#ffffff", 0.55), ("#000000", 0.6), ("#ffffff", 0.3))]
    assert mod._chart_palette(chosen[0], chosen)[4] in mod._SERIES  # without a branding: as before


def test_slides_go_by_the_main_color():
    pytest.importorskip("pptx")
    from pptx.opc.constants import RELATIONSHIP_TYPE as RT
    mod = load("assets/ai/report_tools_server")
    theme = mod._built_in_deck("#ffc83d", ["#12305c", "#ffc83d"]).slide_master.part.part_related_by(RT.THEME).blob.decode()
    assert re.search(r'<a:accent1><a:srgbClr val="FFC83D"/>', theme) and re.search(r'<a:accent2><a:srgbClr val="12305C"/>', theme)


def _font(path, family, weight=400):
    """A font file with only the two tables that say what it is."""
    import struct
    name, os2 = family.encode("utf-16-be"), struct.pack(">HhH", 4, 0, weight) + b"\0" * 72
    names = struct.pack(">HHH", 0, 1, 18) + struct.pack(">6H", 3, 1, 0x409, 1, len(name), 0) + name
    head = struct.pack(">IHHHH", 0x10000, 2, 0, 0, 0)
    start = len(head) + 32
    path.write_bytes(head + struct.pack(">4sIII", b"OS/2", 0, start, len(os2)) + struct.pack(">4sIII", b"name", 0, start + len(os2), len(names)) + os2 + names)
    return str(path)


def test_font_files_go_by_what_they_say_they_are(tmp_path, caplog):
    mod = load("assets/sinks/static_site")
    files = [_font(tmp_path / "x1.ttf", "Brand Sans"), _font(tmp_path / "x2.ttf", "Brand Sans", 700), _font(tmp_path / "y.ttf", "Other"), str(tmp_path / "gone.ttf")]
    assert [(f[0], f[1]) for f in mod._brand_fonts("'Brand Sans', serif", files)] == [(files[0], 400), (files[1], 700)]
    assert "is for Other, not for" in caplog.text and "gone.ttf isn't there" in caplog.text
    assert mod._font_face("Brand Sans", files).count("@font-face") == 2
    assert [mod._font_stack(f) for f in ("DejaVu Serif", "Georgia, serif", "Source Sans 3", "Courier New", None)] == [
        "DejaVu Serif, serif", "Georgia, serif", "'Source Sans 3', sans-serif", "Courier New, monospace", None]


def test_the_email_takes_the_rest(light, monkeypatch):
    import dagster as dg
    import pandas as pd

    mod, sent = load("assets/sinks/smtp_send_asset"), []

    class Server:
        def __init__(self, *a, **k): pass
        def __enter__(self): return self
        def __exit__(self, *a): pass
        def send_message(self, m, *a, **k): sent.append(m)
        def __getattr__(self, name): return lambda *a, **k: None
    monkeypatch.setattr(mod.smtplib, "SMTP", Server)
    known = {**STEPS["assets/sinks/smtp_send_asset"][1], "body_template": "[Open](https://example.com)", "branding_key": "branding"}

    @dg.asset
    def u():
        return pd.DataFrame({"n": [1]})
    assert dg.materialize([u, *mod.SmtpSendAssetComponent(**known).build_defs(light).assets]).success
    html = sent[0].get_body(("html",)).get_content()
    assert ">Northlight</td>" in html and "font-family:Courier New, monospace" in html and "<img" not in html
    assert f'style="color:{mod._accent_words("#ffc83d")};text-decoration:underline">Open' in html
    with pytest.raises(ValueError, match="isn't there"):
        dg.materialize([u, *mod.SmtpSendAssetComponent(**known, logo_path="mine.png").build_defs(light).assets])


def test_the_scheduled_report_takes_it(project, tmp_path):
    import dagster as dg
    from email import message_from_bytes, policy

    path = "assets/sinks/scheduled_report_delivery"
    step = load(path).ScheduledReportDeliveryComponent(**{**STEPS[path][1], "output_dir": str(tmp_path)}, branding_key="branding", dry_run=True)
    assert dg.materialize(step.build_defs(project).assets).success
    mail = message_from_bytes(next(tmp_path.rglob("email.eml")).read_bytes(), policy=policy.default)
    html, logo = mail.get_body(("html",)).get_content(), next(p for p in mail.walk() if p.get_content_type() == "image/png")
    assert "background:#b4532a" in html and f'src="cid:{logo["Content-ID"][1:-1]}"' in html and "Copper &amp; Clay" in html and "Georgia, serif" in html


def test_the_sign_in_page_takes_it(project):
    path = "assets/sinks/static_site_publish"
    mod, filled = load(path), []
    settle = mod._settle_brand
    mod._settle_brand = lambda *a: filled.append(settle(*a)) or filled[-1]
    mod.StaticSitePublishComponent(**STEPS[path][1], branding_key="branding").build_defs(project)
    look = filled[0].signin_look()
    assert look["accent"] == "#b4532a" and look["words"] == "#ffffff" and look["font"] == "Georgia, serif" and look["logo"].startswith("data:image/png")
    files = mod.signin_files({"emails": []}, look)
    assert "#b4532a" in files["api/auth/_lib.js"] and "data:image" not in files["middleware.js"]


def test_a_table_report_takes_it(project, tmp_path):
    pytest.importorskip("reportlab")
    import dagster as dg
    import pandas as pd

    pytest.importorskip("PIL.Image").new("RGB", (60, 20), "#b4532a").save(project.path.parent / "branding" / "logo.png")
    mod = load("assets/sinks/pdf_report")

    @dg.asset
    def u():
        return pd.DataFrame({"n": [1]})

    def made(**settings):
        file = tmp_path / "t.pdf"
        assert dg.materialize([u, *mod.PdfReportComponent(asset_name="p", upstream_asset_key="u", file_path=str(file), **settings).build_defs(project).assets]).success
        return file.read_bytes()
    assert b"/Subtype /Image" in made(branding_key="branding") and b"/Subtype /Image" not in made()


def test_copies_are_identical():
    """Each shared block says the same wherever it is, and every step that takes a branding has the ones for its files and logo."""
    texts = {str(f.parent.relative_to(ROOT)): f.read_text(encoding="utf-8") for f in ROOT.glob("assets/*/*/component.py")}
    for block, least in (("files", 9), ("settings", 8), ("colors", 9), ("palette", 3), ("fonts", 9), ("pdf fonts", 2)):
        copies = [m.group(0) for t in texts.values() if (m := re.search(rf"# BEGIN brand {block} \(.*?# END brand {block}\n", t, re.S))]
        assert len(copies) == least and len(set(copies)) == 1, block
    assert {p for p, t in texts.items() if "branding_key: Optional" in t} == {*STEPS, "assets/ai/report_tools_server"}

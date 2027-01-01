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
    assert {k for k in mod.BrandingResourceComponent.model_fields if k not in ("resource_key", "file_links") and not k.startswith(("git_", "notion_", "google_"))} == set(mod.BrandingResource.model_fields)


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


def _run_git(at, *args):
    import subprocess

    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", *args], cwd=at, check=True, capture_output=True)


def _shared(tmp_path, yaml_text=None, logo=PNG + b"new"):
    repo = tmp_path / "shared"
    (repo / "brand").mkdir(parents=True)
    (repo / "brand" / "logo.png").write_bytes(logo)
    if yaml_text:
        (repo / "brand" / "defs.yaml").write_text(yaml_text, encoding="utf-8")
    _run_git(repo, "init", "-q", "-b", "main")
    _commit(repo)
    return repo


def _commit(repo):
    _run_git(repo, "add", "-A")
    _run_git(repo, "commit", "-q", "-m", "brand")


def _fetch(project, url, **settings):
    """What `dg utils refresh-defs-state` does for the branding. Returns the component."""
    mod = load("resources/branding_resource")
    here = project.path.parent / "branding"
    own = {"accent_color": "#b4532a", "logo_path": "branding/logo.png", **settings}
    branding = mod.BrandingResourceComponent(git_url=str(url) if url else None, **own)
    branding._here = here
    state = project.path.parent.parent / ".local_defs_state" / branding.defs_state_config.key / "state"
    state.parent.mkdir(parents=True, exist_ok=True)
    state.unlink(missing_ok=True)  # Dagster clears it first
    branding.write_state_to_path(state)
    return branding, state


THEIRS = """type: dagster_community_components.BrandingResourceComponent
attributes:
  resource_key: company
  company_name: Kiln
  accent_color: "#226688"
  logo_path: branding/logo.png
  footer: "{{ env.SECRET }}"
"""


def _step(project):
    mod = load("assets/sinks/static_site")
    step = mod.StaticSiteComponent(**STEPS["assets/sinks/static_site"][1], branding_key="branding")
    look = mod._brand_context(step, project)
    return mod._settle_brand(step, mod._use_connection(step, look, {"accent": "accent_color", "logo_path": "logo_path", "footer": "footer", "company_name": "company_name"}, key="branding_key"), look)


def test_the_newest_branding_is_fetched(project, tmp_path):
    repo = _shared(tmp_path, THEIRS)
    before = _step(project)
    branding, state = _fetch(project, repo)
    now = _step(project)
    assert before.accent == "#b4532a" and now.accent == "#226688" and now.company_name == "Kiln"
    assert Path(now.logo_path).read_bytes() == PNG + b"new"
    assert "SECRET" not in (now.footer or "")  # a file from elsewhere doesn't read this project's secrets
    assert branding.build_defs_from_state(None, state).resources["branding"].company_name == "Kiln"
    first = state.read_text(encoding="utf-8")
    _fetch(project, repo)
    assert state.read_text(encoding="utf-8") == first  # nothing new: nothing is fetched again
    (repo / "brand" / "logo.png").write_bytes(PNG + b"newer")
    _commit(repo)
    _fetch(project, repo)
    assert Path(_step(project).logo_path).read_bytes() == PNG + b"newer" and Path(now.logo_path).is_file()


def test_the_last_copy_stays_when_the_repository_is_away(project, tmp_path, caplog):
    repo = _shared(tmp_path, THEIRS)
    branding, state = _fetch(project, tmp_path / "nowhere")
    assert state.read_text(encoding="utf-8") == "" and "the one in this project" in caplog.text
    assert Path(_step(project).logo_path).read_bytes() == PNG  # never fetched: the project's own
    assert branding.build_defs_from_state(None, state).resources["branding"].accent_color == "#b4532a"
    _fetch(project, repo)
    repo.rename(tmp_path / "moved")
    _fetch(project, repo)
    assert "the last copy" in caplog.text and _step(project).accent == "#226688"


def test_a_setting_that_is_wrong_there_changes_nothing(project, tmp_path):
    repo = _shared(tmp_path, THEIRS)
    _fetch(project, repo)
    (repo / "brand" / "defs.yaml").write_text(THEIRS.replace("#226688", "blue"), encoding="utf-8")
    _commit(repo)
    _fetch(project, repo)
    assert _step(project).accent == "#226688"


def test_a_repository_with_only_a_logo(project, tmp_path):
    _fetch(project, _shared(tmp_path))
    now = _step(project)
    assert now.accent == "#b4532a" and Path(now.logo_path).read_bytes() == PNG + b"new"


def test_files_outside_the_repository_are_not_taken(project, tmp_path):
    repo = _shared(tmp_path, THEIRS.replace("branding/logo.png", "../../secret.png"))
    (tmp_path / "secret.png").write_bytes(b"secret")
    (repo / "brand" / "secret.png").symlink_to(tmp_path / "secret.png")
    _commit(repo)
    _fetch(project, repo)
    assert _step(project).logo_path is None


def test_dagster_fetches_it(tmp_path):
    """As `dg utils refresh-defs-state` does it: where Dagster puts the copy is where the steps look, and Dagster clears its own file first."""
    import asyncio

    pytest.importorskip("dagster.components.utils.project_paths")
    mod = load("resources/branding_resource")
    repo, root = _shared(tmp_path, THEIRS), tmp_path / "project"
    defs = root / "src" / "proj" / "defs"
    (defs / "branding").mkdir(parents=True)
    (defs / "step").mkdir()
    (defs / "branding" / "defs.yaml").write_text("type: x.BrandingResourceComponent\nattributes: {resource_key: branding}\n", encoding="utf-8")
    (root / "src" / "proj" / "__init__.py").write_text("", encoding="utf-8")
    (root / "pyproject.toml").write_text('[tool.dg]\ndirectory_type = "project"\n[tool.dg.project]\nroot_module = "proj"\n', encoding="utf-8")
    branding = mod.BrandingResourceComponent(git_url=str(repo))
    try:
        asyncio.run(branding.refresh_state(root))
    except ImportError:
        pytest.skip("this Dagster looks for the project another way")
    assert _step(SimpleNamespace(path=defs / "step")).accent == "#226688"
    repo.rename(tmp_path / "moved")
    asyncio.run(branding.refresh_state(root))
    assert _step(SimpleNamespace(path=defs / "step")).accent == "#226688"
    asyncio.run(mod.BrandingResourceComponent().refresh_state(root))  # one that follows nothing has nothing to fetch
    assert _step(SimpleNamespace(path=defs / "step")).accent != "#226688"


BLOCK, ROW = "a" * 32, "b" * 32
LINKS = {
    "branding/logo.png": f"https://www.notion.so/{BLOCK}",
    "branding/deck.pptx": f"https://www.notion.so/Assets-{ROW}?property=Files&name=Deck.pptx",
    "branding/sea.jpg": "https://drive.google.com/file/d/FFFFFFFFFFFFFFFFFFFF/view",
}


def _office(folder):
    import io
    import zipfile

    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        z.writestr(f"{folder}/x.xml", "x")
    return out.getvalue()


@pytest.fixture
def web(project, monkeypatch):
    """A pretend Notion, Google and web. `web` is {start of an address: what it answers}."""
    import requests

    for name in ("deck.pptx", "sea.jpg"):
        (project.path.parent / "branding" / name).write_bytes(b"old")
    monkeypatch.setenv("NOTION_TOKEN", "k")
    answers, asked = {}, []

    class Answer:
        def __init__(self, status=200, data=b"", headers=None):
            self.status_code, self.data, self.headers, self.is_redirect = status, data, headers or {}, status in (301, 302)

        def json(self):
            return self.data

        def iter_content(self, _size):
            return [self.data]

        __enter__ = lambda self: self
        __exit__ = lambda self, *_: None

    def get(url, headers=None, **_):
        asked.append((url, headers or {}))
        found = next((a for start, a in answers.items() if url.startswith(start)), None)
        found = (found,) if isinstance(found, (bytes, dict)) else found or (b"", 404)
        data, status, more = (*found, 200, {})[:3] if len(found) == 1 else (*found, {})[:3]
        if headers.get("If-None-Match") and headers["If-None-Match"] == more.get("etag"):
            return Answer(304)
        return Answer(status, data, more)

    monkeypatch.setattr(requests, "get", get)
    monkeypatch.setattr("socket.getaddrinfo", lambda host, *_a, **_k: [(0, 0, 0, "", ("10.0.0.1" if host.startswith("inside") else "93.184.216.34", 443))])
    answers.update({
        f"https://api.notion.com/v1/blocks/{BLOCK}": {"type": "image", "image": {"type": "file", "file": {"url": "https://s3.example/Logo.png?sig=SECRET"}}},
        f"https://api.notion.com/v1/pages/{ROW}": {"properties": {"Files": {"type": "files", "files": [
            {"name": "Other.pptx", "type": "external", "external": {"url": "https://s3.example/other"}},
            {"name": "Deck.pptx", "type": "external", "external": {"url": "https://docs.google.com/presentation/d/GGGGGGGGGGGGGGGGGGGG/edit"}}]}}},
        "https://s3.example/Logo.png": (PNG + b"new", 200, {"etag": '"1"'}),
        "https://docs.google.com/presentation/d/GGGGGGGGGGGGGGGGGGGG/export/pptx": (b"", 302, {"location": "https://files.example/deck"}),
        "https://files.example/deck": _office("ppt"),
        "https://drive.usercontent.google.com/download?id=FFFFFFFFFFFFFFFFFFFF": b"\xff\xd8\xffsea",
    })
    return answers, asked


def _linked(project, links=LINKS, **more):
    return _fetch(project, None, file_links=links, logo_path="branding/logo.png", pptx_template_path="branding/deck.pptx", pictures={"sea": "branding/sea.jpg"}, **more)


def _has(state):
    """{file name: what is in it} of the copy that is used."""
    at = state.parent / "copies" / state.read_text(encoding="utf-8") / "defs" / "branding"
    return {f.name: f.read_bytes() for f in at.iterdir() if f.name != "defs.yaml"}


def test_files_come_from_where_their_links_go(project, web):
    answers, asked = web
    before = _step(project)
    _branding, state = _linked(project)
    assert _has(state) == {"logo.png": PNG + b"new", "deck.pptx": _office("ppt"), "sea.jpg": b"\xff\xd8\xffsea"}
    now = _step(project)
    assert Path(before.logo_path).read_bytes() == PNG and Path(now.logo_path).read_bytes() == PNG + b"new" and now.accent == before.accent
    assert [u for u, h in asked if "Authorization" in h] == [u for u, _h in asked if u.startswith("https://api.notion.com/")]  # the key goes nowhere else
    first = state.read_text(encoding="utf-8")
    _linked(project)
    assert state.read_text(encoding="utf-8") == first and ("https://s3.example/Logo.png?sig=SECRET", '"1"') in [(u, h.get("If-None-Match")) for u, h in asked]


def test_a_file_that_cannot_be_fetched_stays_as_it_was(project, web, caplog):
    answers, _asked = web
    del answers["https://files.example/deck"]
    _branding, state = _linked(project)
    assert _has(state)["deck.pptx"] == b"old" and _has(state)["logo.png"] == PNG + b"new"  # never had it: the project's own
    answers["https://files.example/deck"] = _office("word")
    answers["https://s3.example/Logo.png"] = (b"", 403)
    answers["https://drive.usercontent.google.com/download"] = b"<html>sign in"
    answers["https://drive.usercontent.google.com/download?id=FFFFFFFFFFFFFFFFFFFF"] = b"<html>sign in"
    _branding, state = _linked(project)
    assert _has(state) == {"logo.png": PNG + b"new", "deck.pptx": b"old", "sea.jpg": b"\xff\xd8\xffsea"}
    assert "Using the last one" in caplog.text and "SECRET" not in caplog.text


def test_a_logo_may_become_a_jpg_and_nothing_inside_the_network_is_asked(project, web):
    answers, asked = web
    answers["https://s3.example/Logo.png"] = b"\xff\xd8\xffjpg"
    _branding, state = _linked(project, {**LINKS, "branding/sea.jpg": "https://inside.example/sea.jpg"})
    assert _has(state)["logo.jpg"] == b"\xff\xd8\xffjpg" and _has(state)["sea.jpg"] == b"old"
    assert Path(_step(project).logo_path).name == "logo.jpg" and not any("inside" in u for u, _h in asked)


def test_what_a_notion_link_stands_for():
    mod = load("resources/branding_resource")
    assert mod._notion_place(f"https://app.notion.com/p/team/Logo-{BLOCK}") == (BLOCK, "", "")
    assert mod._notion_place(f"https://notion.so.example.com/{BLOCK}") is None
    with pytest.raises(ValueError, match="https"):
        mod.BrandingResourceComponent(file_links={"branding/logo.png": "file:///etc/passwd"})


def test_copies_are_identical():
    """Each shared block says the same wherever it is, and every step that takes a branding has the ones for its files and logo."""
    texts = {str(f.parent.relative_to(ROOT)): f.read_text(encoding="utf-8") for f in ROOT.glob("assets/*/*/component.py")}
    for block, least in (("files", 9), ("settings", 8), ("colors", 9), ("palette", 3), ("fonts", 9), ("pdf fonts", 2)):
        copies = [m.group(0) for t in texts.values() if (m := re.search(rf"# BEGIN brand {block} \(.*?# END brand {block}\n", t, re.S))]
        assert len(copies) == least and len(set(copies)) == 1, block
    assert {p for p, t in texts.items() if "branding_key: Optional" in t} == {*STEPS, "assets/ai/report_tools_server"}


PNG_NEW, OFFICE = PNG + b"new", _office("ppt")
REF = "notion-file-block://b/a1?space_id=s&name=Logo.png"


@pytest.fixture
def signed_in(monkeypatch, tmp_path):
    """A pretend Notion for somebody who signed in: {page: its properties or text}, and the files it keeps."""
    pages, files, asked = {}, {}, []

    def tool(folder, name, given):
        asked.append((name, next(iter(given.values())), json.loads((Path(folder) / "tokens.json").read_text(encoding="utf-8"))["access_token"]))
        if name == "notion-get-file-content":
            return files[given["file"]]
        what = pages[given["id"]]
        return json.dumps({"text": what if isinstance(what, str) else f"<page>\n<properties>\n{json.dumps(what)}\n</properties>\n</page>"})

    mod = load("resources/branding_resource")
    monkeypatch.setitem(mod.BrandingResourceComponent._fetch_each.__globals__, "_notion_tool", tool)
    monkeypatch.setitem(globals(), "load", lambda _what: mod)
    (tmp_path / "me").mkdir()
    (tmp_path / "me" / "tokens.json").write_text(json.dumps({"access_token": "mine", "expires_at": 9e12}), encoding="utf-8")
    return mod, pages, files, asked, str(tmp_path / "me")


def test_a_notion_sign_in_instead_of_a_key(project, web, signed_in, monkeypatch):
    _mod, pages, files, asked, me = signed_in
    monkeypatch.delenv("NOTION_TOKEN")
    web[0]["https://docs.google.com/presentation/d/" + "D" * 20] = (OFFICE, 200)
    pages[ROW] = {"Preview": [REF], "Source": "https://docs.google.com/presentation/d/" + "D" * 20 + "/edit"}
    pages[BLOCK] = "<content>\n![The sea](notion-file-block://b/a2?space_id=s&name=sea.jpg)\n[Other](https://example.com/x)\n</content>"
    files.update({REF: PNG_NEW, "notion-file-block://b/a2?space_id=s&name=sea.jpg": b"\xff\xd8\xffnew"})
    links = {"branding/logo.png": f"https://www.notion.so/{ROW}?property=Preview&name=Logo.png", "branding/deck.pptx": f"https://www.notion.so/{ROW}?property=Source",
             "branding/sea.jpg": f"https://www.notion.so/{BLOCK}?within=page&name=sea.jpg"}
    settings = dict(file_links=links, notion_oauth_dir=me, pptx_template_path="branding/deck.pptx", pictures={"sea": "branding/sea.jpg"})
    _b, state = _fetch(project, None, **settings)
    at = state.parent / "copies" / state.read_text(encoding="utf-8") / "defs" / "branding"
    assert (at / "logo.png").read_bytes() == PNG_NEW and (at / "deck.pptx").read_bytes() == OFFICE and (at / "sea.jpg").read_bytes() == b"\xff\xd8\xffnew"
    assert {a[2] for a in asked} == {"mine"}

    asked.clear()
    _b, again = _fetch(project, None, **settings)
    assert again.read_text(encoding="utf-8") == state.read_text(encoding="utf-8") and {a[0] for a in asked} == {"notion-fetch"}  # a file that is the same isn't fetched again


def test_a_sign_in_kept_by_dagster(project, web, signed_in, monkeypatch, caplog):
    mod, pages, files, asked, me = signed_in
    monkeypatch.delenv("NOTION_TOKEN")
    pages[ROW], files[REF] = {"Preview": [REF]}, PNG_NEW
    kept = {"access_token": "stored", "expires_at": 9e12}
    monkeypatch.setitem(mod.BrandingResourceComponent._fetch_each.__globals__, "_read_mcp_state_token_blob", lambda key: kept if key == "notion" else {})
    settings = dict(file_links={"branding/logo.png": f"https://www.notion.so/{ROW}?property=Preview&name=Logo.png"}, notion_oauth_dir=me + "-not-here", notion_state_key="notion")
    _b, state = _fetch(project, None, **settings)
    assert (state.parent / "copies" / state.read_text(encoding="utf-8") / "defs" / "branding" / "logo.png").read_bytes() == PNG_NEW and {a[2] for a in asked} == {"stored"}
    kept["expires_at"] = 1
    _b, state = _fetch(project, None, **settings)
    assert (state.parent / "copies" / state.read_text(encoding="utf-8") / "defs" / "branding" / "logo.png").read_bytes() == PNG_NEW and "ran out" in caplog.text


def test_private_google_files_with_a_sign_in(project, web, tmp_path, caplog):
    answers, asked = web
    (tmp_path / "g").mkdir()
    (tmp_path / "g" / "tokens.json").write_text(json.dumps({"access_token": "mine", "expires_at": 9e12}), encoding="utf-8")
    deck, api = "D" * 20, "https://www.googleapis.com/drive/v3/files/"
    answers[api + deck + "/export"] = (b"", 403)  # too large for the usual way
    answers[api + deck] = {"modifiedTime": "1", "mimeType": "application/vnd.google-apps.presentation", "exportLinks": {
        "application/vnd.openxmlformats-officedocument.presentationml.presentation": f"https://docs.google.com/presentation/d/{deck}/export/pptx"}}
    answers["https://docs.google.com/presentation/d/" + deck] = (b"", 302, {"location": "https://doc-0.googleusercontent.com/x"})
    answers["https://doc-0.googleusercontent.com/x"] = OFFICE
    settings = dict(file_links={"branding/deck.pptx": f"https://docs.google.com/presentation/d/{deck}/edit"}, google_oauth_dir=str(tmp_path / "g"), pptx_template_path="branding/deck.pptx")
    _b, state = _fetch(project, None, **settings)
    assert (state.parent / "copies" / state.read_text(encoding="utf-8") / "defs" / "branding" / "deck.pptx").read_bytes() == OFFICE, caplog.text
    assert {u.split("/")[2] for u, h in asked if "Authorization" in h} == {"www.googleapis.com", "docs.google.com"}
    asked.clear()
    _fetch(project, None, **settings)
    assert len(asked) == 1  # only asked whether it changed

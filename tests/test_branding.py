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
    branded = mod._own_logo(page, mod._use_connection(page, project, {"logo_path": "logo_path"}, key="branding_key"), project)
    assert branded.logo_path == str(project.path.parent / "branding" / "logo.png")  # wherever the project runs
    assert mod._logo_data_url(branded.logo_path).startswith("data:image/png;base64,iVBOR")
    own = page.model_copy(update={"logo_url": "https://example.com/own.png"})
    branded = mod._own_logo(own, mod._use_connection(own, project, {"logo_path": "logo_path"}, key="branding_key"), project)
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


def test_copies_are_identical():
    blocks = [re.search(r"# BEGIN brand files.*?# END brand files", t, re.S).group(0) for f in ROOT.glob("assets/*/*/component.py")
              if "# BEGIN brand files" in (t := f.read_text(encoding="utf-8"))]
    assert len(blocks) == 4 and len(set(blocks)) == 1

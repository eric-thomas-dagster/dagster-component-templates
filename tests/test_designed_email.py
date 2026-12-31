"""A message written in Markdown goes out as a designed email, always with a plain version, and in people's own template if they have one."""
import importlib.util
from pathlib import Path

import dagster as dg
import pandas as pd
import pytest

PATH = Path(__file__).resolve().parents[1] / "assets/sinks/smtp_send_asset/component.py"
BODY = "**Problems**\n- Wait time, **20 minutes**.\n> Waited & waited\n- [News](https://example.com/a_b), [nowhere](#)\n\n| Week | Sales |\n|---|---|\n| 1 | 12.5 |\n\n<script>x</script>"


@pytest.fixture
def mod():
    spec = importlib.util.spec_from_file_location("designed_email", PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _sent(mod, monkeypatch, **settings):
    sent = []

    class Server:
        esmtp_features = {}

        def __init__(self, *a, **k): pass
        def __enter__(self): return self
        def __exit__(self, *a): pass
        def starttls(self, **k): pass
        def ehlo_or_helo_if_needed(self): pass
        def send_message(self, m): sent.append(m)

    monkeypatch.setattr(mod.smtplib, "SMTP", Server)

    @dg.asset
    def rows():
        return pd.DataFrame({"title": ["Reviews <1>"], "body": [BODY]})

    step = mod.SmtpSendAssetComponent(asset_name="mail", upstream_asset_key="rows", host="h", sender="a@example.com", to_template="b@example.com",
                                      subject_template="{title}", body_template="{body}", **settings)
    result = dg.materialize([rows, *step.build_defs(None).assets])
    text = sent[0].get_body(("plain",)).get_content()
    html = sent[0].get_body(("html",))
    return result, text, html and html.get_content()


def test_as_before_without_a_design(mod, monkeypatch):
    _, text, html = _sent(mod, monkeypatch)
    assert text.strip() == BODY and html is None


def test_designed_with_a_plain_version(mod, monkeypatch):
    result, text, html = _sent(mod, monkeypatch, text_format="markdown", accent_color="#112233", footer_template="From reviews", include_run_link=True, webserver_base_url="https://d.example.com/", logo_url="https://example.com/l.png")
    for part in ("Reviews &lt;1&gt;", ">Problems</h2>", "<strong>20 minutes</strong>", "Waited &amp; waited</blockquote>", 'href="https://example.com/a_b"', ">News</a>, nowhere", "#112233",
                 ">12.5</td>", "&lt;script&gt;", "From reviews", f"https://d.example.com/runs/{result.run_id}", 'src="https://example.com/l.png"'):
        assert part in html, part
    assert "<script" not in html
    assert text.startswith("Problems\n\u2022 Wait time, 20 minutes.") and "News (https://example.com/a_b), nowhere" in text


def test_a_linked_headline_has_a_line_of_its_own(mod):
    html = mod.markdown_to_email_html("- **[Big news](https://example.com/1)** It happened.\n- **Bold** start")
    assert "Big news</a></strong><br>It happened.</li>" in html and "<strong>Bold</strong> start" in html


def test_your_own_template(mod, monkeypatch):
    own = "<h1>{{ heading }}</h1>{% for r in rows %}<i>{{ r.title }}</i>{% endfor %}{{ body }}{{ '**x**' | markdown }}"
    _, _, html = _sent(mod, monkeypatch, text_format="markdown", heading_template="Hi {title}", html_template=own)
    assert html.startswith("<h1>Hi Reviews &lt;1&gt;</h1><i>Reviews &lt;1&gt;</i><h2") and "border-top:6px" not in html


def test_your_own_template_from_an_address(mod, monkeypatch):
    monkeypatch.setattr(mod, "_fetch_template", lambda url, token: f"{url} {{{{ subject }}}}")
    assert _sent(mod, monkeypatch, html_template_url="https://example.com/t")[2].strip() == "https://example.com/t Reviews &lt;1&gt;"


@pytest.mark.parametrize("settings", [{"html_template": "a", "html_template_url": "https://b"}, {"html_body_template": "a", "text_format": "markdown"}, {"accent_color": 'red;"'}])
def test_settings_that_contradict(mod, settings):
    with pytest.raises(ValueError):
        mod.SmtpSendAssetComponent(asset_name="m", upstream_asset_key="r", host="h", sender="a@b.c", to_template="b@b.c", **settings)


@pytest.mark.parametrize("text", ["", "|", "| a |", "```\nnever closed", "- \n>", "**", "[a](https://b", "1. a\n- b\n  - c\n2. d", "\x00" + "1\x00", "*" * 400])
def test_strange_text_never_stops_it(mod, text):
    assert isinstance(mod.markdown_to_email_html(text), str) and isinstance(mod.markdown_to_plain(text), str)

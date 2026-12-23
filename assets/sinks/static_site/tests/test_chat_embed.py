"""site_type chat: embedding the chat on other sites (chat.embed_allowed_origins).

Off by default: the page may only be framed by itself and api/ask answers as before. On, the build writes embed.js
(launcher + side panel), sets CSP frame-ancestors in vercel.json, adds the 'Embed this chat' dialog, and api/ask
refuses requests whose Origin (or reported framing site) isn't this site or an allowed origin."""
import datetime as dt
import json
import re
import shutil
import subprocess

import pytest

NOW = dt.datetime(2026, 12, 12, 9, 0)
DIRECT = {"backend": "direct", "direct": {"table": "public.kb"}}
DAGSTER = {"backend": "dagster", "graphql_url": "https://o.dagster.cloud/prod/graphql", "location_name": "l", "asset_key": "a"}
ORIGINS = ["https://docs.example.com", "http://localhost:3000"]
node = shutil.which("node")
needs_node = pytest.mark.skipif(not node, reason="node not installed")


def _write(mod, tmp_path, chat, **kw):
    c = mod.StaticSiteComponent(asset_name="site", output_dir=str(tmp_path / "site"), site_type="chat", site_title="Ask Acme",
                                chat=chat, **kw)
    out = c.write(now=NOW)
    return out, tmp_path / "site"


def _csp(site):
    hdrs = json.loads((site / "vercel.json").read_text(encoding="utf-8"))["headers"]
    assert hdrs[0]["source"] == "/(.*)"
    return {h["key"]: h["value"] for h in hdrs[0]["headers"]}["Content-Security-Policy"]


def _page_cfg(html):
    return json.loads(html.split('id="chatcfg">', 1)[1].split("</script>", 1)[0])


@pytest.mark.parametrize("chat", [DIRECT, DAGSTER], ids=["direct", "dagster"])
def test_no_embedding_by_default(mod, tmp_path, chat):
    out, site = _write(mod, tmp_path, chat)
    assert "embed.js" not in out["files"]
    assert _csp(site) == "frame-ancestors 'self'"
    html = (site / "index.html").read_text(encoding="utf-8")
    assert 'id="embedbtn"' not in html and 'id="embeddlg"' not in html and _page_cfg(html)["embed"] is False
    assert "embed=1" in html  # the compact mode is always there; only the site itself may frame it


@pytest.mark.parametrize("chat", [DIRECT, DAGSTER], ids=["direct", "dagster"])
def test_allowed_origins_write_loader_csp_and_dialog(mod, tmp_path, chat):
    out, site = _write(mod, tmp_path, {**chat, "embed_allowed_origins": ORIGINS, "show_embed_link": True}, accent="#ff5500")
    assert "embed.js" in out["files"]
    assert _csp(site) == "frame-ancestors 'self' https://docs.example.com http://localhost:3000"
    html = (site / "index.html").read_text(encoding="utf-8")
    assert 'id="embedbtn"' in html and "Embed this chat" in html and 'id="embeddlg"' in html
    assert _page_cfg(html)["embed_origins"] == ORIGINS
    assert "html.embed header.nav" in html and "html.embed .site-foot" in html  # ?embed=1 drops header, nav and footer
    loader = (site / "embed.js").read_text(encoding="utf-8")
    assert '{"title": "Ask Acme", "accent": "#ff5500"}' in loader
    for opt in ("ds.position", "ds.title", "ds.accent", "ds.open", "ds.width", "?embed=1", "window.StaticSiteChat"):
        assert opt in loader


def test_any_site_with_star(mod, tmp_path):
    _, site = _write(mod, tmp_path, {**DIRECT, "embed_allowed_origins": ["*"]})
    assert _csp(site) == "frame-ancestors *"


@pytest.mark.parametrize("origin", ["docs.example.com", "https://docs.example.com/", "https://docs.example.com/chat",
                                    "http://docs.example.com", "javascript:alert(1)", "https://a b.com"])
def test_origins_are_validated(mod, tmp_path, origin):
    with pytest.raises(ValueError, match="embed_allowed_origins"):
        _write(mod, tmp_path, {**DIRECT, "embed_allowed_origins": [origin]})


@needs_node
def test_page_scripts_and_loader_parse(mod, tmp_path):
    _, site = _write(mod, tmp_path, {**DIRECT, "embed_allowed_origins": ORIGINS, "show_embed_link": True})
    html = (site / "index.html").read_text(encoding="utf-8")
    scripts = re.findall(r"<script>(.*?)</script>", html, re.S)
    (tmp_path / "page.js").write_text("\n;\n".join(scripts), encoding="utf-8")
    for f in (tmp_path / "page.js", site / "embed.js", site / "api/_kb.js", site / "api/ask.js"):
        r = subprocess.run([node, "--check", str(f)], capture_output=True, text=True, encoding="utf-8", errors="replace")
        assert r.returncode == 0, r.stderr


CASES = [  # (headers, body, refused?)
    ({"host": "chat.example.com", "origin": "https://chat.example.com"}, {}, False),          # its own page
    ({"host": "chat.example.com", "origin": "https://chat.example.com"},
     {"embed_origin": "https://docs.example.com"}, False),                                    # framed by an allowed site
    ({"host": "chat.example.com", "origin": "https://chat.example.com"},
     {"embed_origin": "https://evil.example"}, True),                                         # framed by another site
    ({"host": "chat.example.com", "origin": "https://docs.example.com"}, {}, False),          # allowed site calling directly
    ({"host": "chat.example.com", "origin": "https://evil.example"}, {}, True),               # another web page
    ({"host": "chat.example.com"}, {}, True),                                                 # no Origin: not a browser
]


def _origin_results(fn_dir, module):
    script = f"""const m = require({json.dumps(str(module))});
const cases = {json.dumps([[h, b] for h, b, _ in CASES])};
process.stdout.write(JSON.stringify(cases.map(([h, b]) => m.originError({{ headers: h }}, b))));"""
    return json.loads(subprocess.run([node, "-e", script], cwd=fn_dir, capture_output=True, text=True, check=True, encoding="utf-8").stdout)


@needs_node
@pytest.mark.parametrize("chat,module", [(DIRECT, "api/_kb.js"), (DAGSTER, "api/ask.js")], ids=["direct", "dagster"])
def test_origin_check_uses_the_allow_list(mod, tmp_path, chat, module):
    _, site = _write(mod, tmp_path, {**chat, "embed_allowed_origins": ["https://docs.example.com"]})
    got = _origin_results(site, site / module)
    assert [bool(x) for x in got] == [refused for _, _, refused in CASES]


@needs_node
def test_origin_check_is_off_without_embedding(mod, tmp_path):
    _, site = _write(mod, tmp_path, DIRECT)
    assert _origin_results(site, site / "api/_kb.js") == [None] * len(CASES)


@needs_node
def test_direct_ask_refuses_another_origin_before_spending_anything(mod, tmp_path):
    _, site = _write(mod, tmp_path, {**DIRECT, "embed_allowed_origins": ["https://docs.example.com"]})
    script = """const h = require("./api/ask.js");
const res = { code: 0, status(c) { this.code = c; return this; }, json(o) { process.stdout.write(JSON.stringify([this.code, o])); } };
h({ method: "POST", headers: { host: "chat.example.com", origin: "https://evil.example" }, body: { question: "hi" } }, res);"""
    code, body = json.loads(subprocess.run([node, "-e", script], cwd=site, capture_output=True, text=True, check=True, encoding="utf-8").stdout)
    assert code == 403 and "embed" in body["error"]


def test_embed_link_is_hidden_unless_asked_for(mod, tmp_path):
    out, site = _write(mod, tmp_path, {**DIRECT, "embed_allowed_origins": ORIGINS})
    assert "embed.js" in out["files"]  # embedding works; the page just doesn't advertise it
    html = (site / "index.html").read_text(encoding="utf-8")
    assert 'id="embedbtn"' not in html and 'id="embeddlg"' not in html and _page_cfg(html)["embed"] is False
    with pytest.raises(ValueError, match="show_embed_link needs"):
        _write(mod, tmp_path, {**DIRECT, "show_embed_link": True})

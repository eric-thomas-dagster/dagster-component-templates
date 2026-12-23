"""A small local site (two origins) served by http.server, built to contain one of each problem the audit finds."""
import importlib.util
import pathlib
import threading
from functools import partial
from http.server import HTTPServer, SimpleHTTPRequestHandler

import pytest


@pytest.fixture
def mod():
    path = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("playwright_site_audit_component", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _serve(root):
    class Quiet(SimpleHTTPRequestHandler):
        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), partial(Quiet, directory=str(root)))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_port}"


@pytest.fixture
def site(tmp_path):
    other = tmp_path / "other"
    other.mkdir()
    (other / "ok.html").write_text("<p>external ok</p>", encoding="utf-8")
    other_srv, other_url = _serve(other)

    root = tmp_path / "site"
    root.mkdir()
    pages = {
        "index.html": f"""<a href="/about.html">About</a> <a href="/missing.html">Gone</a> <a href="/dead.html">Dead</a>
            <a href="{other_url}/ok.html">Partner</a> <a href="{other_url}/nope.html">Old partner</a>
            <a href="/signup.html">Sign up</a> <a href="mailto:hi@example.com">Mail</a> <div id="nav"></div>
            <script>setTimeout(() => {{ const a = document.createElement('a'); a.href = '/js-only.html';
              a.textContent = 'Rendered'; document.getElementById('nav').appendChild(a); }}, 50);</script>""",
        "about.html": '<a href="/index.html">Home</a><script>console.error("analytics failed to load")</script>',
        "dead.html": "<h1>No way out</h1>",
        "js-only.html": '<a href="/index.html">Home</a>',
        "signup.html": """<a href="/index.html">Home</a><input id="email"><button id="go">Start trial</button>
            <script>document.getElementById('go').onclick = () => {
              location.href = '/welcome.html?e=' + encodeURIComponent(document.getElementById('email').value); };</script>""",
        "welcome.html": '<a href="/index.html">Home</a><p>Check your inbox</p>',
    }
    for name, html in pages.items():
        (root / name).write_text(f"<html><head><title>{name}</title></head><body>{html}</body></html>", encoding="utf-8")
    srv, url = _serve(root)
    yield url, other_url
    srv.shutdown()
    other_srv.shutdown()

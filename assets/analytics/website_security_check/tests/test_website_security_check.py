"""Against a made-up website on this computer."""
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
SECRET = "sk-very-secret"
SAFE = {"Content-Security-Policy": "default-src 'self'; frame-ancestors 'none'", "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer"}


class Site:
    def __init__(self):
        self.pages, self.headers, self.asked, self.reflect, self.status = {}, {}, [], False, 200
        site = self

        class Handler(BaseHTTPRequestHandler):
            server_version, sys_version = "web", ""

            def log_message(self, *a):
                pass

            def do_GET(self):
                site.asked.append(("GET", self.path))
                body = site.pages.get(self.path, "<h1>Home</h1>").encode()
                self.send_response(site.status)
                for k, v in site.headers.items():
                    for one in v if isinstance(v, list) else [v]:
                        self.send_header(k, one)
                if site.reflect and self.headers.get("Origin"):
                    self.send_header("Access-Control-Allow-Origin", self.headers["Origin"])
                    self.send_header("Access-Control-Allow-Credentials", "true")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture
def site():
    s = Site()
    yield s
    s.server.shutdown()


def names(found):
    return {f["finding_id"].split("|")[1] for f in found}


def test_a_page_for_every_address_is_not_a_file_left_open(site):
    site.headers = SAFE
    assert names(mod.look_at(site.url)) == {"http"}


def test_files_left_open_are_found_and_their_content_is_not_kept(site):
    site.pages = {"/.env": f"API_KEY={SECRET}\n", "/.git/HEAD": "ref: refs/heads/main\n", "/backup.sql": "CREATE TABLE users"}
    found = mod.look_at(site.url)
    assert {"open/.env", "open/.git/HEAD", "open/backup.sql"} <= names(found)
    assert SECRET not in str(found)


def test_headers_cookies_and_other_sites(site):
    site.headers = {"Set-Cookie": ["session=abc", "ok=1; HttpOnly"], "X-Powered-By": "PHP/7.4.1"}
    site.reflect = True
    found = mod.look_at(site.url)
    assert {"csp", "frames", "nosniff", "referrer", "version", "cookie-httponly", "cors"} <= names(found)
    assert "session" in next(f["finding"] for f in found if f["finding_id"].endswith("cookie-httponly")) and "abc" not in str(found)


def test_what_only_counts_on_a_protected_site():
    assert "hsts" in names(mod.about_headers("a", {}, secure=True)) and "hsts" not in names(mod.about_headers("a", {}, secure=False))
    assert "cookie-secure" in names(mod.about_cookies("a", ["s=1; HttpOnly"], secure=True))
    assert not mod.about_cookies("a", ["s=1; httponly; Secure; SameSite=Lax"], secure=True)


def test_a_site_that_is_down_keeps_its_findings():
    a, b = mod._finding("a", "x", "high", "f", "m", "h"), mod._finding("b", "y", "low", "f", "m", "h")
    rows, keep = mod.compare([a, b], {}, [], "2026-01-01")
    assert [r["status"] for r in rows] == ["new", "new"]
    rows, keep = mod.compare([a], keep, ["b"], "2026-01-02")
    assert [(r["site"], r["status"], r["first_seen"]) for r in rows] == [("a", "still there", "2026-01-01"), ("b", "couldn't look", "2026-01-01")]
    rows, keep = mod.compare([], keep, [], "2026-01-03")
    assert {r["status"] for r in rows} == {"fixed"} and not keep
    assert mod.compare([], keep, [], "2026-01-04") == ([], {})


def run(site, instance, **more):
    defs = mod.WebsiteSecurityCheckComponent(asset_name="website/check", sites=[site.url], **more).build_defs(None)
    return dg.materialize(list(defs.assets), instance=instance, raise_on_error=False)


def test_the_next_run_says_what_is_new_and_what_is_fixed(site):
    site.headers = SAFE
    with dg.DagsterInstance.ephemeral() as instance:
        site.pages = {"/.env": "A=1"}
        assert set(run(site, instance, i_may_check_these=True).output_for_node("website__check")["status"]) == {"new"}
        site.pages = {"/.git/HEAD": "ref: refs/heads/main"}
        frame = run(site, instance, i_may_check_these=True).output_for_node("website__check")
        assert dict(zip(frame["finding_id"].str.split("|").str[1], frame["status"])) == {"open/.git/HEAD": "new", "http": "still there", "open/.env": "fixed"}
        assert list(frame["what_to_do"]) == ["New since last time", "Fix this first", "Fixed"]
    assert {m for m, _ in site.asked} == {"GET"}


def test_it_asks_nothing_until_the_site_is_confirmed(site):
    with dg.DagsterInstance.ephemeral() as instance:
        assert not run(site, instance).success
    assert site.asked == []


def test_a_site_that_answers_with_errors_was_not_checked(site):
    site.status = 503
    with dg.DagsterInstance.ephemeral() as instance:
        assert not run(site, instance, i_may_check_these=True).success

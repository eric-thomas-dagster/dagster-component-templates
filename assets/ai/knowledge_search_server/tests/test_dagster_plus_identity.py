"""identity mode dagster_plus_token: the caller is whoever Dagster+ says owns the bearer token. A real local HTTP
server stands in for the Dagster+ GraphQL endpoint."""
import importlib.util
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("kss_dp_identity", HERE / "component.py")
kss = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kss)
RequestIdentity = kss.RequestIdentity

TOKENS = {"user:acme:good": "Ann@Acme.com"}


@pytest.fixture()
def dagster_plus():
    calls = []

    class H(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", 0)))
            token = self.headers.get("Dagster-Cloud-Api-Token", "")
            calls.append(token)
            email = TOKENS.get(token)
            if email is None:
                self.send_response(401)
                self.end_headers()
                return
            body = json.dumps({"data": {"identity": {"viewer": {"email": email}}}}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_port}/acme/prod/graphql", calls
    srv.shutdown()


def test_a_dagster_plus_token_is_the_email_dagster_plus_returns(dagster_plus):
    url, _ = dagster_plus
    ident = RequestIdentity("dagster_plus_token", dagster_plus_url=url)
    assert ident.user({"Authorization": "Bearer user:acme:good"}) == "Ann@Acme.com"


def test_anything_else_is_no_identity(dagster_plus):
    url, _ = dagster_plus
    ident = RequestIdentity("dagster_plus_token", dagster_plus_url=url)
    assert ident.user({"authorization": "Bearer user:acme:forged"}) == ""
    assert ident.user({"authorization": "Basic abc"}) == ""
    assert ident.user({"x-user-email": "eve@x.com"}) == ""
    assert ident.user({}) == ""


def test_a_verified_token_is_asked_about_once(dagster_plus):
    url, calls = dagster_plus
    ident = RequestIdentity("dagster_plus_token", dagster_plus_url=url)
    for _ in range(3):
        assert ident.user({"authorization": "Bearer user:acme:good"}) == "Ann@Acme.com"
    assert calls == ["user:acme:good"]


def test_an_unreachable_dagster_plus_is_no_identity():
    ident = RequestIdentity("dagster_plus_token", dagster_plus_url="http://127.0.0.1:9/graphql")
    assert ident.user({"authorization": "Bearer user:acme:good"}) == ""


@pytest.mark.parametrize("url", [None, "", "http://acme.dagster.cloud/graphql", "ftp://x/graphql", "https:///graphql"])
def test_the_url_must_be_https_or_local(url):
    with pytest.raises(ValueError, match="dagster_plus_url"):
        RequestIdentity("dagster_plus_token", dagster_plus_url=url)

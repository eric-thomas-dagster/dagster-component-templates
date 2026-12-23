"""Runs the asset against a real local callee (stdlib http.server): the callee answers the request,
then calls the callback URL from the body on another thread, as an ADF WebHook target does."""
import http.server
import json
import threading
import time
import urllib.request

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()


class _Callee:
    """Records each request; then POSTs `callback_body` to its callBackUri (unless None)."""

    def __init__(self, callback_body=None, status=202, delay=0.05, prop="callBackUri", inbox=None):
        self.requests = []
        outer = self

        class H(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                outer.requests.append({"body": body, "headers": dict(self.headers)})
                self.send_response(status)
                self.end_headers()
                if callback_body is not None and status < 300:
                    threading.Thread(target=outer._call_back, args=(body[prop],), daemon=True).start()

            def log_message(self, *a):
                pass

        self.callback_body, self.delay, self.inbox = callback_body, delay, inbox
        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}/jobs"

    def _call_back(self, url):
        time.sleep(self.delay)
        if self.inbox:  # what webhook_inbox_receiver would append
            path = "/" + url.split("/", 3)[3]
            with open(self.inbox, "a", encoding="utf-8") as fh:
                fh.write(json.dumps({"received_at": "now", "path": path, "body": self.callback_body}) + "\n")
            return
        req = urllib.request.Request(url, data=json.dumps(self.callback_body).encode(), method="POST",
                                     headers={"Content-Type": "application/json"})
        urllib.request.urlopen(req, timeout=5).read()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


def _run(**attrs):
    attrs.setdefault("asset_name", "hook")
    attrs.setdefault("listen_host", "127.0.0.1")
    comp = mod.WebhookCallbackAssetComponent(**attrs)
    return dg.materialize(comp.build_defs(context=None).assets, raise_on_error=False)


def _md(result):
    return result.asset_materializations_for_node("hook")[0].metadata


def test_posts_the_body_with_a_callback_uri_and_waits_for_the_callback(monkeypatch):
    monkeypatch.setenv("TEST_HOOK_KEY", "s3cret")
    callee = _Callee(callback_body={"Output": {"rows": 3}})
    try:
        result = _run(url=callee.url, body={"job": "nightly"}, header_env_vars={"x-api-key": "TEST_HOOK_KEY"}, timeout="5")
    finally:
        callee.close()
    assert result.success
    (req,) = callee.requests
    assert req["body"]["job"] == "nightly"
    assert req["body"]["callBackUri"].startswith("http://127.0.0.1:")
    assert req["headers"]["x-api-key"] == "s3cret"
    assert _md(result)["callback_output"].value == {"rows": 3}


def test_custom_callback_property():
    callee = _Callee(callback_body={}, prop="callbackUrl")
    try:
        result = _run(url=callee.url, callback_uri_property="callbackUrl", timeout="5")
    finally:
        callee.close()
    assert result.success


def test_times_out_when_no_callback_comes():
    callee = _Callee(callback_body=None)
    try:
        result = _run(url=callee.url, timeout="1")
    finally:
        callee.close()
    assert not result.success
    assert "no callback" in str(result.all_events)


def test_non_2xx_response_fails_without_waiting():
    callee = _Callee(callback_body={}, status=500)
    try:
        t0 = time.monotonic()
        result = _run(url=callee.url, timeout="30")
    finally:
        callee.close()
    assert not result.success and time.monotonic() - t0 < 10
    assert "returned 500" in str(result.all_events)


@pytest.mark.parametrize(
    "body",
    [{"StatusCode": "403"}, {"statusCode": 500, "error": {"errorCode": "E1", "message": "boom"}},
     {"Error": {"ErrorCode": "Bad", "Message": "nope"}}],
)
def test_report_status_on_callback_fails_on_an_error_callback(body):
    callee = _Callee(callback_body=body)
    try:
        result = _run(url=callee.url, timeout="5", report_status_on_callback=True)
    finally:
        callee.close()
    assert not result.success


def test_error_callback_succeeds_when_status_is_not_reported():
    callee = _Callee(callback_body={"StatusCode": "403"})
    try:
        result = _run(url=callee.url, timeout="5")
    finally:
        callee.close()
    assert result.success


def test_report_status_on_callback_passes_a_200_callback():
    callee = _Callee(callback_body={"StatusCode": "200", "Output": {"ok": True}})
    try:
        result = _run(url=callee.url, timeout="5", report_status_on_callback=True)
    finally:
        callee.close()
    assert result.success


def test_inbox_mode_waits_for_the_inbox_line(tmp_path):
    inbox = tmp_path / "inbox.jsonl"
    inbox.write_text(json.dumps({"path": "/hooks/old-token", "body": {"StatusCode": 500}}) + "\n", encoding="utf-8")
    callee = _Callee(callback_body={"Output": {"x": 1}}, inbox=str(inbox))
    try:
        result = _run(url=callee.url, timeout="5", callback_mode="inbox", inbox_path=str(inbox),
                      callback_base_url="https://hooks.example.com/hooks", poll_interval_seconds=0.05,
                      report_status_on_callback=True)
    finally:
        callee.close()
    assert result.success
    assert callee.requests[0]["body"]["callBackUri"].startswith("https://hooks.example.com/hooks/")
    assert _md(result)["callback_output"].value == {"x": 1}


def test_dry_run_sends_nothing():
    callee = _Callee(callback_body={})
    try:
        result = _run(url=callee.url, dry_run=True)
    finally:
        callee.close()
    assert result.success and callee.requests == []


def test_inbox_mode_needs_its_settings():
    with pytest.raises(ValueError):
        mod.WebhookCallbackAssetComponent(asset_name="h", url="http://x", callback_mode="inbox").build_defs(context=None)


def test_timeout_parsing():
    assert mod._parse_timeout("00:10:00") == 600
    assert mod._parse_timeout("1.00:00:01") == 86401
    assert mod._parse_timeout(None) == 600


def _run_with_resources(resources, **attrs):
    attrs.setdefault("asset_name", "hook")
    attrs.setdefault("listen_host", "127.0.0.1")
    comp = mod.WebhookCallbackAssetComponent(**attrs)
    return dg.materialize(comp.build_defs(context=None).assets, resources=resources, raise_on_error=False)


def _load_http_resource_module():
    import importlib.util
    import pathlib

    path = pathlib.Path(__file__).resolve().parents[4] / "resources" / "http_resource" / "component.py"
    spec = importlib.util.spec_from_file_location("http_resource_component_for_webhook_test", path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_resource_key_sends_through_a_real_http_resource_with_basic_auth_and_base_url():
    import base64

    http_mod = _load_http_resource_module()
    callee = _Callee(callback_body={"Output": {"ok": 1}})
    base = callee.url.rsplit("/", 1)[0]
    try:
        res = http_mod.HTTPResource(base_url=base, auth_type="basic", auth_username="svc", auth_password="pw")
        result = _run_with_resources({"jobs_api": res}, url="/jobs", resource_key="jobs_api", timeout="5",
                                     headers={"X-Extra": "1"})
    finally:
        callee.close()
    assert result.success
    (req,) = callee.requests
    assert req["headers"]["Authorization"] == "Basic " + base64.b64encode(b"svc:pw").decode()
    assert req["headers"]["X-Extra"] == "1"
    assert req["body"]["callBackUri"].startswith("http://127.0.0.1:")


class _TokenResource(dg.ConfigurableResource):
    """Stands in for an http_resource whose auth (e.g. azure_managed_identity) yields a bearer token."""

    token: str = "tok"

    def get_session(self):
        import requests

        s = requests.Session()
        s.headers["Authorization"] = f"Bearer {self.token}"
        return s

    def _resolve_url(self, path):
        return path


def test_resource_key_uses_the_resources_session_auth():
    callee = _Callee(callback_body={})
    try:
        result = _run_with_resources({"api": _TokenResource(token="aad-token")}, url=callee.url,
                                     resource_key="api", timeout="5")
    finally:
        callee.close()
    assert result.success
    assert callee.requests[0]["headers"]["Authorization"] == "Bearer aad-token"


def test_no_resource_key_sends_no_authorization_header():
    callee = _Callee(callback_body={})
    try:
        result = _run(url=callee.url, timeout="5")
    finally:
        callee.close()
    assert result.success
    assert "Authorization" not in callee.requests[0]["headers"]


def test_resource_key_is_required_unless_dry_run():
    comp = mod.WebhookCallbackAssetComponent(asset_name="h", url="http://x", resource_key="api")
    (a,) = comp.build_defs(context=None).assets
    assert "api" in a.required_resource_keys
    comp = mod.WebhookCallbackAssetComponent(asset_name="h", url="http://x", resource_key="api", dry_run=True)
    (a,) = comp.build_defs(context=None).assets
    assert "api" not in a.required_resource_keys

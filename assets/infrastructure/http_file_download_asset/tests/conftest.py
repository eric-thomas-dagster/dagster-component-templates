"""Loads component.py directly, and runs a real local HTTP server (http.server) for the tests."""
import importlib.util
import json
import pathlib
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import ModuleType

import pytest

_HERE = pathlib.Path(__file__).resolve().parent.parent
_ROOT = _HERE.parent.parent.parent


def load_module(path: pathlib.Path, name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_module(_HERE / "component.py", "http_file_download_asset_component")


@pytest.fixture()
def http_resource_mod():
    return load_module(_ROOT / "resources" / "http_resource" / "component.py", "http_resource_component_for_download")


class _Handler(BaseHTTPRequestHandler):
    requests_seen = []

    def log_message(self, *args):  # keep test output quiet
        pass

    def _handle(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        _Handler.requests_seen.append({
            "method": self.command, "path": self.path, "headers": dict(self.headers), "body": body,
        })
        if self.path.startswith("/missing"):
            self.send_response(404)
            self.end_headers()
            self.wfile.write(b"not here")
            return
        if self.path.startswith("/echo"):
            payload = json.dumps({"method": self.command, "path": self.path, "body": body.decode()}).encode()
            ctype = "application/json"
        else:
            payload = bytes(range(256)) * 40  # 10 KiB of binary
            ctype = "application/octet-stream"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    do_GET = do_POST = do_PUT = _handle


@pytest.fixture()
def server():
    _Handler.requests_seen = []
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}", _Handler.requests_seen
    finally:
        httpd.shutdown()
        httpd.server_close()

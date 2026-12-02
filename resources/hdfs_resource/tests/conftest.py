"""Shared test helpers for HDFSResource. Mocks only `requests`' HTTP calls against
a fake in-memory WebHDFS server -- real file-shaped assertions (bytes written/read,
listed FileStatus entries) run against the fake."""
import importlib.util
import pathlib
import sys
from types import ModuleType

import pytest


def load_component_module() -> ModuleType:
    component_py = pathlib.Path(__file__).resolve().parent.parent / "component.py"
    spec = importlib.util.spec_from_file_location("hdfs_resource_component", component_py)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return load_component_module()


class FakeResponse:
    def __init__(self, status_code=200, json_body=None, content=b""):
        self.status_code = status_code
        self._json = json_body
        self.content = content

    def json(self):
        return self._json

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests
            raise requests.HTTPError(f"HTTP {self.status_code}")


class FakeWebHDFS:
    """In-memory fake standing in for a real WebHDFS NameNode + DataNode pair.
    `files` maps hdfs_path -> bytes. Directories are implicit (any path with
    children counts as existing)."""

    def __init__(self):
        self.files = {}  # path -> bytes
        self.dirs = {"/"}

    def _op(self, op, query):
        return query.get("op", [None])[0] if isinstance(query.get("op"), list) else query.get("op")

    def handle_get(self, url):
        path, op, params = _parse(url)
        if op == "LISTSTATUS":
            prefix = path.rstrip("/") + "/"
            names = sorted({p[len(prefix):].split("/")[0] for p in self.files if p.startswith(prefix) and p != path})
            entries = [
                {"pathSuffix": n, "type": "FILE", "length": len(self.files[prefix + n])}
                for n in names if (prefix + n) in self.files
            ]
            return FakeResponse(200, {"FileStatuses": {"FileStatus": entries}})
        if op == "GETFILESTATUS":
            if path not in self.files and path not in self.dirs:
                return FakeResponse(404)
            return FakeResponse(200, {"FileStatus": {"pathSuffix": "", "type": "FILE" if path in self.files else "DIRECTORY"}})
        if op == "OPEN":
            if path not in self.files:
                return FakeResponse(404)
            return FakeResponse(200, {"Location": f"http://fake-datanode/webhdfs/v1{path}?op=OPEN"}, content=self.files[path])
        raise AssertionError(f"unexpected GET op {op}")

    def handle_put(self, url, data=None):
        path, op, params = _parse(url)
        if op == "MKDIRS":
            self.dirs.add(path)
            return FakeResponse(200, {"boolean": True})
        if op == "CREATE":
            return FakeResponse(200, {"Location": f"http://fake-datanode/webhdfs/v1{path}?op=CREATE"})
        if op == "OPEN":
            # shouldn't be hit directly -- download reads via the Location from GET OPEN
            raise AssertionError("OPEN should not be a PUT")
        raise AssertionError(f"unexpected PUT op {op}")

    def handle_put_datanode(self, url, data):
        path, op, params = _parse(url)
        assert op == "CREATE"
        body = data.read() if hasattr(data, "read") else data
        self.files[path] = body
        return FakeResponse(201)

    def handle_get_datanode(self, url):
        path, op, params = _parse(url)
        assert op == "OPEN"
        return FakeResponse(200, content=self.files[path])

    def handle_delete(self, url):
        path, op, params = _parse(url)
        assert op == "DELETE"
        existed = path in self.files
        self.files.pop(path, None)
        return FakeResponse(200, {"boolean": existed})


def _parse(url):
    import urllib.parse
    parsed = urllib.parse.urlparse(url)
    params = urllib.parse.parse_qs(parsed.query)
    op = params.get("op", [None])[0]
    # strip the /webhdfs/v1 prefix
    path = parsed.path
    if path.startswith("/webhdfs/v1"):
        path = path[len("/webhdfs/v1"):]
    return path or "/", op, params


@pytest.fixture()
def fake_webhdfs(monkeypatch):
    server = FakeWebHDFS()

    fake_requests = ModuleType("requests")

    def fake_get(url, timeout=None, allow_redirects=True):
        if "fake-datanode" in url:
            return server.handle_get_datanode(url)
        return server.handle_get(url)

    def fake_put(url, timeout=None, allow_redirects=True, data=None):
        if "fake-datanode" in url:
            return server.handle_put_datanode(url, data)
        return server.handle_put(url, data=data)

    def fake_delete(url, timeout=None):
        return server.handle_delete(url)

    import requests as real_requests
    fake_requests.get = fake_get
    fake_requests.put = fake_put
    fake_requests.delete = fake_delete
    fake_requests.HTTPError = real_requests.HTTPError
    monkeypatch.setitem(sys.modules, "requests", fake_requests)
    return server

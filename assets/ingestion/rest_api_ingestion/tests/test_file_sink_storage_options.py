"""`kind: file` sink storage_options and azure_*/s3_* env var credentials, against a real local
http.server and a local fsspec stand-in registered for abfss:// and s3:// (an in-memory filesystem
that records the options it was built with): never a live service."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import dagster as dg
import importlib

import pytest
from fsspec.implementations.memory import MemoryFileSystem

from .conftest import load_component_module

ROWS = [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]


@pytest.fixture()
def mod():
    return load_component_module()


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):  # noqa: N802
        raw = json.dumps({"data": ROWS}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


@pytest.fixture()
def server():
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()


class _StandIn(MemoryFileSystem):
    """Memory filesystem for abfss:// / az:// / s3://; records each instance's storage options."""
    protocol = ("abfss", "abfs", "az", "s3")
    cachable = False
    made: list = []
    store: dict = {}
    pseudo_dirs = [""]

    def __init__(self, *args, **kwargs):
        type(self).made.append(dict(kwargs))
        super().__init__()


@pytest.fixture()
def standin(monkeypatch):
    _StandIn.made = []
    _StandIn.store = {}
    _StandIn.pseudo_dirs = [""]
    for proto in ("abfss", "abfs", "az", "s3"):
        monkeypatch.setitem(importlib.import_module("fsspec.registry")._registry, proto, _StandIn)
    return _StandIn


def _run(mod, server, sink, **kw):
    comp = mod.RestApiIngestionComponent(asset_name="items", api_url=f"{server}/x", json_path="data", sinks=[sink], **kw)
    return dg.materialize(comp.build_defs(context=None).assets, resources={"io_manager": dg.InMemoryIOManager()},
                          raise_on_error=False)


def _written(standin, key):
    return standin.store[key].getvalue().decode()


def test_azure_service_principal_env_vars_reach_fsspec(mod, server, standin, monkeypatch):
    monkeypatch.setenv("J3_CID", "cid")
    monkeypatch.setenv("J3_SECRET", "s3cr3t")
    monkeypatch.setenv("J3_TENANT", "tid")
    res = _run(mod, server, {
        "kind": "file", "path": "abfss://landing@acct.dfs.core.windows.net/orders.jsonl",
        "storage_options": {"account_name": "acct"},
        "azure_client_id_env_var": "J3_CID", "azure_client_secret_env_var": "J3_SECRET",
        "azure_tenant_id_env_var": "J3_TENANT",
    })
    assert res.success
    assert standin.made and all(m == {"account_name": "acct", "client_id": "cid", "client_secret": "s3cr3t", "tenant_id": "tid"}
                                for m in standin.made)
    key = [k for k in standin.store if k.endswith("orders.jsonl")][0]
    assert [json.loads(line) for line in _written(standin, key).splitlines()] == ROWS


def test_azure_sas_and_key_and_connection_string(mod, server, standin, monkeypatch):
    monkeypatch.setenv("J3_SAS", "?sv=1&sig=x")
    monkeypatch.setenv("J3_KEY", "k")
    monkeypatch.setenv("J3_CONN", "DefaultEndpointsProtocol=https;AccountName=acct")
    assert _run(mod, server, {"kind": "file", "path": "az://c/a.json", "azure_sas_token_env_var": "J3_SAS",
                              "as_received": True}).success
    assert standin.made[-1] == {"sas_token": "sv=1&sig=x"}
    assert _run(mod, server, {"kind": "file", "path": "az://c/b.json", "azure_account_name_env_var": "J3_CONN",
                              "azure_account_key_env_var": "J3_KEY"}).success
    assert standin.made[-1] == {"account_name": "DefaultEndpointsProtocol=https;AccountName=acct", "account_key": "k"}
    assert _run(mod, server, {"kind": "file", "path": "az://c/c.json", "azure_connection_string_env_var": "J3_CONN",
                              "azure_account_key_env_var": "J3_KEY"}).success
    assert standin.made[-1] == {"connection_string": "DefaultEndpointsProtocol=https;AccountName=acct"}


def test_s3_env_vars_and_region(mod, server, standin, monkeypatch):
    monkeypatch.setenv("J3_AK", "AKIA")
    monkeypatch.setenv("J3_SK", "sk")
    res = _run(mod, server, {
        "kind": "file", "path": "s3://landing/orders.csv", "storage_options": {"region_name": "eu-west-1"},
        "s3_access_key_id_env_var": "J3_AK", "s3_secret_access_key_env_var": "J3_SK",
    })
    assert res.success
    assert standin.made[-1] == {"key": "AKIA", "secret": "sk", "client_kwargs": {"region_name": "eu-west-1"}}
    key = [k for k in standin.store if k.endswith("orders.csv")][0]
    assert _written(standin, key).splitlines()[0] == "id,name"


def test_no_options_keeps_ambient_behaviour(mod, server, standin):
    assert _run(mod, server, {"kind": "file", "path": "s3://landing/plain.jsonl"}).success
    assert standin.made and all(m == {} for m in standin.made)


def test_unset_env_var_and_wrong_scheme_fail(mod, server, standin, monkeypatch):
    monkeypatch.delenv("J3_MISSING", raising=False)
    res = _run(mod, server, {"kind": "file", "path": "s3://b/x.jsonl", "s3_access_key_id_env_var": "J3_MISSING"})
    assert not res.success
    monkeypatch.setenv("J3_AK", "AKIA")
    res = _run(mod, server, {"kind": "file", "path": "s3://b/x.jsonl", "azure_account_key_env_var": "J3_AK"})
    assert not res.success


def test_dry_run_reads_no_env_var_and_writes_nothing(mod, server, standin, monkeypatch):
    monkeypatch.delenv("J3_MISSING", raising=False)
    res = _run(mod, server, {"kind": "file", "path": "s3://b/x.jsonl", "s3_access_key_id_env_var": "J3_MISSING"},
               dry_run=True)
    assert res.success
    assert standin.made == [] and not standin.store

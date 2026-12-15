"""Shared dlt-ingestion contract fields for SalesforceIngestionComponent: `pool`, `write_disposition`, and the `_env_var` sibling of `password`, `security_token`.

The component is built from its own example.yaml. Only the outside world is faked, the same way
tests/test_partition_port_ingestion.py does it: HTTP and sockets are blocked, verified `dlt.sources.*`
modules that are not installed are fabricated, and `dlt.pipeline` is replaced by a recorder whose
`.run()` records its keyword arguments and then stops the asset, so nothing is loaded anywhere.
"""
import importlib.abc
import importlib.machinery
import importlib.util
import socket
import sys
import types
from pathlib import Path

import dagster as dg
import pytest
import yaml

HERE = Path(__file__).resolve().parent.parent
CREDENTIALS = ['password', 'security_token']  # credential field -> it has a `<field>_env_var` sibling


class _Stop(Exception):
    """Raised by the fake pipeline's run() once it has recorded the call."""


class _Permissive:
    def __getattr__(self, name):
        return self if not name.startswith("__") else object.__getattribute__(self, name)

    def __call__(self, *a, **k):
        return self

    def __iter__(self):
        return iter(())


class _FakeSourcesFinder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    def find_spec(self, name, path=None, target=None):
        if name.startswith("dlt.sources.") and name.count(".") >= 2:
            return importlib.machinery.ModuleSpec(name, self, is_package=True)
        return None

    def create_module(self, spec):
        mod = types.ModuleType(spec.name)
        mod.__path__ = []
        mod.__getattr__ = lambda attr: _Permissive() if not attr.startswith("__") else (_ for _ in ()).throw(AttributeError(attr))
        return mod

    def exec_module(self, module):
        pass


class _AnyJson(dict):
    def __missing__(self, key):
        return _AnyJson()

    def __getitem__(self, key):
        return dict.__getitem__(self, key) if key in self else _AnyJson()

    def __iter__(self):
        return iter(())


class _Response:
    status_code = 200
    ok = True
    headers = {}
    text = "{}"
    content = b"{}"

    def json(self, *a, **k):
        return _AnyJson(access_token="t", token="t", entries=[], data=[], items=[], results=[])

    def raise_for_status(self):
        pass


def _example_attributes():
    doc = next(d for d in yaml.safe_load_all((HERE / "example.yaml").read_text(encoding="utf-8")) if d and "attributes" in d)
    return doc["type"].rsplit(".", 1)[-1], dict(doc["attributes"])


@pytest.fixture()
def harness(monkeypatch):
    import requests

    monkeypatch.setattr(requests.sessions.Session, "request", lambda self, *a, **k: _Response())

    real_connect = socket.socket.connect

    def _no_socket(self, address, *a, **k):
        if isinstance(address, tuple) and address[0] in ("127.0.0.1", "::1", "localhost"):
            return real_connect(self, address, *a, **k)  # asyncio's local self-pipe on Windows
        raise AssertionError("test attempted a real network connection")

    monkeypatch.setattr(socket.socket, "connect", _no_socket)
    monkeypatch.setattr(sys, "meta_path", [*sys.meta_path, _FakeSourcesFinder()])
    spec = importlib.util.spec_from_file_location(f"{HERE.name}_contract_fields", HERE / "component.py")
    mod = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, mod)
    before = set(sys.modules)
    spec.loader.exec_module(mod)
    for name in set(sys.modules) - before:
        if isinstance(getattr(sys.modules.get(name), "__loader__", None), _FakeSourcesFinder):
            monkeypatch.delitem(sys.modules, name, raising=False)

    runs = []

    class _Pipeline:
        def __init__(self, *a, **k):
            pass

        def run(self, *a, **k):
            runs.append(k)
            raise _Stop()

        def __getattr__(self, n):
            return _Permissive()

    monkeypatch.setattr(mod.dlt, "pipeline", lambda *a, **k: _Pipeline())
    import dlt.sources.rest_api as _rest_api

    monkeypatch.setattr(_rest_api, "rest_api_source", lambda *a, **k: _Permissive())

    cls_name, attrs = _example_attributes()
    for key, value in attrs.items():
        if key.endswith("_env_var") and isinstance(value, str) and value:
            monkeypatch.setenv(value, "test-value")
    for field in CREDENTIALS:
        attrs[field] = f"fake-{field}"
    return types.SimpleNamespace(mod=mod, cls=getattr(mod, cls_name), attrs=attrs, runs=runs, monkeypatch=monkeypatch)


SALESFORCE_LOGINS = []


class _SfClient(_Permissive):
    def __getitem__(self, key):
        return self


@pytest.fixture(autouse=True)
def _fake_simple_salesforce(monkeypatch):
    """simple_salesforce is not installed here; the asset only needs its constructor (it logs in)."""
    mod = types.ModuleType("simple_salesforce")
    exceptions = types.ModuleType("simple_salesforce.exceptions")
    exceptions.SalesforceMalformedRequest = type("SalesforceMalformedRequest", (Exception,), {})
    mod.Salesforce = lambda **kw: (SALESFORCE_LOGINS.append(kw), _SfClient())[1]
    mod.exceptions = exceptions
    monkeypatch.setitem(sys.modules, "simple_salesforce", mod)
    monkeypatch.setitem(sys.modules, "simple_salesforce.exceptions", exceptions)
    SALESFORCE_LOGINS.clear()


def test_env_var_credentials_reach_the_salesforce_login(harness):
    harness.monkeypatch.setenv("CONTRACT_TEST_SF_PASSWORD", "pw-from-env")
    harness.monkeypatch.setenv("CONTRACT_TEST_SF_TOKEN", "token-from-env")
    errors = _materialize(harness, password=None, password_env_var="CONTRACT_TEST_SF_PASSWORD",
                          security_token=None, security_token_env_var="CONTRACT_TEST_SF_TOKEN")
    assert "_Stop" in errors, errors
    assert SALESFORCE_LOGINS[-1]["password"] == "pw-from-env"
    assert SALESFORCE_LOGINS[-1]["security_token"] == "token-from-env"


def _materialize(h, **overrides):
    defs = h.cls(**{**h.attrs, **overrides}).build_defs(None)
    assets = [a for a in defs.assets if isinstance(a, dg.AssetsDefinition)]
    result = dg.materialize(assets, raise_on_error=False)
    errors = []
    for ev in result.all_events:
        if ev.is_step_failure:
            err = ev.step_failure_data.error
            while err is not None:
                errors.append(f"{err.cls_name}: {err.message}")
                err = err.cause
    return "\n".join(errors)


def _shapes(h):
    return ["single", "multi_asset"] if "asset_shape" in h.cls.model_fields else [None]


def test_pool_reaches_every_asset_definition(harness):
    for shape in _shapes(harness):
        extra = {"asset_shape": shape} if shape else {}
        for pool, expected in (("ingest_pool", "ingest_pool"), (None, None)):
            defs = harness.cls(**{**harness.attrs, **extra, "pool": pool}).build_defs(None)
            assets = [a for a in defs.assets if isinstance(a, dg.AssetsDefinition)]
            assert assets
            assert all(a.op.pool == expected for a in assets), (shape, pool)


@pytest.mark.parametrize("shape", ["single", "multi_asset"])
def test_write_disposition_reaches_pipeline_run_only_when_set(harness, shape):
    if shape not in _shapes(harness):
        pytest.skip("this component has one asset shape")
    extra = {"asset_shape": shape} if "asset_shape" in harness.cls.model_fields else {}
    errors = _materialize(harness, **extra)
    assert "_Stop" in errors and harness.runs, errors
    assert "write_disposition" not in harness.runs[-1]
    errors = _materialize(harness, **extra, write_disposition="merge")
    assert "_Stop" in errors, errors
    assert harness.runs[-1]["write_disposition"] == "merge"


@pytest.mark.parametrize("field", sorted(CREDENTIALS) or [None])
def test_credential_env_var_is_read_at_run_time(harness, field):
    if field is None:
        pytest.skip("this component has no credential field of its own")
    seen = []
    real = harness.mod._resolve_secret

    def spy(value, env_var, name):
        out = real(value, env_var, name)
        seen.append((name, out))
        return out

    harness.monkeypatch.setattr(harness.mod, "_resolve_secret", spy)
    env = f"CONTRACT_TEST_{field.upper()}"
    harness.monkeypatch.setenv(env, f"from-env-{field}")
    # Defining the component (load time) never touches the env var...
    harness.monkeypatch.delenv(env)
    harness.cls(**{**harness.attrs, field: None, f"{field}_env_var": env}).build_defs(None)
    assert seen == []
    # ...the run reads it, and uses its value.
    harness.monkeypatch.setenv(env, f"from-env-{field}")
    errors = _materialize(harness, **{field: None, f"{field}_env_var": env})
    assert "_Stop" in errors, errors
    assert (field, f"from-env-{field}") in seen
    # An env var that is named but unset fails the run clearly, naming it.
    harness.monkeypatch.delenv(env)
    harness.runs.clear()
    errors = _materialize(harness, **{field: None, f"{field}_env_var": env})
    assert env in errors and not harness.runs, errors


def test_resolve_secret_prefers_the_literal(harness):
    if not CREDENTIALS:
        pytest.skip("this component has no credential field of its own")
    resolve = harness.mod._resolve_secret
    harness.monkeypatch.setenv("CONTRACT_TEST_SECRET", "from-env")
    assert resolve("literal", "CONTRACT_TEST_SECRET", "x") == "literal"
    assert resolve(None, "CONTRACT_TEST_SECRET", "x") == "from-env"
    assert resolve(None, None, "x") is None
    harness.monkeypatch.setenv("CONTRACT_TEST_SECRET", "")
    with pytest.raises(ValueError, match="CONTRACT_TEST_SECRET"):
        resolve(None, "CONTRACT_TEST_SECRET", "x")


def test_partition_static_dim_names_the_static_axis_of_a_multi_partition(harness):
    def axes(**kw):
        attrs = {**harness.attrs, "partition_type": "multi", "partition_start": "2024-01-01", "partition_values": "us,eu", **kw}
        asset = next(a for a in harness.cls(**attrs).build_defs(None).assets if isinstance(a, dg.AssetsDefinition))
        return sorted(d.name for d in asset.partitions_def.partitions_defs)

    assert axes() == ["date", "static_dim"]  # unchanged default
    assert axes(partition_static_dim="region") == ["date", "region"]

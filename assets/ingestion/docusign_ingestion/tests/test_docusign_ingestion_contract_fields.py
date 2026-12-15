"""Contract fields for docusign_ingestion: `pool`, `write_disposition`, and credential `*_env_var` siblings.

Only the network is faked: `dlt.pipeline` records `run()` kwargs, `requests` answers every call with a token-shaped
body, and `dlt.sources.rest_api.rest_api_source` (plus any verified `dlt.sources.*` module that is not installed)
records the config / kwargs it is built with. No secret ever leaves the test process.
"""
import importlib.abc
import importlib.machinery
import importlib.util
import sys
import types
from pathlib import Path

import dagster as dg
import pytest
import yaml

HERE = Path(__file__).resolve().parent.parent
CREDENTIALS = ['private_key']  # credential fields that gained a `<field>_env_var` sibling
EXTRA = {}  # attributes added to example.yaml's so the asset reaches pipeline.run
HAS_WRITE_DISPOSITION_OVERRIDE = True  # False where the component keeps its own pre-existing write_disposition
CAPTURED = []


class _Permissive:
    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return self

    def __call__(self, *a, **k):
        return self

    def __iter__(self):
        return iter(())


class _Recorder:
    def __init__(self, name):
        self.name = name

    def __call__(self, *a, **k):
        CAPTURED.append((self.name, a, k))
        return _Permissive()


class _FakeSourcesFinder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    """Fabricate verified `dlt.sources.<name>` modules that `dlt init` would vendor (not installed here)."""

    def find_spec(self, name, path=None, target=None):
        if name.startswith("dlt.sources.") and name.count(".") >= 2 and importlib.machinery.PathFinder.find_spec(name, path) is None:
            return importlib.machinery.ModuleSpec(name, self, is_package=True)
        return None

    def create_module(self, spec):
        mod = types.ModuleType(spec.name)
        mod.__path__ = []
        mod.__getattr__ = lambda attr: _Recorder(attr) if not attr.startswith("__") else (_ for _ in ()).throw(AttributeError(attr))
        return mod

    def exec_module(self, module):
        pass


class _AnyJson(dict):
    def __missing__(self, key):
        return _AnyJson()

    def __getitem__(self, key):
        return dict.__getitem__(self, key) if key in self else _AnyJson()


class _Response:
    status_code = 200
    ok = True
    headers = {}
    text = "{}"
    content = b"{}"

    def json(self, *a, **k):
        return _AnyJson(access_token="tok", token="tok", expires_in=3600, entries=[], accounts=[
            {"account_id": "acc", "base_uri": "https://example.invalid", "is_default": True}])

    def raise_for_status(self):
        pass


class _Pipeline:
    def __init__(self, **kw):
        pass

    def run(self, *a, **k):
        CAPTURED.append(("pipeline.run", a, k))
        return "load-info"

    def __getattr__(self, n):
        return _Permissive()


@pytest.fixture
def mod(monkeypatch):
    import requests
    import dlt.sources.rest_api as rest_api

    CAPTURED.clear()
    monkeypatch.setattr(requests.sessions.Session, "request", lambda self, method, url, *a, **k: (CAPTURED.append(("http", (method, url), k)), _Response())[1])
    monkeypatch.setattr(rest_api, "rest_api_source", _Recorder("rest_api_source"))
    monkeypatch.setattr(sys, "meta_path", [*sys.meta_path, _FakeSourcesFinder()])
    spec = importlib.util.spec_from_file_location("docusign_ingestion_contract_under_test", HERE / "component.py")
    m = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, m)
    spec.loader.exec_module(m)
    monkeypatch.setattr(m.dlt, "pipeline", lambda **kw: _Pipeline(**kw))
    fake_jwt = types.ModuleType("jwt")
    fake_jwt.encode = lambda *a, **k: (CAPTURED.append(("jwt.encode", a, k)), "assertion")[1]
    monkeypatch.setitem(sys.modules, "jwt", fake_jwt)
    return m


def _component(mod, monkeypatch, **overrides):
    doc = next(d for d in yaml.safe_load_all((HERE / "example.yaml").read_text(encoding="utf-8")) if d and "attributes" in d)
    attrs = {**doc["attributes"], **EXTRA, "destination": "postgres", "persist_only": True, **overrides}
    for key, value in list(attrs.items()):
        if isinstance(value, str) and value.startswith("${"):
            attrs[key] = "placeholder-" + key  # never a real value
        if key.endswith("_env_var") and key not in overrides and isinstance(value, str) and value:
            monkeypatch.setenv(value, "placeholder-" + key)
    cls = getattr(mod, doc["type"].rsplit(".", 1)[-1])
    return cls(**attrs)


def _run(component):
    assets = component.build_defs(None).assets
    return dg.materialize(list(assets), resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)


def _messages(result):
    out = []
    for ev in result.all_events:
        if ev.event_type_value == "STEP_FAILURE":
            err = ev.event_specific_data.error
            while err is not None:
                out.append(err.message)
                err = err.cause
    return "\n".join(out)


def test_pool_reaches_the_asset_definition(mod, monkeypatch):
    for asset in _component(mod, monkeypatch, pool="ingest_pool").build_defs(None).assets:
        assert asset.op.pool == "ingest_pool"
    for asset in _component(mod, monkeypatch).build_defs(None).assets:
        assert asset.op.pool is None
    if "asset_shape" in type(_component(mod, monkeypatch)).model_fields:
        for asset in _component(mod, monkeypatch, pool="ingest_pool", asset_shape="multi_asset").build_defs(None).assets:
            assert asset.op.pool == "ingest_pool"


@pytest.mark.skipif(not HAS_WRITE_DISPOSITION_OVERRIDE, reason="component keeps its own pre-existing write_disposition")
def test_write_disposition_reaches_pipeline_run_only_when_set(mod, monkeypatch):
    result = _run(_component(mod, monkeypatch))
    assert result.success, _messages(result)
    runs = [k for name, _, k in CAPTURED if name == "pipeline.run"]
    assert runs and all("write_disposition" not in k for k in runs)
    CAPTURED.clear()
    result = _run(_component(mod, monkeypatch, write_disposition="merge"))
    assert result.success, _messages(result)
    runs = [k for name, _, k in CAPTURED if name == "pipeline.run"]
    assert runs and all(k.get("write_disposition") == "merge" for k in runs)


@pytest.mark.parametrize("field", CREDENTIALS)
def test_credential_env_var_is_read_at_run_time(mod, monkeypatch, field):
    monkeypatch.delenv("SLICE_TEST_SECRET_VAR", raising=False)
    component = _component(mod, monkeypatch, **{field: None, f"{field}_env_var": "SLICE_TEST_SECRET_VAR"})
    assets = component.build_defs(None).assets  # loading/building never reads the env var
    monkeypatch.setenv("SLICE_TEST_SECRET_VAR", "value-from-env-" + field)
    result = dg.materialize(list(assets), resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)
    assert result.success, _messages(result)
    assert "value-from-env-" + field in repr(CAPTURED), f"{field} from the env var never reached the source/request"


@pytest.mark.parametrize("field", CREDENTIALS)
def test_credential_env_var_unset_fails_clearly(mod, monkeypatch, field):
    monkeypatch.delenv("SLICE_TEST_UNSET_VAR", raising=False)
    component = _component(mod, monkeypatch, **{field: None, f"{field}_env_var": "SLICE_TEST_UNSET_VAR"})
    result = _run(component)
    assert not result.success
    assert "SLICE_TEST_UNSET_VAR" in _messages(result)


@pytest.mark.parametrize("field", CREDENTIALS)
def test_literal_credential_still_wins(mod, monkeypatch, field):
    monkeypatch.setenv("SLICE_TEST_SECRET_VAR", "value-from-env")
    result = _run(_component(mod, monkeypatch, **{field: "literal-" + field, f"{field}_env_var": "SLICE_TEST_SECRET_VAR"}))
    assert result.success, _messages(result)
    assert "literal-" + field in repr(CAPTURED)


# --- shared helper fields ported into this component --------------------------------------------------------------
import pandas as pd  # noqa: E402

FRAME = pd.DataFrame({
    "id": range(4),
    "created_at": ["2024-01-02T10:00:00", "2024-01-02T18:00:00", "2024-01-03T10:00:00", "2024-01-04T06:00:00"],
    "bucket": ["a", "a", "b", "b"],
})


class _Cursor:
    def df(self, *a, **k):
        return FRAME.copy()


class _Sql:
    def __enter__(self):
        return self

    def __exit__(self, *e):
        return False

    def execute_query(self, sql, *a, **k):
        from contextlib import contextmanager

        @contextmanager
        def cm():
            yield _Cursor()
        return cm()


class _QueryPipeline(_Pipeline):
    def sql_client(self):
        return _Sql()


def _materialize_frame(mod, monkeypatch, partition_key=None, **overrides):
    monkeypatch.setattr(mod.dlt, "pipeline", lambda **kw: _QueryPipeline(**kw))
    component = _component(mod, monkeypatch, persist_only=False, destination=None, **overrides)
    asset = component.build_defs(None).assets[0]
    result = dg.materialize([asset], partition_key=partition_key, resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)
    assert result.success, _messages(result)
    return asset, result.output_for_node(asset.op.name)


def test_partition_date_column_filters_the_returned_rows(mod, monkeypatch):
    _, df = _materialize_frame(mod, monkeypatch, partition_key="2024-01-02", partition_type="daily",
                               partition_start="2024-01-01", partition_date_column="created_at")
    assert len(df) and df["created_at"].str.startswith("2024-01-02").all()


def test_partition_static_column_filters_the_returned_rows(mod, monkeypatch):
    _, df = _materialize_frame(mod, monkeypatch, partition_key="b", partition_type="static",
                               partition_values="a,b", partition_static_column="bucket")
    assert len(df) and set(df["bucket"]) == {"b"}



"""Contract fields for tiktok_ads_ingestion: `pool`, `write_disposition`, and credential `*_env_var` siblings.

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
CREDENTIALS = ['access_token']  # credential fields that gained a `<field>_env_var` sibling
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
    spec = importlib.util.spec_from_file_location("tiktok_ads_ingestion_contract_under_test", HERE / "component.py")
    m = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, m)
    spec.loader.exec_module(m)
    monkeypatch.setattr(m.dlt, "pipeline", lambda **kw: _Pipeline(**kw))
    pass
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


def test_partition_static_dim_names_the_multi_partitions_static_axis(mod, monkeypatch):
    multi = dict(partition_type="multi", partition_start="2024-01-01", partition_values="acme,globex")
    named = _component(mod, monkeypatch, **multi, partition_static_dim="customer").build_defs(None).assets[0]
    assert sorted(d.name for d in named.partitions_def.partitions_defs) == ["customer", "date"]
    assert sorted(named.partitions_def.get_partitions_def_for_dimension("customer").get_partition_keys()) == ["acme", "globex"]
    default = _component(mod, monkeypatch, **multi).build_defs(None).assets[0]
    assert sorted(d.name for d in default.partitions_def.partitions_defs) == ["date", "static_dim"]
    # outside partition_type='multi' it changes nothing
    daily = _component(mod, monkeypatch, partition_type="daily", partition_start="2024-01-01", partition_static_dim="customer")
    assert type(daily.build_defs(None).assets[0].partitions_def).__name__ == "DailyPartitionsDefinition"


def test_app_id_and_secret_are_accepted_but_not_sent(mod, monkeypatch):
    fields = type(_component(mod, monkeypatch)).model_fields
    assert "Not used" in fields["app_id"].description and "Not used" in fields["secret"].description
    result = _run(_component(mod, monkeypatch, app_id="app-123", secret="app-secret-placeholder"))
    assert result.success, _messages(result)
    assert "app-secret-placeholder" not in repr(CAPTURED)

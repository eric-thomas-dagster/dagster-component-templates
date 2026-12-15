"""pool / write_disposition / credential *_env_var fields (and any field wired alongside them) reach the asset.

Built from this component's own example.yaml and materialized through dg.materialize(). Only the network is faked:
the dlt pipeline run (its kwargs are recorded), dlt's rest_api_source (its config is recorded), every HTTP request
(recorded), and any vendored `dlt.sources.<name>` module that is not installed (calls into it are recorded)."""
import importlib.abc
import importlib.machinery
import importlib.util
import sys
import types
from contextlib import contextmanager
from pathlib import Path

import dagster as dg
import pandas as pd
import pytest
import yaml

HERE = Path(__file__).resolve().parent.parent
SPEC = {'secrets': ['consumer_secret', 'token_secret'], 'write_disposition': True, 'static_dim': False, 'row_filter': False, 'shapes': ['single', 'multi_asset'], 'fake_modules': ['requests_oauthlib']}

FRAME = pd.DataFrame({
    "id": range(6),
    "created_at": ["2024-01-02T10:00:00", "2024-01-02T18:00:00", "2024-01-03T10:00:00",
                   "2024-01-04T06:00:00", "2024-01-04T12:00:00", "2024-01-04T18:00:00"],
    "bucket": ["a", "a", "b", "b", "c", "c"],
})


class _Permissive:
    def __getattr__(self, name):
        return self if not name.startswith("__") else object.__getattribute__(self, name)

    def __call__(self, *a, **k):
        return self

    def __iter__(self):
        return iter(())


class _Recorder:
    def __init__(self):
        self.runs, self.seen = [], []

    def text(self):
        return "\n".join(self.seen)


REC = _Recorder()


def _record_call(*a, **k):
    REC.seen.append(repr((a, k)))
    return _Permissive()


class _FakeSourcesFinder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    """Fabricate `dlt.sources.<anything>` modules that are not installed; every call into one is recorded."""

    def find_spec(self, name, path=None, target=None):
        if name.startswith("dlt.sources.") and name.count(".") >= 2:
            return importlib.machinery.ModuleSpec(name, self, is_package=True)
        return None

    def create_module(self, spec):
        mod = types.ModuleType(spec.name)
        mod.__path__ = []
        mod.__getattr__ = lambda attr: _record_call if not attr.startswith("__") else (_ for _ in ()).throw(AttributeError(attr))
        return mod

    def exec_module(self, module):
        pass


class _Cursor:
    description = [(c,) for c in FRAME.columns]

    def fetchall(self):
        return list(FRAME.itertuples(index=False, name=None))

    def df(self, *a, **k):
        return FRAME.copy()


class _Sql:
    def __enter__(self):
        return self

    def __exit__(self, *e):
        return False

    def execute_query(self, sql, *a, **k):
        @contextmanager
        def cm():
            yield _Cursor()
        return cm()


class _Pipeline:
    def __init__(self, **kw):
        pass

    def run(self, *a, **k):
        REC.runs.append(k)
        # Drain real dlt resources the component built itself (their generators make the faked HTTP calls).
        data = a[0] if a else None
        for item in (data if isinstance(data, (list, tuple)) else [data]):
            if type(item).__name__ in ("DltResource", "DltSource"):
                try:
                    list(item)
                except Exception as e:  # noqa: BLE001 -- the faked responses are not real payloads...
                    if "_env_var=" in str(e):  # ...but a credential that could not be resolved must still fail the run
                        raise
        return types.SimpleNamespace(loads_ids=["load-1"], load_packages=[])

    def sql_client(self):
        return _Sql()

    def __getattr__(self, n):
        return _Permissive()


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
        return _AnyJson(access_token="t", token="t", expires_in=3600, entries=[], data=[], items=[], results=[])

    def raise_for_status(self):
        pass


def _build(monkeypatch, extra, drop=()):
    import requests

    REC.runs.clear()
    REC.seen.clear()

    def _request(self, *a, **k):
        REC.seen.append(repr((a, k)))
        return _Response()

    monkeypatch.setattr(requests.sessions.Session, "request", _request)
    doc = next(d for d in yaml.safe_load_all((HERE / "example.yaml").read_text(encoding="utf-8")) if d and "attributes" in d)
    attrs = {k: v for k, v in doc["attributes"].items() if not k.startswith("partition") and k not in drop}
    attrs.update(SPEC.get("base", {}))
    attrs.update(extra)
    for key, value in attrs.items():
        if key.endswith("_env_var") and isinstance(value, str) and value and value != "S4_SECRET_ENV":
            monkeypatch.setenv(value, "test-value")
    for name in SPEC.get("fake_modules", ()):  # optional third-party packages the asset imports at run time
        fake = types.ModuleType(name)
        fake.__getattr__ = lambda attr: _record_call if not attr.startswith("__") else (_ for _ in ()).throw(AttributeError(attr))
        monkeypatch.setitem(sys.modules, name, fake)
    monkeypatch.setattr(sys, "meta_path", [*sys.meta_path, _FakeSourcesFinder()])
    spec = importlib.util.spec_from_file_location(f"contract_{HERE.name}", HERE / "component.py")
    mod = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, mod)
    before = set(sys.modules)
    spec.loader.exec_module(mod)
    for name in set(sys.modules) - before:
        if name.startswith("dlt.sources.") and isinstance(getattr(sys.modules.get(name), "__loader__", None), _FakeSourcesFinder):
            del sys.modules[name]
    import dlt
    import dlt.sources.rest_api as rest_api

    monkeypatch.setattr(dlt, "pipeline", lambda *a, **kw: _Pipeline(**kw))
    monkeypatch.setattr(rest_api, "rest_api_source", _record_call)
    cls = getattr(mod, doc["type"].rsplit(".", 1)[-1])
    return mod, cls(**attrs).build_defs(None)


def _run(defs, partition_key=None):
    return dg.materialize(defs.assets, partition_key=partition_key, resources={"io_manager": dg.InMemoryIOManager()},
                          raise_on_error=False)


def _error(result):
    return "\n".join(str(e.event_specific_data.error) for e in result.get_step_failure_events())


PERSIST = {"destination": "duckdb", "persist_only": True}


@pytest.mark.parametrize("shape", SPEC.get("shapes", ["single"]))
def test_pool_reaches_the_asset_definition(monkeypatch, shape):
    _, defs = _build(monkeypatch, {"pool": "s4-pool", **({"asset_shape": shape} if shape != "single" else {})})
    assert [a.op.pool for a in defs.assets] == ["s4-pool"] * len(defs.assets)
    _, defs = _build(monkeypatch, {})
    assert all(a.op.pool is None for a in defs.assets)


@pytest.mark.skipif(not SPEC.get("write_disposition", True), reason="keeps its own pre-existing write_disposition")
def test_write_disposition_reaches_every_pipeline_run_and_unset_passes_nothing(monkeypatch):
    _, defs = _build(monkeypatch, {**PERSIST, "write_disposition": "append"})
    result = _run(defs)
    assert result.success, _error(result)
    assert REC.runs and all(r.get("write_disposition") == "append" for r in REC.runs)
    _, defs = _build(monkeypatch, PERSIST)
    result = _run(defs)
    assert result.success, _error(result)
    assert REC.runs and all("write_disposition" not in r for r in REC.runs)


@pytest.mark.parametrize("field", SPEC.get("secrets", []))
def test_credential_env_var_is_read_at_run_time(monkeypatch, field):
    monkeypatch.setenv("S4_SECRET_ENV", "s4-secret-value-123")
    _, defs = _build(monkeypatch, {**PERSIST, field: None, f"{field}_env_var": "S4_SECRET_ENV"}, drop=SPEC.get("drop", ()))
    result = _run(defs)
    assert result.success, _error(result)
    if SPEC.get("observe_secret", True):
        assert "s4-secret-value-123" in REC.text()


@pytest.mark.parametrize("field", SPEC.get("secrets", []))
def test_credential_env_var_unset_fails_clearly_and_not_at_load(monkeypatch, field):
    monkeypatch.delenv("S4_SECRET_ENV", raising=False)
    _, defs = _build(monkeypatch, {**PERSIST, field: None, f"{field}_env_var": "S4_SECRET_ENV"}, drop=SPEC.get("drop", ()))
    result = _run(defs)
    assert not result.success
    assert "S4_SECRET_ENV" in _error(result)


@pytest.mark.skipif(not SPEC.get("static_dim"), reason="no partition_static_dim field")
def test_partition_static_dim_names_the_multi_static_axis(monkeypatch):
    multi = dict(partition_type="multi", partition_start="2024-01-01", partition_values="a,b")
    _, defs = _build(monkeypatch, {**multi, "partition_static_dim": "customer"})
    assert sorted(d.name for d in defs.assets[0].partitions_def.partitions_defs) == ["customer", "date"]
    _, defs = _build(monkeypatch, multi)
    assert sorted(d.name for d in defs.assets[0].partitions_def.partitions_defs) == ["date", "static_dim"]
    with pytest.raises(ValueError, match="partition_static_dim"):
        _build(monkeypatch, {**multi, "partition_static_dim": "date"})


@pytest.mark.skipif(not SPEC.get("row_filter"), reason="row filter covered elsewhere")
@pytest.mark.parametrize("shape", SPEC.get("shapes", ["single"]))
def test_partition_row_filter_columns_filter_the_returned_rows(monkeypatch, shape):
    extra = {} if shape == "single" else {"asset_shape": shape}
    _, defs = _build(monkeypatch, {**extra, "partition_type": "static", "partition_values": "a,b,c", "partition_static_column": "bucket"})
    result = _run(defs, partition_key="b")
    assert result.success, _error(result)
    outs = [result.output_for_node(defs.assets[0].op.name, n) for n in defs.assets[0].op.output_dict]
    frames = [o for o in outs if isinstance(o, pd.DataFrame) and len(o)]
    assert frames and all(set(f["bucket"]) == {"b"} for f in frames)
    _, defs = _build(monkeypatch, {**extra, "partition_type": "daily", "partition_start": "2024-01-01", "partition_date_column": "created_at"})
    result = _run(defs, partition_key="2024-01-04")
    assert result.success, _error(result)
    outs = [result.output_for_node(defs.assets[0].op.name, n) for n in defs.assets[0].op.output_dict]
    frames = [o for o in outs if isinstance(o, pd.DataFrame) and len(o)]
    assert frames and all(f["created_at"].str.startswith("2024-01-04").all() for f in frames)

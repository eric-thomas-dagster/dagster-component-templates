"""Contract options: pool, write_disposition and run-time credential env vars.

dlt's pipeline is faked: its run() records the kwargs it was given and then stops the asset, so nothing
reaches a real API or destination.
"""
import importlib.util
import sys
import types
from pathlib import Path
from unittest import mock

import dagster as dg
import pytest

COMPONENT = Path(__file__).resolve().parent.parent / "component.py"
CLASS_NAME = 'JinaReaderIngestionComponent'
REQUIRED = {'asset_name': 'jina_reader_ingestion', 'urls': 'x'}
CRED_FIELDS = []
HAS_WD_OVERRIDE = False
# The credential is read inside the dlt resource itself (so during extract, not before pipeline.run).
CRED_READ_DURING_EXTRACT = False
VERIFIED_SOURCES = ("github", "google_ads", "google_analytics", "hubspot", "jira")


class _Stop(Exception):
    pass


class _FakePipeline:
    def __init__(self, calls):
        self.calls = calls

    def run(self, *args, **kwargs):
        self.calls.append(kwargs)
        raise _Stop("stopped after pipeline.run")


@pytest.fixture()
def mod(monkeypatch):
    for name in VERIFIED_SOURCES:
        fake = types.ModuleType(f"dlt.sources.{name}")
        fake.__getattr__ = lambda attr: (lambda *a, **k: mock.MagicMock(name=attr))
        monkeypatch.setitem(sys.modules, f"dlt.sources.{name}", fake)
    import dlt.sources.rest_api as rest_api
    monkeypatch.setattr(rest_api, "rest_api_source", lambda *a, **k: mock.MagicMock(name="rest_api_source"))
    import requests
    monkeypatch.setattr(requests, "post", lambda *a, **k: mock.MagicMock(name="requests.post"))
    spec = importlib.util.spec_from_file_location(f"{COMPONENT.parent.name}_contract_options", COMPONENT)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)  # dlt resolves a resource's module by name
    spec.loader.exec_module(module)
    if hasattr(module, "_mint_hotjar_token"):
        monkeypatch.setattr(module, "_mint_hotjar_token", lambda *a, **k: "fake-token")
    return module


def _cred_env(monkeypatch, present=True):
    kwargs = {}
    for i, field in enumerate(CRED_FIELDS):
        env = f"SLICE3_FAKE_{field.upper()}_{i}"
        kwargs[f"{field}_env_var"] = env
        if present:
            monkeypatch.setenv(env, f"fake-{field}")
        else:
            monkeypatch.delenv(env, raising=False)
    return kwargs


def _asset(mod, **kwargs):
    comp = getattr(mod, CLASS_NAME)(**{**REQUIRED, **kwargs})
    return comp, comp.build_defs(None).assets[0]


def _run(mod, monkeypatch, **kwargs):
    calls = []
    monkeypatch.setattr(mod.dlt, "pipeline", lambda *a, **k: _FakePipeline(calls))
    _, asset = _asset(mod, **kwargs)
    result = dg.materialize([asset], raise_on_error=False)
    return calls, result


def test_pool_reaches_the_asset_definition(mod):
    _, asset = _asset(mod, pool="vendor_api")
    assert asset.op.pool == "vendor_api"
    _, asset = _asset(mod)
    assert asset.op.pool is None


@pytest.mark.skipif(not HAS_WD_OVERRIDE, reason="this component keeps its own write_disposition field")
def test_write_disposition_set_reaches_pipeline_run(mod, monkeypatch):
    calls, _ = _run(mod, monkeypatch, write_disposition="merge", **_cred_env(monkeypatch))
    assert calls and calls[0].get("write_disposition") == "merge"


@pytest.mark.skipif(not HAS_WD_OVERRIDE, reason="this component keeps its own write_disposition field")
def test_write_disposition_unset_passes_nothing(mod, monkeypatch):
    calls, _ = _run(mod, monkeypatch, **_cred_env(monkeypatch))
    assert calls and "write_disposition" not in calls[0]


@pytest.mark.skipif(not CRED_FIELDS, reason="no credential fields")
def test_credential_env_vars_are_read_at_run_time(mod, monkeypatch):
    kwargs = _cred_env(monkeypatch, present=False)
    comp, _ = _asset(mod, **kwargs)  # building never reads the env var
    for field in CRED_FIELDS:
        monkeypatch.setenv(kwargs[f"{field}_env_var"], f"fake-{field}")
        assert comp._read_secret(field, getattr(comp, f"{field}_env_var")) == f"fake-{field}"
    calls, result = _run(mod, monkeypatch, **kwargs)
    assert calls, "the run should reach pipeline.run with credentials taken from the env vars"


@pytest.mark.skipif(not CRED_FIELDS, reason="no credential fields")
def test_literal_credential_wins_over_env_var(mod, monkeypatch):
    field = CRED_FIELDS[0]
    comp, _ = _asset(mod, **{field: "literal-value", f"{field}_env_var": "SLICE3_UNSET_ENV"})
    assert comp._read_secret(field, comp.__dict__.get(f"{field}_env_var")) == "literal-value"


@pytest.mark.skipif(not CRED_FIELDS, reason="no credential fields")
def test_missing_credential_env_var_fails_clearly(mod, monkeypatch):
    kwargs = _cred_env(monkeypatch, present=False)
    comp, _ = _asset(mod, **kwargs)
    env = kwargs[f"{CRED_FIELDS[0]}_env_var"]
    with pytest.raises(ValueError, match=env):
        comp._read_secret(CRED_FIELDS[0], env)
    calls, result = _run(mod, monkeypatch, **kwargs)
    assert not result.success
    if not CRED_READ_DURING_EXTRACT:
        assert not calls


def test_partition_date_column_filters_the_returned_rows(mod, monkeypatch):
    import pandas as pd
    rows = pd.DataFrame({"id": ["1", "2"], "doc_id": ["1", "2"], "createdAt": ["2024-01-02T05:00:00Z", "2024-01-05T05:00:00Z"]})

    class _Cursor:
        def __init__(self, sql):
            self.sql = sql
        def __enter__(self):
            return self
        def __exit__(self, *exc):
            return False
        def df(self):
            if "information_schema" in self.sql:
                return pd.DataFrame({"table_name": ["issues"]})
            return rows.copy()

    class _Client:
        def __enter__(self):
            return self
        def __exit__(self, *exc):
            return False
        def execute_query(self, sql):
            return _Cursor(sql)

    class _Pipeline:
        def run(self, *a, **k):
            return mock.MagicMock(loads_ids=["1"])
        def sql_client(self):
            return _Client()

    monkeypatch.setattr(mod.dlt, "pipeline", lambda *a, **k: _Pipeline())
    _, asset = _asset(mod, partition_type="daily", partition_start="2024-01-01", partition_date_column="createdAt",
                      include_preview_metadata=False, **_cred_env(monkeypatch))
    result = dg.materialize([asset], partition_key="2024-01-02")
    out = result.output_for_node(asset.node_def.name)
    assert list(out["id"]) == ["1"]

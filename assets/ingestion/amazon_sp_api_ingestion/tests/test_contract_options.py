"""The shared dlt-ingestion contract options: pool, write_disposition, hash/exclude/max-rows, the partition row
filter, backfill_policy and column_lineage.

Only the network is faked: the LWA token POST, and `dlt.pipeline(...)` (its `.run()` never iterates the resources,
and its SQL query-back returns a fixed frame).
"""
import importlib.util
import pathlib
from contextlib import contextmanager

import dagster as dg
import pandas as pd
import pytest

HERE = pathlib.Path(__file__).resolve().parent.parent
FRAME = pd.DataFrame({"id": [1, 2, 3], "created_at": ["2024-01-02T10:00:00", "2024-01-02T20:00:00", "2024-01-03T10:00:00"]})


def _load():
    spec = importlib.util.spec_from_file_location("amazon_sp_api_contract_options", HERE / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _Cursor:
    def df(self):
        return FRAME.copy()


class _Sql:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    @contextmanager
    def execute_query(self, sql):
        yield _Cursor()


class _Pipeline:
    def __init__(self):
        self.runs = []

    def run(self, source, **kwargs):
        self.runs.append((source, kwargs))
        return "fake-load-info"

    def sql_client(self):
        return _Sql()


class _Resp:
    def raise_for_status(self):
        pass

    def json(self):
        return {"access_token": "fake-access-token"}


@pytest.fixture()
def mod():
    return _load()


@pytest.fixture()
def pipe(monkeypatch, mod):
    import requests

    p = _Pipeline()
    monkeypatch.setattr(mod.dlt, "pipeline", lambda **kw: p)
    monkeypatch.setattr(requests, "post", lambda *a, **k: _Resp())
    return p


def _component(mod, **overrides):
    kwargs = dict(
        asset_name="amazon_sp_api_ingestion",
        lwa_client_id="client-123",
        lwa_client_secret="fake-secret",
        lwa_refresh_token="fake-refresh",
        marketplace_ids="ATVPDKIKX0DER",
        resources="orders,fba_inventory",
        orders_created_after="2024-01-01T00:00:00Z",
    )
    kwargs.update(overrides)
    return mod.AmazonSpApiIngestionComponent(**kwargs)


def _run(component, **kw):
    assets = list(component.build_defs(context=None).assets)
    return assets, dg.materialize(assets, resources={"io_manager": dg.InMemoryIOManager()}, **kw)


def _steps(source):
    return {n: len(r._pipe._steps) for n, r in source.resources.items()}


@pytest.mark.parametrize("shape", ["single", "multi_asset"])
def test_pool_reaches_every_asset_definition(mod, shape):
    assets = list(_component(mod, pool="ingest_pool", asset_shape=shape).build_defs(context=None).assets)
    assert assets and all(a.op.pool == "ingest_pool" for a in assets)
    assert all(a.op.pool is None for a in _component(mod, asset_shape=shape).build_defs(context=None).assets)


def test_write_disposition_set_reaches_pipeline_run(mod, pipe):
    _run(_component(mod, write_disposition="merge", persist_only=True))
    assert pipe.runs and all(kw == {"write_disposition": "merge"} for _, kw in pipe.runs)


def test_write_disposition_unset_passes_nothing(mod, pipe):
    _run(_component(mod, persist_only=True))
    assert pipe.runs and all(kw == {} for _, kw in pipe.runs)


def test_exclude_hash_and_max_rows_each_add_a_pipe_step(mod, pipe):
    _run(_component(mod, persist_only=True))
    plain = _steps(pipe.runs[-1][0])
    _run(_component(mod, persist_only=True, exclude_columns=["name"], hash_columns=["AmazonOrderId"], hash_salt="s",
                    max_rows_per_resource=5))
    wired = _steps(pipe.runs[-1][0])
    assert plain and all(wired[n] == plain[n] + 3 for n in plain)


def test_hash_columns_without_salt_fails_clearly(mod, pipe):
    _, result = _run(_component(mod, persist_only=True, hash_columns=["AmazonOrderId"]), raise_on_error=False)
    assert not result.success


def test_partition_date_column_filters_returned_rows(mod, pipe):
    comp = _component(mod, resources="fba_inventory", partition_type="daily", partition_start="2024-01-01",
                      partition_date_column="created_at", backfill_policy="single_run")
    assets, result = _run(comp, partition_key="2024-01-02")
    assert set(result.output_for_node(assets[0].op.name)["id"]) == {1, 2}
    assert assets[0].backfill_policy == dg.BackfillPolicy.single_run()


def test_backfill_policy_multi_run_cap(mod):
    comp = _component(mod, partition_type="daily", partition_start="2024-01-01", backfill_policy="multi_run",
                      backfill_policy_max_partitions_per_run=3)
    assert comp.build_defs(context=None).assets[0].backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=3)


def test_column_lineage_emitted_as_metadata(mod, pipe):
    comp = _component(mod, resources="fba_inventory", deps=["upstream"], column_lineage={"id": ["source_id"]})
    assets, result = _run(comp)
    mat = result.asset_materializations_for_node(assets[0].op.name)[0]
    assert "dagster/column_lineage" in mat.metadata


def test_credential_env_vars_used_when_literals_unset(mod, pipe, monkeypatch):
    seen = {}
    monkeypatch.setattr(mod, "exchange_lwa_refresh_token", lambda cid, secret, refresh: seen.update(secret=secret, refresh=refresh) or "tok")
    monkeypatch.setenv("SP_SECRET_FOR_TEST", "secret-from-env")
    monkeypatch.setenv("SP_REFRESH_FOR_TEST", "refresh-from-env")
    comp = _component(mod, persist_only=True, lwa_client_secret=None, lwa_refresh_token=None,
                      lwa_client_secret_env_var="SP_SECRET_FOR_TEST", lwa_refresh_token_env_var="SP_REFRESH_FOR_TEST")
    assert _run(comp)[1].success
    assert seen == {"secret": "secret-from-env", "refresh": "refresh-from-env"}


def test_literal_credential_wins_over_env_var(mod, monkeypatch):
    monkeypatch.setenv("SP_SECRET_FOR_TEST", "secret-from-env")
    comp = _component(mod, lwa_client_secret_env_var="SP_SECRET_FOR_TEST")
    assert mod._resolve_secret(comp.lwa_client_secret, comp.lwa_client_secret_env_var, "x") == "fake-secret"


@pytest.mark.parametrize("field", ["lwa_client_secret", "lwa_refresh_token"])
def test_missing_credential_env_var_fails_clearly_at_run_time(mod, pipe, monkeypatch, field):
    monkeypatch.delenv("SP_UNSET_FOR_TEST", raising=False)
    comp = _component(mod, persist_only=True, **{field: None, f"{field}_env_var": "SP_UNSET_FOR_TEST"})
    assets = list(comp.build_defs(context=None).assets)  # load time: not read yet
    with pytest.raises(Exception) as exc:
        dg.materialize(assets, resources={"io_manager": dg.InMemoryIOManager()})
    chain, e = [], exc.value
    while e is not None and len(chain) < 20:  # cause/context links can form a cycle
        chain.append(str(e))
        e = e.__cause__ or e.__context__
    assert "SP_UNSET_FOR_TEST" in " ".join(chain)


def test_partition_window_params_reach_only_the_listed_resources(mod, pipe, monkeypatch):
    import dlt.sources.rest_api as rest_api_mod

    configs = []
    real = rest_api_mod.rest_api_source
    monkeypatch.setattr(rest_api_mod, "rest_api_source", lambda config, *a, **k: (configs.append(config), real(config, *a, **k))[1])
    comp = _component(mod, persist_only=True, partition_type="daily", partition_start="2024-01-01",
                      partition_window_params={"start_param": "CreatedAfter", "end_param": "CreatedBefore"},
                      partition_window_resources=["orders"])
    assert _run(comp, partition_key="2024-01-02")[1].success
    by_name = {r["name"]: r["endpoint"]["params"] for r in configs[-1]["resources"]}
    assert by_name["orders"]["CreatedAfter"] == "2024-01-02T00:00:00Z"
    assert by_name["orders"]["CreatedBefore"] == "2024-01-03T00:00:00Z"
    assert "CreatedBefore" not in by_name["fba_inventory"]

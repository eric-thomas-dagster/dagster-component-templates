"""The shared dlt-ingestion contract options: `pool`, `write_disposition`, and the credential `<field>_env_var`.

Only `dlt.pipeline(...)` is faked (its `.run()` never iterates the resources, so no HTTP request is made);
the dlt verified source (not installed here) is replaced by a fake that records the arguments the asset passed it.
"""
import importlib.util
import json
import pathlib
import sys
import types

import dagster as dg
import pytest
import yaml

HERE = pathlib.Path(__file__).resolve().parent.parent
CLASS_NAME = "AirtableIngestionComponent"
CREDENTIALS = ["api_key"]
FAKE_SECRET = "fake-secret-from-env"  # not a real credential


def _load():
    spec = importlib.util.spec_from_file_location(f"{HERE.name}_contract_options", HERE / "component.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def mod():
    return _load()


class _FakePipeline:
    def __init__(self):
        self.run_kwargs = []

    def run(self, *args, **kwargs):
        self.run_kwargs.append(kwargs)
        return "fake-load-info"


@pytest.fixture()
def fake(monkeypatch, mod):
    pipe = _FakePipeline()
    monkeypatch.setattr(mod.dlt, "pipeline", lambda *a, **k: pipe)
    configs = []

    class _Permissive:
        def __getattr__(self, name):
            return self

        def __call__(self, *args, **kwargs):
            return self

    def _fake_source(*a, **k):
        configs.append(k)
        return _Permissive()

    fake_mod = types.ModuleType("dlt.sources.airtable")
    fake_mod.airtable_source = _fake_source
    monkeypatch.setitem(sys.modules, "dlt.sources.airtable", fake_mod)
    pipe.configs = configs
    return pipe


def _kwargs(**overrides):
    attrs = yaml.safe_load((HERE / "example.yaml").read_text(encoding="utf-8"))["attributes"]
    attrs = {k: v for k, v in attrs.items() if not k.startswith("destination")}
    attrs.update(persist_only=True)
    attrs.update(overrides)
    return {k: v for k, v in attrs.items() if v is not None or k in overrides}


def _materialize(mod, **overrides):
    component = getattr(mod, CLASS_NAME)(**_kwargs(**overrides))
    defs = component.build_defs(context=None)
    return dg.materialize(list(defs.assets), resources=defs.resources)


def _shapes(mod):
    field = getattr(mod, CLASS_NAME).model_fields.get("asset_shape")
    return [None] if field is None else [None, "multi_asset"]


def test_pool_reaches_every_asset_definition(mod):
    for shape in _shapes(mod):
        extra = {"asset_shape": shape} if shape else {}
        defs = getattr(mod, CLASS_NAME)(**_kwargs(pool="ingest_pool", **extra)).build_defs(context=None)
        assets = list(defs.assets)
        assert assets
        assert all(a.op.pool == "ingest_pool" for a in assets)


def test_pool_unset_by_default(mod):
    defs = getattr(mod, CLASS_NAME)(**_kwargs()).build_defs(context=None)
    assert all(a.op.pool is None for a in defs.assets)


def test_write_disposition_set_reaches_pipeline_run(mod, fake):
    assert _materialize(mod, write_disposition="merge").success
    assert fake.run_kwargs and all(k.get("write_disposition") == "merge" for k in fake.run_kwargs)


def test_write_disposition_unset_passes_nothing(mod, fake):
    assert _materialize(mod).success
    assert fake.run_kwargs and all("write_disposition" not in k for k in fake.run_kwargs)


def test_write_disposition_rejects_unknown_value(mod):
    with pytest.raises(Exception):
        getattr(mod, CLASS_NAME)(**_kwargs(write_disposition="upsert"))


@pytest.mark.parametrize("field", CREDENTIALS)
def test_credential_env_var_used_when_literal_unset(mod, fake, monkeypatch, field):
    monkeypatch.setenv("SLICE_TEST_SECRET", FAKE_SECRET)
    assert _materialize(mod, **{field: None, f"{field}_env_var": "SLICE_TEST_SECRET"}).success
    assert fake.configs and FAKE_SECRET in json.dumps(fake.configs, default=str)


@pytest.mark.parametrize("field", CREDENTIALS)
def test_credential_env_var_missing_fails_clearly_at_run_time(mod, fake, monkeypatch, field):
    monkeypatch.delenv("SLICE_TEST_UNSET_SECRET", raising=False)
    component = getattr(mod, CLASS_NAME)(**_kwargs(**{field: None, f"{field}_env_var": "SLICE_TEST_UNSET_SECRET"}))
    defs = component.build_defs(context=None)  # load time: the env var is not read yet
    with pytest.raises(Exception) as exc:
        dg.materialize(list(defs.assets), resources=defs.resources)
    chain, seen, e = [], set(), exc.value
    while e is not None and id(e) not in seen:
        seen.add(id(e))
        chain.append(str(e))
        e = e.__cause__ or e.__context__
    assert "SLICE_TEST_UNSET_SECRET" in " ".join(chain)


class _Ctx:
    has_partition_key = True
    has_partition_key_range = False

    def __init__(self, keys):
        self.partition_keys = keys


def test_partition_static_dim_matches_one_axis_of_a_multi_partition_key(mod):
    import pandas as pd

    df = pd.DataFrame({"id": [1, 2, 3], "cust": ["a", "b", "a"]})
    ctx = _Ctx([dg.MultiPartitionKey({"date": "2024-01-02", "customer": "a"})])
    out = mod._filter_df_to_static_dim(df, ctx, "customer", "cust")
    assert list(out["id"]) == [1, 3]
    # whole-key match (the old behaviour) never matches a combined multi key
    assert mod._filter_df_to_partition(df, ctx, None, "cust").empty


def test_partition_static_dim_unset_is_a_no_op(mod):
    import pandas as pd

    df = pd.DataFrame({"id": [1, 2], "cust": ["a", "b"]})
    ctx = _Ctx([dg.MultiPartitionKey({"date": "2024-01-02", "customer": "a"})])
    assert mod._filter_df_to_static_dim(df, ctx, None, "cust") is df

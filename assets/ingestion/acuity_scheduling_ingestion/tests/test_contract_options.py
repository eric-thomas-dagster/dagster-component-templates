"""The shared dlt-ingestion contract options: `pool`, `write_disposition`, and the credential `<field>_env_var`.

Only `dlt.pipeline(...)` is faked (its `.run()` never iterates the resources, so no HTTP request is made);
`rest_api_source` (and any token-minting `requests.post`) is wrapped so the test can see what the asset built
from the resolved credential.
"""
import importlib.util
import json
import pathlib

import dagster as dg
import pytest
import yaml

HERE = pathlib.Path(__file__).resolve().parent.parent
CLASS_NAME = "AcuitySchedulingIngestionComponent"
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
    import dlt.sources.rest_api as rest_api_mod

    real = rest_api_mod.rest_api_source

    def _spy(config, *a, **k):
        configs.append(config)
        return real(config, *a, **k)

    monkeypatch.setattr(rest_api_mod, "rest_api_source", _spy)
    pipe.configs = configs

    class _TokenResponse:  # components that mint a token / session with requests.post before building the source
        def raise_for_status(self):
            return None

        def json(self):
            return {"access_token": "fake-access-token", "sessionId": "fake-session-id"}

    import requests

    def _post(*a, **k):
        configs.append({"requests.post": [a, k]})
        return _TokenResponse()

    monkeypatch.setattr(requests, "post", _post)
    # credentials the example config names by env var get fake values
    attrs = yaml.safe_load((HERE / "example.yaml").read_text(encoding="utf-8"))["attributes"]
    for key, value in attrs.items():
        if key.endswith("_env_var") and isinstance(value, str):
            monkeypatch.setenv(value, "fake-value")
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


def test_partition_window_params_reach_the_request_params(mod, fake):
    component = getattr(mod, CLASS_NAME)(**_kwargs(
        partition_type="daily", partition_start="2024-01-01",
        partition_window_params={"start_param": "since", "end_param": "until", "format": "date"},
    ))
    defs = component.build_defs(context=None)
    assert dg.materialize(list(defs.assets), resources=defs.resources, partition_key="2024-01-02").success
    params = [r["endpoint"].get("params", {}) for c in fake.configs if "resources" in c for r in c["resources"]]
    assert params and all(p.get("since") == "2024-01-02" and p.get("until") == "2024-01-03" for p in params)


def test_partition_row_filter_keeps_only_the_partition_rows(mod):
    import pandas as pd

    class _Ctx:
        has_partition_key = True
        has_partition_key_range = False

        class partition_time_window:  # noqa: N801
            start = pd.Timestamp("2024-01-02", tz="UTC")
            end = pd.Timestamp("2024-01-03", tz="UTC")

    df = pd.DataFrame({"id": [1, 2], "updated": ["2024-01-02T05:00:00Z", "2024-01-05T05:00:00Z"]})
    assert list(mod._filter_df_to_partition(df, _Ctx(), "updated", None)["id"]) == [1]

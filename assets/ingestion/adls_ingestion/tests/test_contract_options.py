"""The shared dlt-ingestion contract options on ADLSIngestionComponent: pool, write_disposition,
asset_tags/deps/freshness, column_lineage, hash_columns/exclude_columns/max_rows_per_resource and
the preview metadata.

ADLS is faked the same way test_adls_ingestion.py fakes it; `dlt.pipeline(...)` is faked too, and its
`.run()` records what it was handed (iterating a dlt resource when one is passed, so the add_map /
add_limit steps actually run) -- no real destination is touched.
"""
import hashlib

import dagster as dg
import pandas as pd
import pytest

from .conftest import load_component_module
from .test_adls_ingestion import (  # noqa: F401  (autouse fixture re-exported)
    _FakeADLSResource,
    _FakeServiceClient,
    _dlt_data_dir,
    _install_fake_azure_module,
)

CSV = "id,email,ssn\n1,a@x.com,111\n2,b@x.com,222\n3,c@x.com,333\n"


@pytest.fixture()
def mod():
    return load_component_module()


class _FakePipeline:
    def __init__(self):
        self.calls = []

    def run(self, data, **kwargs):
        if isinstance(data, pd.DataFrame):
            rows = data.to_dict(orient="records")
        else:
            rows = list(data)
        self.calls.append((rows, kwargs))
        return "fake-load-info"


@pytest.fixture()
def fake(monkeypatch):
    import dlt

    pipe = _FakePipeline()
    monkeypatch.setattr(dlt, "pipeline", lambda **kw: pipe)
    return pipe


def _build(mod, **overrides):
    kw = dict(asset_name="adls_orders", resource_key="adls", storage_account_name="mydatalake",
              container_name="raw", table_name="orders", dedup_mode="none")
    kw.update(overrides)
    return mod.ADLSIngestionComponent(**kw)


def _run(component, monkeypatch, files=None):
    _install_fake_azure_module(monkeypatch)
    client = _FakeServiceClient(files=files or {"orders.csv": CSV})
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize(
        [asset_def], resources={"adls": _FakeADLSResource(client)},
        run_config={"ops": {component.asset_name: {"config": {
            "storage_account_name": "mydatalake", "container_name": "raw", "file_path": "orders.csv",
            "size": 100, "last_modified": "2023-11-15T00:00:00+00:00",
        }}}},
    )
    assert result.success
    return result


def _metadata(result):
    return result.asset_materializations_for_node("adls_orders")[0].metadata


def test_pool_reaches_the_asset_definition(mod):
    asset_def = _build(mod, pool="ingest_pool").build_defs(context=None).assets[0]
    assert asset_def.op.pool == "ingest_pool"
    assert _build(mod).build_defs(context=None).assets[0].op.pool is None


def test_write_disposition_unset_keeps_append(mod, fake, monkeypatch):
    _run(_build(mod), monkeypatch)
    assert fake.calls and all(kw["write_disposition"] == "append" for _, kw in fake.calls)


def test_write_disposition_set_reaches_pipeline_run(mod, fake, monkeypatch):
    _run(_build(mod, write_disposition="replace"), monkeypatch)
    assert fake.calls and all(kw["write_disposition"] == "replace" for _, kw in fake.calls)


def test_write_disposition_rejects_unknown_value(mod):
    with pytest.raises(Exception):
        _build(mod, write_disposition="upsert")


def test_default_load_hands_dlt_the_dataframe_unchanged(mod, fake, monkeypatch):
    _run(_build(mod), monkeypatch)
    rows, _ = fake.calls[0]
    assert [r["email"] for r in rows] == ["a@x.com", "b@x.com", "c@x.com"]
    assert "ssn" in rows[0]


def test_exclude_and_hash_columns_apply_before_the_destination(mod, fake, monkeypatch):
    _run(_build(mod, exclude_columns=["ssn"], hash_columns=["email"], hash_salt="pepper"), monkeypatch)
    rows, _ = fake.calls[0]
    assert all("ssn" not in r for r in rows)
    assert rows[0]["email"] == hashlib.sha256(("a@x.com" + "pepper").encode()).hexdigest()


def test_hash_salt_env_var_is_read_at_run_time(mod, fake, monkeypatch):
    component = _build(mod, hash_columns=["email"], hash_salt_env_var="ADLS_TEST_SALT")
    monkeypatch.setenv("ADLS_TEST_SALT", "env-pepper")
    _run(component, monkeypatch)
    rows, _ = fake.calls[0]
    assert rows[0]["email"] == hashlib.sha256(("a@x.com" + "env-pepper").encode()).hexdigest()


def test_max_rows_per_resource_caps_rows_per_file(mod, fake, monkeypatch):
    result = _run(_build(mod, max_rows_per_resource=2), monkeypatch)
    assert sum(len(rows) for rows, _ in fake.calls) == 2
    assert _metadata(result)["num_rows"].value == 2


def test_max_rows_per_resource_caps_across_csv_chunks(mod, fake, monkeypatch):
    result = _run(_build(mod, max_rows_per_resource=2, chunk_size=1), monkeypatch)
    assert sum(len(rows) for rows, _ in fake.calls) == 2
    assert _metadata(result)["num_rows"].value == 2


def test_preview_metadata_is_off_by_default_and_masks_columns_when_on(mod, fake, monkeypatch):
    assert "preview" not in _metadata(_run(_build(mod), monkeypatch))
    md = _metadata(_run(_build(mod, include_preview_metadata=True, preview_rows=2, exclude_columns=["ssn"],
                               hash_columns=["email"], hash_salt="pepper"), monkeypatch))
    preview = md["preview"].value
    assert "a@x.com" not in preview and "ssn" not in preview
    assert hashlib.sha256(("a@x.com" + "pepper").encode()).hexdigest() in preview


def test_tags_deps_and_freshness_reach_the_asset_definition(mod):
    asset_def = _build(mod, asset_tags={"tier": "gold"}, deps=["upstream/raw"],
                       freshness_max_lag_minutes=60).build_defs(context=None).assets[0]
    key = asset_def.key
    assert asset_def.tags_by_key[key]["tier"] == "gold"
    assert dg.AssetKey(["upstream", "raw"]) in asset_def.asset_deps[key]
    assert asset_def.specs_by_key[key].freshness_policy is not None
    assert _build(mod).build_defs(context=None).assets[0].specs_by_key[key].freshness_policy is None


def test_column_lineage_lands_on_the_materialization(mod, fake, monkeypatch):
    md = _metadata(_run(_build(mod, deps=["raw_orders"], column_lineage={"email": ["email_address"]}), monkeypatch))
    lineage = md["dagster/column_lineage"].value
    deps = lineage.deps_by_column["email"]
    assert [(d.asset_key.to_user_string(), d.column_name) for d in deps] == [("raw_orders", "email_address")]

"""Tests for the shared dlt-ingestion contract fields on GcsIngestionComponent: pool, asset_tags,
deps, freshness, column_lineage, preview, and the row-shaping options (exclude_columns,
hash_columns/hash_salt/hash_salt_env_var, max_rows_per_resource).

Same approach as test_gcs_ingestion.py: only the GCS layer is faked; loads go through REAL dlt into
a real local DuckDB, and the landed rows are read back from it.
"""
import hashlib
from datetime import datetime, timezone

import dagster as dg
import pytest

from .test_gcs_ingestion import (  # noqa: F401  (the autouse fixture must be importable here too)
    _FakeBlob,
    _FakeGcsClient,
    _build,
    _dlt_data_dir,
    _materialize_one,
    mod,
)


def _md(result, node="gcs_orders"):
    return {k: (v.value if hasattr(v, "value") else v) for k, v in result.asset_materializations_for_node(node)[0].metadata.items()}


def _landed_rows(columns="*", asset_name="gcs_orders", table="orders"):
    import dlt

    pipeline = dlt.pipeline(pipeline_name=f"{asset_name}_pipeline", destination="duckdb", dataset_name=asset_name)
    with pipeline.sql_client() as client:
        with client.execute_query(f"SELECT {columns} FROM {asset_name}.{table} ORDER BY id") as cur:
            return cur.df()


def _one_file(content=b"id,email,ssn\n1,a@b.com,111\n2,c@d.com,222\n3,e@f.com,333\n", name="orders.csv"):
    blob = _FakeBlob(name, datetime.now(timezone.utc), content=content)
    return blob, _FakeGcsClient(blobs=[blob])


# --- asset definition wiring ---------------------------------------------------------

def test_pool_reaches_the_asset_definition(mod):
    asset_def = _build(mod, pool="gcs_loads").build_defs(context=None).assets[0]
    assert asset_def.op.pool == "gcs_loads"


def test_pool_unset_by_default(mod):
    asset_def = _build(mod).build_defs(context=None).assets[0]
    assert asset_def.op.pool is None


def test_asset_tags_deps_and_freshness_reach_the_asset_spec(mod):
    asset_def = _build(
        mod, asset_tags={"domain": "finance"}, deps=["raw/upstream"],
        freshness_max_lag_minutes=60,
    ).build_defs(context=None).assets[0]
    spec = next(iter(asset_def.specs))
    assert spec.tags["domain"] == "finance"
    assert dg.AssetKey(["raw", "upstream"]) in {d.asset_key for d in spec.deps}
    assert spec.freshness_policy is not None


def test_defaults_add_no_tags_deps_or_freshness(mod):
    spec = next(iter(_build(mod).build_defs(context=None).assets[0].specs))
    assert not any(not k.startswith("dagster/kind/") for k in spec.tags)
    assert list(spec.deps) == []
    assert spec.freshness_policy is None


def test_asset_tags_accept_the_key_value_list_shape(mod):
    component = _build(mod, asset_tags=["tier=gold"])
    assert component.asset_tags == {"tier": "gold"}


# --- column lineage / preview -----------------------------------------------------------

def test_column_lineage_lands_on_the_materialization(mod):
    component = _build(mod, deps=["raw/orders_export"], column_lineage={"email": ["email"]})
    _, client = _one_file()
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    lineage = result.asset_materializations_for_node("gcs_orders")[0].metadata["dagster/column_lineage"].value
    assert [(d.asset_key.to_user_string(), d.column_name) for d in lineage.deps_by_column["email"]] == [("raw/orders_export", "email")]


def test_preview_is_off_by_default(mod):
    _, client = _one_file()
    result = _materialize_one(_build(mod), client, "partner-bucket", "orders.csv")
    assert result.success
    assert "preview" not in _md(result)


def test_preview_when_enabled_shows_rows_as_they_landed(mod):
    component = _build(mod, include_preview_metadata=True, preview_rows=2, exclude_columns=["ssn"],
                       hash_columns=["email"], hash_salt="pepper")
    _, client = _one_file()
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    preview = _md(result)["preview"]
    assert "ssn" not in preview and "111" not in preview
    assert "a@b.com" not in preview
    assert hashlib.sha256(("a@b.com" + "pepper").encode()).hexdigest() in preview


# --- row shaping, verified against the rows that really landed --------------------------

def test_exclude_columns_drops_the_column_from_the_destination(mod):
    _, client = _one_file()
    result = _materialize_one(_build(mod, exclude_columns=["ssn"]), client, "partner-bucket", "orders.csv")
    assert result.success
    df = _landed_rows()
    assert "ssn" not in df.columns
    assert list(df["email"]) == ["a@b.com", "c@d.com", "e@f.com"]
    assert _md(result)["num_rows"] == 3


def test_hash_columns_pseudonymizes_with_the_literal_salt(mod):
    _, client = _one_file()
    result = _materialize_one(_build(mod, hash_columns=["email"], hash_salt="pepper"), client, "partner-bucket", "orders.csv")
    assert result.success
    df = _landed_rows("id, email")
    assert list(df["email"]) == [hashlib.sha256((e + "pepper").encode()).hexdigest() for e in ("a@b.com", "c@d.com", "e@f.com")]


def test_hash_salt_env_var_is_used_when_the_literal_is_unset(mod, monkeypatch):
    monkeypatch.setenv("GCS_TEST_HASH_SALT", "envsalt")
    _, client = _one_file()
    result = _materialize_one(_build(mod, hash_columns=["email"], hash_salt_env_var="GCS_TEST_HASH_SALT"), client, "partner-bucket", "orders.csv")
    assert result.success
    assert _landed_rows("id, email")["email"][0] == hashlib.sha256(("a@b.com" + "envsalt").encode()).hexdigest()


def test_hash_salt_env_var_missing_fails_clearly_and_never_quarantines(mod, monkeypatch):
    monkeypatch.delenv("GCS_TEST_MISSING_SALT", raising=False)
    component = _build(mod, hash_columns=["email"], hash_salt_env_var="GCS_TEST_MISSING_SALT",
                       on_failure="quarantine", quarantine_prefix="bad")
    _, client = _one_file()
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert not result.success
    failure = result.get_step_failure_events()[0].event_specific_data.error
    assert "GCS_TEST_MISSING_SALT" in str(failure.message) or "GCS_TEST_MISSING_SALT" in str(failure.cause)
    assert client._bucket.copies == []


def test_hash_columns_without_any_salt_fails_before_loading(mod):
    _, client = _one_file()
    result = _materialize_one(_build(mod, hash_columns=["email"]), client, "partner-bucket", "orders.csv")
    assert not result.success


def test_max_rows_per_resource_caps_rows_and_leaves_the_object_in_place(mod):
    component = _build(mod, max_rows_per_resource=2, on_success="delete")
    blob, client = _one_file()
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    assert len(_landed_rows()) == 2
    md = _md(result)
    assert md["num_rows"] == 2
    assert md["files_truncated_by_max_rows_per_resource"] == ["gs://partner-bucket/orders.csv"]
    assert blob.deleted is False


def test_max_rows_per_resource_counts_chunks_of_one_object_together(mod):
    component = _build(mod, max_rows_per_resource=2, chunk_size=1)
    _, client = _one_file()
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    assert len(_landed_rows()) == 2
    assert _md(result)["num_rows"] == 2


def test_max_rows_per_resource_above_the_row_count_is_a_normal_load(mod):
    component = _build(mod, max_rows_per_resource=10, on_success="delete")
    blob, client = _one_file()
    result = _materialize_one(component, client, "partner-bucket", "orders.csv")
    assert result.success
    assert len(_landed_rows()) == 3
    assert "files_truncated_by_max_rows_per_resource" not in _md(result)
    assert blob.deleted is True


def test_default_load_passes_the_dataframe_itself_to_dlt(mod, monkeypatch):
    """No row-shaping option set: pipeline.run() still receives the parsed DataFrame, exactly as before."""
    import dlt
    import pandas as pd

    seen = []
    real_pipeline = dlt.pipeline

    def _spy_pipeline(**kw):
        p = real_pipeline(**kw)
        real_run = p.run

        def _run(data, **run_kw):
            seen.append((type(data), run_kw.get("write_disposition")))
            return real_run(data, **run_kw)

        p.run = _run
        return p

    monkeypatch.setattr(dlt, "pipeline", _spy_pipeline)
    _, client = _one_file()
    assert _materialize_one(_build(mod), client, "partner-bucket", "orders.csv").success
    assert seen == [(pd.DataFrame, "append")]

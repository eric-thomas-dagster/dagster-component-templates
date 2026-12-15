"""GranolaIngestionComponent: the shared dlt-ingestion contract fields (pool, write_disposition,
exclude/hash/max_rows, partition row filter, partition window, backfill policy, column lineage).
Same convention as test_granola_ingestion.py: dlt.pipeline() is faked, and where a test needs to
inspect the built source, rest_api_source is swapped for a recorder -- Granola's API is never called.
"""
import hashlib

import dagster as dg
import pytest

from .conftest import install_fake_dlt, install_fake_rest_api_source, load_component_module

mod = load_component_module()

NOTE_COLUMNS = ["id", "created_at", "folder"]
NOTE_ROWS = [
    ("n1", "2024-01-02T10:00:00", "a"),
    ("n2", "2024-01-02T18:00:00", "b"),
    ("n3", "2024-01-03T09:00:00", "a"),
]


def _base_kwargs(**overrides):
    kwargs = dict(asset_name="test_asset", api_key_env_var="GRANOLA_API_KEY", resources="notes")
    kwargs.update(overrides)
    return kwargs


@pytest.fixture(autouse=True)
def _api_key_env(monkeypatch):
    monkeypatch.setenv("GRANOLA_API_KEY", "grn_fake_key")


def _defs(**overrides):
    return mod.GranolaIngestionComponent(**_base_kwargs(**overrides)).build_defs(context=None)


def _materialize(monkeypatch, partition_key=None, table_rows=None, **overrides):
    fake_pipeline = install_fake_dlt(monkeypatch, mod, table_rows=table_rows)
    built = install_fake_rest_api_source(monkeypatch)
    defs = _defs(**overrides)
    result = dg.materialize(list(defs.assets), partition_key=partition_key, resources={"io_manager": dg.InMemoryIOManager()})
    return fake_pipeline, built, defs, result


# --- pool -------------------------------------------------------------------

def test_pool_reaches_single_asset():
    (asset,) = _defs(pool="granola_api").assets
    assert asset.op.pool == "granola_api"


def test_pool_reaches_multi_asset():
    (assets,) = _defs(pool="granola_api", resources="notes,transcripts", asset_shape="multi_asset").assets
    assert assets.op.pool == "granola_api"


def test_pool_unset_by_default():
    (asset,) = _defs().assets
    assert asset.op.pool is None


# --- write_disposition ------------------------------------------------------

def test_write_disposition_set_reaches_pipeline_run(monkeypatch):
    fake_pipeline, _, _, _ = _materialize(monkeypatch, write_disposition="merge")
    assert fake_pipeline.run_kwargs == [{"write_disposition": "merge"}]


def test_write_disposition_unset_passes_nothing(monkeypatch):
    fake_pipeline, _, _, _ = _materialize(monkeypatch)
    assert fake_pipeline.run_kwargs == [{}]


def test_write_disposition_reaches_multi_asset_run(monkeypatch):
    fake_pipeline, _, _, _ = _materialize(monkeypatch, write_disposition="replace", asset_shape="multi_asset")
    assert fake_pipeline.run_kwargs == [{"write_disposition": "replace"}]


# --- exclude / hash / max_rows ----------------------------------------------

def test_exclude_and_hash_columns_apply_to_every_resource(monkeypatch):
    _, built, _, _ = _materialize(
        monkeypatch, resources="notes,transcripts",
        exclude_columns=["owner_email"], hash_columns=["title"], hash_salt="pepper",
    )
    resources = built[-1].resources
    assert set(resources) == {"notes", "transcripts"}
    for res in resources.values():
        out = res.transform({"id": "n1", "title": "Standup", "owner_email": "a@b.com"})
        assert "owner_email" not in out
        assert out["title"] == hashlib.sha256(("Standup" + "pepper").encode()).hexdigest()
        assert out["id"] == "n1"


def test_hash_salt_env_var_is_used(monkeypatch):
    monkeypatch.setenv("GRANOLA_HASH_SALT", "envsalt")
    _, built, _, _ = _materialize(monkeypatch, hash_columns=["title"], hash_salt_env_var="GRANOLA_HASH_SALT")
    out = built[-1].resources["notes"].transform({"title": "x"})
    assert out["title"] == hashlib.sha256(("x" + "envsalt").encode()).hexdigest()


def test_hash_columns_without_salt_fails_clearly(monkeypatch):
    install_fake_dlt(monkeypatch, mod)
    install_fake_rest_api_source(monkeypatch)
    defs = _defs(hash_columns=["title"])
    with pytest.raises(ValueError, match="salt is required"):
        dg.materialize(list(defs.assets))


def test_max_rows_per_resource_limits_every_resource(monkeypatch):
    _, built, _, _ = _materialize(monkeypatch, resources="notes,transcripts", max_rows_per_resource=5)
    for res in built[-1].resources.values():
        assert res.limits == [{"max_items": 5, "count_rows": True}]


def test_defaults_add_no_maps_or_limits(monkeypatch):
    _, built, _, _ = _materialize(monkeypatch, resources="notes,transcripts")
    for res in built[-1].resources.values():
        assert res.maps == [] and res.limits == []


# --- partition row filter / window / backfill -------------------------------

def test_partition_date_column_filters_rows_to_the_partition(monkeypatch):
    _, _, defs, result = _materialize(
        monkeypatch, partition_key="2024-01-02", table_rows={"notes": (NOTE_ROWS, NOTE_COLUMNS)},
        partition_type="daily", partition_start="2024-01-01", partition_date_column="created_at",
    )
    df = result.output_for_node(defs.assets[0].op.name)
    assert sorted(df["id"]) == ["n1", "n2"]


def test_partition_static_column_filters_rows_to_the_partition(monkeypatch):
    _, _, defs, result = _materialize(
        monkeypatch, partition_key="a", table_rows={"notes": (NOTE_ROWS, NOTE_COLUMNS)},
        partition_type="static", partition_values="a,b", partition_static_column="folder",
    )
    df = result.output_for_node(defs.assets[0].op.name)
    assert sorted(df["id"]) == ["n1", "n3"]


def test_unpartitioned_run_returns_every_row(monkeypatch):
    _, _, defs, result = _materialize(monkeypatch, table_rows={"notes": (NOTE_ROWS, NOTE_COLUMNS)}, partition_date_column="created_at")
    assert len(result.output_for_node(defs.assets[0].op.name)) == 3


WINDOW = {"start_param": "created_after", "end_param": "created_before"}


def test_partition_window_params_reach_the_chosen_resources_request(monkeypatch):
    _, built, _, _ = _materialize(
        monkeypatch, partition_key="2024-01-02", resources="notes,transcripts",
        partition_type="daily", partition_start="2024-01-01",
        partition_window_params=WINDOW, partition_window_resources=["notes"],
    )
    by_name = {r["name"]: r for r in built[-1].config["resources"]}
    assert by_name["notes"]["endpoint"]["params"] == {"created_after": "2024-01-02T00:00:00Z", "created_before": "2024-01-03T00:00:00Z"}
    assert set(by_name["transcripts"]["endpoint"]["params"]) == {"note_id"}


def test_partition_window_keeps_folder_id_and_is_skipped_when_unpartitioned(monkeypatch):
    _, built, _, _ = _materialize(monkeypatch, folder_id="fold_1", partition_window_params=WINDOW)
    assert built[-1].config["resources"][0]["endpoint"]["params"] == {"folder_id": "fold_1"}
    _, built, _, _ = _materialize(
        monkeypatch, partition_key="2024-01-02", folder_id="fold_1",
        partition_type="daily", partition_start="2024-01-01", partition_window_params={**WINDOW, "format": "date"},
    )
    assert built[-1].config["resources"][0]["endpoint"]["params"] == {
        "folder_id": "fold_1", "created_after": "2024-01-02", "created_before": "2024-01-03",
    }


def test_backfill_policy_single_and_multi_run():
    (single,) = _defs(partition_type="daily", partition_start="2024-01-01", backfill_policy="single_run").assets
    assert single.backfill_policy == dg.BackfillPolicy.single_run()
    (multi,) = _defs(partition_type="daily", partition_start="2024-01-01", backfill_policy="multi_run",
                     backfill_policy_max_partitions_per_run=3, asset_shape="multi_asset").assets
    assert multi.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=3)


def test_backfill_policy_ignored_when_unpartitioned_and_unset_by_default():
    (asset,) = _defs(backfill_policy="single_run").assets
    assert asset.backfill_policy is None
    (asset,) = _defs(partition_type="daily", partition_start="2024-01-01").assets
    assert asset.backfill_policy != dg.BackfillPolicy.single_run()


# --- column lineage ---------------------------------------------------------

def test_column_lineage_is_emitted_on_the_materialization(monkeypatch):
    _, _, defs, result = _materialize(
        monkeypatch, table_rows={"notes": (NOTE_ROWS, NOTE_COLUMNS)},
        deps=["raw/calendar"], column_lineage={"id": ["event_id"]},
    )
    (mat,) = result.asset_materializations_for_node(defs.assets[0].op.name)
    deps = mat.metadata["dagster/column_lineage"].value.deps_by_column
    assert [(d.asset_key.to_user_string(), d.column_name) for d in deps["id"]] == [("raw/calendar", "event_id")]


def test_column_lineage_reaches_multi_asset_outputs(monkeypatch):
    _, _, defs, result = _materialize(
        monkeypatch, table_rows={"notes": (NOTE_ROWS, NOTE_COLUMNS)}, asset_shape="multi_asset",
        deps=["raw/calendar"], column_lineage={"id": ["event_id"]},
    )
    (mat,) = result.asset_materializations_for_node(defs.assets[0].op.name)
    assert "dagster/column_lineage" in mat.metadata

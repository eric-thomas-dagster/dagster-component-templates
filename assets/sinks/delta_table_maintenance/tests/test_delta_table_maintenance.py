"""Committed tests for DeltaTableMaintenanceComponent. Nothing is mocked: every test runs real
delta-rs operations (delete / vacuum / optimize) on a REAL Delta table in tmp_path under
dg.materialize() and reads the table back."""
import os

import dagster as dg
import pandas as pd
import pytest
from deltalake import DeltaTable, write_deltalake


def _table(tmp_path, batches=3):
    """A table written in several small appends (several files, several versions)."""
    uri = str(tmp_path / "events")
    for i in range(batches):
        write_deltalake(uri, pd.DataFrame({
            "id": [i * 10 + 1, i * 10 + 2],
            "event_date": [f"2024-01-0{i + 1}"] * 2,
            "customer_id": [i, i + 1],
        }), mode="append")
    return uri


def _run(mod, uri, extra_assets=(), raise_on_error=True, **kw):
    kw.setdefault("asset_name", "events_maintenance")
    asset = mod.DeltaTableMaintenanceComponent(table_uri=uri, **kw).build_defs(None).assets[0]
    return asset, dg.materialize([*extra_assets, asset], raise_on_error=raise_on_error)


def _meta(result, key="events_maintenance"):
    for e in result.get_asset_materialization_events():
        if e.asset_key == dg.AssetKey.from_user_string(key):
            return {k: v.value for k, v in e.materialization.metadata.items()}


def _ids(uri):
    return sorted(DeltaTable(uri).to_pandas()["id"].tolist())


def _data_files(uri):
    return sorted(f for f in os.listdir(uri) if f.endswith(".parquet"))


def test_delete_by_predicate(mod, tmp_path):
    uri = _table(tmp_path)
    _, r = _run(mod, uri, operations="delete", delete_predicate="event_date < '2024-01-02'")
    assert r.success
    assert _ids(uri) == [11, 12, 21, 22]
    m = _meta(r)
    assert m["deleted_rows"] == 2
    assert m["delta_version_after"] == m["delta_version_before"] + 1


def test_delete_all_rows_keeps_the_table(mod, tmp_path):
    uri = _table(tmp_path)
    _, r = _run(mod, uri, operations=["delete"], delete_all_rows=True)
    assert r.success
    assert _ids(uri) == []
    assert DeltaTable(uri).schema().to_arrow().names == ["id", "event_date", "customer_id"]
    assert _meta(r)["deleted_rows"] == 6


def test_delete_needs_a_predicate_or_delete_all_rows(mod, tmp_path):
    with pytest.raises(Exception, match="delete_all_rows: true"):
        mod.DeltaTableMaintenanceComponent(asset_name="m", table_uri="x", operations="delete")
    with pytest.raises(Exception, match="not both"):
        mod.DeltaTableMaintenanceComponent(
            asset_name="m", table_uri="x", operations="delete", delete_predicate="id = 1", delete_all_rows=True,
        )
    with pytest.raises(Exception, match="need 'delete' in operations"):
        mod.DeltaTableMaintenanceComponent(asset_name="m", table_uri="x", operations="vacuum", delete_predicate="id = 1")


def test_optimize_compacts_small_files(mod, tmp_path):
    uri = _table(tmp_path, batches=4)
    _, r = _run(mod, uri, operations="optimize")
    assert r.success
    m = _meta(r)
    assert m["optimize_numFilesRemoved"] == 4 and m["optimize_numFilesAdded"] == 1
    assert len(DeltaTable(uri).file_uris()) == 1
    assert _ids(uri) == [1, 2, 11, 12, 21, 22, 31, 32]


def test_optimize_z_order(mod, tmp_path):
    uri = _table(tmp_path)
    _, r = _run(mod, uri, operations="optimize", optimize_z_order_columns=["customer_id"])
    assert r.success
    m = _meta(r)
    assert m["optimize_z_order_columns"] == ["customer_id"]
    assert m["optimize_numFilesAdded"] >= 1
    assert list(DeltaTable(uri).history(1))[0]["operation"] == "OPTIMIZE"
    assert len(_ids(uri)) == 6


def test_vacuum_dry_run_lists_and_keeps_files(mod, tmp_path):
    uri = _table(tmp_path)
    write_deltalake(uri, pd.DataFrame({"id": [99], "event_date": ["x"], "customer_id": [0]}), mode="overwrite")
    before = _data_files(uri)
    _, r = _run(mod, uri, operations="vacuum", vacuum_retention_hours=0,
                vacuum_enforce_retention_duration=False, vacuum_dry_run=True)
    assert r.success
    m = _meta(r)
    assert m["vacuum_would_remove_files"] == 3 and m["vacuum_dry_run"] is True
    assert _data_files(uri) == before


def test_vacuum_removes_unreferenced_files(mod, tmp_path):
    uri = _table(tmp_path)
    write_deltalake(uri, pd.DataFrame({"id": [99], "event_date": ["x"], "customer_id": [0]}), mode="overwrite")
    _, r = _run(mod, uri, operations="vacuum", vacuum_retention_hours=0, vacuum_enforce_retention_duration=False)
    assert r.success
    assert _meta(r)["vacuum_removed_files"] == 3
    assert len(_data_files(uri)) == 1
    assert _ids(uri) == [99]


def test_vacuum_below_retention_is_refused_by_default(mod, tmp_path):
    uri = _table(tmp_path)
    _, r = _run(mod, uri, operations="vacuum", vacuum_retention_hours=0, raise_on_error=False)
    assert not r.success


def test_operations_run_in_order_and_observe_the_table_asset(mod, tmp_path):
    uri = _table(tmp_path)

    @dg.asset(key=dg.AssetKey(["lake", "events"]))
    def events():
        return None

    asset, r = _run(
        mod, uri, extra_assets=[events], table_asset_key="lake/events",
        operations=["delete", "optimize", "vacuum"], delete_predicate="id = 1",
        vacuum_retention_hours=0, vacuum_enforce_retention_duration=False,
    )
    assert r.success
    assert dg.AssetKey(["lake", "events"]) in asset.dependency_keys
    assert _ids(uri) == [2, 11, 12, 21, 22]
    assert len(_data_files(uri)) == 1  # optimize compacted, vacuum removed the rest
    ops = [h["operation"] for h in DeltaTable(uri).history()]  # newest first
    assert ops[:4] == ["VACUUM END", "VACUUM START", "OPTIMIZE", "DELETE"]
    obs = [e for e in r.all_events if e.event_type_value == "ASSET_OBSERVATION"]
    assert len(obs) == 1
    o = obs[0].event_specific_data.asset_observation
    assert o.asset_key == dg.AssetKey(["lake", "events"])
    assert o.metadata["deleted_rows"].value == 1
    assert o.metadata["maintenance_asset"].value == "events_maintenance"


def test_missing_table_fails_or_skips(mod, tmp_path):
    uri = str(tmp_path / "nope")
    _, r = _run(mod, uri, operations="optimize", raise_on_error=False)
    assert not r.success
    _, r = _run(mod, uri, operations="optimize", fail_if_table_missing=False)
    assert r.success
    assert _meta(r)["table_missing"] is True


def test_operations_accepts_comma_string_and_rejects_duplicates(mod):
    c = mod.DeltaTableMaintenanceComponent(asset_name="m", table_uri="x", operations="optimize, vacuum")
    assert c.operation_list() == ["optimize", "vacuum"]
    with pytest.raises(Exception, match="twice"):
        mod.DeltaTableMaintenanceComponent(asset_name="m", table_uri="x", operations=["vacuum", "vacuum"])
    with pytest.raises(Exception):
        mod.DeltaTableMaintenanceComponent(asset_name="m", table_uri="x", operations="truncate")


def test_storage_options_env_var_expansion(mod, monkeypatch):
    monkeypatch.setenv("MY_REGION", "eu-west-1")
    assert mod._resolve_env_vars({"AWS_REGION": "${MY_REGION}", "X": "y"}) == {"AWS_REGION": "eu-west-1", "X": "y"}

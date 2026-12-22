"""Committed tests for DataframeToDeltaTableComponent's write_deltalake modes (error / ignore /
append / overwrite) against a missing vs an existing table, and create_if_missing. Nothing is
mocked: every test writes a REAL Delta table in tmp_path and reads it back."""
import dagster as dg
import pandas as pd
import pytest
from deltalake import DeltaTable, write_deltalake

from .conftest import load_component_module

NEW = pd.DataFrame({"id": [10, 11], "event_date": ["2024-01-02", "2024-01-02"]})
OLD = pd.DataFrame({"id": [1], "event_date": ["2024-01-01"]})


@pytest.fixture()
def mod():
    return load_component_module()


def _run(mod, uri, **kw):
    @dg.asset(name="events_src")
    def up() -> pd.DataFrame:
        return NEW

    sink = mod.DataframeToDeltaTableComponent(
        asset_name="to_delta", upstream_asset_key="events_src", table_uri=str(uri), **kw
    ).build_defs(None).assets[0]
    return dg.materialize([up, sink], raise_on_error=False)


def _ids(uri):
    return sorted(DeltaTable(str(uri)).to_pandas()["id"].tolist())


def _meta(result):
    for e in result.get_asset_materialization_events():
        if e.asset_key == dg.AssetKey("to_delta"):
            return {k: v.value for k, v in e.materialization.metadata.items()}


def _failure(result):
    return " ".join(e.event_specific_data.error.message for e in result.all_events if e.is_step_failure)


@pytest.mark.parametrize("mode", ["append", "overwrite", "error", "ignore"])
def test_every_mode_creates_a_missing_table(mod, tmp_path, mode):
    uri = tmp_path / "t"
    r = _run(mod, uri, mode=mode, partition_by=["event_date"])
    assert r.success
    assert _ids(uri) == [10, 11]
    assert DeltaTable(str(uri)).metadata().partition_columns == ["event_date"]
    m = _meta(r)
    assert m["table_created"] is True and m["rows_written"] == 2


def test_error_mode_fails_when_the_table_exists(mod, tmp_path):
    uri = tmp_path / "t"
    write_deltalake(str(uri), OLD)
    r = _run(mod, uri, mode="error")
    assert not r.success
    assert "mode='error' and a Delta table already exists" in _failure(r)
    assert _ids(uri) == [1]


def test_ignore_mode_leaves_an_existing_table_alone(mod, tmp_path):
    uri = tmp_path / "t"
    write_deltalake(str(uri), OLD)
    r = _run(mod, uri, mode="ignore")
    assert r.success
    assert _ids(uri) == [1]
    m = _meta(r)
    assert m["rows_written"] == 0 and m["skipped_existing_table"] is True and m["table_created"] is False
    assert DeltaTable(str(uri)).version() == 0


def test_append_and_overwrite_on_an_existing_table_unchanged(mod, tmp_path):
    uri = tmp_path / "t"
    write_deltalake(str(uri), OLD)
    assert _run(mod, uri, mode="append").success
    assert _ids(uri) == [1, 10, 11]
    r = _run(mod, uri, mode="overwrite")
    assert r.success
    assert _ids(uri) == [10, 11]
    assert _meta(r)["table_created"] is False


def test_overwrite_partition_filter_creates_a_missing_table(mod, tmp_path):
    uri = tmp_path / "t"
    r = _run(mod, uri, mode="overwrite", partition_by=["event_date"],
             overwrite_partition_filter=[["event_date", "=", "2024-01-02"]])
    assert r.success
    assert _ids(uri) == [10, 11]


@pytest.mark.parametrize("mode,extra", [("append", {}), ("overwrite", {}), ("merge", {"merge_predicate": "target.id = source.id"})])
def test_create_if_missing_false_requires_an_existing_table(mod, tmp_path, mode, extra):
    uri = tmp_path / "t"
    r = _run(mod, uri, mode=mode, create_if_missing=False, **extra)
    assert not r.success
    assert "create_if_missing=false" in _failure(r)
    write_deltalake(str(uri), OLD)
    assert _run(mod, uri, mode=mode, create_if_missing=False, **extra).success
    assert 10 in _ids(uri)

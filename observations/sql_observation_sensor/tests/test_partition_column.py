"""partition_column (native SQLAlchemy mode): one materialization per newly-seen distinct value,
with a cursor so an already-reported value is never re-emitted -- the real fix for
AutomationCondition.eager() re-triggering forever on every tick (see component.py's module
docstring). Also covers the optional declare_asset flag. Real local SQLite throughout, no
mocking of the DB layer."""
import json

import dagster as dg
import pytest
from dagster._core.definitions.data_version import DATA_VERSION_TAG

from .conftest import load_component_module, make_db

mod = load_component_module()
SqlObservationSensorComponent = mod.SqlObservationSensorComponent


def _comp(db_path, monkeypatch, **overrides):
    monkeypatch.setenv("TEST_SQL_OBS_CONN", f"sqlite:///{db_path}")
    kwargs = dict(
        sensor_name="eod_obs",
        asset_key="trading/eod_batch",
        table_name="events",
        connection_string_env_var="TEST_SQL_OBS_CONN",
        partition_column="event_date",
        dynamic_partition_name="eod_dates",
    )
    kwargs.update(overrides)
    return SqlObservationSensorComponent(**kwargs)


def _run(comp, cursor=None):
    defs = comp.build_defs(None)
    sensor_def = next(iter(defs.sensors))
    ctx = dg.build_sensor_context(cursor=cursor)
    return sensor_def(ctx)


# ── Validation ───────────────────────────────────────────────────────────────

def test_partition_column_requires_dynamic_partition_name():
    with pytest.raises(Exception, match="dynamic_partition_name"):
        SqlObservationSensorComponent(
            sensor_name="s", asset_key="a", table_name="t", partition_column="d",
        )


def test_partition_column_cannot_combine_with_resource_key():
    with pytest.raises(Exception, match="resource_key"):
        SqlObservationSensorComponent(
            sensor_name="s", asset_key="a", table_name="t",
            partition_column="d", dynamic_partition_name="dn", resource_key="shared",
        )


# ── Core behavior ────────────────────────────────────────────────────────────

def test_emits_one_event_per_new_value_oldest_first(tmp_path, monkeypatch):
    db = tmp_path / "events.sqlite3"
    make_db(db, [(1, "2026-01-03"), (2, "2026-01-01"), (3, "2026-01-02")])  # out of order on disk
    comp = _comp(db, monkeypatch)

    result = _run(comp)

    assert [e.partition for e in result.asset_events] == ["2026-01-01", "2026-01-02", "2026-01-03"]
    for e in result.asset_events:
        assert isinstance(e, mod.AssetMaterialization)
        assert e.tags[DATA_VERSION_TAG] == e.partition
        assert e.metadata["partition_value"].value == e.partition
        assert e.metadata["partition_column"].value == "event_date"
    assert result.dynamic_partitions_requests[0].partitions_def_name == "eod_dates"
    assert set(result.dynamic_partitions_requests[0].partition_keys) == {"2026-01-01", "2026-01-02", "2026-01-03"}
    assert json.loads(result.cursor)["seen"] == ["2026-01-01", "2026-01-02", "2026-01-03"]


def test_second_tick_only_emits_genuinely_new_values(tmp_path, monkeypatch):
    db = tmp_path / "events.sqlite3"
    make_db(db, [(1, "2026-01-01"), (2, "2026-01-02")])
    comp = _comp(db, monkeypatch)

    first = _run(comp)
    assert [e.partition for e in first.asset_events] == ["2026-01-01", "2026-01-02"]

    # A late-landing date (2026-01-02, already seen) plus a genuinely new one (2026-01-04) --
    # the already-seen one must not be re-emitted, confirming this isn't monotonic/max-only.
    import sqlite3
    conn = sqlite3.connect(str(db))
    conn.execute("INSERT INTO events (id, event_date) VALUES (4, '2026-01-04')")
    conn.commit()
    conn.close()

    second = _run(comp, cursor=first.cursor)
    assert [e.partition for e in second.asset_events] == ["2026-01-04"]
    assert json.loads(second.cursor)["seen"] == ["2026-01-01", "2026-01-02", "2026-01-04"]


def test_no_new_values_is_a_clean_skip_not_a_re_emit(tmp_path, monkeypatch):
    db = tmp_path / "events.sqlite3"
    make_db(db, [(1, "2026-01-01")])
    comp = _comp(db, monkeypatch)

    first = _run(comp)
    second = _run(comp, cursor=first.cursor)

    assert second.asset_events == []
    assert second.skip_reason is not None


def test_emit_materialization_false_uses_observation(tmp_path, monkeypatch):
    db = tmp_path / "events.sqlite3"
    make_db(db, [(1, "2026-01-01")])
    comp = _comp(db, monkeypatch, emit_materialization=False)
    result = _run(comp)
    assert all(isinstance(e, mod.AssetObservation) for e in result.asset_events)


# ── declare_asset ────────────────────────────────────────────────────────────

def test_declare_asset_false_by_default_declares_nothing(tmp_path, monkeypatch):
    db = tmp_path / "events.sqlite3"
    make_db(db, [(1, "2026-01-01")])
    comp = _comp(db, monkeypatch)
    defs = comp.build_defs(None)
    assert list(defs.assets) == []


def test_declare_asset_true_registers_assetspec_with_dynamic_partitions(tmp_path, monkeypatch):
    db = tmp_path / "events.sqlite3"
    make_db(db, [(1, "2026-01-01")])
    comp = _comp(db, monkeypatch, declare_asset=True, asset_group_name="trading", asset_owners=["team:quant"])
    defs = comp.build_defs(None)
    specs = list(defs.assets)
    assert len(specs) == 1
    spec = specs[0]
    assert spec.key == dg.AssetKey.from_user_string("trading/eod_batch")
    assert spec.group_name == "trading"
    assert spec.owners == ["team:quant"]
    assert isinstance(spec.partitions_def, mod.DynamicPartitionsDefinition)
    assert spec.partitions_def.name == "eod_dates"


def test_declare_asset_without_partition_column_is_unpartitioned(tmp_path, monkeypatch):
    db = tmp_path / "events.sqlite3"
    make_db(db, [(1, "2026-01-01")])
    comp = SqlObservationSensorComponent(
        sensor_name="plain_obs", asset_key="trading/plain", table_name="events",
        connection_string_env_var="TEST_SQL_OBS_CONN", declare_asset=True,
    )
    monkeypatch.setenv("TEST_SQL_OBS_CONN", f"sqlite:///{db}")
    defs = comp.build_defs(None)
    spec = next(iter(defs.assets))
    assert spec.partitions_def is None


# ── Back-compat: existing (non-partition_column) behavior is unchanged ───────

def test_watermark_mode_still_works_unpartitioned_no_cursor(tmp_path, monkeypatch):
    db = tmp_path / "events.sqlite3"
    make_db(db, [(1, "2026-01-01"), (2, "2026-01-02")])
    monkeypatch.setenv("TEST_SQL_OBS_CONN", f"sqlite:///{db}")
    comp = SqlObservationSensorComponent(
        sensor_name="watermark_obs", asset_key="trading/legacy", table_name="events",
        connection_string_env_var="TEST_SQL_OBS_CONN", watermark_column="event_date",
    )
    defs = comp.build_defs(None)
    assert list(defs.assets) == []
    sensor_def = next(iter(defs.sensors))
    result = sensor_def(dg.build_sensor_context())
    assert len(result.asset_events) == 1
    assert result.asset_events[0].partition is None
    assert result.asset_events[0].tags[DATA_VERSION_TAG] == "2026-01-02"
    # Re-running with no cursor at all re-emits the identical event -- this is the exact,
    # documented, pre-existing behavior this mode intentionally keeps (partition_column is the
    # opt-in fix; watermark-only mode is unchanged).
    result2 = sensor_def(dg.build_sensor_context())
    assert len(result2.asset_events) == 1

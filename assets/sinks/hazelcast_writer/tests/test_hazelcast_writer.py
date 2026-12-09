"""HazelcastWriterComponent: real dg.materialize() runs against a faked Hazelcast client --
only the client is faked (hazelcast isn't installed in this dev environment); row/column
write modes, batched put_all vs. per-row put(ttl=) fallback, and resource_key dispatch all
run for real."""
import dagster as dg
import pandas as pd
import pytest

from .conftest import FakeHazelcastResource, FakeMap, install_fake_hazelcast, load_component_module

mod = load_component_module()


def _upstream():
    @dg.asset(name="computed_sessions")
    def computed_sessions() -> pd.DataFrame:
        return pd.DataFrame({"session_id": ["s1", "s2"], "user_id": [1, 2], "active": [True, False]})
    return computed_sessions


def test_row_mode_writes_whole_row_minus_key_column(monkeypatch):
    install_fake_hazelcast(monkeypatch)
    monkeypatch.setenv("HAZELCAST_CLUSTER_MEMBERS", "10.0.0.1:5701")
    component = mod.HazelcastWriterComponent(
        asset_name="to_hz", upstream_asset_key="computed_sessions", map_name="sessions", key_column="session_id",
    )
    defs = component.build_defs(None)
    result = dg.materialize([_upstream(), defs.assets[0]])
    assert result.success
    assert FakeMap.store["sessions"]["s1"] == {"user_id": 1, "active": True}
    assert FakeMap.store["sessions"]["s2"] == {"user_id": 2, "active": False}
    # No TTL configured -> one batched put_all call, no per-row put().
    assert len(FakeMap.put_all_calls) == 1
    assert FakeMap.put_calls == []


def test_column_mode_writes_a_single_value_column(monkeypatch):
    install_fake_hazelcast(monkeypatch)
    monkeypatch.setenv("HAZELCAST_CLUSTER_MEMBERS", "10.0.0.1:5701")
    component = mod.HazelcastWriterComponent(
        asset_name="to_hz", upstream_asset_key="computed_sessions", map_name="sessions",
        key_column="session_id", write_mode="column", value_column="user_id",
    )
    defs = component.build_defs(None)
    result = dg.materialize([_upstream(), defs.assets[0]])
    assert result.success
    assert FakeMap.store["sessions"] == {"s1": 1, "s2": 2}


def test_column_mode_without_value_column_raises_at_build_time():
    with pytest.raises(ValueError, match="value_column"):
        mod.HazelcastWriterComponent(
            asset_name="to_hz", upstream_asset_key="computed_sessions", map_name="sessions",
            key_column="session_id", write_mode="column",
        ).build_defs(None)


def test_expire_seconds_falls_back_to_per_row_put_with_ttl(monkeypatch):
    install_fake_hazelcast(monkeypatch)
    monkeypatch.setenv("HAZELCAST_CLUSTER_MEMBERS", "10.0.0.1:5701")
    component = mod.HazelcastWriterComponent(
        asset_name="to_hz", upstream_asset_key="computed_sessions", map_name="sessions",
        key_column="session_id", expire_seconds=3600,
    )
    defs = component.build_defs(None)
    result = dg.materialize([_upstream(), defs.assets[0]])
    assert result.success
    assert FakeMap.put_all_calls == []  # batched put_all never used when a TTL is configured
    assert len(FakeMap.put_calls) == 2
    assert all(ttl == 3600 for _, _, ttl in FakeMap.put_calls)


def test_invalid_write_mode_raises_a_clear_error():
    with pytest.raises(ValueError, match="write_mode"):
        mod.HazelcastWriterComponent(
            asset_name="to_hz", upstream_asset_key="computed_sessions", map_name="sessions",
            key_column="session_id", write_mode="bogus",
        ).build_defs(None)


def test_resource_key_dispatch_uses_the_registered_resources_client(monkeypatch):
    fake_cls = install_fake_hazelcast(monkeypatch)
    client = fake_cls()
    component = mod.HazelcastWriterComponent(
        asset_name="to_hz", upstream_asset_key="computed_sessions", map_name="sessions",
        key_column="session_id", resource_key="hz",
    )
    defs = component.build_defs(None)
    result = dg.materialize([_upstream(), defs.assets[0]], resources={"hz": FakeHazelcastResource(client)})
    assert result.success
    assert FakeMap.store["sessions"]["s1"]["user_id"] == 1
    # resource-provided client is reused, not constructed fresh by the asset.
    assert len(fake_cls.constructed) == 1

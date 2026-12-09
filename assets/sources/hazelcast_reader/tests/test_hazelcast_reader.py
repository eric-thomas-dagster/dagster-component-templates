"""HazelcastReaderComponent: real dg.materialize() runs against a faked Hazelcast client --
only the client/predicate module is faked (hazelcast isn't installed in this dev
environment); glob->LIKE translation, predicate pushdown, resource_key dispatch, and limit
all run for real."""
import dagster as dg
import pytest

from .conftest import FakeHazelcastResource, install_fake_hazelcast, load_component_module

mod = load_component_module()


def _seed(fake_cls, map_name="sessions", entries=None):
    client = fake_cls()
    m = client.get_map(map_name)
    if entries:
        m.put_all(entries).result()
    return client


def test_glob_to_like_translates_wildcards_and_escapes_literals():
    assert mod._glob_to_like("session:*") == "session:%"
    assert mod._glob_to_like("user?") == "user_"
    assert mod._glob_to_like("100%_done") == "100\\%\\_done"


def test_reads_all_entries_with_default_star_pattern(monkeypatch):
    fake_cls = install_fake_hazelcast(monkeypatch)
    monkeypatch.setenv("HAZELCAST_CLUSTER_MEMBERS", "10.0.0.1:5701")
    _seed(fake_cls, entries={"session:1": "active", "session:2": "active", "other:1": "x"})

    component = mod.HazelcastReaderComponent(asset_name="hz_sessions", map_name="sessions", key_pattern="*")
    defs = component.build_defs(None)
    result = dg.materialize(defs.assets)
    assert result.success
    df = result.output_for_node("hz_sessions")
    assert set(df["key"]) == {"session:1", "session:2", "other:1"}


def test_key_pattern_filters_server_side_via_predicate(monkeypatch):
    fake_cls = install_fake_hazelcast(monkeypatch)
    monkeypatch.setenv("HAZELCAST_CLUSTER_MEMBERS", "10.0.0.1:5701")
    _seed(fake_cls, entries={"session:1": "active", "session:2": "active", "other:1": "x"})

    component = mod.HazelcastReaderComponent(asset_name="hz_sessions", map_name="sessions", key_pattern="session:*")
    defs = component.build_defs(None)
    result = dg.materialize(defs.assets)
    df = result.output_for_node("hz_sessions")
    assert set(df["key"]) == {"session:1", "session:2"}


def test_limit_truncates_results(monkeypatch):
    fake_cls = install_fake_hazelcast(monkeypatch)
    monkeypatch.setenv("HAZELCAST_CLUSTER_MEMBERS", "10.0.0.1:5701")
    _seed(fake_cls, entries={f"k{i}": i for i in range(10)})

    component = mod.HazelcastReaderComponent(asset_name="hz_sessions", map_name="sessions", limit=3)
    defs = component.build_defs(None)
    result = dg.materialize(defs.assets)
    df = result.output_for_node("hz_sessions")
    assert len(df) == 3


def test_non_scalar_values_are_json_serialized(monkeypatch):
    fake_cls = install_fake_hazelcast(monkeypatch)
    monkeypatch.setenv("HAZELCAST_CLUSTER_MEMBERS", "10.0.0.1:5701")
    _seed(fake_cls, entries={"session:1": {"user_id": 42, "active": True}})

    component = mod.HazelcastReaderComponent(asset_name="hz_sessions", map_name="sessions")
    defs = component.build_defs(None)
    result = dg.materialize(defs.assets)
    df = result.output_for_node("hz_sessions")
    row = df[df["key"] == "session:1"].iloc[0]
    assert row["type"] == "dict"
    assert "42" in row["value"]


def test_inline_connection_uses_cluster_members_env_var(monkeypatch):
    fake_cls = install_fake_hazelcast(monkeypatch)
    monkeypatch.setenv("MY_HZ_MEMBERS", "10.0.0.1:5701,10.0.0.2:5701")
    _seed(fake_cls, entries={"k1": "v1"})

    component = mod.HazelcastReaderComponent(
        asset_name="hz_sessions", map_name="sessions", cluster_members_env_var="MY_HZ_MEMBERS", cluster_name="prod",
    )
    defs = component.build_defs(None)
    result = dg.materialize(defs.assets)
    assert result.success
    assert fake_cls.constructed[-1].cfg["cluster_members"] == ["10.0.0.1:5701", "10.0.0.2:5701"]
    assert fake_cls.constructed[-1].cfg["cluster_name"] == "prod"


def test_missing_cluster_members_env_var_raises_a_clear_error(monkeypatch):
    install_fake_hazelcast(monkeypatch)
    component = mod.HazelcastReaderComponent(asset_name="hz_sessions", map_name="sessions", cluster_members_env_var="UNSET_HZ_MEMBERS")
    defs = component.build_defs(None)
    with pytest.raises(KeyError, match="UNSET_HZ_MEMBERS"):
        dg.materialize(defs.assets)


def test_resource_key_dispatch_uses_the_registered_resources_client(monkeypatch):
    fake_cls = install_fake_hazelcast(monkeypatch)
    client = _seed(fake_cls, entries={"k1": "v1"})

    component = mod.HazelcastReaderComponent(asset_name="hz_sessions", map_name="sessions", resource_key="hz")
    defs = component.build_defs(None)
    result = dg.materialize(defs.assets, resources={"hz": FakeHazelcastResource(client)})
    assert result.success
    df = result.output_for_node("hz_sessions")
    assert list(df["key"]) == ["k1"]
    # resource-provided client is NOT constructed fresh, and is never shut down by the asset.
    assert len(fake_cls.constructed) == 1

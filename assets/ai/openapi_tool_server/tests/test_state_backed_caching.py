"""The real gap this component's own README used to flag: the spec was re-fetched and
re-parsed on every single build_defs call (every code-server reload). Ported the same
StateBackedComponent fix openapi_ingestion/snowflake_workspace already use: write_state_to_path
fetches once, build_defs_from_state reads the cache (no network) on every later call.
"""
import json

import pytest

from .conftest import SAMPLE_SPEC, load_component_module


@pytest.fixture()
def mod():
    return load_component_module()


def test_component_is_state_backed(mod):
    """Sanity check: OpenApiToolServerComponent really is StateBackedComponent-backed (no
    eager-fetch fallback in this component -- unlike openapi_ingestion, it requires
    StateBackedComponent unconditionally, same precedent as snowflake_workspace) -- otherwise
    the caching assertions below would pass for the wrong reason."""
    assert issubclass(mod.OpenApiToolServerComponent, mod.StateBackedComponent)


def test_second_build_defs_from_state_call_does_not_refetch(mod, monkeypatch, tmp_path):
    calls = {"n": 0}

    def fake_fetch(spec_url, spec_path):
        calls["n"] += 1
        return SAMPLE_SPEC

    monkeypatch.setattr(mod, "_fetch_spec", fake_fetch)
    component = mod.OpenApiToolServerComponent(spec_url="https://example.com/openapi.json", operation_ids=["getPetById"])
    state_path = tmp_path / "state.json"

    component.write_state_to_path(state_path)
    assert calls["n"] == 1

    defs1 = component.build_defs_from_state(None, state_path)
    defs2 = component.build_defs_from_state(None, state_path)
    assert calls["n"] == 1  # neither read-from-cache call touched the network
    assert [a.key for a in defs1.assets] == [a.key for a in defs2.assets]


def test_write_state_to_path_caches_the_full_spec_verbatim(mod, monkeypatch, tmp_path):
    """Unlike openapi_ingestion (one consumer -- pre-extracted tag groups), this component has
    two very different consumers of the spec (mode='assets' vs mode='mcp_server'), so the
    cached state must be the full raw spec, not something pre-derived for only one mode."""
    monkeypatch.setattr(mod, "_fetch_spec", lambda *a, **k: SAMPLE_SPEC)
    component = mod.OpenApiToolServerComponent(spec_url="https://example.com/openapi.json")
    state_path = tmp_path / "state.json"

    component.write_state_to_path(state_path)
    assert json.loads(state_path.read_text(encoding="utf-8")) == SAMPLE_SPEC


def test_mode_mcp_server_also_builds_from_cached_state_with_no_refetch(mod, monkeypatch, tmp_path):
    calls = {"n": 0}

    def fake_fetch(spec_url, spec_path):
        calls["n"] += 1
        return SAMPLE_SPEC

    monkeypatch.setattr(mod, "_fetch_spec", fake_fetch)
    component = mod.OpenApiToolServerComponent(
        mode="mcp_server", spec_url="https://example.com/openapi.json", operation_ids=["getPetById"],
    )
    state_path = tmp_path / "state.json"
    component.write_state_to_path(state_path)
    assert calls["n"] == 1

    defs = component.build_defs_from_state(None, state_path)
    defs2 = component.build_defs_from_state(None, state_path)
    assert calls["n"] == 1
    assert "openapi_mcp_server" in defs.resources
    assert "openapi_mcp_server" in defs2.resources


def test_defs_state_config_key_varies_by_spec_source_and_mode(mod):
    """Two instances targeting different specs (or different modes of the same spec) must get
    distinct cache keys, so caching one doesn't silently serve another's spec."""
    a = mod.OpenApiToolServerComponent(spec_url="https://a.example.com/openapi.json")
    b = mod.OpenApiToolServerComponent(spec_url="https://b.example.com/openapi.json")
    c = mod.OpenApiToolServerComponent(mode="mcp_server", spec_url="https://a.example.com/openapi.json")
    assert a.defs_state_config.key != b.defs_state_config.key
    assert a.defs_state_config.key != c.defs_state_config.key

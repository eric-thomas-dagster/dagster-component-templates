"""`code_version` on the agent asset: a deterministic fingerprint of this component's STATIC,
definition-time config -- prompt + model + configured mcp_servers list -- NOT the live tool set
an MCP server negotiates at run time (that's only discoverable inside `_run_agent`, at
materialization time, long after `build_defs` has already returned). See `_agent_code_version`'s
own docstring in component.py for the full rationale.
"""
import dagster as dg

from .conftest import load_component_module


def _code_version(mod, component):
    asset_def = component.build_defs(None).assets[0]
    return asset_def.code_versions_by_key[dg.AssetKey("agent_out")]


def test_code_version_changes_when_prompt_changes():
    mod = load_component_module()
    base = mod.LiteLLMAgentComponent(asset_name="agent_out", prompt="Summarize the repo.")
    changed = mod.LiteLLMAgentComponent(asset_name="agent_out", prompt="Summarize the repo in detail.")
    assert _code_version(mod, base) != _code_version(mod, changed)


def test_code_version_changes_when_model_changes():
    mod = load_component_module()
    base = mod.LiteLLMAgentComponent(asset_name="agent_out", prompt="hi", model="gpt-4o-mini")
    changed = mod.LiteLLMAgentComponent(asset_name="agent_out", prompt="hi", model="claude-haiku-4-5-20251001")
    assert _code_version(mod, base) != _code_version(mod, changed)


def test_code_version_changes_when_mcp_servers_change():
    mod = load_component_module()
    base = mod.LiteLLMAgentComponent(
        asset_name="agent_out", prompt="hi",
        mcp_servers=[{"name": "fs", "type": "stdio", "command": ["npx", "-y", "server-filesystem", "/tmp"]}],
    )
    changed = mod.LiteLLMAgentComponent(
        asset_name="agent_out", prompt="hi",
        mcp_servers=[{"name": "fs", "type": "stdio", "command": ["npx", "-y", "server-filesystem", "/home"]}],
    )
    no_servers = mod.LiteLLMAgentComponent(asset_name="agent_out", prompt="hi")
    assert _code_version(mod, base) != _code_version(mod, changed)
    assert _code_version(mod, base) != _code_version(mod, no_servers)


def test_code_version_changes_for_a_shared_server_resource_key_too():
    """Even though the actual command/url behind a server_resource_key entry isn't resolvable at
    build_defs time, changing WHICH key is referenced still changes code_version -- it's part of
    this component's own static config either way."""
    mod = load_component_module()
    one_key = mod.LiteLLMAgentComponent(
        asset_name="agent_out", prompt="hi", mcp_servers=[{"server_resource_key": "shared_a"}],
    )
    other_key = mod.LiteLLMAgentComponent(
        asset_name="agent_out", prompt="hi", mcp_servers=[{"server_resource_key": "shared_b"}],
    )
    assert _code_version(mod, one_key) != _code_version(mod, other_key)


def test_code_version_is_deterministic_across_repeated_build_defs_calls():
    mod = load_component_module()
    component = mod.LiteLLMAgentComponent(
        asset_name="agent_out", prompt="hi", model="gpt-4o-mini",
        mcp_servers=[
            {"name": "fs", "type": "stdio", "command": ["npx", "-y", "server-filesystem", "/tmp"]},
            {"server_resource_key": "shared_mcp"},
        ],
    )
    first = _code_version(mod, component)
    second = _code_version(mod, component)
    third = _code_version(mod, mod.LiteLLMAgentComponent(**component.model_dump(by_alias=True)))
    assert first == second == third


def test_mcp_server_order_does_not_change_code_version():
    """Identifiers are sorted before hashing -- reordering mcp_servers[] in YAML (no semantic
    change) must not mark the asset stale."""
    mod = load_component_module()
    a_then_b = mod.LiteLLMAgentComponent(
        asset_name="agent_out", prompt="hi",
        mcp_servers=[
            {"name": "a", "type": "http", "url": "http://a"},
            {"name": "b", "type": "http", "url": "http://b"},
        ],
    )
    b_then_a = mod.LiteLLMAgentComponent(
        asset_name="agent_out", prompt="hi",
        mcp_servers=[
            {"name": "b", "type": "http", "url": "http://b"},
            {"name": "a", "type": "http", "url": "http://a"},
        ],
    )
    assert _code_version(mod, a_then_b) == _code_version(mod, b_then_a)


def test_code_version_does_not_depend_on_anything_only_known_at_run_time():
    """The live tool set an MCP server exposes is only discovered inside `_run_agent` (at
    materialization time, via session.list_tools(), after each server's initialize handshake) --
    `build_defs` never sees it. Proven directly: `_agent_code_version`'s own signature has no
    parameter a live tool list (or any other run-time-only value) could flow through -- only
    prompt/model/mcp_servers, every one of which is known at component-resolve time. A function
    that cannot receive a value cannot be influenced by it."""
    import inspect

    mod = load_component_module()
    params = list(inspect.signature(mod._agent_code_version).parameters)
    assert params == ["prompt", "model", "mcp_servers"]


def test_code_version_is_the_same_for_config_identical_agents_regardless_of_bound_resource():
    """Two components with IDENTICAL static config (same server_resource_key) get the same
    code_version even though the resources actually bound to that key at run time -- and
    therefore each one's live tool surface -- can be completely different. This is the documented
    limitation surfacing concretely, not a bug: code_version tracks this component's own config,
    not what a resource (or that resource's MCP server) decides to expose."""
    mod = load_component_module()
    component_a = mod.LiteLLMAgentComponent(
        asset_name="agent_out", prompt="hi", mcp_servers=[{"server_resource_key": "shared_mcp"}],
    )
    component_b = mod.LiteLLMAgentComponent(
        asset_name="agent_out", prompt="hi", mcp_servers=[{"server_resource_key": "shared_mcp"}],
    )
    assert _code_version(mod, component_a) == _code_version(mod, component_b)

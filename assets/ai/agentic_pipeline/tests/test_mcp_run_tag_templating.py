"""`{tag.<key>}` in an MCP server's `env:` resolves against this run's tags -- the same
mechanism litellm_agent already has for its own mcp_servers[].env, now routed through
`_resolve_mcp_server_cfg` so any step that uses an MCP server (mcp_call, tool_use_loop,
plan.executor, route/conditional_route specialists -- all funnel through that one function)
gets it too. The Hooli-reported gap: a pipeline step couldn't act as a Slack front door
because only litellm_agent resolved `{tag.slack/channel}`/`{tag.slack/thread_ts}` -- a
pipeline's MCP server env left the placeholder untouched. Only the low-level MCP call is
faked (same convention as test_mcp_server_resource_key.py); `_resolve_mcp_server_cfg` and
`_substitute_run_tags` themselves are exercised for real."""
import logging
from types import SimpleNamespace

import pytest

from .conftest import new_state, tool_call


def _ctx_with_tags(tags=None, **resources):
    return SimpleNamespace(
        log=logging.getLogger("agentic_test"),
        resources=SimpleNamespace(**resources),
        run=SimpleNamespace(tags=tags or {}),
    )


@pytest.fixture
def mcp_call_capture(mod, monkeypatch):
    seen = []

    async def call(**kw):
        seen.append(kw["server_cfg"])
        return {"raw": "{}", "value": {}, "kind": "json", "is_error": False, "content_parts": []}

    monkeypatch.setattr(mod, "_call_mcp_tool_async", call)
    return seen


@pytest.fixture
def tool_use_loop_capture(mod, monkeypatch):
    seen = []

    async def discover(log, servers):
        seen.append(list(servers))
        return [{"server": s.get("name") or "server", "name": "echo", "description": "",
                 "input_schema": {"type": "object", "properties": {}}} for s in servers]

    async def call(**kw):
        return {"raw": "ok", "kind": "text"}

    monkeypatch.setattr(mod, "_discover_mcp_tools_async", discover)
    monkeypatch.setattr(mod, "_call_mcp_tool_async", call)
    return seen


def test_substitute_run_tags_unit(mod):
    tags = {"slack/channel": "C123", "slack/thread_ts": "1700.1"}
    assert mod._substitute_run_tags("{tag.slack/channel}", tags) == "C123"
    # nested dict (an MCP server's real env shape)
    out = mod._substitute_run_tags({"CHANNEL": "{tag.slack/channel}", "STATIC": "x"}, tags)
    assert out == {"CHANNEL": "C123", "STATIC": "x"}
    # a tag that isn't set leaves the placeholder untouched, not ""
    assert mod._substitute_run_tags("{tag.missing}", tags) == "{tag.missing}"
    # no tags at all -- untouched, no crash
    assert mod._substitute_run_tags("{tag.slack/channel}", {}) == "{tag.slack/channel}"


def test_mcp_call_env_resolves_run_tags(mod, mcp_call_capture):
    ctx = _ctx_with_tags(tags={"slack/channel": "C123", "slack/thread_ts": "1700.1", "slack/user": "U9"})
    server = {
        "name": "mini", "type": "stdio", "command": ["x"],
        "env": {"SLACK_CHANNEL": "{tag.slack/channel}", "SLACK_THREAD": "{tag.slack/thread_ts}", "STATIC": "y"},
    }
    step = {"id": "a", "op": "mcp_call", "server": server, "mcp_tool_name": "t", "tool_args": {}}
    mod._do_mcp_call(step, new_state(), ctx)

    resolved_env = mcp_call_capture[0]["env"]
    assert resolved_env == {"SLACK_CHANNEL": "C123", "SLACK_THREAD": "1700.1", "STATIC": "y"}
    # the step's own static config was never mutated (shared across every run of this asset)
    assert server["env"]["SLACK_CHANNEL"] == "{tag.slack/channel}"


def test_tool_use_loop_env_resolves_run_tags(mod, fake_litellm, tool_use_loop_capture):
    fake_litellm.reply("", tool_calls=[tool_call("finalize", {"answer": "done"}, id="fin")])
    ctx = _ctx_with_tags(tags={"slack/user": "U9"})
    server = {"name": "mini", "type": "stdio", "command": ["x"], "env": {"REQUESTER": "{tag.slack/user}"}}
    step = {"id": "a", "op": "tool_use_loop", "model": "gpt-4o-mini", "mcp_servers": [server]}
    mod._do_tool_use_loop(step, new_state(), ctx)

    discovered_servers = tool_use_loop_capture[0]
    assert discovered_servers[0]["env"] == {"REQUESTER": "U9"}
    assert server["env"]["REQUESTER"] == "{tag.slack/user}"


def test_mcp_server_resource_key_env_resolves_run_tags(mod, mcp_call_capture):
    """server_resource_key path (a shared MCPServerResource) gets the same treatment --
    model_dump() is already a fresh dict per call, but the fix must still apply to it."""
    shared = SimpleNamespace(model_dump=lambda: {
        "name": "shared", "type": "stdio", "command": ["x"], "env": {"CHANNEL": "{tag.slack/channel}"},
    })
    ctx = _ctx_with_tags(tags={"slack/channel": "C999"}, shared_mcp=shared)
    step = {"id": "a", "op": "mcp_call", "server": {"server_resource_key": "shared_mcp"},
            "mcp_tool_name": "t", "tool_args": {}}
    mod._do_mcp_call(step, new_state(), ctx)

    assert mcp_call_capture[0]["env"] == {"CHANNEL": "C999"}


def test_mcp_call_env_untouched_when_no_run_tags(mod, mcp_call_capture):
    """A context with no `.run` attribute at all (older call sites / unit tests that build a
    bare ctx) doesn't crash -- the placeholder is just left as-is, same graceful fallback."""
    ctx = SimpleNamespace(log=logging.getLogger("agentic_test"), resources=SimpleNamespace())
    server = {"name": "mini", "type": "stdio", "command": ["x"], "env": {"CHANNEL": "{tag.slack/channel}"}}
    step = {"id": "a", "op": "mcp_call", "server": server, "mcp_tool_name": "t", "tool_args": {}}
    mod._do_mcp_call(step, new_state(), ctx)

    assert mcp_call_capture[0]["env"] == {"CHANNEL": "{tag.slack/channel}"}


def test_env_resolves_run_id_for_a_shared_server(mod, mcp_call_capture):
    """report_tools_server and knowledge_search_server hand on `{run_id}` as it is, for the agent to fill in:
    slack_reply/teams_reply look for a run's files in the folder of that run."""
    shared = SimpleNamespace(model_dump=lambda: {
        "name": "files", "type": "stdio", "command": ["x"], "env": {"REPORT_TOOLS_RUN_ID": "{run_id}", "N": 3},
    })
    ctx = _ctx_with_tags(files=shared)
    ctx.run_id = "run-1"
    step = {"id": "a", "op": "mcp_call", "server": {"server_resource_key": "files"}, "mcp_tool_name": "t", "tool_args": {}}
    mod._do_mcp_call(step, new_state(), ctx)
    assert mcp_call_capture[0]["env"] == {"REPORT_TOOLS_RUN_ID": "run-1", "N": 3}

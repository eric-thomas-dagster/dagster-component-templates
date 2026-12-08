"""`route`/`conditional_route` specialists can declare `mcp_servers:` -- same tool-calling shape
`tool_use_loop` already supports -- so a routed-to specialist can actually DO something (look
something up, file something) instead of only ever answering from its own prompt. Reuses
`_do_tool_use_loop` itself under the hood (see `_run_specialist_completion`), so this suite only
needs to confirm the WIRING, not re-prove tool_use_loop's own behavior (that's
test_required_tool_calls.py/test_allowed_tools_namespacing.py's job). Only the low-level MCP
discover/call is faked, matching those suites' convention."""
import json
import logging
from types import SimpleNamespace

import pytest

from .conftest import new_state, tool_call

SERVER = [{"name": "svc", "type": "stdio", "command": ["x"]}]


@pytest.fixture
def tool_use_loop_capture(mod, monkeypatch):
    calls = []

    async def discover(log, servers):
        return [{"server": "svc", "name": "lookup", "description": "", "input_schema": {"type": "object", "properties": {}}}]

    async def call(**kw):
        calls.append(kw["tool_name"])
        return {"raw": "42", "value": "42", "kind": "text", "is_error": False, "content_parts": []}

    monkeypatch.setattr(mod, "_discover_mcp_tools_async", discover)
    monkeypatch.setattr(mod, "_call_mcp_tool_async", call)
    return calls


def _ctx():
    return SimpleNamespace(log=logging.getLogger("agentic_test"))


SPECIALISTS = [
    {"name": "lookup_specialist", "model": "m", "description": "looks things up", "mcp_servers": SERVER},
    {"name": "plain_specialist", "model": "m", "description": "answers from its own prompt"},
]


def test_route_specialist_with_mcp_servers_runs_a_real_tool_use_loop(mod, fake_litellm, tool_use_loop_capture):
    # 1) router picks lookup_specialist
    fake_litellm.reply("", tool_calls=[tool_call("lookup_specialist", {"reasoning": "needs a lookup"})])
    # 2) the specialist's own tool-use loop: calls the tool, then finalizes
    fake_litellm.reply("", tool_calls=[tool_call("svc__lookup", {}, id="t1")])
    fake_litellm.reply("", tool_calls=[tool_call("finalize", {"answer": "the answer is 42"}, id="f1")])

    state = new_state(text="what is the answer?")
    mod._run_step({"id": "r", "op": "route", "router": {"model": "m"}, "specialists": SPECIALISTS}, state, _ctx())
    out = state["r"]

    assert out["selected_specialist"] == "lookup_specialist"
    assert out["text"] == "the answer is 42"
    assert tool_use_loop_capture == ["lookup"]              # the specialist actually called the real MCP tool
    assert out["n_llm_calls"] == 3                          # 1 router + 2 specialist turns (tool call + finalize)
    assert out["tool_call_trace"] and out["n_tool_calls"] == 1


def test_route_specialist_without_mcp_servers_is_unaffected(mod, fake_litellm, tool_use_loop_capture):
    # Plain specialist pick -- no tool machinery touched at all, same as before this change.
    fake_litellm.reply("", tool_calls=[tool_call("plain_specialist", {"reasoning": "no lookup needed"})])
    fake_litellm.reply("a plain answer")

    state = new_state(text="hello")
    mod._run_step({"id": "r", "op": "route", "router": {"model": "m"}, "specialists": SPECIALISTS}, state, _ctx())
    out = state["r"]

    assert out["selected_specialist"] == "plain_specialist"
    assert out["text"] == "a plain answer"
    assert out["n_llm_calls"] == 2                           # 1 router + 1 plain completion
    assert "tool_call_trace" not in out
    assert tool_use_loop_capture == []                       # MCP was never touched


def test_conditional_route_specialist_with_mcp_servers_runs_a_real_tool_use_loop(mod, fake_litellm, tool_use_loop_capture):
    fake_litellm.reply("", tool_calls=[tool_call("svc__lookup", {}, id="t1")])
    fake_litellm.reply("", tool_calls=[tool_call("finalize", {"answer": "looked it up"}, id="f1")])

    state = new_state(text="order #123")
    mod._run_step({
        "id": "r", "op": "conditional_route",
        "conditions": [{"when": {"contains": "order"}, "then": "lookup_specialist"}],
        "default": "plain_specialist", "specialists": SPECIALISTS,
    }, state, _ctx())
    out = state["r"]

    assert out["selected_specialist"] == "lookup_specialist"
    assert out["text"] == "looked it up"
    assert tool_use_loop_capture == ["lookup"]
    assert out["n_llm_calls"] == 2                           # no router call for conditional_route -- 2 specialist turns
    assert out["tool_call_trace"] and out["n_tool_calls"] == 1


def test_route_per_item_mixes_tool_using_and_plain_specialists(mod, fake_litellm, tool_use_loop_capture):
    # item 1 routes to the tool-using specialist, item 2 to the plain one.
    fake_litellm.reply("", tool_calls=[tool_call("lookup_specialist", {"reasoning": "r1"})])
    fake_litellm.reply("", tool_calls=[tool_call("svc__lookup", {}, id="t1")])
    fake_litellm.reply("", tool_calls=[tool_call("finalize", {"answer": "looked up"}, id="f1")])
    fake_litellm.reply("", tool_calls=[tool_call("plain_specialist", {"reasoning": "r2"})])
    fake_litellm.reply("plain answer")

    state = new_state(text=json.dumps(["item one", "item two"]))
    mod._run_step({
        "id": "r", "op": "route", "router": {"model": "m"}, "specialists": SPECIALISTS, "per_item": True,
    }, state, _ctx())
    out = state["r"]

    assert [it["selected_specialist"] for it in out["items"]] == ["lookup_specialist", "plain_specialist"]
    assert [it["text"] for it in out["items"]] == ["looked up", "plain answer"]
    assert tool_use_loop_capture == ["lookup"]
    assert out["n_llm_calls"] == 5                           # item 1: router+2 specialist turns; item 2: router+1

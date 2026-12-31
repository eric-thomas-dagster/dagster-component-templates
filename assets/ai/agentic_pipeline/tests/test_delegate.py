"""`delegate`: the picked agent's card says how to reach it. Only the picking model and the low-level MCP call are faked."""
import json
import logging
from types import SimpleNamespace

import dagster as dg
import pytest

from .conftest import new_state

SERVER = {"name": "ask_agents", "type": "stdio", "command": ["x"], "env": {"ASKED": "{tag.dagster-community/asked-agents}"}}


def _card(**invocation):
    return {"agent_id": "shop_rules", "name": "Shop rules", "description": "Returns and delivery.", "skills": [{"id": "answer", "name": "Answer", "description": "Returns."}],
            "invocation": {"mcp_server": {"server_resource_key": "ask_agents"}, "tool_name": "ask_agent", "tool_args_template": {"agent": "shop_rules", "question": "{prompt}"}, **invocation}}


@pytest.fixture
def ask(mod, monkeypatch):
    seen = []

    def run(card, raw, is_error=False):
        async def call(**kw):
            seen.append(kw)
            try:
                return {"raw": raw, "value": json.loads(raw), "kind": "json", "is_error": is_error}
            except ValueError:
                return {"raw": raw, "value": raw, "kind": "text", "is_error": is_error}

        monkeypatch.setattr(mod, "_call_mcp_tool_async", call)
        monkeypatch.setattr(mod, "_completion", lambda **kw: {"tool_calls": [{"name": "shop_rules", "arguments": '{"reasoning": "It knows."}'}]})
        ctx = SimpleNamespace(log=logging.getLogger("agentic_test"), run=SimpleNamespace(tags={"dagster-community/asked-agents": "Front desk"}), run_id="r1",
                              resources=SimpleNamespace(ask_agents=SimpleNamespace(model_dump=lambda: dict(SERVER))))
        state = {**new_state(), "__sibling_agent_cards__": [card]}
        return mod._do_delegate({"id": "d", "op": "delegate", "source": None, "task": "Can I return it?", "picker": {"model": "m"}}, state, ctx)

    run.seen = seen
    return run


def test_a_card_can_name_a_registered_server_and_where_the_answer_is(ask):
    out = ask(_card(response_text_path="$.answer"), '{"answer": "Within 30 days.", "run_id": "r2"}')
    assert out["text"] == "Within 30 days." and out["picked_agent_id"] == "shop_rules"
    assert ask.seen[0]["server_cfg"]["command"] == ["x"] and ask.seen[0]["server_cfg"]["env"] == {"ASKED": "Front desk"}
    assert ask.seen[0]["tool_args"] == {"agent": "shop_rules", "question": "Can I return it?"}


def test_without_a_path_the_whole_result_is_the_answer(ask):
    assert json.loads(ask(_card(), '{"answer": "Yes"}')["text"]) == {"answer": "Yes"}
    assert ask(_card(), "Plain words")["text"] == "Plain words"


def test_an_agent_that_failed_is_not_an_answer(ask):
    with pytest.raises(RuntimeError, match="the shop is closed"):
        ask(_card(), "the shop is closed", is_error=True)
    with pytest.raises(RuntimeError, match=r"without \$\.answer"):
        ask(_card(response_text_path="$.answer"), '{"other": 1}')


def test_the_servers_that_cards_name_are_required(mod, monkeypatch):
    monkeypatch.setattr(mod, "_discover_sibling_agent_cards", lambda context: [_card()])
    made = mod.AgenticPipelineComponent(asset_name_prefix="desk", source={"kind": "literal", "text": "Hi"}, outputs={"assets": ["d"]},
                                        steps=[{"id": "d", "op": "delegate", "task": "Answer.", "picker": {"model": "m"}}])
    asset = next(a for a in made.build_defs(None).assets if isinstance(a, dg.AssetsDefinition))
    assert "ask_agents" in asset.required_resource_keys

"""llm/* step metadata (model, prompt_version, tokens, cost summed over every model call in the agent loop).

The REAL component is materialized with no MCP servers (so no `mcp` install is needed); only the model call
(litellm.acompletion) is faked.
"""
import sys
import types

import dagster as dg
import pytest

from .conftest import load_component_module


class _Msg:
    def __init__(self, content):
        self.content, self.tool_calls = content, None

    def model_dump(self, exclude_none=False):
        return {"role": "assistant", "content": self.content}


def _materialize(monkeypatch, usage=True, cost=0.002, cost_raises=False, **extra):
    calls = []

    async def acompletion(messages, **kw):
        calls.append(kw)
        resp = types.SimpleNamespace(choices=[types.SimpleNamespace(message=_Msg("done"))])
        if usage:
            resp.usage = types.SimpleNamespace(prompt_tokens=50, completion_tokens=7, total_tokens=57)
        return resp

    def completion_cost(**kw):
        if cost_raises:
            raise ValueError("unmapped model")
        return cost

    fake = types.ModuleType("litellm")
    fake.acompletion = acompletion
    fake.completion_cost = completion_cost
    monkeypatch.setitem(sys.modules, "litellm", fake)
    mod = load_component_module()
    comp = mod.LiteLLMAgentComponent(asset_name="agent_out", prompt="hi", model="gpt-4o-mini", mcp_servers=[], **extra)
    res = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    md = res.get_asset_materialization_events()[0].materialization.metadata
    return res.output_for_node("agent_out"), calls, {k: v.value for k, v in md.items() if k.startswith("llm/")}


def test_llm_metadata_on_the_agent_asset(monkeypatch):
    out, calls, md = _materialize(monkeypatch, prompt_version="agent-v4")
    assert out["final_answer"] == "done" and len(calls) == 1
    assert md == {
        "llm/model": "gpt-4o-mini", "llm/prompt_version": "agent-v4",
        "llm/input_tokens": 50, "llm/output_tokens": 7, "llm/cost_usd": pytest.approx(0.002),
        "llm/calls_made": 1,
    }
    assert out["llm_usage"]["llm/calls_made"] == 1


def test_missing_usage_and_cost_are_omitted_never_fatal(monkeypatch):
    _, _, md = _materialize(monkeypatch, usage=False, cost_raises=True)
    assert md == {"llm/model": "gpt-4o-mini", "llm/calls_made": 1}


def test_a_stubbed_run_agent_without_usage_still_reports_model_and_prompt_version(monkeypatch):
    mod = load_component_module()

    async def fake_run_agent(**kwargs):
        return {
            "final_answer": "done", "iterations": 1, "tool_calls_made": 0, "tool_call_details": [],
            "transcript": [], "stopped_reason": "final_answer", "model": "m", "mcp_servers": [],
            "combined_server_instructions": None,
        }

    monkeypatch.setattr(mod, "_run_agent", fake_run_agent)
    comp = mod.LiteLLMAgentComponent(asset_name="agent_out", prompt="hi", model="gpt-4o", prompt_version="p1")
    res = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    md = res.get_asset_materialization_events()[0].materialization.metadata
    assert md["llm/model"].value == "gpt-4o" and md["llm/prompt_version"].value == "p1"
    assert "llm/cost_usd" not in md


def test_tally_sums_over_several_calls():
    mod = load_component_module()
    t = mod.LlmUsageTally("m", None)
    r = types.SimpleNamespace(usage={"prompt_tokens": 3, "completion_tokens": 2}, _hidden_params={"response_cost": 0.5})
    t.add_response(r)
    t.add_response(r)
    assert t.as_dict() == {"llm/model": "m", "llm/input_tokens": 6, "llm/output_tokens": 4, "llm/cost_usd": 1.0, "llm/calls_made": 2}

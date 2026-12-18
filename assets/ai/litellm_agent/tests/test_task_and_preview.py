"""The run's metadata records the task it was given, and tool_result_preview_chars reaches the agent loop --
both are what a grounding check reads back from an agent's runs."""
import dagster as dg

from .conftest import load_component_module


def _run(monkeypatch, **extra):
    mod = load_component_module()
    seen = {}

    async def fake_run_agent(**kwargs):
        seen.update(kwargs)
        return {
            "final_answer": "ok", "iterations": 1, "tool_calls_made": 0, "tool_call_details": [],
            "transcript": [], "stopped_reason": "final_answer", "model": "m", "mcp_servers": [],
            "combined_server_instructions": None,
        }

    monkeypatch.setattr(mod, "_run_agent", fake_run_agent)
    comp = mod.LiteLLMAgentComponent(asset_name="agent_out", prompt="What is the refund window?", model="gpt-4o", **extra)
    res = dg.materialize(comp.build_defs(None).assets, resources={"io_manager": dg.InMemoryIOManager()})
    assert res.success
    return seen, res.get_asset_materialization_events()[0].materialization.metadata


def test_the_task_is_recorded_in_the_runs_metadata(monkeypatch):
    _, md = _run(monkeypatch)
    assert md["task"].value == "What is the refund window?"


def test_tool_result_preview_chars_defaults_to_500_and_can_be_raised(monkeypatch):
    seen, _ = _run(monkeypatch)
    assert seen["tool_result_preview_chars"] == 500
    seen, _ = _run(monkeypatch, tool_result_preview_chars=4000)
    assert seen["tool_result_preview_chars"] == 4000

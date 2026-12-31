"""ask_agent: one agent of a project asks another, and gets its answer. Real runs, as in test_tools.py."""
import asyncio
import json

import pytest

from .conftest import IN_PROCESS_RUN_CONFIG

AGENTS = [{"name": "Helper", "asset_key": "helper", "description": "Answers anything."}, {"name": "Broken", "asset_key": "broken_helper"}]


@pytest.fixture()
def tools(mod, instance, defs_module_spec, monkeypatch):
    monkeypatch.setattr(mod.DagsterWorkflowTools, "_ask_run_config", IN_PROCESS_RUN_CONFIG)
    return lambda **more: mod.DagsterWorkflowTools(instance, definitions_module=defs_module_spec, **{"agents": AGENTS, **more})


def test_the_answer_comes_back(mod, instance, tools):
    got = tools().call("ask_agent", {"agent": "Helper", "question": "Can I return it?"})
    assert got["answer"] == "You asked: Can I return it?" and got["agent"] == "Helper"
    tags = instance.get_run_by_id(got["run_id"]).tags
    assert tags["agentic/input"] == "Can I return it?" and tags[mod.ASKED_TAG] == "Helper" and tags["dagster-community/workflow-tool"] == "true"


def test_a_long_answer_comes_back_whole(tools):
    got = tools().call("ask_agent", {"agent": "Helper", "question": "a long one"})
    assert len(got["answer"]) > 4000 and got["answer"].endswith("And so on.")


def test_someone_elses_stored_answer_is_never_used(mod, tools):
    t = tools()
    t.call("ask_agent", {"agent": "Helper", "question": "a long one"})
    shown = "Something else. " * 125
    assert t._whole_answer(mod.dg.AssetKey(["helper"]), shown) == shown


def test_a_failed_agent_says_why(tools):
    got = tools().call("ask_agent", {"agent": "Broken", "question": "Hello?"})
    assert "could not answer" in got["error"] and "the shop is closed" in got["error"]


def test_an_agent_with_several_ways_through(tools):
    ways = [{"name": "Desk", "asset_key": ["helper", "a"]}, {"name": "Quiet", "asset_key": "a"}]
    assert tools(agents=ways).call("ask_agent", {"agent": "Desk", "question": "Hi"})["answer"] == "You asked: Hi"
    assert "without an answer" in tools(agents=ways).call("ask_agent", {"agent": "Quiet", "question": "Hi"})["error"]


def test_a_step_that_was_skipped_is_no_answer(mod):
    assert mod._answer_in({"no__text": '{"_skipped": true, "step_id": "no", "reason": "x"}'}) == "" and mod._answer_in({"yes__text": mod.dg.MetadataValue.md("Yes")}) == "Yes"


def test_only_listed_agents_with_a_question(tools):
    assert "no agent" in tools().call("ask_agent", {"agent": "a", "question": "Hi"})["error"]
    assert "requires a question" in tools().call("ask_agent", {"agent": "Helper", "question": " "})["error"]


def test_agents_never_ask_in_circles(mod, instance, tools):
    assert "in circles" in tools(asked=["Helper", "Broken"]).call("ask_agent", {"agent": "Helper", "question": "Hi"})["error"]
    assert "which is the most" in tools(asked=list("abcde")).call("ask_agent", {"agent": "Helper", "question": "Hi"})["error"]
    got = tools(asked=["Broken"]).call("ask_agent", {"agent": "Helper", "question": "Hi"})
    assert instance.get_run_by_id(got["run_id"]).tags[mod.ASKED_TAG] == "Broken,Helper"


def test_the_tool_exists_only_with_agents(mod, tools):
    assert "ask_agent" not in tools(agents=None).tool_names() and "ask_agent" in tools().tool_names()
    assert tools(allow=["ask_agent"]).tool_names() == ["ask_agent"]
    nobody = tools(agents=[], allow=["ask_agent"])
    assert nobody.tool_names() == ["ask_agent"] and "none yet" in nobody.call("ask_agent", {"agent": "x", "question": "Hi"})["error"]
    for bad in ([{"name": "x"}], [AGENTS[0], AGENTS[0]], [{"name": "a,b", "asset_key": "a"}]):
        with pytest.raises(ValueError, match="agents"):
            tools(agents=bad)


def test_a_model_sees_who_it_can_ask(mod, tools):
    pytest.importorskip("mcp")
    listed = asyncio.run(mod.build_mcp_server(tools(allow=["ask_agent"])).list_tools())
    assert [t.name for t in listed] == ["ask_agent"]
    assert "- Helper: Answers anything." in listed[0].description and "- Broken" in listed[0].description


def test_the_named_server_carries_the_agents(mod, defs_module_spec, monkeypatch):
    monkeypatch.setenv("DAGSTER_HOME", "/somewhere")
    made = mod.DagsterWorkflowToolsComponent(definitions_module=defs_module_spec, allow=["ask_agent"], agents=AGENTS, mcp_server_resource_key="ask_agents", inspection_asset_name="asks")
    defs = made.build_defs(None)
    server = defs.resources["ask_agents"].model_dump()
    assert json.loads(server["env"]["DAGSTER_WORKFLOW_TOOLS_AGENTS"]) == AGENTS and server["timeout_seconds"] == 900
    assert server["env"]["DAGSTER_WORKFLOW_TOOLS_ASKED"] == "{tag.dagster-community/asked-agents}"
    assert list(defs.resolve_all_asset_specs())[0].metadata["tool_names"].value == ["ask_agent"]
    plain = mod.DagsterWorkflowToolsComponent(definitions_module=defs_module_spec, mcp_server_resource_key="k").build_defs(None).resources["k"].model_dump()
    assert plain["timeout_seconds"] == 300 and "DAGSTER_WORKFLOW_TOOLS_AGENTS" not in plain["env"]

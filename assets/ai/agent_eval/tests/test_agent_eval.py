"""Runs a real AgenticPipelineComponent through the eval; ONLY the paid network call (litellm.completion) is faked."""
import importlib.util
import json
import pathlib
import sys
import types
from types import SimpleNamespace

import dagster as dg
import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def pipeline():
    spec = importlib.util.spec_from_file_location("agentic_pipeline_for_eval", ROOT / "agentic_pipeline" / "component.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture()
def model(monkeypatch):
    """What the model says, by whether it judges. `asked`: every call."""
    fake = types.ModuleType("litellm")
    fake.asked, fake.answers, fake.verdicts, fake.drop_params = [], [], [], False

    def completion(**kwargs):
        fake.asked.append(kwargs)
        judges = "You check the answer" in kwargs["messages"][0]["content"]
        said = (fake.verdicts if judges else fake.answers).pop(0)
        if isinstance(said, Exception):
            raise said
        message = SimpleNamespace(content=said, tool_calls=None, reasoning_content=None)
        return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason="stop")], model=kwargs["model"],
                               usage=SimpleNamespace(prompt_tokens=5, completion_tokens=5, total_tokens=10))

    fake.completion = completion
    fake.completion_cost = lambda *a, **k: 0.001
    monkeypatch.setitem(sys.modules, "litellm", fake)
    return fake


STEP = {"id": "reply", "op": "llm_call", "model": "openai/some-model", "system_prompt": "Answer kindly."}


def agent(pipeline, steps=None, **more):
    return pipeline.AgenticPipelineComponent(**{"asset_name_prefix": "inbox", "steps": steps or [STEP], "source": {"kind": "literal", "text": "Own text"}, "outputs": {"assets": ["reply"]}, **more})


def asset_of(mod, one, golden_set, **more):
    here = SimpleNamespace(load_component=lambda path: one)
    return mod.AgentEvalComponent(asset_name="inbox_eval", agent="inbox", golden_set=golden_set, **more).build_defs(here).assets[0]


def run(asset, instance, only=None, **more):
    config = {"ops": {"inbox_eval": {"config": {"only": only}}}} if only else None
    done = dg.materialize([asset], instance=instance, run_config=config, raise_on_error=False, **more)
    assert done.success, [e.event_specific_data for e in done.all_events if e.is_failure]
    made = done.asset_materializations_for_node("inbox_eval")[0].metadata
    return made["eval_summary"].value, made["eval_results"].value, done.get_asset_check_evaluations()[0]


def verdict(*oks):
    return json.dumps({"checks": [{"n": n, "ok": ok, "why": f"because {n}"} for n, ok in enumerate(oks, 1)]})


def test_answers_are_judged_in_plain_words_and_quoted_words_are_looked_up(mod, pipeline, model):
    model.answers, model.verdicts = ["You have **30 days**."], [verdict(True, False)]
    asset = asset_of(mod, agent(pipeline), [{"id": "a", "input": "How long?", "expected": ["Is kind", {"contains": "30 days"}, "Asks for the receipt"]}])
    with dg.instance_for_test() as instance:
        summary, rows, check = run(asset, instance)
    assert [(c["expect"], c["ok"]) for c in rows[0]["checks"]] == [("Is kind", True), ({"contains": "30 days"}, True), ("Asks for the receipt", False)]
    assert rows[0]["ok"] is False and rows[0]["answer"] == "You have **30 days**." and summary["score"] == 0 and not check.passed
    judged = json.loads(model.asked[1]["messages"][-1]["content"])
    assert [t["text"] for t in judged["has_to_be_true"]] == ["Is kind", "Asks for the receipt"] and judged["asked"] == "How long?"
    assert "How long?" in model.asked[0]["messages"][-1]["content"]


def test_only_some_run_and_the_rest_keep_their_result(mod, pipeline, model):
    golden = [{"id": "a", "input": "A", "expected": [{"contains": "yes"}]}, {"id": "b", "input": "B", "expected": [{"contains": "yes"}]}]
    with dg.instance_for_test() as instance:
        model.answers = ["yes", "no"]
        summary, _, check = run(asset_of(mod, agent(pipeline), golden), instance)
        assert summary["good"] == 1 and not check.passed
        model.answers = ["yes"]
        summary, rows, check = run(asset_of(mod, agent(pipeline), golden), instance, only=["b"])
        assert (rows[1]["ok"], rows[1]["before"], rows[0]["ok"]) == (True, False, True) and check.passed and summary["score"] == 1
        # One that was changed has no result until it ran again.
        golden[0] = {**golden[0], "input": "Other"}
        model.answers = ["yes"]
        summary, rows, check = run(asset_of(mod, agent(pipeline), golden), instance, only=["b"])
        assert rows[0] == {"id": "a", "about": rows[0]["about"], "input": "Other", "expected": [{"contains": "yes"}], "ok": None, "ran": False} and not check.passed and summary["unchecked"] == 1


def test_a_run_that_fails_says_why_and_a_judge_that_does_leaves_it_open(mod, pipeline, model):
    with dg.instance_for_test() as instance:
        model.answers = [ValueError("no such model")] * 5
        _, rows, _ = run(asset_of(mod, agent(pipeline), [{"input": "A"}]), instance)
        assert rows[0]["ok"] is False and "no such model" in rows[0]["error"]
        model.answers, model.verdicts = ["Hello"], ["no idea", "still none"]
        summary, rows, check = run(asset_of(mod, agent(pipeline), [{"input": "A", "expected": ["Is kind"]}]), instance)
        assert rows[0]["ok"] is None and "couldn't be checked" in rows[0]["checks"][0]["why"] and summary["unchecked"] == 1 and not check.passed


def test_the_judge_can_be_another_model_and_the_version_follows_the_agent(mod, pipeline, model):
    model.answers, model.verdicts = ["Hello"], [verdict(True)]
    asset = asset_of(mod, agent(pipeline), [{"input": "A", "expected": ["Is kind"]}], judge={"model": "openai/judge"})
    with dg.instance_for_test() as instance:
        summary, _, _ = run(asset, instance)
    assert [c["model"] for c in model.asked] == ["openai/some-model", "openai/judge"]
    says = asset.metadata_by_key[asset.key]
    assert summary["agent_version"] == says["agent_version"] and says["golden_set"].value[0]["input"] == "A"
    other = asset_of(mod, agent(pipeline, [{**STEP, "system_prompt": "Be brief."}]), [{"input": "A"}])
    later = asset_of(mod, agent(pipeline, outputs={"assets": ["reply"], "text_sinks": []}), [{"input": "A"}])
    assert other.metadata_by_key[other.key]["agent_version"] != says["agent_version"] == later.metadata_by_key[later.key]["agent_version"]
    assert asset.asset_deps[asset.key] == {dg.AssetKey(["inbox_reply"])}


def test_nothing_is_saved_and_approvals_are_taken_as_given(mod, pipeline, model, tmp_path):
    sink, waits = tmp_path / "out.txt", tmp_path / "approvals"
    steps = [STEP, {"id": "ok", "op": "approve", "approval_dir": str(waits), "mode": "park", "source": "reply"}, {**STEP, "id": "send", "source": "ok"}]
    one = agent(pipeline, steps, outputs={"assets": ["reply", "ok", "send"], "text_sinks": [{"from": "send", "path": str(sink)}]})
    model.answers = ["first", "last"]
    with dg.instance_for_test() as instance:
        _, rows, _ = run(asset_of(mod, one, [{"input": "A", "expected": [{"contains": "last"}]}]), instance)
        assert rows[0]["ok"] is True and instance.get_latest_materialization_event(dg.AssetKey(["inbox_reply"])) is None
    assert not sink.exists() and not waits.exists()


def test_one_run_can_use_every_tool(mod, pipeline, model):
    steps = [STEP, {"id": "send", "op": "handoff", "entry_module": "json", "entry_callable": "nothing_like_it", "source": "reply"}]
    asset = asset_of(mod, agent(pipeline, steps), [{"id": "a", "input": "A"}])
    with dg.instance_for_test() as instance:
        model.answers = ["one", "two"]
        assert run(asset, instance)[1][0]["left_out"] == ["send"]
        done = dg.materialize([asset], instance=instance, run_config={"ops": {"inbox_eval": {"config": {"with_every_tool": True}}}})
        row = done.asset_materializations_for_node("inbox_eval")[0].metadata["eval_results"].value[0]
        assert row["left_out"] == [] and "nothing_like_it" in row["error"]


LOOKS = ["get[_-]*", "search[_-]*"]


def as_tested(mod, steps, looking=LOOKS):
    return mod._for_a_test(steps, looking, "/tmp/x", lambda m: m.get("name") or m["server_resource_key"])


def test_what_acts_somewhere_else_only_hands_on_what_it_got(mod):
    acts = [{"id": "a", "op": "invoke_component", "source": "x", "component_type": "Y"}, {"id": "b", "op": "claude_code", "repository": "me/it", "allowed_tools": ["Read"]},
            {"id": "c", "op": "mcp_call", "mcp_tool_name": "send_mail", "server": {}, "inputs": {"text": {"from": "a"}}}, {"id": "d", "op": "sub_pipeline", "steps": [{"id": "e", "op": "agent_call"}]}]
    now, gone = as_tested(mod, acts)
    assert gone == ["a", "b", "c", "e"] and [s["op"] for s in now] == ["approve"] * 3 + ["sub_pipeline"] and now[3]["steps"][0]["op"] == "approve"
    assert now[0]["source"] == "x" and "source" not in now[1] and now[2]["source"] == "a"
    look = {"id": "f", "op": "mcp_call", "mcp_tool_name": "get_order", "server": {}}
    assert as_tested(mod, [look])[1] == [] and as_tested(mod, [look])[0][0]["op"] == "mcp_call"
    assert as_tested(mod, acts, None) == (acts, [])


def test_a_model_only_gets_the_tools_that_look(mod):
    loop = {"id": "a", "op": "tool_use_loop", "mcp_servers": [{"name": "shop"}]}
    assert as_tested(mod, [loop])[0][0]["policy"]["tools"]["allow"] == LOOKS
    limited = {**loop, "policy": {"tools": {"allow": ["get_order", "delete_order", "*"], "max_calls_per_run": 3}}}
    assert as_tested(mod, [limited])[0][0]["policy"]["tools"] == {"allow": ["get_order"], "max_calls_per_run": 3}


def test_a_program_only_looks_and_loses_servers_whose_tools_are_not_named(mod):
    claude = {"id": "a", "op": "claude_code", "allowed_tools": ["Read", "Write", "Bash(git *)", "mcp__shop__get_order", "mcp__shop__send_mail", "mcp__mail"], "mcp_servers": [{"name": "shop"}, {"name": "mail"}]}
    (now,), gone = as_tested(mod, [claude])
    assert now["allowed_tools"] == ["Read", "mcp__shop__get_order"] and now["mcp_servers"] == [{"name": "shop"}] and gone == ["Write", "Bash(git *)", "mcp__shop__send_mail", "mcp__mail"]
    (now,), gone = as_tested(mod, [{"id": "a", "op": "codex", "file_access": "change", "mcp_servers": [{"server_resource_key": "shop"}]}])
    assert now == {"id": "a", "op": "codex", "mcp_servers": []} and gone == ["file_access", "shop"]
    (now,), gone = as_tested(mod, [{"id": "a", "op": "hermes", "allowed_tools": ["web", "terminal"]}])
    assert now["allowed_tools"] == ["web"] and gone == ["terminal"]
    (now,), gone = as_tested(mod, [{"id": "a", "op": "hermes", "server_url_env_var": "AT"}])  # its tools can't be limited from here
    assert now["op"] != "hermes" and gone == ["a"]
    (now,), _ = as_tested(mod, [{"id": "a", "op": "vibe", "allowed_tools": ["read_file", "edit", "shop_get_order", "shop_*"], "mcp_servers": [{"name": "shop"}]}])
    assert now["allowed_tools"] == ["read_file", "shop_get_order"]


OFFERS = {"docs": ["search_docs", "record_feedback"], "charts": ["make_chart"], "shop": ["get_order", "orders", "send_mail"]}


def asked_first(mod, step, looking=LOOKS, offers=OFFERS):
    (now,), gone = mod._for_a_test([{"id": "a", **step}], looking, "/tmp/x", lambda m: m["name"], lambda m: offers.get(m["name"]))
    return now, gone


@pytest.mark.parametrize("op, rule, own", [
    ("claude_code", "mcp__{}__{}", ["WebSearch", "WebFetch"]), ("opencode", "{}_{}", ["read", "glob", "grep"]), ("vibe", "{}__{}", ["read_file"]),
    ("hermes", "{}__{}", ["web"]), ("codex", "{}__{}", [])])
def test_a_program_keeps_the_tools_that_look_of_a_server_given_as_a_whole(mod, op, rule, own):
    servers = [{"name": "docs"}, {"name": "charts"}, {"name": "shop"}]
    now, gone = asked_first(mod, {"op": op, "allowed_tools": [], "mcp_servers": servers}, [*LOOKS, "orders"])
    assert now["allowed_tools"] == [rule.format(*t) for t in (("docs", "search_docs"), ("shop", "get_order"), ("shop", "orders"))]
    assert now["mcp_servers"] == [servers[0], servers[2]]
    assert gone == [rule.format("docs", "record_feedback"), "charts", rule.format("shop", "send_mail")]
    # Without a list it has some tools of its own. Those stay.
    now, _ = asked_first(mod, {"op": op, "mcp_servers": servers[:1]})
    assert now["allowed_tools"] == [*own, rule.format("docs", "search_docs")]


def test_a_program_gets_no_more_of_a_server_than_it_had(mod):
    shop = [{"name": "shop"}]
    for whole in ("mcp__shop", "mcp__shop__*"):
        assert asked_first(mod, {"op": "claude_code", "allowed_tools": [whole], "mcp_servers": shop}) == (
            {"id": "a", "op": "claude_code", "allowed_tools": ["mcp__shop__get_order"], "mcp_servers": shop}, ["mcp__shop__orders", "mcp__shop__send_mail"])
    now, gone = asked_first(mod, {"op": "claude_code", "allowed_tools": ["mcp__shop__send_mail"], "mcp_servers": shop})
    assert now["allowed_tools"] == now["mcp_servers"] == [] and gone == ["mcp__shop__send_mail"]
    # One server's name can start like another's.
    now, _ = asked_first(mod, {"op": "vibe", "allowed_tools": ["shop_docs_search_docs"], "mcp_servers": [*shop, {"name": "shop_docs"}]}, offers={"shop": ["get_order"], "shop_docs": ["search_docs", "get_all"]})
    assert now["allowed_tools"] == ["shop_docs_search_docs", "shop__get_order"]


def test_a_server_that_cannot_be_asked_only_gives_what_was_named(mod):
    step = {"op": "codex", "mcp_servers": [{"name": "elsewhere"}]}
    assert asked_first(mod, step, [*mod._LOOKS, "orders"])[0]["allowed_tools"] == ["elsewhere__orders"]
    assert asked_first(mod, step, mod._LOOKS) == ({"id": "a", "op": "codex", "mcp_servers": []}, ["elsewhere"])


SERVER = """
import sys
try:
    from mcp.server.mcpserver import MCPServer as Server
except ImportError:
    from mcp.server.fastmcp import FastMCP as Server
server = Server("docs")
@server.tool()
def search_docs(question: str) -> str:
    return "60 days"
@server.tool()
def delete_docs() -> str:
    return "gone"
server.run()
"""
CLAUDE = """
import json, sys
json.dump(sys.argv[2:], open(sys.argv[1], "w", encoding="utf-8")); sys.stdin.read()
print(json.dumps({"type": "result", "subtype": "success", "is_error": False, "result": "60 days", "total_cost_usd": 0, "usage": {}}))
"""


def test_a_chat_bot_is_tested_with_the_tools_that_look(mod, pipeline, tmp_path, monkeypatch):
    pytest.importorskip("mcp")
    (tmp_path / "server.py").write_text(SERVER, encoding="utf-8")
    (tmp_path / "claude.py").write_text(CLAUDE, encoding="utf-8")
    monkeypatch.setattr(pipeline, "_find_claude", lambda command: "claude")
    real = pipeline._claude_code_command
    monkeypatch.setattr(pipeline, "_claude_code_command", lambda *a: [sys.executable, str(tmp_path / "claude.py"), str(tmp_path / "argv.json"), *real(*a)[1:]])
    bot = agent(pipeline, [{"id": "reply", "op": "claude_code", "system_prompt": "Look it up.", "allowed_tools": [],
                            "mcp_servers": [{"name": "docs", "type": "stdio", "command": [sys.executable, str(tmp_path / "server.py")]}]}])
    with dg.instance_for_test() as instance:
        _, rows, check = run(asset_of(mod, bot, [{"input": "How long?", "expected": [{"contains": "60 days"}]}]), instance)
    argv = json.loads((tmp_path / "argv.json").read_text(encoding="utf-8"))
    assert argv[argv.index("--allowedTools") + 1] == "mcp__docs__search_docs" and "--mcp-config" in argv
    assert check.passed and rows[0]["left_out"] == ["mcp__docs__delete_docs"]


def test_the_judge_asks_the_way_the_agent_does(mod):
    assert mod._model_of([{"id": "r", "op": "route", "router": {"model": "m", "api_key_env_var": "K", "system_prompt": "s"}}]) == {"op": "llm_call", "model": "m", "api_key_env_var": "K"}
    assert mod._model_of([{"id": "r", "op": "claude_code", "claude_account_folder": "/x", "allowed_tools": ["Write"], "system_prompt": "s"}]) == {"op": "claude_code", "claude_account_folder": "/x", "allowed_tools": []}
    assert mod._model_of([{"id": "r", "op": "approve"}]) is None


def test_examples_need_something_and_ids_of_their_own(mod):
    with pytest.raises(ValueError, match="needs an `input`"):
        mod._examples([{"id": "a"}])
    with pytest.raises(ValueError, match="unique"):
        mod._examples([{"id": "a", "input": "A"}, {"id": "a", "input": "B"}])
    assert mod._examples([{"input": "A", "expected": "one"}])[0]["expected"] == ["one"]
    assert mod._examples([{"input": {"n": 1}, "expected": [{"contains": 30}, " "]}])[0] | {"id": ""} == {"id": "", "input": '{"n": 1}', "expected": [{"contains": "30"}]}

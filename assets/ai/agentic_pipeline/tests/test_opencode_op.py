"""`op: opencode` starts the installed OpenCode. A stand-in program plays its part here: it notes how it was started and prints
the events `opencode run --format json` prints (recorded from OpenCode 2.6.7)."""
import json
import os
import sys

import pytest

FAKE = '''
import json, os, sys, time
plan = json.load(open(sys.argv[1], encoding="utf-8"))
seen = {"argv": sys.argv[2:], "stdin": sys.stdin.buffer.read().decode("utf-8"), "cwd": os.getcwd(), "config": json.loads(os.environ["OPENCODE_CONFIG_CONTENT"]),
        "env": {k: os.environ.get(k) for k in ("OPENCODE_CONFIG", "OPENCODE_CONFIG_DIR", "OPENCODE_DISABLE_PROJECT_CONFIG", "OPENCODE_DISABLE_CLAUDE_CODE")}}
json.dump(seen, open(sys.argv[1] + ".seen", "w", encoding="utf-8"))
for name, text in plan.get("writes", {}).items():
    open(name, "w", encoding="utf-8").write(text)
for e in plan["events"]:
    sys.stdout.buffer.write(json.dumps(e, ensure_ascii=False).encode("utf-8") + b"\\n"); sys.stdout.flush()
time.sleep(plan.get("sleep", 0))
sys.stderr.write(plan.get("stderr", "")); sys.exit(plan.get("exit", 0))
'''


def begin(message):
    return {"type": "step_start", "part": {"messageID": message}}


def end(message, cost=0.25, reason="stop"):
    tokens = {"input": 10, "output": 4, "reasoning": 1, "cache": {"read": 90, "write": 0}}
    return {"type": "step_finish", "part": {"messageID": message, "reason": reason, "cost": cost, "tokens": tokens}}


def said(message, text):
    return {"type": "text", "part": {"messageID": message, "type": "text", "text": text}}


def used(message, tool, error=None):
    state = {"status": "error", "input": {}, "error": error} if error else {"status": "completed", "input": {"path": "a.txt"}, "output": "Café"}
    return {"type": "tool_use", "part": {"messageID": message, "tool": tool, "state": state}}


RUN = [begin("m1"), said("m1", "Let me look."), used("m1", "read"), end("m1", reason="tool-calls"), begin("m2"), said("m2", "The word is Café"), end("m2")]


@pytest.fixture
def opencode(mod, tmp_path, monkeypatch):
    fake, plan = tmp_path / "fake.py", tmp_path / "plan.json"
    fake.write_text(FAKE, encoding="utf-8")
    monkeypatch.setattr(mod, "_find_opencode", lambda command: "opencode")
    import subprocess
    real = subprocess.Popen

    def start(cmd, *args, **kwargs):
        return real([sys.executable, str(fake), str(plan), *cmd[1:]] if cmd[0] == "opencode" else cmd, *args, **kwargs)
    monkeypatch.setattr(subprocess, "Popen", start)

    def run(events=RUN, policy=None, resources=None, pipeline=None, program=None, **settings):
        import dagster as dg
        plan.write_text(json.dumps({"events": events, **(program or {})}), encoding="utf-8")
        component = mod.AgenticPipelineComponent.model_validate({
            "asset_name_prefix": "p", "source": {"kind": "literal", "text": "Today is 2026-12-28."}, "policy": policy, "outputs": {"assets": ["work"]},
            "steps": [{"id": "work", "op": "opencode", "model": "anthropic/claude-sonnet-5-5", "system_prompt": "Écris {this}.", **settings}], **(pipeline or {})})
        defs = component.build_defs(None)
        result = dg.materialize(list(defs.assets), resources={**(defs.resources or {}), **(resources or {})}, raise_on_error=False)
        failure = next((e.event_specific_data.error for e in result.all_events if e.is_step_failure), None)
        words = " ".join(str(x.message) for x in (failure, failure.cause if failure else None) if x)
        metadata = {k.split("__", 1)[-1]: v.value for e in result.all_events if e.is_step_materialization for k, v in e.materialization.metadata.items()}
        seen = tmp_path / "plan.json.seen"
        return result, words, metadata, json.loads(seen.read_text(encoding="utf-8")) if seen.exists() else None
    return run


def decide(rules, action, resource="*"):
    """What OpenCode decides: the last rule that fits."""
    import fnmatch
    return next(r["effect"] for r in reversed(rules) if fnmatch.fnmatchcase(action, r["action"]) and fnmatch.fnmatchcase(resource, r["resource"]))


def test_it_does_the_step(opencode, monkeypatch):
    monkeypatch.setenv("OPENCODE_CONFIG", "/somewhere/else.json")
    result, words, metadata, seen = opencode()
    assert result.success, words
    assert seen["stdin"] == "Écris {this}.\n\nToday is 2026-12-28."
    argv = seen["argv"]
    assert argv[0] == "run" and {"--standalone", "--archived"} <= set(argv) and "--auto" not in argv
    assert argv[argv.index("--model") + 1] == "anthropic/claude-sonnet-5-5" and argv[argv.index("--format") + 1] == "json"
    assert argv[argv.index("--agent") + 1] in seen["config"]["agents"]
    assert seen["env"]["OPENCODE_CONFIG"] is None and seen["env"]["OPENCODE_CONFIG_DIR"] and seen["env"]["OPENCODE_DISABLE_PROJECT_CONFIG"] == "1"
    assert "providers" not in seen["config"]  # OpenCode finds the sign-in by itself
    assert (metadata["cost_usd"], metadata["tokens_total"], metadata["n_llm_calls"]) == (0.5, 210, 2)
    [call] = metadata["tool_call_trace"]
    assert (call["tool_name"], call["tool_result_preview"]) == ("read", "Café")


def test_the_answer_is_the_last_message(mod, opencode, monkeypatch):
    kept = {}
    real = mod._OPS["opencode"]
    monkeypatch.setitem(mod._OPS, "opencode", lambda *a: kept.setdefault("r", real(*a)))
    assert opencode()[0].success
    assert kept["r"]["text"] == "The word is Café" and "files_changed" not in kept["r"]


def test_by_default_it_can_only_read(opencode):
    rules = opencode()[3]["config"]["agents"]["dagster_step"]["permissions"]
    assert rules[0] == {"action": "*", "resource": "*", "effect": "deny"} and all(r["effect"] != "ask" for r in rules)
    for tool in ("edit", "shell", "webfetch", "websearch", "subagent", "external_directory", "question", "execute", "anything_else"):
        assert decide(rules, tool) == "deny", tool
    assert decide(rules, "read", "a.txt") == "allow" and decide(rules, "grep") == "allow"
    assert decide(rules, "read", "app/.env") == "deny" and decide(rules, "read", ".env.example") == "allow"


def test_part_of_a_tool(opencode):
    seen = opencode(allowed_tools=["write", "bash(git *)", "read(.env)"], disallowed_tools=["shell(git push *)"], max_turns=3)[3]
    agent = seen["config"]["agents"]["dagster_step"]
    rules = agent["permissions"]
    assert agent["steps"] == 3
    assert decide(rules, "edit", "a.txt") == "allow" and decide(rules, "read", ".env") == "allow" and decide(rules, "read", "a.txt") == "deny"
    assert decide(rules, "shell", "git status") == "allow" and decide(rules, "shell", "git push origin") == "deny" and decide(rules, "shell", "rm x") == "deny"
    assert opencode(allowed_tools=[])[3]["config"]["agents"]["dagster_step"]["permissions"] == [{"action": "*", "resource": "*", "effect": "deny"}]


def test_what_it_changed(opencode, tmp_path):
    folder = tmp_path / "repo"
    (folder / ".git").mkdir(parents=True)
    (folder / "old.txt").write_text("a", encoding="utf-8")
    (folder / "same.txt").write_text("a", encoding="utf-8")
    result, words, metadata, seen = opencode(working_directory=str(folder), allowed_tools=["edit"], program={"writes": {"old.txt": "longer", "new.txt": "b", ".git/x": "c"}})
    assert result.success, words
    assert os.path.samefile(seen["cwd"], folder)
    assert metadata["files_changed"] == [{"file": "new.txt", "change": "added"}, {"file": "old.txt", "change": "changed"}] and int(metadata["n_files_changed"]) == 2


def test_settings_of_the_folder_and_the_person(opencode):
    env = opencode(use_project_settings=True, use_own_settings=True)[3]["env"]
    assert env["OPENCODE_CONFIG_DIR"] is None and env["OPENCODE_DISABLE_PROJECT_CONFIG"] is None and env["OPENCODE_DISABLE_CLAUDE_CODE"] is None


def test_a_key_and_an_address_of_ones_own(opencode, monkeypatch):
    monkeypatch.setenv("MY_KEY", "made-up")
    monkeypatch.setenv("MY_SERVER", "http://models.example.com/v1")
    seen = opencode(model="mine/qwen/qwen3#high", api_key_env_var="MY_KEY", api_base_env_var="MY_SERVER")[3]
    assert seen["config"]["providers"] == {"mine": {"settings": {"apiKey": "made-up", "baseURL": "http://models.example.com/v1"}, "models": {"qwen/qwen3": {}},
                                                    "package": "@opencode/ai/providers/openai-compatible"}}
    assert "made-up" not in " ".join(seen["argv"])
    result, words, *_ = opencode(api_key_env_var="NOT_THERE")
    assert not result.success and "NOT_THERE" in words


def test_the_connection_of_the_pipeline(opencode, monkeypatch):
    class Connection:
        api_key, base_url = "shared", None
    monkeypatch.setenv("MY_KEY", "made-up")
    shared = {"resources": {"models": Connection()}, "pipeline": {"llm_resource_key": "models"}}
    result, words, _, seen = opencode(**shared)
    assert result.success, words
    assert seen["config"]["providers"] == {"anthropic": {"settings": {"apiKey": "shared"}}}
    assert opencode(api_key_env_var="MY_KEY", **shared)[3]["config"]["providers"] == {"anthropic": {"settings": {"apiKey": "made-up"}}}


def test_the_projects_own_tool_servers(opencode, monkeypatch):
    monkeypatch.setenv("SHOP_KEY", "made-up")
    servers = [{"name": "my shop", "type": "http", "url": "https://example.com/mcp", "headers_env": {"X-Key": "SHOP_KEY"}},
               {"name": "files", "command": ["npx", "-y", "files"], "env": {"A": "1"}}]
    events = [begin("m1"), used("m1", "files_read"), said("m1", "ok"), end("m1")]
    result, words, _, seen = opencode(events, mcp_servers=servers, allowed_tools=["files_read"], required_tool_calls=["read"])
    assert result.success, words
    assert seen["config"]["mcp"]["servers"] == {
        "my_shop": {"type": "remote", "url": "https://example.com/mcp", "headers": {"X-Key": "made-up"}, "oauth": False, "codemode": False},
        "files": {"type": "local", "command": ["npx", "-y", "files"], "environment": {"A": "1"}, "codemode": False}}
    rules = seen["config"]["agents"]["dagster_step"]["permissions"]
    assert [decide(rules, t) for t in ("files_read", "files_delete", "my_shop_order")] == ["allow", "deny", "allow"]
    assert "streamable HTTP" in opencode(mcp_servers=[{"name": "old", "type": "sse", "url": "https://example.com/sse"}])[1]


def test_the_policy_takes_tools_away(opencode, tmp_path):
    result, words, _, seen = opencode(allowed_tools=["read", "shell"], policy={"tools": {"deny": ["shell"]}})
    assert result.success, words
    assert decide(seen["config"]["agents"]["dagster_step"]["permissions"], "shell", "ls") == "deny"
    result, words, *_ = opencode(working_directory=str(tmp_path), allowed_tools=["edit"], policy={"filesystem": {"read": [str(tmp_path)], "write": []}})
    assert not result.success and "filesystem" in words


def test_a_refused_tool_is_named(opencode):
    events = [begin("m1"), used("m1", "write", error='No tool named "write" is currently available.'), said("m1", "I could not."), end("m1")]
    result, words, metadata, _ = opencode(events)
    assert result.success, words
    assert metadata["tools_refused"] == ["write"]


def test_a_tool_server_it_did_not_use_is_named(opencode, capfd):
    """OpenCode goes on without a server that doesn't start, and doesn't say so."""
    result, words, *_ = opencode(mcp_servers=[{"name": "shop", "command": ["shop"]}])
    assert result.success, words
    assert "no tool of the tool server 'shop'" in capfd.readouterr().err


@pytest.mark.parametrize("events, settings, says", [
    (RUN, {"required_tool_calls": ["grep"]}, "finished without using grep"),
    ([begin("m1"), used("m1", "read", error="Permission denied: read"), said("m1", "no"), end("m1")], {"required_tool_calls": ["read"]}, "finished without using read"),
    ([{"type": "error", "error": {"type": "unknown", "message": "Model not found: x/y"}}], {"program": {"exit": 1}}, "Model not found: x/y"),
    ([begin("m1"), end("m1")], {}, "without an answer"),
    ([begin("m1"), said("m1", "Let me look."), end("m1"), begin("m2"), end("m2")], {}, "without an answer"),
    ([], {"program": {"exit": 1, "stderr": "unknown flag"}}, "unknown flag"),
    ([begin("m1"), said("m1", "x"), end("m1", cost=2), begin("m2")], {"program": {"sleep": 30}, "max_budget_usd": 1}, "it reached `max_budget_usd`"),
    ([begin("m1")], {"program": {"sleep": 30}, "timeout_seconds": 3}, "stopped after 3 seconds"),
    ([], {"working_directory": "/not/here"}, "doesn't exist"),
    ([], {"model": "claude"}, "needs its provider in front"),
])
def test_it_says_why_it_failed(opencode, events, settings, says):
    result, words, *_ = opencode(events, **settings)
    assert not result.success and says in words, words


@pytest.mark.parametrize("version, fine", [("opencode v2.6.7", True), ("1.19.6", False), ("hello", False)])
def test_only_version_2(mod, monkeypatch, version, fine):
    """Version 1 has other permission settings: it would ignore these and allow everything."""
    from types import SimpleNamespace
    monkeypatch.setattr("shutil.which", lambda name: "/bin/opencode")
    monkeypatch.setattr("subprocess.run", lambda *a, **k: SimpleNamespace(stdout=version))
    if fine:
        assert mod._find_opencode(None) == "/bin/opencode"
    else:
        with pytest.raises(RuntimeError, match="needs OpenCode 2 or later"):
            mod._find_opencode(None)


def test_without_opencode_it_says_how_to_get_it(mod, monkeypatch):
    monkeypatch.setattr("shutil.which", lambda name: None)
    with pytest.raises(RuntimeError, match="npm install -g @opencode/cli"):
        mod._find_opencode("/nowhere/opencode")


def test_it_loads_from_yaml(mod, monkeypatch):
    """Dagster reads the YAML through its own model of the component, which takes fewer kinds of fields than building it in Python.
    One field it can't take, in any step, stops every pipeline from loading."""
    from dagster.components.testing import create_defs_folder_sandbox

    monkeypatch.setitem(sys.modules, mod.AgenticPipelineComponent.__module__, mod)
    assert "OpenCodeStep" in mod.AgenticPipelineComponent.get_model_cls().model_json_schema()["$defs"]
    with create_defs_folder_sandbox() as sandbox:
        path = sandbox.scaffold_component(component_cls=mod.AgenticPipelineComponent, defs_yaml_contents={
            "type": f"{mod.AgenticPipelineComponent.__module__}.AgenticPipelineComponent",
            "attributes": {"asset_name_prefix": "p", "source": {"kind": "literal", "text": "go"}, "outputs": {"assets": ["work"]},
                           "steps": [{"id": "work", "op": "opencode", "model": "ollama/qwen3", "max_turns": 3}]}})
        with sandbox.load_component_and_build_defs(defs_path=path) as (component, defs):
            step = component.steps[0]
            assert (step["max_turns"] if isinstance(step, dict) else step.max_turns) == 3
            assert len(list(defs.assets)) == 1

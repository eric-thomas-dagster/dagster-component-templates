"""`op: codex` and `op: vibe` start the installed program. A stand-in plays its part here: it notes how it was started and prints
what the real one prints (recorded from Codex 0.180.0 and Vibe 3.2.9)."""
import json
import os
import subprocess
import sys

import pytest

FAKE = '''
import json, os, sys, time
plan = json.load(open(sys.argv[1], encoding="utf-8"))
argv = sys.argv[2:]
keep = ("CODEX_API_KEY", "MISTRAL_API_KEY", "VIBE_MCP_SERVERS", "VIBE_ENABLED_TOOLS", "SHOP_CODE", "STEP_WEB_TOKEN_0")
json.dump({"argv": argv, "stdin": sys.stdin.buffer.read().decode("utf-8"), "cwd": os.getcwd(), "env": {k: os.environ.get(k) for k in keep}},
          open(sys.argv[1] + ".seen", "w", encoding="utf-8"))
for name, text in plan.get("writes", {}).items():
    open(name, "w", encoding="utf-8").write(text)
for e in plan["events"]:
    sys.stdout.buffer.write(json.dumps(e, ensure_ascii=False).encode("utf-8") + b"\\n"); sys.stdout.flush()
if "export" in plan:
    json.dump(plan["export"], open(os.path.join(argv[argv.index("--output-dir") + 1], "export.json"), "w", encoding="utf-8"))
time.sleep(plan.get("sleep", 0))
sys.stderr.write(plan.get("stderr", "")); sys.exit(plan.get("exit", 0))
'''


def item(**fields):
    return {"type": "item.completed", "item": fields}


CODEX_END = {"type": "turn.completed", "usage": {"input_tokens": 100, "cached_input_tokens": 90, "output_tokens": 7, "reasoning_output_tokens": 0}}
SHOP_CALL = item(type="mcp_tool_call", server="shop", tool="orders", arguments={}, error=None, status="completed",
                 result={"content": [{"type": "text", "text": "42 orders"}], "structured_content": None})
CODEX = [{"type": "thread.started", "thread_id": "t"}, item(type="agent_message", text="I'll look.", phase="commentary"), item(type="tool_call", tool="exec"),
         item(type="command_execution", command="cat note.txt", aggregated_output="Café", exit_code=0, status="completed"), SHOP_CALL,
         item(type="agent_message", text="The word is Café", phase="final_answer"), CODEX_END]


def effect(name, error=None):
    state = {"status": "failed", "outputText": "", "error": {"message": error, "code": "tool_denied"}} if error else {"status": "completed", "outputText": "Café"}
    return {"type": "effect", "title": name, "detail": {"toolName": name, "input": {"filePath": "note.txt"}}, "state": state}


def message(role, text, outcome="committed"):
    return {"type": "message", "role": role, "content": [{"type": "text", "text": text}], "outcome": {"type": outcome}}


def export(outcome="finished", error=None):
    return {"outcome": outcome, "error": error, "usage": {"input_tokens": 200, "output_tokens": 14, "total_tokens": 214}, "cost_usd": 0.02}


VIBE = [message("user", "Go"), effect("file_system.read_file"), effect("run_typescript"), effect("mcp_shop.orders"), message("assistant", "The word is Café")]
SHOP = {"name": "shop", "command": ["python", "shop.py"], "env": {"SHOP_CODE": "s3cret"}}
WEB = {"name": "web", "type": "http", "url": "https://tools.example.com/mcp", "headers": {"Authorization": "Bearer s3cret"}}


@pytest.fixture
def start(mod, tmp_path, monkeypatch):
    fake, plan = tmp_path / "fake.py", tmp_path / "plan.json"
    fake.write_text(FAKE, encoding="utf-8")
    monkeypatch.setattr(mod, "_find_codex", lambda command: ["the-program"])
    monkeypatch.setattr(mod, "_find_vibe", lambda command: ["the-program"])
    real = subprocess.Popen
    monkeypatch.setattr(subprocess, "Popen", lambda cmd, *a, **k: real([sys.executable, str(fake), str(plan), *cmd[1:]] if cmd[0] == "the-program" else cmd, *a, **k))

    def run(op, program=None, policy=None, **settings):
        import dagster as dg
        plan.write_text(json.dumps({"events": CODEX, **(program or {})} if op == "codex" else {"events": VIBE, "export": export(), **(program or {})}), encoding="utf-8")
        component = mod.AgenticPipelineComponent.model_validate({
            "asset_name_prefix": "p", "source": {"kind": "literal", "text": "Today is 2026-12-28."}, "policy": policy, "outputs": {"assets": ["work"]},
            "steps": [{"id": "work", "op": op, "system_prompt": "Écris {this}.", **settings}]})
        defs = component.build_defs(None)
        result = dg.materialize(list(defs.assets), resources=defs.resources or {}, raise_on_error=False)
        failure = next((e.event_specific_data.error for e in result.all_events if e.is_step_failure), None)
        words = " ".join(str(x.message) for x in (failure, failure.cause if failure else None) if x)
        metadata = {k.split("__", 1)[-1]: v.value for e in result.all_events if e.is_step_materialization for k, v in e.materialization.metadata.items()}
        seen = tmp_path / "plan.json.seen"
        return result, words, metadata, json.loads(seen.read_text(encoding="utf-8")) if seen.exists() else None
    return run


def values(argv, flag):
    return [argv[i + 1] for i, a in enumerate(argv) if a == flag]


@pytest.mark.parametrize("op", ["codex", "vibe"])
def test_it_does_the_work_and_tells_what_it_used(start, op):
    result, words, metadata, seen = start(op, required_tool_calls=["orders"], mcp_servers=[SHOP])
    assert result.success, words
    assert seen["stdin"] == "Écris {this}.\n\nToday is 2026-12-28."
    assert str(metadata["n_tool_calls"]) == "2"
    assert "Café" in json.dumps({k: str(v) for k, v in metadata.items()}, ensure_ascii=False)
    assert not os.path.exists(seen["cwd"])  # an empty folder of its own, gone afterwards


def test_codex_may_only_read_unless_told_otherwise(start):
    _, words, _, seen = start("codex")
    argv = seen["argv"]
    assert values(argv, "--sandbox") == ["read-only"] and values(argv, "--web-search") == ["disabled"], words
    assert 'approval_policy="never"' in values(argv, "-c") and "--ignore-user-config" in argv and argv[-1] == "-"
    argv = start("codex", file_access="change", network_access=True, web_search=True, model="gpt-x", effort="high", use_own_settings=True)[3]["argv"]
    assert values(argv, "--sandbox") == ["workspace-write"] and values(argv, "--web-search") == ["live"] and values(argv, "--model") == ["gpt-x"]
    assert {"sandbox_workspace_write.network_access=true", 'model_reasoning_effort="high"'} <= set(values(argv, "-c")) and "--ignore-user-config" not in argv


@pytest.mark.skipif(os.name != "nt", reason="about Windows")
def test_codex_says_at_once_that_it_cannot_change_files_on_windows(start):
    result, words, _, seen = start("codex", file_access="change")
    assert not result.success and "doesn't work on Windows without setup" in words and seen is None


def test_codex_gets_secrets_by_variable_not_on_the_command_line(start, monkeypatch):
    monkeypatch.setenv("MY_KEY", "k3y")
    _, words, _, seen = start("codex", mcp_servers=[SHOP, WEB], api_key_env_var="MY_KEY")
    line = " ".join(seen["argv"])
    assert "s3cret" not in line and "k3y" not in line, words
    assert seen["env"]["CODEX_API_KEY"] == "k3y" and seen["env"]["SHOP_CODE"] == "s3cret" and seen["env"]["STEP_WEB_TOKEN_0"] == "Bearer s3cret"
    tomllib = pytest.importorskip("tomllib")  # Python 3.11 and later
    settings = tomllib.loads("\n".join(v for v in values(seen["argv"], "-c")))["mcp_servers"]
    assert settings["shop"]["env_vars"] == ["SHOP_CODE"] and settings["shop"]["required"] is True
    assert settings["web"] == {"required": True, "default_tools_approval_mode": "approve", "url": WEB["url"], "env_http_headers": {"Authorization": "STEP_WEB_TOKEN_0"}}


def test_codex_gets_only_the_tools_named_of_a_server(start):
    tomllib = pytest.importorskip("tomllib")  # Python 3.11 and later
    _, words, _, seen = start("codex", mcp_servers=[SHOP, WEB], allowed_tools=["shop__orders"])
    settings = tomllib.loads("\n".join(values(seen["argv"], "-c")))["mcp_servers"]
    assert settings["shop"]["enabled_tools"] == ["orders"] and "enabled_tools" not in settings["web"], words
    assert "enabled_tools" not in str(start("codex", mcp_servers=[SHOP], allowed_tools=["shop__*"])[3]["argv"])
    result, words, _, _ = start("codex", mcp_servers=[SHOP], allowed_tools=["shell"])
    assert not result.success and "file_access" in words


def test_codex_refuses_a_policy_it_cannot_keep(start):
    result, words, _, seen = start("codex", policy={"tools": {"deny": ["shell"]}})
    assert not result.success and "policy limits tools" in words and seen is None


def test_vibe_gets_only_the_tools_named(start, monkeypatch):
    monkeypatch.setenv("MY_KEY", "k3y")
    monkeypatch.setenv("VIBE_ENABLED_TOOLS", '["bash"]')
    _, words, _, seen = start("vibe", mcp_servers=[SHOP, WEB], disallowed_tools=["shop__wipe"], api_key_env_var="MY_KEY", max_turns=5, max_budget_usd=0.5)
    argv = seen["argv"]
    assert values(argv, "--enabled-tools") == ["read_file", "shop_*", "web_*"] and values(argv, "--disabled-tools") == ["shop_wipe"], words
    assert values(argv, "--max-turns") == ["5"] and values(argv, "--max-price") == ["0.5"] and "--trust" not in argv
    assert "s3cret" not in " ".join(argv) and seen["env"]["MISTRAL_API_KEY"] == "k3y" and seen["env"]["VIBE_ENABLED_TOOLS"] is None
    shop, web = json.loads(seen["env"]["VIBE_MCP_SERVERS"])
    assert shop["env"] == {"SHOP_CODE": "s3cret"} and web["auth"]["headers"] == {"Authorization": "Bearer s3cret"}


def test_vibe_with_nothing_allowed_does_not_get_everything(start):
    assert values(start("vibe", allowed_tools=[])[3]["argv"], "--enabled-tools") == ["nothing_at_all"]


def test_vibe_keeps_to_the_policy(start):
    argv = start("vibe", allowed_tools=["read_file", "bash"], policy={"tools": {"deny": ["bash"]}})[3]["argv"]
    assert values(argv, "--enabled-tools") == ["read_file"] and values(argv, "--disabled-tools") == ["bash"]


def test_vibe_names_what_was_refused(start):
    result, _, metadata, _ = start("vibe", {"events": [effect("process.start", "Tool execution denied by approval policy"), message("assistant", "I could not.")]})
    assert result.success and "process_start" in str(metadata["tools_refused"])


@pytest.mark.parametrize("op, program, says", [
    ("codex", {"events": [{"type": "turn.failed", "error": {"message": "Your access token has expired"}}], "exit": 1}, "access token has expired"),
    ("codex", {"events": [], "exit": 2, "stderr": "error: unexpected argument"}, "unexpected argument"),
    ("codex", {"events": [CODEX_END]}, "without an answer"),
    ("vibe", {"events": [], "export": export("price_limit"), "exit": 3}, "max_budget_usd"),
    ("vibe", {"events": [], "export": export("error", {"message": "Invalid API key"}), "exit": 2}, "Invalid API key"),
])
def test_it_fails_with_the_reason(start, op, program, says):
    result, words, _, _ = start(op, program)
    assert not result.success and says in words


@pytest.mark.parametrize("op", ["codex", "vibe"])
def test_a_tool_it_had_to_use_and_did_not(start, op):
    result, words, _, _ = start(op, required_tool_calls=["send_mail"])
    assert not result.success and "without using send_mail" in words


@pytest.mark.parametrize("op", ["codex", "vibe"])
def test_it_is_stopped_in_time(start, op):
    result, words, _, _ = start(op, {"sleep": 30}, timeout_seconds=2)
    assert not result.success and "stopped after 2 seconds" in words


@pytest.mark.parametrize("op, change", [("codex", {"file_access": "change", "use_own_settings": True}), ("vibe", {"allowed_tools": ["edit"]})])
def test_it_tells_which_files_changed(start, tmp_path, op, change):
    folder = tmp_path / "work"
    folder.mkdir()
    (folder / "old.txt").write_text("a", encoding="utf-8")
    _, words, metadata, _ = start(op, {"writes": {"new.txt": "b"}}, working_directory=str(folder), **change)
    assert str(metadata.get("n_files_changed")) == "1" and "new.txt" in str(metadata["files_changed"]), words

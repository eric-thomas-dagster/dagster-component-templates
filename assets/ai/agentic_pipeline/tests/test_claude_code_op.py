"""`op: claude_code` starts the installed Claude Code. A stand-in program plays its part here: it notes how it was started and
prints the events Claude Code prints."""
import json
import sys

import pytest

FAKE = '''
import json, os, sys, time
plan = json.load(open(sys.argv[1], encoding="utf-8"))
seen = {"argv": sys.argv[2:], "stdin": sys.stdin.buffer.read().decode("utf-8"), "cwd": os.getcwd(),
        "env": {k: os.environ.get(k) for k in ("ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN", "CLAUDECODE", "MCP_CONNECTION_NONBLOCKING")}, "account": os.environ.get("CLAUDE_CONFIG_DIR")}
again = os.path.exists(sys.argv[1] + ".seen")
json.dump(seen, open(sys.argv[1] + ".seen", "w", encoding="utf-8"))
for e in plan.get("first") if plan.get("first") and not again else plan["events"]:
    sys.stdout.buffer.write(json.dumps(e, ensure_ascii=False).encode("utf-8") + b"\\n"); sys.stdout.flush()
time.sleep(plan.get("sleep", 0))
sys.stderr.write(plan.get("stderr", "")); sys.exit(plan.get("exit", 0))
'''
CALENDAR = "mcp__claude_ai_Google_Calendar__list_events"
INIT = {"type": "system", "subtype": "init", "model": "claude-opus", "apiKeySource": "none", "mcp_servers": [{"name": "claude.ai Google Calendar", "status": "connected"}]}
CALL = {"type": "assistant", "message": {"id": "m1", "content": [{"type": "tool_use", "id": "t1", "name": CALENDAR, "input": {"days": 14}}]}}
GOT = {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "t1", "content": [{"type": "text", "text": "Café, 10:00"}]}]}}
DONE = {"type": "result", "subtype": "success", "is_error": False, "result": "The brief: Café", "total_cost_usd": 0.42,
        "usage": {"input_tokens": 10, "cache_read_input_tokens": 90, "output_tokens": 5}, "permission_denials": [{"tool_name": "Bash"}]}


@pytest.fixture
def claude(mod, tmp_path, monkeypatch):
    fake, plan = tmp_path / "fake.py", tmp_path / "plan.json"
    fake.write_text(FAKE, encoding="utf-8")
    monkeypatch.setattr(mod, "_find_claude", lambda command: "claude")
    real = mod._claude_code_command
    monkeypatch.setattr(mod, "_claude_code_command", lambda *a: [sys.executable, str(fake), str(plan), *real(*a)[1:]])

    def run(events, text="Today is 2026-12-28.", policy=None, **settings):
        import dagster as dg
        plan.write_text(json.dumps({"events": events, **settings.pop("_program", {})}), encoding="utf-8")
        component = mod.AgenticPipelineComponent.model_validate({
            "asset_name_prefix": "p", "source": {"kind": "literal", "text": text}, "policy": policy, "outputs": {"assets": ["brief"]},
            "steps": [{"id": "brief", "op": "claude_code", "system_prompt": "Écris a brief about {this}.", "allowed_tools": ["WebSearch", CALENDAR], **settings}]})
        defs = component.build_defs(None)
        result = dg.materialize(list(defs.assets), resources=defs.resources or {}, raise_on_error=False)
        failure = next((e.event_specific_data.error for e in result.all_events if e.is_step_failure), None)
        words = " ".join(str(x.message) for x in (failure, failure.cause if failure else None) if x)
        seen = tmp_path / "plan.json.seen"
        return result, words, _materializations(result), json.loads(seen.read_text(encoding="utf-8")) if seen.exists() else None
    return run


def _materializations(result):
    out = {}
    for e in result.all_events:
        if e.is_step_materialization:
            for k, v in e.materialization.metadata.items():
                out[k.split("__", 1)[-1]] = v.value
    return out


def test_it_does_the_step_with_the_persons_sign_in(claude, monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "made-up")
    monkeypatch.setenv("CLAUDECODE", "1")
    monkeypatch.delenv("CLAUDE_CODE_OAUTH_TOKEN", raising=False)
    result, words, _, seen = claude([INIT, CALL, GOT, DONE])
    assert result.success, words
    assert seen["stdin"] == "Écris a brief about {this}.\n\nToday is 2026-12-28."
    assert seen["env"] == {"ANTHROPIC_API_KEY": None, "CLAUDE_CODE_OAUTH_TOKEN": None, "CLAUDECODE": None, "MCP_CONNECTION_NONBLOCKING": "0"}
    argv = seen["argv"]
    assert argv[argv.index("--tools") + 1] == "WebSearch,ToolSearch"
    assert argv[argv.index("--allowedTools") + 1] == f"WebSearch,{CALENDAR}"
    assert argv[argv.index("--setting-sources") + 1] == "" and "--strict-mcp-config" not in argv
    md = _materializations(result)
    assert md["cost_usd"] == 0 and float(md["price_without_plan_usd"]) == 0.42 and md["tokens_total"] == 105
    [call] = md["tool_call_trace"]
    assert (call["tool_name"], call["tool_result_preview"]) == (CALENDAR, "Café, 10:00")


def test_a_key_pays_when_it_is_asked_to(claude, monkeypatch):
    monkeypatch.setenv("MY_KEY", "made-up")
    result, words, _, seen = claude([{**INIT, "apiKeySource": "ANTHROPIC_API_KEY"}, DONE], api_key_env_var="MY_KEY", allowed_tools=["WebSearch"])
    assert result.success, words
    assert seen["env"]["ANTHROPIC_API_KEY"] == "made-up" and "--strict-mcp-config" in seen["argv"]
    assert _materializations(result)["cost_usd"] == 0.42


def test_connectors_it_does_not_use_are_not_described_to_it(claude):
    assert "--strict-mcp-config" in claude([INIT, DONE], allowed_tools=["Read"], use_project_settings=True)[3]["argv"]


def test_a_token_signs_in_where_nobody_does(claude, monkeypatch):
    monkeypatch.setenv("MY_TOKEN", "made-up")
    result, words, _, seen = claude([INIT, DONE], claude_token_env_var="MY_TOKEN", allowed_tools=["WebSearch"])
    assert result.success, words
    assert seen["env"]["CLAUDE_CODE_OAUTH_TOKEN"] == "made-up" and seen["env"]["ANTHROPIC_API_KEY"] is None
    assert _materializations(result)["cost_usd"] == 0
    monkeypatch.delenv("MY_TOKEN")
    assert "claude setup-token" in claude([], claude_token_env_var="MY_TOKEN")[1]


def test_another_claude_account(claude, monkeypatch, tmp_path):
    monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)
    assert claude([INIT, DONE])[3]["account"] is None
    work = tmp_path / "work"
    assert "claude auth login" in claude([INIT, DONE], claude_account_folder=str(work))[1]
    work.mkdir()
    result, words, _, seen = claude([INIT, DONE], claude_account_folder=str(work))
    assert result.success, words
    assert seen["account"] == str(work)
    monkeypatch.setenv("MY_TOKEN", "made-up")
    assert "a sign-in of its own" in claude([INIT, DONE], claude_account_folder=str(work), claude_token_env_var="MY_TOKEN")[1]


def test_the_projects_own_tool_servers(claude, mod, monkeypatch):
    monkeypatch.setenv("SHOP_KEY", "made-up")
    servers = [{"name": "my shop", "type": "http", "url": "https://example.com/mcp", "headers_env": {"X-Key": "SHOP_KEY"}},
               {"name": "files", "command": ["npx", "-y", "files"], "env": {"A": "1"}}]
    kept = {}
    real = json.dump
    monkeypatch.setattr(mod.json, "dump", lambda value, f, **k: (kept.update(value), real(value, f, **k)))
    ready = {**INIT, "mcp_servers": [{"name": "my_shop", "status": "connected"}, {"name": "files", "status": "connected"}]}
    result, words, _, seen = claude([ready, DONE], mcp_servers=servers, allowed_tools=["mcp__files__read"])
    assert result.success, words
    argv = seen["argv"]
    assert argv[argv.index("--allowedTools") + 1] == "mcp__files__read,mcp__my_shop"
    # Only these: the person's connectors stay out, and the key is not on the command line.
    assert "--strict-mcp-config" in argv and "--mcp-config" in argv and "made-up" not in " ".join(argv)
    assert kept["mcpServers"] == {"my_shop": {"type": "http", "url": "https://example.com/mcp", "headers": {"X-Key": "made-up"}},
                                  "files": {"type": "stdio", "command": "npx", "args": ["-y", "files"], "env": {"A": "1"}}}
    down = {**INIT, "mcp_servers": [{"name": "my_shop", "status": "failed"}]}
    assert "no connection to the tool server(s) my_shop" in claude([down, DONE], mcp_servers=servers[:1], allowed_tools=[])[1]
    # With a connector as well, those of the account have to load too.
    both = {**INIT, "mcp_servers": INIT["mcp_servers"] + [{"name": "my_shop", "status": "connected"}]}
    assert "--strict-mcp-config" not in claude([both, DONE], mcp_servers=servers[:1])[3]["argv"]


def test_no_tools_means_none(claude):
    result, words, _, seen = claude([INIT, DONE], allowed_tools=[])
    assert result.success, words
    assert seen["argv"][seen["argv"].index("--tools") + 1] == "" and "--allowedTools" not in seen["argv"]


@pytest.mark.parametrize("events, settings, says", [
    ([{**INIT, "mcp_servers": [{"name": "claude.ai Google Calendar", "status": "needs-auth"}]}, DONE], {}, "not connected: Google Calendar"),
    ([INIT, DONE], {"required_tool_calls": ["list_events"]}, "finished without using list_events"),
    ([INIT, CALL, {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "t1", "is_error": True, "content": "no"}]}}, DONE],
     {"required_tool_calls": ["list_events"]}, "finished without using list_events"),
    ([INIT, {**DONE, "is_error": True, "result": "Not logged in · Please run /login"}], {}, "claude auth login"),
    ([INIT, {**DONE, "subtype": "error_max_turns", "result": ""}], {"max_turns": 3}, "it reached `max_turns`"),
    ([], {"_program": {"exit": 1, "stderr": "unknown option"}}, "unknown option"),
    ([INIT], {"_program": {"sleep": 30}, "timeout_seconds": 3}, "stopped after 3 seconds"),
    ([], {"working_directory": "/not/here"}, "doesn't exist"),
])
def test_it_says_why_it_failed(claude, events, settings, says):
    result, words, *_ = claude(events, **settings)
    assert not result.success and says in words, words


def test_a_connector_that_was_not_ready_gets_another_chance(claude, tmp_path):
    slow = [{**INIT, "mcp_servers": [{"name": "claude.ai Google Calendar", "status": "failed"}]}, DONE]
    result, words, *_ = claude([INIT, CALL, GOT, DONE], _program={"first": slow})
    assert result.success, words
    result, words, *_ = claude(slow)  # three times, and then it says so
    assert not result.success and "not connected: Google Calendar" in words, words


def test_the_policy_takes_tools_away(claude):
    result, words, _, seen = claude([INIT, DONE], policy={"tools": {"deny": ["WebSearch"]}})
    assert result.success, words
    argv = seen["argv"]
    assert argv[argv.index("--tools") + 1] == "ToolSearch" and "WebSearch" in argv[argv.index("--disallowedTools") + 1]


def test_without_claude_code_it_says_how_to_get_it(mod, monkeypatch):
    monkeypatch.setattr("shutil.which", lambda name: None)
    with pytest.raises(RuntimeError, match="auth login"):
        mod._find_claude("/nowhere/claude")


def test_a_change_to_an_earlier_answer_is_part_of_what_it_is_told(mod, claude, tmp_path):
    token = mod._CHANGE.set("What to change:\nshorter")
    try:
        result, _, _, seen = claude([INIT, DONE])
    finally:
        mod._CHANGE.reset(token)
    assert result.success and "shorter" in json.dumps(seen)

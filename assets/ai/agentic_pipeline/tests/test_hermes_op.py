"""`op: hermes` starts the installed Hermes Agent, or asks a Hermes server. Stand-ins play their part here and say what the real
ones say (recorded from Hermes Agent 1.1.2)."""
import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

FAKE = '''
import json, os, sys, time
plan = json.load(open(sys.argv[1], encoding="utf-8"))
argv = sys.argv[2:]
if argv[:2] == ["gateway", "stop"]:
    if "--yes" not in argv: sys.exit("1 live session(s) would be interrupted")  # as the real one does
    open(sys.argv[1] + ".stopped", "w", encoding="utf-8").write(os.environ.get("HERMES_HOME", "")); sys.exit()
home = os.environ.get("HERMES_HOME") or ""
config = os.path.join(home, "config.yaml")
json.dump({"argv": argv, "stdin": sys.stdin.buffer.read().decode("utf-8"), "cwd": os.path.realpath(os.getcwd()), "env": dict(os.environ),
           "config": json.load(open(config, encoding="utf-8")) if home and os.path.exists(config) else None}, open(sys.argv[1] + ".seen", "w", encoding="utf-8"))
for e in plan["events"]:
    sys.stdout.buffer.write(json.dumps(e, ensure_ascii=False).encode("utf-8") + b"\\n"); sys.stdout.flush()
time.sleep(plan.get("sleep", 0))
sys.stderr.write(plan.get("stderr", "")); sys.exit(plan.get("exit", 0))
'''


def used(name, output, call="c1", bad=False):
    return [{"type": "tool_use", "name": name, "tool_call_id": call, "input": {"path": "note.txt"}},
            {"type": "tool_result", "name": name, "tool_call_id": call, "output": output, "duration_ms": 3, "is_error": bad}]


def end(text="The word is Café", code=0, **more):
    return {"type": "result", "session_id": "s", "exit_code": code, "text": text, "tokens": {"input": 200, "output": 14, "total": 214}, **more}


START = {"type": "system", "subtype": "init", "model": "", "session_id": ""}
EVENTS = [START, *used("web_search", "Café"), *used("mcp__shop__orders", '{"result": "42 orders"}', "c2"), {"type": "text", "text": "The word"}, end()]
SHOP = {"name": "shop", "command": ["python", "shop.py"], "env": {"SHOP_CODE": "s3cret"}}
WEB = {"name": "web2", "type": "http", "url": "https://tools.example.com/mcp", "headers": {"Authorization": "Bearer s3cret"}}
OWN = {"api_key_env_var": "MY_KEY", "provider": "anthropic", "model": "claude-x"}


@pytest.fixture
def do(mod, tmp_path, monkeypatch):
    fake, plan = tmp_path / "fake.py", tmp_path / "plan.json"
    fake.write_text(FAKE, encoding="utf-8")
    monkeypatch.setenv("MY_KEY", "k3y")
    monkeypatch.setattr(mod, "_find_hermes", lambda command: ["the-program"])
    real = subprocess.Popen
    monkeypatch.setattr(subprocess, "Popen", lambda cmd, *a, **k: real([sys.executable, str(fake), str(plan), *cmd[1:]] if cmd[0] == "the-program" else cmd, *a, **k))

    def run(program=None, policy=None, **settings):
        import dagster as dg
        plan.write_text(json.dumps({"events": EVENTS, **(program or {})}), encoding="utf-8")
        component = mod.AgenticPipelineComponent.model_validate({
            "asset_name_prefix": "p", "source": {"kind": "literal", "text": "Today is 2026-12-28."}, "policy": policy, "outputs": {"assets": ["work"]},
            "steps": [{"id": "work", "op": "hermes", "system_prompt": "Écris {this}.", **settings}]})
        defs = component.build_defs(None)
        result = dg.materialize(list(defs.assets), resources=defs.resources or {}, raise_on_error=False)
        failure = next((e.event_specific_data.error for e in result.all_events if e.is_step_failure), None)
        words = " ".join(str(x.message) for x in (failure, failure.cause if failure else None) if x)
        metadata = {k.split("__", 1)[-1]: v.value for e in result.all_events if e.is_step_materialization for k, v in e.materialization.metadata.items()}
        seen = tmp_path / "plan.json.seen"
        return result, words, metadata, json.loads(seen.read_text(encoding="utf-8")) if seen.exists() else None
    run.stopped = tmp_path / "plan.json.stopped"
    return run


def value(argv, flag):
    return argv[argv.index(flag) + 1]


def test_the_one_signed_in_here_does_the_work(do, monkeypatch):
    monkeypatch.setenv("HERMES_YOLO_MODE", "1")
    monkeypatch.setenv("HERMES_HOME", "/somewhere")
    result, words, metadata, seen = do(required_tool_calls=["shop_orders"], effort="high", model="m", max_turns=5)
    assert result.success, words
    assert seen["stdin"] == "Écris {this}.\n\nToday is 2026-12-28." and str(metadata["n_tool_calls"]) == "2"
    argv = seen["argv"]
    assert value(argv, "--toolsets") == "web" and "--ignore-rules" in argv and "--yolo" not in argv and "HERMES_YOLO_MODE" not in seen["env"]
    assert (value(argv, "--reasoning"), value(argv, "--model"), value(argv, "--max-turns")) == ("high", "m", "5")
    assert seen["env"]["HERMES_HOME"] == "/somewhere" and seen["config"] is None and not do.stopped.exists()


def test_none_named_is_not_all(do):
    assert value(do(allowed_tools=[])[3]["argv"], "--toolsets") == "todo"


def test_one_of_its_own_is_gone_afterwards(do):
    result, words, _, seen = do(mcp_servers=[SHOP, WEB], allowed_tools=["file", "shop__orders"], env_vars=[], **OWN)
    assert result.success, words
    argv, env, config = seen["argv"], seen["env"], seen["config"]
    assert value(argv, "--toolsets") == "file,shop,web2" and env["ANTHROPIC_API_KEY"] == "k3y" and "MY_KEY" not in env
    assert "s3cret" not in " ".join(argv) + json.dumps(config) and "k3y" not in " ".join(argv) + json.dumps(config)
    assert config["model"] == {"default": "claude-x", "provider": "anthropic"} and config["approvals"] == {"mode": "manual", "single_query_mode": "deny"}
    assert config["mcp_servers"]["shop"]["tools"]["include"] == ["orders"] and "include" not in config["mcp_servers"]["web2"]["tools"]
    assert env[config["mcp_servers"]["shop"]["env"]["SHOP_CODE"][2:-1]] == "s3cret" and env[config["mcp_servers"]["web2"]["headers"]["Authorization"][2:-1]] == "Bearer s3cret"
    assert env["HERMES_WRITE_SAFE_ROOT"] == seen["cwd"]
    assert do.stopped.read_text(encoding="utf-8") == env["HERMES_HOME"] and not os.path.exists(env["HERMES_HOME"])


def test_a_model_server_of_your_own(do, monkeypatch):
    monkeypatch.setenv("BASE", "http://models:8000/v1")
    _, words, _, seen = do(api_base_env_var="BASE", model="q")
    assert seen["config"]["model"]["provider"] == "custom" and seen["config"]["model"]["base_url"] == "http://models:8000/v1", words


@pytest.mark.parametrize("settings, says", [
    ({"mcp_servers": [SHOP]}, "need a Hermes with a key of its own"),
    ({"env_vars": []}, "`env_vars` needs a Hermes with a key of its own"),
    ({"allowed_tools": ["shop__orders"]}, "is not one of its groups of tools"),
    ({"api_key_env_var": "MY_KEY", "provider": "anthropic"}, "name the `model`"),
    ({"api_key_env_var": "MY_KEY", "model": "m"}, "`provider` has to be one of"),
    ({**OWN, "use_own_settings": True}, "`use_own_settings` is for the Hermes signed in"),
    ({"policy": {"tools": {"deny": ["x"]}}}, "policy limits tools"),
])
def test_it_says_what_does_not_go_together(do, settings, says):
    result, words, _, seen = do(**settings)
    assert not result.success and says in words and seen is None


@pytest.mark.parametrize("program, says", [
    ({"events": [START, {"type": "result", "session_id": "", "exit_code": 1, "error": "credentials or agent init failed", "text": ""}], "exit": 1}, "Run `hermes model`"),
    ({"events": [START, end("", 1, error="invalid_params")], "exit": 1}, "doesn't know one of the tools"),
    ({"events": [START, end("No reply: the maximum tool-iteration limit was reached", 1)], "exit": 1}, "max_turns"),
    ({"events": [START, end("", 1, error="Invalid API key")], "exit": 1}, "Invalid API key"),
    ({"events": [], "exit": 2, "stderr": "unrecognized arguments"}, "unrecognized arguments"),
    ({"events": [START, end("")]}, "without an answer"),
])
def test_it_fails_with_the_reason(do, program, says):
    result, words, _, _ = do(program)
    assert not result.success and says in words


def test_it_names_what_was_refused(do):
    said = '{"error": "BLOCKED: nobody is there to approve this"}'
    result, _, metadata, _ = do({"events": [START, *used("terminal", said, bad=True), end("I could not.")]}, allowed_tools=["terminal"])
    assert result.success and "terminal" in str(metadata["tools_refused"])


def test_the_one_signed_in_here_goes_on_and_that_is_said(do):
    result, words, _, _ = do({"sleep": 30}, timeout_seconds=2)
    assert not result.success and "stopped after 2 seconds" in words and "goes on with it" in words
    assert not do.stopped.exists()  # it may be doing other work for its owner


def test_it_is_stopped_in_time_with_its_helper(do):
    result, words, _, _ = do({"sleep": 30}, timeout_seconds=2, **OWN)
    assert not result.success and "stopped after 2 seconds" in words and do.stopped.exists()


@pytest.fixture
def server(monkeypatch):
    """A Hermes server. `plan` says how a run goes."""
    plan = {"asked": [], "stopped": [], "busy": 0, "status": {"status": "completed", "output": "The word is Café", "usage": {"input_tokens": 200, "output_tokens": 14},
                                                              "runtime": {"provider": "openai", "model": "gpt-9"}},
            "events": [{"event": "tool.started", "tool": "terminal", "seq": 0}, {"event": "tool.completed", "tool": "terminal", "preview": "ok", "error": False, "seq": 1},
                       {"event": "run.completed", "partial": False, "seq": 2}]}

    class Hermes(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _say(self, code, body, kind="application/json"):
            self.send_response(code)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _json(self, code, body):
            self._say(code, json.dumps(body).encode("utf-8"))

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if self.headers["Authorization"] != "Bearer s3rver":
                return self._json(401, {"error": {"message": "Invalid gateway API key"}})
            if self.path.endswith("/stop"):
                plan["stopped"].append(self.path)
                return self._json(200, {})
            plan["asked"].append((self.path, body, self.headers["Idempotency-Key"]))
            if plan["busy"]:
                plan["busy"] -= 1
                return self._json(503, {"error": {"message": "draining"}})
            self._json(202, {"run_id": "run_1", "status": "started"})

        def do_GET(self):
            if self.path.endswith("/events"):
                return self._say(200, b": open\n\n" + b"".join(b"id: 1\ndata: " + json.dumps(e).encode("utf-8") + b"\n\n" for e in plan["events"]), "text/event-stream")
            self._json(200, {"run_id": "run_1", **plan["status"]})

    s = ThreadingHTTPServer(("127.0.0.1", 0), Hermes)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    monkeypatch.setenv("HERMES_AT", f"http://127.0.0.1:{s.server_port}/v1/")
    monkeypatch.setenv("HERMES_SERVER_KEY", "s3rver")
    yield plan
    s.shutdown()


THERE = {"server_url_env_var": "HERMES_AT"}


def test_a_server_does_the_work(do, server):
    result, words, metadata, seen = do(model="m", provider="p", effort="low", required_tool_calls=["terminal"], **THERE)
    assert result.success, words
    path, body, _ = server["asked"][0]
    assert path == "/v1/runs" and body == {"input": "Écris {this}.\n\nToday is 2026-12-28.", "model": "m", "provider": "p", "model_options": {"reasoning_effort": "low"}}
    assert seen is None and str(metadata["n_tool_calls"]) == "1" and metadata["model"] == "gpt-9" and not server["stopped"]


def test_a_busy_server_is_asked_again_without_starting_twice(do, server):
    server["busy"] = 1
    assert do(**THERE)[0].success
    assert len(server["asked"]) == 2 and server["asked"][0][2] == server["asked"][1][2]


@pytest.mark.parametrize("status, says", [
    ({"status": "failed", "error": "No credits"}, "No credits"),
    ({"status": "interrupted"}, "was interrupted"),
    ({"status": "unknown"}, "nobody knows how far it got"),
    ({"status": "waiting_for_approval"}, "somebody's yes"),
    ({"status": "running"}, "stopped after 3 seconds"),
])
def test_a_server_that_does_not_finish(do, server, status, says):
    server["status"] = status
    result, words, _, _ = do(timeout_seconds=3, **THERE)
    assert not result.success and says in words
    assert bool(server["stopped"]) == (status["status"] not in ("failed", "interrupted"))


def test_a_server_that_does_not_take_the_key(do, server, monkeypatch):
    monkeypatch.setenv("OTHER", "wrong")
    result, words, _, _ = do(server_key_env_var="OTHER", **THERE)
    assert not result.success and "didn't accept the key" in words and "wrong" not in words


def test_what_is_set_on_the_server_is_not_set_here(do, server):
    result, words, _, _ = do(allowed_tools=["web"], **THERE)
    assert not result.success and "allowed_tools can't be set for a Hermes server" in words and not server["asked"]

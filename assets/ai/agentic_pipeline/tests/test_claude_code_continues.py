"""A claude_code step that is cut off is continued by the next attempt. A stand-in program plays Claude Code: it saves its conversation
where Claude Code does, and does what the plan says for each time it is started."""
import json
import os
import subprocess
import sys

import dagster as dg
import pytest

FAKE = '''
import json, os, sys, time
home, argv = sys.argv[1], sys.argv[2:]
told = sys.stdin.buffer.read().decode("utf-8")
n = len([x for x in os.listdir(home) if x.startswith("start")])
flag = lambda name: argv[argv.index(name) + 1] if name in argv else None
before = open(flag("--resume"), encoding="utf-8").read() if flag("--resume") else ""
json.dump({"argv": argv, "told": told, "before": before, "force": os.environ.get("CLAUDE_CODE_FORCE_SESSION_PERSISTENCE")},
          open(os.path.join(home, f"start{n}"), "w", encoding="utf-8"))
folder = os.path.join(os.environ["CLAUDE_CONFIG_DIR"], "projects", "here")
os.makedirs(folder, exist_ok=True)
saved = None
if "--no-session-persistence" not in argv:
    saved = open(os.path.join(folder, flag("--session-id") + ".jsonl"), "w", encoding="utf-8")
    saved.write(before + json.dumps({"type": "user", "message": {"role": "user", "content": told}}) + "\\n"); saved.flush()
for e in json.load(open(os.path.join(home, "plan.json"), encoding="utf-8"))[n]:
    if "sleep" in e:
        time.sleep(e["sleep"]); continue
    if "exit" in e:
        sys.exit(e["exit"])
    if saved and e["type"] in ("assistant", "user") and not e.get("unsaved"):
        saved.write(json.dumps(e) + "\\n"); saved.flush()
    if not e.get("unheard"):
        sys.stdout.write(json.dumps(e) + "\\n"); sys.stdout.flush()
'''


def init(version="2.1.300"):
    return {"type": "system", "subtype": "init", "model": "claude-opus", "apiKeySource": "ANTHROPIC_API_KEY", "mcp_servers": [], "claude_code_version": version}


def call(i, **more):
    return {"type": "assistant", "message": {"id": f"m{i}", "content": [{"type": "tool_use", "id": f"t{i}", "name": "Bash", "input": {"command": f"job {i}"}}]}, **more}


def got(i, **more):
    return {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": f"t{i}", "content": f"result {i}"}]}, **more}


def end(text="done", cost=1.0, **more):
    return {"type": "result", "subtype": "success", "is_error": False, "result": text, "total_cost_usd": cost, "num_turns": 1, "usage": {"input_tokens": 1, "output_tokens": 1}, **more}


DIES = {"exit": 1}


class Step:
    def __init__(self, mod, monkeypatch, tmp_path, **settings):
        self.mod, self.home, self.claude = mod, tmp_path / "home", tmp_path / "claude"
        self.home.mkdir()
        self.claude.mkdir()
        (tmp_path / "work").mkdir()
        fake = tmp_path / "fake.py"
        fake.write_text(FAKE, encoding="utf-8")
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(self.claude))
        monkeypatch.setenv("KEY", "made-up")
        monkeypatch.setattr(mod, "_find_claude", lambda command: "claude")
        real = mod._claude_code_command
        monkeypatch.setattr(mod, "_claude_code_command", lambda *a: [sys.executable, str(fake), str(self.home), *real(*a)[1:]])
        self.inst = dg.DagsterInstance.ephemeral()
        monkeypatch.setattr(self.inst, "storage_directory", lambda: str(tmp_path / "storage"))
        self.settings = {"id": "job", "op": "claude_code", "system_prompt": "Do the jobs.", "allowed_tools": ["Bash"], "api_key_env_var": "KEY",
                         "working_directory": str(tmp_path / "work"), **settings}
        self.pipeline = {}

    def run(self, *plans, after=None, **changed):
        """One run. `after`: the run it continues."""
        done = len(self.starts())
        (self.home / "plan.json").write_text(json.dumps([[]] * done + list(plans)), encoding="utf-8")
        component = self.mod.AgenticPipelineComponent.model_validate({
            "asset_name_prefix": "p", "source": {"kind": "literal", "text": "Today."}, "outputs": {"assets": ["job"]},
            "steps": [{**self.settings, **changed}, *self.pipeline.get("more", [])], **{k: v for k, v in self.pipeline.items() if k != "more"}})
        defs = component.build_defs(None)
        tags = {"dagster/parent_run_id": after, "dagster/root_run_id": after, "dagster/is_resume_retry": "true"} if after else {}
        r = dg.materialize(list(defs.assets), resources=defs.resources or {}, instance=self.inst, tags=tags, raise_on_error=False)
        self.said = {k.split("__", 1)[1]: v.value for e in r.get_asset_materialization_events() for k, v in e.materialization.metadata.items() if k.startswith("job__")}
        return r

    def starts(self):
        return [json.loads((self.home / f"start{i}").read_text(encoding="utf-8")) for i in range(len([x for x in os.listdir(self.home) if x.startswith("start")]))]

    def saved(self):
        return list(self.claude.glob("projects/*/*.jsonl"))


@pytest.fixture
def step(mod, monkeypatch, tmp_path):
    return lambda **kw: Step(mod, monkeypatch, tmp_path, **kw)


def test_the_next_attempt_goes_on_where_it_was_cut_off(step):
    s = step(required_tool_calls=["Bash"])
    first = s.run([init(), call(1), got(1), call(2), DIES])
    assert not first.success and s.starts()[0]["told"] == "Do the jobs.\n\nToday." and s.starts()[0]["force"] == "1"
    r = s.run([init(), end("all of it")], after=first.run_id)
    assert r.success                                                    # `required_tool_calls` was met by the first attempt
    again = s.starts()[1]
    assert "result 1" in again["before"] and "--fork-session" in again["argv"] and "Do the jobs." not in again["told"]
    assert "may or may not have gone through" in again["told"] and "job 2" in again["told"] and "job 1" not in again["told"]
    assert s.said["remembered_tool_calls"] in (1, "1")
    assert s.saved() == []                                              # nothing stays behind


def test_a_cut_off_call_is_mentioned_once(step):
    s = step()
    a = s.run([init(), call(1), DIES])
    b = s.run([init(), call(2), got(2), DIES], after=a.run_id)
    assert "job 1" in s.starts()[1]["told"]
    assert s.run([init(), end()], after=b.run_id).success
    assert "job 1" not in s.starts()[2]["told"] and "job 1" in s.starts()[2]["before"]


def test_on_another_machine_it_goes_on_from_the_copy(step):
    s = step()
    first = s.run([init(), call(1), got(1), call(2), got(2, unsaved=True), DIES])
    for f in s.saved():
        f.unlink()
    assert s.run([init(), end()], after=first.run_id).success
    again = s.starts()[1]
    assert "result 1" in again["before"]
    assert "These calls were finished" in again["told"] and "result 2" in again["told"]     # answered, but not in the conversation yet


def test_without_its_conversation_it_starts_over_and_is_told_what_was_done(step):
    s = step()
    first = s.run([init(), call(1), got(1), DIES])
    cannot = {"type": "result", "subtype": "error_during_execution", "is_error": True, "num_turns": 0, "errors": ["No conversation found"]}
    assert s.run([cannot], [init(), end()], after=first.run_id).success
    last = s.starts()[2]
    assert "--resume" not in last["argv"] and last["told"].startswith("Do the jobs.") and "result 1" in last["told"]


def test_a_step_that_was_done_is_not_done_again(step):
    s = step()
    s.pipeline = {"more": [{"id": "next", "op": "claude_code", "source": "job", "system_prompt": "Then this.", "allowed_tools": [], "api_key_env_var": "KEY"}]}
    first = s.run([init(), call(1), got(1), end("the answer", 2.0)], [DIES])
    assert not first.success
    r = s.run([init(), end("next")], after=first.run_id)
    assert r.success and len(s.starts()) == 3
    assert float(s.said["cost_usd"]) == 0 and float(s.said["remembered_cost_usd"]) == 2.0


@pytest.mark.parametrize("version, total, own", [("2.1.300", 5.0, 3.0), ("2.1.195", 3.0, 3.0)])
def test_what_was_paid_before_is_not_counted_again(step, version, total, own):
    s = step(max_turns=3)
    first = s.run([init(version), call(1), got(1), end("", 2.0, subtype="error_max_turns", is_error=True)])
    assert not first.success
    assert s.run([init(version), end(cost=total)], after=first.run_id, max_turns=9).success     # a higher cap goes on
    assert "--resume" in s.starts()[1]["argv"] and float(s.said["cost_usd"]) == own


@pytest.mark.parametrize("why", ["new run", "other instructions", "other tools", "required tools missing", "switched off"])
def test_when_it_starts_over(step, why):
    s = step()
    changed = {"other instructions": {"system_prompt": "Something else."}, "other tools": {"allowed_tools": ["Read"]}}.get(why, {})
    if why == "switched off":
        s.pipeline = {"remember_finished_calls": False}
    if why == "required tools missing":
        s.settings["required_tool_calls"] = ["Read"]
        first = s.run([init(), call(1), got(1), end()])
        s.settings["required_tool_calls"] = ["Bash"]
        assert s.saved() == []
    else:
        first = s.run([init(), call(1), got(1), DIES])
    assert not first.success
    assert s.run([init(), call(3), got(3), end()], after=None if why == "new run" else first.run_id, **changed).success
    again = s.starts()[1]
    assert "--resume" not in again["argv"] and "cut off" not in again["told"]
    if why == "switched off":
        assert "--no-session-persistence" in again["argv"] and s.saved() == []


def test_what_it_did_after_the_worker_died_counts_and_it_is_stopped(mod, step, tmp_path):
    """Claude Code works on when the process that started it is killed."""
    s = step()
    first = s.run([init(), call(1), got(1), DIES])
    root = tmp_path / "storage" / "agentic_calls"
    [record] = root.glob("*/*/session.json")
    kept = json.loads(record.read_text(encoding="utf-8"))
    session = kept["sessions"][-1]
    [conversation] = s.saved()
    with conversation.open("a", encoding="utf-8") as f:                 # nobody heard these two
        f.write("".join(json.dumps(e) + "\n" for e in (call(2), got(2), call(3))))
    left = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)", session])
    other = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
    try:
        assert not mod._stop_left_behind(other.pid, session) and other.poll() is None      # somebody else's by now
        record.write_text(json.dumps({**kept, "pid": left.pid}), encoding="utf-8")
        assert s.run([init(), end()], after=first.run_id).success
        assert left.wait(timeout=20) is not None
    finally:
        left.kill()
        other.kill()
    told = s.starts()[1]["told"]
    assert "job 3" in told and "job 2" not in told and s.said["remembered_tool_calls"] in (2, "2")


def test_in_a_repository_it_starts_over(mod, step, tmp_path, monkeypatch):
    """Its copy of the repository went with the attempt, and so did its work there."""
    s = step()
    ctx = lambda run: dg.build_op_context(instance=s.inst)
    asked = ({"id": "job", "op": "claude_code", "_origin": "x"}, {}, ctx(0), "l", ["a"], str(s.claude))
    one = mod._ClaudeSession(*asked)
    one.kept.store, one.kept.folder = mod._ApprovalStore(str(tmp_path / "calls")), ("r", "s")
    flags = one.flags(str(tmp_path))
    assert flags[:2] == ["--no-session-persistence", "--session-id"]     # the id is how a leftover one is recognized
    one.began("t1", "Bash", {})
    one.started(0)
    one.pick_up()
    assert one.message("the task", True) == "the task"
    one.finished({"text": "x"})
    assert one.answer() is None

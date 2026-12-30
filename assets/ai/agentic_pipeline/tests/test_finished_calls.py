"""A tool-using step that is cut off goes on after its last finished call. Only the model and the MCP calls are faked."""
import json
from types import SimpleNamespace

import dagster as dg
import pytest

from .conftest import new_state, tool_call


class Killed(BaseException):
    pass


SERVER = [{"name": "svc", "type": "stdio", "command": ["x"]}]


class Agent:
    """One tool step on one instance. The model asks for `look`, then `send`, then finishes."""

    def __init__(self, mod, monkeypatch, tmp_path, fake, **kw):
        self.mod, self.fake, self.done, self.break_at, self.safe = mod, fake, [], None, []
        self.inst = dg.DagsterInstance.ephemeral()
        monkeypatch.setattr(self.inst, "storage_directory", lambda: str(tmp_path / "home"))

        async def discover(log, servers):
            return [{"server": "svc", "name": n, "description": "", "input_schema": {"type": "object", "properties": {}}, "safe_to_repeat": n in self.safe}
                    for n in ("look", "send")]

        async def call(**c):
            if self.break_at == c["tool_name"]:
                self.break_at = None
                raise Killed
            self.done.append(c["tool_name"])
            return {"raw": f"{c['tool_name']} ok", "value": {}, "kind": "text", "is_error": False, "content_parts": []}

        monkeypatch.setattr(mod, "_discover_mcp_tools_async", discover)
        monkeypatch.setattr(mod, "_call_mcp_tool_async", call)
        step = {"id": "agent", "op": "tool_use_loop", "model": "gpt-5.4-mini", "mcp_servers": SERVER, **kw.pop("step", {})}
        self.comp = mod.AgenticPipelineComponent(asset_name_prefix="p", source={"kind": "literal", "text": "hi"}, steps=[step],
                                                 outputs={"assets": ["agent"]}, **kw)
        self.assets = list(self.comp.build_defs(None).assets)

    def script(self, *which):
        turns = {"look": tool_call("svc__look", {}, id="t1"), "send": tool_call("svc__send", {}, id="t2"), "end": tool_call("finalize", {"answer": "done"}, id="f")}
        for w in which:
            self.fake.reply(RuntimeError("the model is down") if w == "down" else "", tool_calls=[turns[w]] if w in turns else None)

    def run(self, **tags):
        try:
            r = dg.materialize(self.assets, instance=self.inst, tags={k.replace("__", "/"): v for k, v in tags.items()}, raise_on_error=False)
        except Killed:
            r = None
        run = self.inst.get_runs(limit=1)[0]
        return r, run.run_id

    def again(self, run_id, **more):
        return self.run(**{"dagster__parent_run_id": run_id, "dagster__root_run_id": run_id, "dagster__is_resume_retry": "true", **more})[0]

    def kept(self):
        root = self.mod._ApprovalStore(f"{self.inst.storage_directory()}/agentic_calls")
        return root.list_names()



@pytest.fixture(params=[False, True], ids=["single_op", "per_step_ops"])
def agent(request, mod, monkeypatch, tmp_path, fake_litellm):
    return lambda **kw: Agent(mod, monkeypatch, tmp_path, fake_litellm, per_step_ops=request.param, **kw)


def _entry(r):
    md = [e.materialization.metadata for e in r.get_asset_materialization_events()][0]
    return {k.split("__", 1)[1]: v.value for k, v in md.items() if k.startswith("agent__")}


def test_it_goes_on_after_the_last_finished_call(agent):
    a = agent()
    a.script("look", "down")
    r, run_id = a.run()
    assert not r.success and a.done == ["look"] and a.kept()
    a.script("send", "end")
    r = a.again(run_id)
    assert r.success and a.done == ["look", "send"]
    said = _entry(r)
    assert said["remembered_llm_calls"] in (1, "1") and said["remembered_tool_calls"] in (1, "1") and said["n_llm_calls"] == 2
    assert a.kept() == []                                           # nothing stays behind


@pytest.mark.parametrize("how", ["asset_failure", "automatic_retry", "python"])
def test_every_way_dagster_continues_a_run(mod, monkeypatch, tmp_path, fake_litellm, how):
    a = Agent(mod, monkeypatch, tmp_path, fake_litellm)
    a.script("look", "down")
    _, first = a.run()
    job = dg.Definitions(assets=a.assets).get_implicit_global_asset_job_def()
    tags = {"asset_failure": {"dagster/is_asset_resume_retry": "true"}, "automatic_retry": {"dagster/retry_number": "1"}, "python": None}[how]
    link = {"parent_run_id": first, "root_run_id": first}
    run = a.inst.create_run_for_job(job_def=job, **link, tags={f"dagster/{k}": v for k, v in link.items()} | tags if tags else {})
    here = mod._calls_run(SimpleNamespace(run=run, instance=a.inst))
    again = a.inst.create_run_for_job(job_def=job, parent_run_id=run.run_id, root_run_id=first)     # and the one after that
    assert here == mod._calls_run(SimpleNamespace(run=again, instance=a.inst)) == a.kept()[0]


def test_a_new_run_starts_fresh(agent):
    a = agent()
    a.script("look", "down")
    _, run_id = a.run()
    a.script("look", "send", "end")
    assert a.run()[0].success and a.done == ["look", "look", "send"]
    a.done.clear()
    a.script("look", "send", "end")                                 # "re-execute all" of the failed one
    assert a.run(dagster__parent_run_id=run_id, dagster__root_run_id=run_id)[0].success and a.done == ["look", "send"]


@pytest.mark.parametrize("safe", [False, True])
def test_a_tool_cut_off_in_the_middle_is_only_repeated_when_that_is_safe(agent, safe):
    a = agent()
    a.safe = ["send"] if safe else []
    a.break_at = "send"
    a.script("look", "send")
    _, run_id = a.run()
    a.script("end")
    r = a.again(run_id)
    assert r.success and a.done == (["look", "send"] if safe else ["look"])
    if not safe:
        assert "may or may not have gone through" in json.dumps(a.fake.calls[-1]["messages"])


def test_a_dagster_retry_in_the_same_run_counts_what_it_used(mod, monkeypatch, tmp_path, fake_litellm):
    a = Agent(mod, monkeypatch, tmp_path, fake_litellm)
    ctx = dg.build_asset_context(instance=a.inst)
    run = a.inst.create_run_for_job(job_def=dg.Definitions(assets=a.assets).get_implicit_global_asset_job_def())
    c = SimpleNamespace(log=ctx.log, run=run, run_id=run.run_id, instance=a.inst, retry_number=0)
    step = {"id": "agent", "op": "tool_use_loop", "model": "gpt-5.4-mini", "mcp_servers": SERVER}
    a.script("look", "down")
    with pytest.raises(Exception):
        mod._do_tool_use_loop(step, new_state(), c)
    c.retry_number = 1
    a.script("send", "end")
    out = mod._do_tool_use_loop(step, new_state(), c)
    assert a.done == ["look", "send"] and out["n_llm_calls"] == 3 and out["n_tool_calls"] == 2 and "remembered_llm_calls" not in out
    a.script("look", "end")                                          # asked the same once more in this attempt: a different answer
    assert mod._do_tool_use_loop(step, new_state(), c)["n_llm_calls"] == 2


def test_an_end_without_the_required_tool_is_not_remembered(agent):
    a = agent(step={"required_tool_calls": ["svc__send"]})
    a.script("look", "end", "end")
    r, run_id = a.run()
    assert not r.success
    a.script("send", "end")
    assert a.again(run_id).success and a.done == ["look", "send"]


def test_changed_instructions_start_over(mod, monkeypatch, tmp_path, fake_litellm):
    a = Agent(mod, monkeypatch, tmp_path, fake_litellm)
    a.script("look", "down")
    _, run_id = a.run()
    b = Agent(mod, monkeypatch, tmp_path, fake_litellm, step={"system_prompt": "Look twice."})
    b.inst = a.inst
    b.script("look", "end")
    assert b.again(run_id).success and b.done == ["look"]


def test_it_can_be_turned_off_or_kept_elsewhere(agent, tmp_path):
    a = agent(remember_finished_calls=False)
    a.script("look", "down")
    _, run_id = a.run()
    assert a.kept() == []
    a.script("look", "end")
    assert a.again(run_id).success and a.done == ["look", "look"]
    b = agent(finished_calls_dir=str(tmp_path / "calls"))
    b.script("look", "down")
    _, run_id = b.run()
    assert list((tmp_path / "calls" / "agentic_calls").iterdir()) and b.kept() == []
    b.script("end")
    assert b.again(run_id).success and b.done == ["look"] and list((tmp_path / "calls" / "agentic_calls").iterdir()) == []


def test_a_folder_that_cannot_be_written_costs_nothing(mod, monkeypatch, tmp_path, fake_litellm):
    a = Agent(mod, monkeypatch, tmp_path, fake_litellm)
    monkeypatch.setattr(mod._ApprovalStore, "write_atomic", lambda *x: (_ for _ in ()).throw(OSError("read-only")))
    a.script("look", "end")
    assert a.run()[0].success


def test_a_bucket_works_too(mod, monkeypatch, tmp_path, fake_litellm):
    import fsspec
    a = Agent(mod, monkeypatch, tmp_path, fake_litellm, finished_calls_dir="memory://calls")
    a.script("look", "down")
    _, run_id = a.run()
    assert fsspec.filesystem("memory").find("/calls")
    a.script("send", "end")
    assert a.again(run_id).success and a.done == ["look", "send"] and not fsspec.filesystem("memory").find("/calls")

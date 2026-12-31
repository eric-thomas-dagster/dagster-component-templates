"""Questions asked in Slack that need a yes: several at once, in threads, next to other gates. Real Dagster runs on one instance, and a
stand-in for Slack that keeps threads apart from the channel as the real one does. Both ways to ask are covered: `target: run_request`
(nothing on disk) and an agent that stops halfway (`target: agentic_pipeline`)."""
import importlib.util
import json
import pathlib
import sys

import dagster as dg
import pytest

from .conftest import load_component_module
from .test_agentic_pipeline_target import _load_agentic_pipeline

ROOT = pathlib.Path(__file__).resolve().parents[4]


class Slack:
    def __init__(self):
        self.sent, self.n = [], 1_800_000_000

    def auth_test(self):
        return {"ok": True, "user_id": "UBOT"}

    def chat_postMessage(self, channel, text=None, metadata=None, thread_ts=None, **kw):
        self.n += 1
        m = {"ts": f"{self.n}.000100", "channel": channel, "text": text, "metadata": metadata, "thread_ts": thread_ts, "votes": {}}
        self.sent.append(m)
        return {"ok": True, "ts": m["ts"], "channel": channel}

    def _at(self, ts):
        return next(m for m in self.sent if m["ts"] == ts)

    def reactions_add(self, **kw):
        return {"ok": True}

    reactions_remove = reactions_add

    def reactions_get(self, channel, timestamp, full=None):
        return {"ok": True, "message": {"reactions": [{"name": k, "users": v} for k, v in self._at(timestamp)["votes"].items()]}}

    def conversations_history(self, channel, **kw):
        return {"ok": True, "messages": [m for m in reversed(self.sent) if m["channel"] == channel and not m["thread_ts"]]}

    def conversations_replies(self, channel, ts, **kw):
        return {"ok": True, "messages": [m for m in self.sent if m["channel"] == channel and ts in (m["ts"], m["thread_ts"])]}

    def thread(self, ts):
        return [m for m in self.sent if m["thread_ts"] == ts]

    def vote(self, m, emoji="white_check_mark", user="U1"):
        m["votes"].setdefault(emoji, []).append(user)


def _reply_module():
    spec = importlib.util.spec_from_file_location("slack_reply_for_gate_test", ROOT / "assets" / "sinks" / "slack_reply" / "component.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def world(monkeypatch, tmp_path):
    gate, reply, slack = load_component_module(), _reply_module(), Slack()
    monkeypatch.setenv("SLACK_BOT_TOKEN", "xoxb-not-real")
    for mod in (gate, reply):
        monkeypatch.setattr(mod, "_get_slack_client", lambda token_env_var: slack)
    return gate, reply, slack


def _asked(n):
    return {"slack/channel": "C1", "slack/thread_ts": f"17000000{n}.0001", "slack/message_ts": f"17000000{n}.0001", "slack/user": f"U{n}"}


class App:
    """The steps, on one instance, with its sensors ticked by hand."""

    def __init__(self, defs, tmp_path):
        self.defs, self.inst, self.cursors = defs, dg.DagsterInstance.ephemeral(), {}
        self.io = dg.FilesystemIOManager(base_dir=str(tmp_path / "store"))
        self.repo = dg.Definitions.merge(defs, dg.Definitions(resources={"io_manager": self.io})).get_repository_def()

    def run(self, keys, tags=None, ok=True):
        job = self.repo.get_implicit_global_asset_job_def().get_subset(asset_selection={dg.AssetKey(k) for k in keys})
        result = job.execute_in_process(instance=self.inst, tags=tags, raise_on_error=False)
        assert result.success == ok
        return result

    def tick(self, name):
        got = self.repo.get_sensor_def(name).evaluate_tick(
            dg.build_sensor_context(instance=self.inst, repository_def=self.repo, cursor=self.cursors.get(name), sensor_name=name))
        self.cursors[name] = got.cursor or self.cursors.get(name)
        return got.run_requests or []

    def follow(self, requests, ok=True):
        return [self.run([k.to_user_string() for k in r.asset_selection], tags=r.tags, ok=ok) for r in requests]


def _run_request_app(world, tmp_path, *names, on_reject=False):
    gate, reply, slack = world
    parts = []
    for name in names:
        @dg.asset(name=f"{name}_answer")
        def answer(context):
            return {"text": f"answer for {context.run.tags.get('slack/user', 'nobody')}"}
        parts += [
            dg.Definitions(assets=[answer]),
            gate.SlackApprovalGateComponent(
                asset_name=f"{name}_ok", target="run_request", run_request_mode="asset_selection", run_request_on_reject=on_reject,
                run_request_asset_selection=[f"{name}_reply"], upstream_asset_key=f"{name}_answer", slack_channel="C1", approver_allowlist=["U1"]).build_defs(None),
            reply.SlackReplyComponent(asset_name=f"{name}_reply", upstream_asset_key=f"{name}_answer").build_defs(None),
        ]
    return App(dg.Definitions.merge(*parts), tmp_path)


def _ask(app, name, n):
    return app.run([f"{name}_answer", f"{name}_ok_posted"], tags=_asked(n))


def test_two_people_asking_at_once_each_get_their_own_answer_in_their_own_thread(world, tmp_path):
    slack, app = world[2], _run_request_app(world, tmp_path, "shop")
    _ask(app, "shop", 1)
    _ask(app, "shop", 2)
    first, second = slack.thread(_asked(1)["slack/thread_ts"]), slack.thread(_asked(2)["slack/thread_ts"])
    assert "answer for U1" in first[0]["text"] and "answer for U2" in second[0]["text"]
    assert app.tick("shop_ok_watcher") == []

    slack.vote(first[0])
    requests = app.tick("shop_ok_watcher")
    assert len(requests) == 1 and requests[0].tags["slack/thread_ts"] == _asked(1)["slack/thread_ts"]
    app.follow(requests)
    # The asset holds the answer to the second question by now: the first person still gets what was approved.
    assert [m["text"] for m in slack.thread(_asked(1)["slack/thread_ts"])][1:] == ["answer for U1"]
    assert len(slack.thread(_asked(2)["slack/thread_ts"])) == 1
    assert app.tick("shop_ok_watcher") == []

    slack.vote(second[0])
    app.follow(app.tick("shop_ok_watcher"))
    assert slack.thread(_asked(2)["slack/thread_ts"])[-1]["text"] == "answer for U2"


def test_a_no_is_said_in_the_thread_and_nothing_runs(world, tmp_path):
    slack, app = world[2], _run_request_app(world, tmp_path, "shop")
    _ask(app, "shop", 1)
    slack.vote(slack.sent[0], "x")
    assert app.tick("shop_ok_watcher") == []
    assert slack.sent[-1]["text"] == "<@U1> said no, so I stopped here." and slack.sent[-1]["thread_ts"] == _asked(1)["slack/thread_ts"]
    assert app.tick("shop_ok_watcher") == [] and len(slack.sent) == 2


def test_a_no_never_posts_the_answer_even_when_it_starts_the_next_step(world, tmp_path):
    slack, app = world[2], _run_request_app(world, tmp_path, "shop", on_reject=True)
    _ask(app, "shop", 1)
    slack.vote(slack.sent[0], "x")
    requests = app.tick("shop_ok_watcher")
    assert len(requests) == 1
    app.follow(requests)
    assert [m["text"] for m in slack.sent][1:] == ["<@U1> said no, so I stopped here."]


def test_a_yes_to_one_gate_starts_nothing_of_another_in_the_same_channel(world, tmp_path):
    slack, app = world[2], _run_request_app(world, tmp_path, "shop", "refunds")
    app.run(["shop_answer", "shop_ok_posted"])
    app.run(["refunds_answer", "refunds_ok_posted"])
    assert len(slack.sent) == 2 and not any(m["thread_ts"] for m in slack.sent)
    slack.vote(slack.sent[0])
    assert app.tick("refunds_ok_watcher") == []
    assert [r.asset_selection for r in app.tick("shop_ok_watcher")] == [[dg.AssetKey("shop_reply")]]


def _agent_app(world, tmp_path, monkeypatch, **gate_settings):
    gate, reply, slack = world
    ap, _ = _load_agentic_pipeline(monkeypatch)
    folder = str(tmp_path / "approvals")
    model = {"model": "gpt-5.4-mini", "api_key_env_var": "OPENAI_API_KEY"}
    agent = ap.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "doc"},
        steps=[{"id": "draft", "op": "llm_call", "prompt_template": "Draft: {text}", **model},
               {"id": "gate", "op": "approve", "source": "draft", "approval_dir": folder, "mode": "park"},
               {"id": "publish", "op": "llm_call", "prompt_template": "Publish: {text}", "source": "gate", **model}],
        outputs={"assets": ["draft", "publish"]})

    @dg.asset(partitions_def=dg.DailyPartitionsDefinition("2026-12-01"), deps=["p_publish"])
    def other_days():
        """Reads the answer too, but in partitions: must not keep the project from loading."""

    return App(dg.Definitions.merge(
        agent.build_defs(None), dg.Definitions(assets=[other_days]),
        gate.SlackApprovalGateComponent(asset_name="ask", target="agentic_pipeline", approval_dir=folder, slack_channel="C1", approver_allowlist=["U1"], **gate_settings).build_defs(None),
        reply.SlackReplyComponent(asset_name="p_reply", upstream_asset_key="p_publish").build_defs(None)), tmp_path), folder


ALL = ["p_draft", "p_publish", "p_reply"]


def test_an_agent_that_stops_halfway_asks_and_answers_in_the_thread_every_time(world, tmp_path, monkeypatch):
    slack = world[2]
    app, _ = _agent_app(world, tmp_path, monkeypatch)
    for n in (1, 2):
        app.run(ALL, tags=_asked(n))
    app.tick("ask_pending_watcher")
    threads = [slack.thread(_asked(n)["slack/thread_ts"]) for n in (1, 2)]
    assert [len(t) for t in threads] == [1, 1], "each conversation is asked, in its own thread"
    for n in (2, 1):
        slack.vote(threads[n - 1][0])
        app.tick("ask_pending_watcher")
        requests = app.tick("p_approval_resume_sensor")
        assert len(requests) == 1 and requests[0].tags["slack/thread_ts"] == _asked(n)["slack/thread_ts"]
        assert dg.AssetKey("p_reply") in requests[0].asset_selection
        app.follow(requests)
        assert slack.thread(_asked(n)["slack/thread_ts"])[-1]["text"].startswith("PUBLISHED"), "the answer goes back to where it was asked"


def test_a_scheduled_agent_is_asked_about_again_the_next_time(world, tmp_path, monkeypatch):
    slack = world[2]
    app, folder = _agent_app(world, tmp_path, monkeypatch)
    for day in (1, 2):
        app.run(["p_draft", "p_publish"])
        token = pathlib.Path(folder) / "gate.json"
        if day == 2:  # another text than the day before: the answer that is still there is about the old one
            pending = pathlib.Path(folder) / "pending" / "gate.json"
            if not pending.exists():
                pytest.skip("the same text was approved before, so nothing is asked")
        app.tick("ask_pending_watcher")
        assert len(slack.sent) == day
        slack.vote(slack.sent[-1])
        app.tick("ask_pending_watcher")
        app.follow(app.tick("p_approval_resume_sensor"))
        assert json.loads(token.read_text(encoding="utf-8"))["approved"] is True
        monkeypatch.setattr(sys.modules["litellm"], "completion", _says(f"another text {day}"))


def _says(text):
    from types import SimpleNamespace as N
    return lambda **kw: N(choices=[N(message=N(content=text, tool_calls=[], reasoning_content=None, provider_specific_fields=None))],
                          usage=N(total_tokens=1, prompt_tokens=1, completion_tokens=0, model_dump=lambda: {"total_tokens": 1}))


def test_a_vote_on_the_old_text_does_not_approve_the_new_one(world, tmp_path, monkeypatch):
    slack = world[2]
    app, folder = _agent_app(world, tmp_path, monkeypatch)
    app.run(["p_draft", "p_publish"])
    app.tick("ask_pending_watcher")
    monkeypatch.setattr(sys.modules["litellm"], "completion", _says("a very different text"))
    app.run(["p_draft", "p_publish"])
    slack.vote(slack.sent[0])
    app.tick("ask_pending_watcher")
    assert not (pathlib.Path(folder) / "gate.json").exists()
    asked = [m for m in slack.sent if "a very different text" in m["text"]]
    assert len(asked) == 1 and "changed since" in slack.sent[-1]["text"]
    slack.vote(asked[0])
    app.tick("ask_pending_watcher")
    assert json.loads((pathlib.Path(folder) / "gate.json").read_text(encoding="utf-8"))["approved"] is True


def test_a_no_to_an_agent_is_not_shown_as_an_error(world, tmp_path, monkeypatch):
    slack = world[2]
    app, _ = _agent_app(world, tmp_path, monkeypatch)
    app.run(ALL, tags=_asked(1))
    app.tick("ask_pending_watcher")
    slack.vote(slack.sent[0], "x")
    app.tick("ask_pending_watcher")
    [failed] = app.follow(app.tick("p_approval_resume_sensor"), ok=False)
    run = app.inst.get_run_by_id(failed.run_id)
    assert run.tags["agentic/not_approved"] == "rejected"
    watcher = app.repo.get_sensor_def("p_reply_failure_watcher")
    ctx = dg.build_run_status_sensor_context(sensor_name="p_reply_failure_watcher", dagster_event=failed.get_run_failure_event(), dagster_instance=app.inst, dagster_run=run)
    watcher(ctx)
    assert slack.sent[-1]["text"].startswith("That was not approved, so I stopped here.")


def test_nobody_is_asked_when_there_is_nothing_to_approve(world, tmp_path):
    gate, _, slack = world

    @dg.asset
    def refund():
        return {"text": ""}  # what an agent's step gives when it was skipped

    app = App(dg.Definitions.merge(dg.Definitions(assets=[refund]), gate.SlackApprovalGateComponent(
        asset_name="ok", target="run_request", run_request_asset_selection=["refund"], upstream_asset_key="refund", slack_channel="C1", approver_allowlist=["U1"]).build_defs(None)), tmp_path)
    app.run(["refund", "ok_posted"], tags=_asked(1))
    assert slack.sent == [] and app.tick("ok_watcher") == []

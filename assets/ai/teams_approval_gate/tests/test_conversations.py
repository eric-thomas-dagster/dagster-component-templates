"""Questions asked in Teams that need a yes: asked in the thread the question came from, several at once. The same as Slack's tests, with a
stand-in that keeps replies apart from the channel's messages as Teams does."""
import importlib.util
import pathlib
import sys

import dagster as dg
import pytest

from .conftest import fake_teams, load_component_module
from .test_agentic_pipeline_target import _load_agentic_pipeline

ROOT = pathlib.Path(__file__).resolve().parents[4]
YES, NO = "like", "sad"


class Teams:
    def __init__(self):
        self.sent = []

    def _add(self, html, attachments, thread, who="bot"):
        n = len(self.sent) + 1
        m = {"id": f"m{n}", "body": {"content": html}, "attachments": attachments or [], "reactions": [], "thread": thread,
             "from": {"user": {"id": who}}, "createdDateTime": f"2026-12-31T10:00:{n:02d}.0000000Z"}
        self.sent.append(m)
        return m

    def functions(self):
        return dict(
            post_to_channel=lambda team, channel, html, attachments=None: self._add(html, attachments, None),
            reply=lambda team, channel, thread, html, attachments=None: self._add(html, attachments, thread),
            iter_channel=lambda team, channel, hours=None: iter([m for m in reversed(self.sent) if not m["thread"]]),
            read_message=lambda team, channel, mid: next(m for m in self.sent if m["id"] == mid and not m["thread"]),
            read_replies=lambda team, channel, thread: [m for m in reversed(self.sent) if m["thread"] == thread],
        )

    def thread(self, n):
        return [m for m in self.sent if m["thread"] == f"t{n}"]

    def react(self, m, reaction):
        m["reactions"].append({"reactionType": reaction, "user": {"user": {"id": "U1"}}})

    def type(self, n, text):
        self._add(f"<p>{text}</p>", None, f"t{n}", who="U1")


def _text(m):
    return m["body"]["content"]


@pytest.fixture
def world(monkeypatch):
    spec = importlib.util.spec_from_file_location("teams_reply_for_gate_test", ROOT / "assets" / "sinks" / "teams_reply" / "component.py")
    reply = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = reply
    spec.loader.exec_module(reply)
    gate, teams = load_component_module(), Teams()
    for mod in (gate, reply):
        fake_teams(monkeypatch, mod, **teams.functions())
    return gate, reply, teams


def _asked(n, channel="C"):
    return {"teams/team_id": "T", "teams/channel_id": channel, "teams/thread_id": f"t{n}", "teams/message_id": f"t{n}", "teams/user": f"U{n}"}


class App:
    def __init__(self, defs, tmp_path):
        self.inst, self.cursors = dg.DagsterInstance.ephemeral(), {}
        io = dg.FilesystemIOManager(base_dir=str(tmp_path / "store"))
        self.repo = dg.Definitions.merge(defs, dg.Definitions(resources={"io_manager": io})).get_repository_def()

    def run(self, keys, tags=None):
        job = self.repo.get_implicit_global_asset_job_def().get_subset(asset_selection={dg.AssetKey(k) for k in keys})
        assert job.execute_in_process(instance=self.inst, tags=tags, raise_on_error=False).success

    def tick(self, name):
        got = self.repo.get_sensor_def(name).evaluate_tick(
            dg.build_sensor_context(instance=self.inst, repository_def=self.repo, cursor=self.cursors.get(name), sensor_name=name))
        self.cursors[name] = got.cursor or self.cursors.get(name)
        return got.run_requests or []

    def follow(self, requests):
        for r in requests:
            self.run([k.to_user_string() for k in r.asset_selection], tags=r.tags)


def _app(world, tmp_path, **settings):
    gate, reply, _ = world
    where = dict(teams_team_id="T", teams_channel_id="C", approver_allowlist=["U1"], approve_reaction=YES, reject_reaction=NO)

    @dg.asset
    def answer(context):
        return {"text": f"answer for {context.run.tags.get('teams/user', 'nobody')}"}

    return App(dg.Definitions.merge(
        dg.Definitions(assets=[answer]),
        gate.TeamsApprovalGateComponent(asset_name="ok", target="run_request", run_request_asset_selection=["said"], upstream_asset_key="answer",
                                        **{**where, "run_request_on_reject": False, **settings}).build_defs(None),
        reply.TeamsReplyComponent(asset_name="said", upstream_asset_key="answer").build_defs(None)), tmp_path)


def _ask(app, n, **kw):
    app.run(["answer", "ok_posted"], tags=_asked(n, **kw))


def test_two_people_asking_at_once_each_get_their_own_answer_in_their_own_thread(world, tmp_path):
    teams, app = world[2], _app(world, tmp_path)
    _ask(app, 1)
    _ask(app, 2)
    assert [m["thread"] for m in teams.sent] == ["t1", "t2"] and app.tick("ok_watcher") == []
    teams.react(teams.thread(1)[0], YES)
    app.follow(app.tick("ok_watcher"))
    assert [_text(m) for m in teams.thread(1)][1:] == ["answer for U1"] and len(teams.thread(2)) == 1
    assert app.tick("ok_watcher") == []
    teams.react(teams.thread(2)[0], YES)
    app.follow(app.tick("ok_watcher"))
    assert _text(teams.thread(2)[-1]) == "answer for U2"


def test_asking_again_in_the_same_run_of_the_question_posts_nothing_new(world, tmp_path):
    teams, app = world[2], _app(world, tmp_path)
    _ask(app, 1)
    _ask(app, 1)
    assert len(teams.sent) == 1


@pytest.mark.parametrize("on_reject", [False, True])
def test_a_no_is_said_in_the_thread_and_the_answer_is_not_posted(world, tmp_path, on_reject):
    teams, app = world[2], _app(world, tmp_path, run_request_on_reject=on_reject)
    _ask(app, 1)
    teams.react(teams.sent[0], NO)
    requests = app.tick("ok_watcher")
    assert len(requests) == on_reject
    app.follow(requests)
    assert [_text(m) for m in teams.thread(1)][1:] == ["That was not approved, so I stopped here."]


def test_a_typed_yes_counts_for_the_request_it_is_under(world, tmp_path):
    teams, app = world[2], _app(world, tmp_path, mode="reply", approve_reply_keyword="YES", reject_reply_keyword="NOPE")
    _ask(app, 1)
    app.run(["answer", "ok_posted"], tags={**_asked(1), "teams/message_id": "m-later"})
    assert len(teams.thread(1)) == 2
    teams.type(1, "yes")
    requests = app.tick("ok_watcher")
    assert [r.tags["teams/message_id"] for r in requests] == ["m-later"]


def test_a_question_from_elsewhere_and_a_schedule_ask_in_the_channel(world, tmp_path):
    teams, app = world[2], _app(world, tmp_path)
    _ask(app, 1, channel="another")
    app.run(["answer", "ok_posted"])
    assert [m["thread"] for m in teams.sent] == [None, None]
    teams.react(teams.sent[1], YES)
    assert len(app.tick("ok_watcher")) == 1


def test_an_agent_that_stops_halfway_asks_in_the_thread(world, tmp_path, monkeypatch):
    gate, reply, teams = world
    ap = _load_agentic_pipeline(monkeypatch)
    folder, model = str(tmp_path / "approvals"), {"model": "gpt-5.4-mini", "api_key_env_var": "OPENAI_API_KEY"}
    agent = ap.AgenticPipelineComponent(
        asset_name_prefix="p", source={"kind": "literal", "text": "doc"},
        steps=[{"id": "draft", "op": "llm_call", "prompt_template": "Draft: {text}", **model},
               {"id": "gate", "op": "approve", "source": "draft", "approval_dir": folder, "mode": "park"},
               {"id": "publish", "op": "llm_call", "prompt_template": "Publish: {text}", "source": "gate", **model}],
        outputs={"assets": ["draft", "publish"]})
    app = App(dg.Definitions.merge(
        agent.build_defs(None),
        gate.TeamsApprovalGateComponent(asset_name="ask", target="agentic_pipeline", approval_dir=folder, teams_team_id="T", teams_channel_id="C",
                                        approver_allowlist=["U1"], approve_reaction=YES, reject_reaction=NO).build_defs(None),
        reply.TeamsReplyComponent(asset_name="said", upstream_asset_key="p_publish").build_defs(None)), tmp_path)
    for n in (1, 2):
        app.run(["p_draft", "p_publish", "said"], tags=_asked(n))
    app.tick("ask_pending_watcher")
    assert [len(teams.thread(n)) for n in (1, 2)] == [1, 1]
    teams.react(teams.thread(2)[0], YES)
    app.tick("ask_pending_watcher")
    app.follow(app.tick("p_approval_resume_sensor"))
    assert _text(teams.thread(2)[-1]).startswith("PUBLISHED") and len(teams.thread(1)) == 1

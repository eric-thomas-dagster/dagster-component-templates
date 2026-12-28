"""`op: claude_cloud_task` starts a task in Claude's cloud and waits for the file it saves in GitHub. Both are played by a
stand-in here: `World` answers their addresses the way the documentation describes."""
import json

import pytest
import requests

RUN = "https://claude.ai/code/session_1"


class World:
    def __init__(self):
        self.fires, self.answers, self.heads, self.changes, self.files, self.refuse, self.asked = [], [], {"main": "m0"}, {}, {}, None, []

    def reply(self, status, body=b"", headers=None):
        r = requests.Response()
        r.status_code, r.reason, r._content = status, "Reason", body if isinstance(body, bytes) else json.dumps(body).encode()
        r.headers.update(headers or {})
        return r

    def post(self, url, json=None, headers=None, **kwargs):
        self.fires.append((url, json, headers))
        got = self.answers.pop(0) if self.answers else (200, {"type": "routine_fire", "claude_code_session_id": "session_1", "claude_code_session_url": RUN})
        if isinstance(got, Exception):
            raise got
        if got[0] == 200:
            self.finish()
        return self.reply(*got)

    def finish(self):
        """What the task does; a test replaces it."""

    def get(self, session, url, params=None, headers=None, timeout=None):
        self.asked.append((url, session.headers.get("Authorization")))
        if self.refuse:
            return self.reply(self.refuse, {})
        path = url.split("/repos/team/briefs", 1)[1]
        if path == "":
            return self.reply(200, {"default_branch": "main"})
        if path.startswith("/git/matching-refs/heads/"):
            start = path.rsplit("heads/", 1)[1]
            return self.reply(200, [{"ref": f"refs/heads/{b}", "object": {"sha": s}} for b, s in self.heads.items() if b.startswith(start)])
        if path.startswith("/compare/"):
            return self.reply(200, {"files": [{"filename": n, "status": s} for n, s in self.changes[path.rsplit("...", 1)[1]]]})
        if path.startswith("/commits/"):
            return self.reply(200, {"sha": self.heads["main"]})
        assert path.startswith("/contents/") and "raw" in headers["Accept"]
        return self.reply(200, self.files[path[len("/contents/"):]].encode("utf-8"))


@pytest.fixture
def world(monkeypatch):
    w = World()
    monkeypatch.setattr(requests, "post", w.post)
    monkeypatch.setattr(requests.Session, "get", lambda self, url, **k: w.get(self, url, **k))
    monkeypatch.setenv("BRIEF_TOKEN", "sk-ant-oat01-secret")
    monkeypatch.setenv("GH", "ghp-secret")
    return w


@pytest.fixture
def run(mod, monkeypatch):
    clock = [1000.0]
    real = mod.time

    class Time:
        time = staticmethod(lambda: clock[0])
        sleep = staticmethod(lambda s: clock.__setitem__(0, clock[0] + s))
        def __getattr__(self, name):
            return getattr(real, name)
    monkeypatch.setattr(mod, "time", Time())

    def go(retries=None, resources=None, **settings):
        import dagster as dg
        step = {"id": "brief", "op": "claude_cloud_task", "task_id": "trig_01AB", "token_env_var": "BRIEF_TOKEN", "result_repo": "team/briefs",
                "result_path": "briefs/*.md", "github_token_env_var": "GH", **settings}
        component = mod.AgenticPipelineComponent.model_validate({
            "asset_name_prefix": "p", "source": {"kind": "literal", "text": "Today is 2026-12-28."}, "outputs": {"assets": ["brief"]},
            "steps": [{k: v for k, v in step.items() if v is not None}]})
        defs = component.build_defs(None)
        job = dg.define_asset_job("j", tags={}, op_retry_policy=dg.RetryPolicy(max_retries=retries) if retries else None)
        full = dg.Definitions(assets=defs.assets, jobs=[job], resources={**(defs.resources or {}), **(resources or {})})
        result = full.get_job_def("j").execute_in_process(raise_on_error=False)
        words = " ".join(str(getattr(e.event_specific_data, "user_failure_data", "") or "") + str(e.event_specific_data.error) for e in result.all_events if e.is_step_failure)
        meta = {k.split("__", 1)[-1]: v.value for e in result.all_events if e.is_step_materialization for k, v in e.materialization.metadata.items()}
        return result.success, words, meta, clock[0] - 1000.0
    return go


def saves(world, name="briefs/acme.md", text="# Acme – café", branch="main"):
    def finish():
        world.heads[branch], world.changes["m1"], world.files[name] = "m1", [("state/ledger.json", "modified"), (name, "added")], text
    world.finish = finish


def test_it_starts_the_task_and_takes_the_file_it_saves(run, world):
    saves(world)
    ok, words, meta, _ = run(task_id="https://api.anthropic.com/v1/claude_code/routines/trig_01AB/fire")
    assert ok, words
    [(url, body, headers)] = world.fires
    assert url == "https://api.anthropic.com/v1/claude_code/routines/trig_01AB/fire"
    assert body == {"text": "Today is 2026-12-28."} and headers["Authorization"] == "Bearer sk-ant-oat01-secret"
    assert meta["text"] == "# Acme – café"
    assert {a for _, a in world.asked} == {"Bearer ghp-secret"}


def test_a_branch_of_claudes_own_counts_when_asked(run, world):
    saves(world, branch="claude/brief-1")
    assert run(result_branch="claude/*")[0]
    world.heads.clear(), world.heads.update(main="m0")
    assert "no new file" in run()[1]


def test_it_waits_and_says_when_nothing_came(run, world):
    world.finish = lambda: (world.heads.update(main="m1"), world.changes.update(m1=[("notes.txt", "added"), ("briefs/old.md", "removed")]))
    ok, words, _, waited = run(timeout_seconds=600, retries=2)
    assert not ok and "no new file 'briefs/*.md'" in words and RUN in words and 480 <= waited <= 600
    assert len(world.fires) == 1  # a retry policy doesn't start it again
    ok, words, meta, _ = run(timeout_seconds=600, on_no_result="continue")
    assert ok, words


def test_without_a_place_to_look_it_only_starts(run, world):
    ok, _, meta, waited = run(result_repo=None, result_path=None, github_token_env_var=None)
    assert ok and meta["text"] == f"Started in Claude: {RUN}" and waited == 0 and not world.asked


def test_nothing_starts_when_the_result_could_not_be_read(run, world):
    world.refuse = 404
    ok, words, _, _ = run()
    assert not ok and "may read the contents" in words and not world.fires
    world.refuse = None
    assert "has no branch 'nope'" in run(result_branch="nope")[1] and not world.fires


def test_what_claude_refuses_is_explained_and_a_limit_is_waited_for(run, world):
    saves(world)
    world.answers = [(429, {"error": {"message": "slow"}}, {"retry-after": "7"})]
    assert run()[0] and len(world.fires) == 2
    for status, said in ((400, "leave it on"), (401, "make a new one"), (404, "trig_")):
        world.answers = [(status, {"error": {"message": "No"}})]
        words = run()[1]
        assert said in words and "secret" not in words


def test_an_unclear_answer_is_not_tried_again(run, world):
    world.answers = [requests.exceptions.ReadTimeout("x")] * 3
    before = len(world.fires)
    assert "may have started" in run(retries=2)[1] and len(world.fires) == before + 1


def test_the_projects_github_connection_can_be_used(run, world):
    import dagster as dg

    class GitHub(dg.ConfigurableResource):
        api_base_url: str = "https://git.company.com/api/v3"

        def get_client(self):
            s = requests.Session()
            s.headers["Authorization"] = "Bearer from-connection"
            return s
    saves(world)
    ok, words, _, _ = run(github_token_env_var=None, github_resource_key="github", resources={"github": GitHub()})
    assert ok, words
    assert all(u.startswith("https://git.company.com/api/v3/") and a == "Bearer from-connection" for u, a in world.asked)

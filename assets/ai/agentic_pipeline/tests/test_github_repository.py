"""`repository`: a step that works in a folder gets a fresh copy of a GitHub repository, and its changes are saved there.
A repository on this machine stands in for GitHub, and a stand-in for the step does the work."""
import os
import subprocess
from types import SimpleNamespace

import pytest


def git(folder, *args):
    who = ["-c", "user.name=T", "-c", "user.email=t@example.com"]
    return subprocess.run(["git", *who, *args], cwd=folder, check=True, capture_output=True, text=True, encoding="utf-8").stdout.strip()


@pytest.fixture
def github(mod, tmp_path, monkeypatch):
    """(run, the repository on "GitHub", a folder of somebody else who works on it)"""
    remote, other = tmp_path / "remote.git", tmp_path / "other"
    git(tmp_path, "init", "--quiet", "--bare", "-b", "main", str(remote))
    git(tmp_path, "clone", "--quiet", str(remote), str(other))
    git(other, "checkout", "--quiet", "-B", "main")
    (other / "ledger.txt").write_text("one\n", encoding="utf-8")
    git(other, "add", "."), git(other, "commit", "--quiet", "-m", "first"), git(other, "push", "--quiet", "origin", "HEAD:main")
    monkeypatch.setattr(mod._GitHubCopy, "_address", lambda self, repo: str(remote))
    monkeypatch.setenv("MY_GITHUB", "made-up-token")
    said = []
    context = SimpleNamespace(log=SimpleNamespace(info=said.append, warning=said.append), resources=SimpleNamespace())

    def run(work, **settings):
        folders = []

        @mod._in_repository
        def step(step, state, context):
            folders.append(step["working_directory"])
            return {"text": work(step["working_directory"]) or "# The *brief*\n\nIt is done."}
        try:
            result = step({"id": "brief", "op": "claude_code", "repository": "me/briefs", "github_token_env_var": "MY_GITHUB", **settings}, {}, context)
        finally:
            assert not any(os.path.exists(f) for f in folders)
        return result
    run.said = said
    return run, remote, other


def _write(name, text):
    return lambda folder: open(os.path.join(folder, name), "w", encoding="utf-8").write(text) and None


def test_what_it_changed_is_saved_for_it(github):
    run, remote, _ = github
    result = run(_write("brief.md", "Café"))
    assert git(remote, "show", "main:brief.md") == "Café"
    assert git(remote, "log", "-1", "--format=%s", "main") == "The brief"
    assert result["result_commit"] == git(remote, "rev-parse", "main") and result["result_branch"] == "main"
    assert result["result_url"] == f"https://github.com/me/briefs/commit/{result['result_commit']}"


def test_it_can_commit_and_push_itself(github):
    run, remote, _ = github

    def work(folder):
        _write("brief.md", "x")(folder)
        git(folder, "add", "."), git(folder, "commit", "--quiet", "-m", "Its own words"), git(folder, "push", "--quiet", "origin", "HEAD")
    run(work, repository_branch="drafts/today")
    assert git(remote, "log", "-1", "--format=%s", "drafts/today") == "Its own words"
    assert git(remote, "log", "-1", "--format=%s", "main") == "first"


def test_nothing_reaches_github_when_the_step_fails_or_changes_nothing(github):
    run, remote, _ = github

    def work(folder):
        _write("brief.md", "half")(folder)
        git(folder, "add", "."), git(folder, "commit", "--quiet", "-m", "half"), git(folder, "push", "--quiet", "origin", "HEAD")
        raise RuntimeError("stopped")
    before = git(remote, "for-each-ref")
    with pytest.raises(RuntimeError, match="stopped"):
        run(work)
    assert run(lambda folder: None, repository_branch="new")["result_commit"] is None
    assert git(remote, "for-each-ref") == before


def _meanwhile(other, name, text):
    (other / name).write_text(text, encoding="utf-8")
    git(other, "add", "."), git(other, "commit", "--quiet", "-m", "meanwhile"), git(other, "push", "--quiet", "origin", "HEAD:main")


def test_somebody_else_saved_in_the_meantime(github):
    run, remote, other = github

    def work(folder):
        _write("brief.md", "x")(folder)
        _meanwhile(other, "theirs.txt", "y")
    result = run(work)
    assert git(remote, "log", "--format=%s", "main").split("\n") == ["The brief", "meanwhile", "first"]
    assert result["result_commit"] == git(remote, "rev-parse", "main")

    def clash(folder):
        _write("ledger.txt", "mine\n")(folder)
        _meanwhile(other_now, "ledger.txt", "theirs\n")
    git(other, "pull", "--quiet", "--rebase", "origin", "main")
    other_now = other
    with pytest.raises(RuntimeError, match="same lines"):
        run(clash)
    assert git(remote, "show", "main:ledger.txt") == "theirs"


def test_the_step_never_gets_the_token(mod, github, monkeypatch):
    run, remote, _ = github
    seen, real = [], subprocess.run

    def spy(cmd, *a, **k):
        if "made-up" not in str(cmd):
            seen.append((k.get("cwd"), "GIT_CONFIG_VALUE_0" in (k.get("env") or {}), [c for c in cmd if c in ("clone", "push", "fetch", "commit", "init", "status")]))
        return real(cmd, *a, **k)
    monkeypatch.setattr(subprocess, "run", spy)

    def work(folder):
        assert "made-up-token" not in str(os.environ.get("GIT_CONFIG_VALUE_0"))
        assert "x-access-token" not in open(os.path.join(folder, ".git", "config"), encoding="utf-8").read()
        _write("brief.md", "x")(folder)
        with open(os.path.join(folder, ".git", "hooks", "pre-commit"), "w", encoding="utf-8", newline="\n") as f:
            f.write("#!/bin/sh\nexit 1\n")
        git(folder, "config", "remote.origin.url", "https://example.com/elsewhere.git")
    run(work)
    signed_in = [(cwd, did) for cwd, token, did in seen if token]
    assert [d for _, [d] in signed_in] == ["clone", "push"]
    assert all(not str(cwd).endswith("briefs") for cwd, _ in signed_in)
    assert git(remote, "show", "main:brief.md") == "x"


@pytest.mark.parametrize("settings, words", [
    ({"working_directory": "."}, "not both"),
    ({"repository": "briefs"}, "owner/name"),
    ({"github_token_env_var": "NOT_THERE"}, "NOT_THERE"),
])
def test_what_is_wrong_is_said_before_it_starts(github, settings, words):
    with pytest.raises(Exception, match=words):
        github[0](lambda folder: pytest.fail("it started"), **settings)


def test_a_repository_that_cannot_be_opened(mod, github, monkeypatch, tmp_path):
    monkeypatch.setattr(mod._GitHubCopy, "_address", lambda self, repo: str(tmp_path / "gone.git"))
    with pytest.raises(RuntimeError, match="couldn't be opened"):
        github[0](lambda folder: pytest.fail("it started"))


def test_a_connection_of_the_project(mod, github, monkeypatch):
    run, _, _ = github
    context = SimpleNamespace(log=SimpleNamespace(info=print), resources=SimpleNamespace(work=SimpleNamespace(token="made-up", api_base_url="https://git.example.com/api/v3")))
    copy = mod._GitHubCopy({"id": "b", "op": "vibe", "repository": "https://git.example.com/me/briefs.git", "github_resource_key": "work"}, context)
    assert (copy.repo, copy.site, copy.signed_in["GIT_CONFIG_KEY_0"]) == ("me/briefs", "https://git.example.com", "http.https://git.example.com/.extraheader")
    copy.close()


def test_what_setup_made_is_not_saved(github, mod):
    run, remote, _ = github
    seen = []
    real = mod._GitHubCopy.made_ready

    def work(folder):
        os.makedirs(os.path.join(folder, "node [1]", "x"))
        for name in ("node [1]/x/a.js", "#made here"):
            _write(name, "x")(folder)
        real(seen[0])
        _write("brief.md", "Café")(folder)
        _write("made elsewhere", "x")(folder)

    init = mod._GitHubCopy.__init__
    mod._GitHubCopy.__init__ = lambda self, *a: (init(self, *a), seen.append(self))[0]
    try:
        run(work)
    finally:
        mod._GitHubCopy.__init__ = init
    assert git(remote, "ls-tree", "-r", "--name-only", "main").split("\n") == ["brief.md", "ledger.txt", "made elsewhere"]


def _commit(folder, name, *push):
    _write(name, "x")(folder)
    git(folder, "add", "."), git(folder, "commit", "--quiet", "-m", name)
    if push:
        git(folder, "push", "--quiet", "origin", *push)


def test_only_the_chosen_branch_is_saved(github):
    run, remote, _ = github

    def work(folder):
        _commit(folder, "brief.md", "HEAD")
        git(folder, "checkout", "--quiet", "-B", "main", "origin/main"), _commit(folder, "state.json", "HEAD:main")
        git(folder, "checkout", "--quiet", "-b", "demo"), _commit(folder, "demo.md", "HEAD")
    result = run(work, repository_branch="drafts")
    assert result["result_branches"] == ["drafts"] and git(remote, "log", "-1", "--format=%s", "drafts") == "brief.md"
    assert git(remote, "log", "-1", "--format=%s", "main") == "first"
    assert git(remote, "for-each-ref", "--format=%(refname:short)").split("\n") == ["drafts", "main"]
    assert any("only branch drafts was chosen" in s and "demo, main" in s for s in run.said)
    assert run(work)["result_branches"] == ["demo", "main"]  # without a chosen one: everything it pushed


@pytest.mark.parametrize("exists", [False, True])
@pytest.mark.parametrize("own", ["main", "demo"])
def test_work_made_on_another_branch_goes_to_the_chosen_one(github, exists, own):
    run, remote, other = github
    if exists:
        git(other, "push", "--quiet", "origin", "HEAD:drafts")

    def work(folder):
        git(folder, "checkout", "--quiet", "-B", own), _commit(folder, "brief.md", "HEAD")
    assert run(work, repository_branch="drafts")["result_branches"] == ["drafts"]
    assert git(remote, "show", "drafts:brief.md") == "x"
    assert git(remote, "for-each-ref", "--format=%(refname:short)").split("\n") == ["drafts", "main"]
    assert git(remote, "log", "-1", "--format=%s", "main") == "first"


def test_committed_on_the_chosen_branch_and_then_gone_elsewhere(github):
    run, remote, _ = github

    def work(folder):
        _commit(folder, "brief.md")
        git(folder, "checkout", "--quiet", "main")
    assert run(work, repository_branch="drafts")["result_branch"] == "drafts"
    assert git(remote, "show", "drafts:brief.md") == "x"


def test_work_that_cannot_go_to_the_chosen_branch_is_said(github):
    run, remote, other = github
    git(other, "checkout", "--quiet", "-b", "drafts"), _commit(str(other), "older.md", "HEAD")
    before = git(remote, "for-each-ref")

    def work(folder):
        git(folder, "checkout", "--quiet", "main"), _commit(folder, "brief.md", "HEAD")
    with pytest.raises(RuntimeError, match="its work is on main"):
        run(work, repository_branch="drafts")
    assert git(remote, "for-each-ref") == before


# ── pull requests ──

@pytest.fixture
def pulls(mod, github, monkeypatch):
    """(run, the repository, a folder of somebody else, what GitHub was asked): GitHub's API over the same repository."""
    import json
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from urllib.parse import parse_qs, urlsplit
    run, remote, other = github
    asked, kept, refuse = [], {}, []

    class Api(BaseHTTPRequestHandler):
        def _do(self):
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or "null")
            url = urlsplit(self.path)
            asked.append((self.command, url.path, body, self.headers["Authorization"]))
            code, said = 200, None
            if refuse and (self.command, url.path) == refuse[0][:2]:
                code, said = refuse.pop(0)[2:]
            elif self.command == "GET":
                head = parse_qs(url.query)["head"][0].split(":", 1)[1]
                said = [p for p in kept.values() if p["head"] == head and p["open"]]
            elif self.command == "POST":
                n = len(kept) + 1
                git(remote, "rev-parse", body["head"])  # it is there already
                code, said = 201, kept.setdefault(n, {**body, "number": n, "html_url": f"https://github.com/me/briefs/pull/{n}", "open": True})
            elif self.command == "PATCH":
                said = kept[int(url.path.rsplit("/", 1)[1])]
                said.update(body)
            else:
                pull = kept[int(url.path.split("/")[-2])]
                assert body["sha"] == git(remote, "rev-parse", pull["head"])
                tree = git(remote, "merge-tree", "--write-tree", "main", pull["head"])
                git(remote, "update-ref", "refs/heads/main", git(remote, "commit-tree", tree, "-p", "main", "-m", pull["title"]))
                pull["open"], said = False, {"merged": True}
            answer = json.dumps(said).encode()
            self.send_response(code), self.send_header("Content-Length", str(len(answer))), self.end_headers(), self.wfile.write(answer)
        do_GET = do_POST = do_PATCH = do_PUT = _do

        def log_message(self, *_):
            pass
    server = HTTPServer(("127.0.0.1", 0), Api)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    real = mod._GitHubCopy.__init__

    def init(self, step, context):
        real(self, step, context)
        self.api = f"http://127.0.0.1:{server.server_port}"
    monkeypatch.setattr(mod._GitHubCopy, "__init__", init)
    desks, opened = [], mod._PullRequestTools.__init__
    monkeypatch.setattr(mod._PullRequestTools, "__init__", lambda self, copy: (opened(self, copy), desks.append(self))[0])
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)

    def tool(name, **given):
        return _ask(desks[-1].url, "tools/call", {"name": name, "arguments": given})["result"]
    yield SimpleNamespace(run=run, remote=remote, other=other, asked=asked, refuse=refuse, desks=desks, tool=tool)
    server.shutdown(), server.server_close()


def _ask(url, method, params=None):
    import json
    from urllib.request import Request, urlopen
    with urlopen(Request(url, data=json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}).encode()), timeout=60) as r:
        return json.loads(r.read())


def test_a_branch_a_pull_request_and_a_merge(pulls):
    """What a nightly task does: a branch, a pull request, a merge once it is ready, and a note on main afterwards."""
    def work(folder):
        git(folder, "checkout", "--quiet", "-b", "claude/demo-shop")
        _commit(folder, "demo.md", "HEAD")
        said = pulls.tool("open_pull_request", title="Demo: Shop", body="What to click")
        assert not said["isError"] and "pull/1" in said["content"][0]["text"]
        _meanwhile(pulls.other, "theirs.txt", "y")
        _commit(folder, "fixed.md", "HEAD")  # after it was opened
        assert "Merged" in pulls.tool("merge_pull_request")["content"][0]["text"]
        git(folder, "checkout", "--quiet", "main"), git(folder, "pull", "--quiet")
        assert os.path.exists(os.path.join(folder, "fixed.md")) and os.path.exists(os.path.join(folder, "theirs.txt"))
        _write("ledger.txt", "https://github.com/me/briefs/pull/1")(folder)
    result = pulls.run(work, repository_pull_requests="merge")
    assert git(pulls.remote, "log", "--format=%s", "main").split("\n") == ["The brief", "Demo: Shop", "meanwhile", "first"]
    assert git(pulls.remote, "show", "main:ledger.txt").endswith("pull/1")
    assert (result["pull_request_url"], result["pull_request_state"]) == ("https://github.com/me/briefs/pull/1", "merged")
    assert result["result_branches"] == ["claude/demo-shop", "main"]
    assert {token for *_, token in pulls.asked} == {"Bearer made-up-token"}


def test_the_sign_in_of_this_machine_is_not_a_way_around(pulls):
    """An empty helper after the ones of the machine clears them."""
    def work(folder):
        assert git(folder, "config", "--local", "--get-all", "credential.helper") == ""
        asked = subprocess.run(["git", "-c", "core.askPass=", "credential", "fill"], cwd=folder, input="protocol=https\nhost=github.com\n\n", capture_output=True, text=True,
                               encoding="utf-8", env={**os.environ, "GIT_TERMINAL_PROMPT": "0", "GIT_ASKPASS": "", "SSH_ASKPASS": ""})
        assert asked.returncode and "password" not in asked.stdout
    pulls.run(work, repository_pull_requests="open")


def test_only_opened(pulls):
    def work(folder):
        names = [t["name"] for t in _ask(pulls.desks[-1].url, "tools/list")["result"]["tools"]]
        assert names == ["open_pull_request"] and "a person does that" in pulls.desks[-1].note
        _commit(folder, "demo.md", "HEAD")
        pulls.tool("open_pull_request", title="One", body="")
        pulls.tool("open_pull_request", title="Two", body="")
        assert pulls.tool("merge_pull_request")["isError"]
    result = pulls.run(work, repository_branch="demo", repository_pull_requests="open")
    assert result["pull_request_state"] == "open" and result["result_branches"] == ["demo"]
    assert [a[0] for a in pulls.asked] == ["GET", "POST", "GET", "PATCH"]
    assert git(pulls.remote, "log", "-1", "--format=%s", "main") == "first"


def test_a_merge_github_refuses_leaves_it_open(pulls):
    path = "/repos/me/briefs/pulls/1/merge"
    pulls.refuse += [("PUT", path, 405, {"message": "Squash merges are not allowed on this repository."})]
    pulls.refuse += [("PUT", path, 405, {"message": "At least 1 approving review is required"})] * 3

    def work(folder):
        git(folder, "checkout", "--quiet", "-b", "demo"), _commit(folder, "demo.md", "HEAD")
        pulls.tool("open_pull_request", title="One", body="")
        said = pulls.tool("merge_pull_request")
        assert said["isError"] and "still open" in said["content"][0]["text"] and "approving review" in said["content"][0]["text"]
    assert pulls.run(work, repository_pull_requests="merge")["pull_request_state"] == "open"
    assert [a[2]["merge_method"] for a in pulls.asked if a[0] == "PUT"] == ["squash", "merge", "merge", "merge"]


def test_main_that_moved_on_and_was_not_pulled(pulls):
    def work(folder):
        git(folder, "checkout", "--quiet", "-b", "demo"), _commit(folder, "demo.md", "HEAD")
        pulls.tool("open_pull_request", title="One", body=""), pulls.tool("merge_pull_request")
        git(folder, "checkout", "--quiet", "main"), _commit(folder, "note.md")
    pulls.run(work, repository_pull_requests="merge")
    assert git(pulls.remote, "log", "--format=%s", "main").split("\n") == ["note.md", "One", "first"]


def test_what_cannot_be_a_pull_request(pulls):
    def work(folder):
        assert "branch of its own" in pulls.tool("open_pull_request", title="One", body="")["content"][0]["text"]
        assert "no pushed branch" in pulls.tool("open_pull_request", title="One", body="", branch="nope")["content"][0]["text"]
        assert "Open the pull request first" in pulls.tool("merge_pull_request")["content"][0]["text"]
        assert pulls.tool("delete_repository")["isError"]
        from urllib.error import HTTPError
        with pytest.raises(HTTPError):
            _ask(pulls.desks[-1].url[:-1], "tools/list")
    pulls.run(work, repository_pull_requests="merge")
    assert not pulls.asked
    with pytest.raises(ValueError, match="can't open pull requests"):
        pulls.run(work, repository_pull_requests="open", github_token_env_var=None)


def test_every_agent_gets_the_tools(mod):
    desk = SimpleNamespace(name="github_pull_requests", url="http://127.0.0.1:1/x")
    for op in ("claude_code", "opencode", "codex", "vibe", "hermes"):
        assert mod._claude_code_servers({"op": op, "_pull_requests": desk}, None, op)["github_pull_requests"]["url"] == desk.url

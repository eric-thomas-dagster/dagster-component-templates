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

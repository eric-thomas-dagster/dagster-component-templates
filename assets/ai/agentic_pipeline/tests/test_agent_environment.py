"""`env_vars`, `setup_command` and `allowed_domains`: what an agent's program gets to work with."""
import os
import shutil
import subprocess
import sys
from types import SimpleNamespace

import pytest

bash = pytest.mark.skipif(not shutil.which("git") if os.name == "nt" else not shutil.which("bash"), reason="needs bash")


@pytest.fixture
def context():
    said = []
    return SimpleNamespace(log=SimpleNamespace(info=said.append, warning=said.append), said=said)


def _step(**more):
    return {"id": "build", "op": "claude_code", **more}


def test_it_gets_all_variables_unless_some_are_named(mod, monkeypatch):
    monkeypatch.setenv("DEPLOY_TOKEN", "made-up-1")
    monkeypatch.setenv("OTHER_TOKEN", "made-up-2")
    assert {"DEPLOY_TOKEN", "OTHER_TOKEN"} <= set(mod._agent_env(_step()))
    some = mod._agent_env(_step(env_vars=["DEPLOY_TOKEN"]))
    assert some["DEPLOY_TOKEN"] == "made-up-1" and "OTHER_TOKEN" not in some
    assert any(k.upper() == "PATH" for k in some)
    assert not {"DEPLOY_TOKEN", "OTHER_TOKEN"} & set(mod._agent_env(_step(env_vars=[])))


def test_a_named_variable_without_a_value_stops_it(mod, monkeypatch):
    monkeypatch.delenv("DEPLOY_TOKEN", raising=False)
    with pytest.raises(ValueError, match="DEPLOY_TOKEN is in `env_vars` and not set"):
        mod._agent_env(_step(env_vars=["DEPLOY_TOKEN"]))


def test_a_program_still_starts_with_no_variables(mod):
    done = subprocess.run([sys.executable, "-c", "import socket, ssl, tempfile; print('ok')"], env=mod._agent_env(_step(env_vars=[])), capture_output=True, text=True, encoding="utf-8")
    assert done.stdout.strip() == "ok", done.stderr


@bash
def test_setup_runs_in_the_folder_with_the_same_variables(mod, tmp_path, context, monkeypatch):
    monkeypatch.setenv("DEPLOY_TOKEN", "made-up-1")
    monkeypatch.setenv("OTHER_TOKEN", "made-up-2")
    mod._prepare(_step(env_vars=["DEPLOY_TOKEN"], setup_command='echo "$DEPLOY_TOKEN/$OTHER_TOKEN" > made.txt\necho second >> made.txt'), str(tmp_path), context)
    assert (tmp_path / "made.txt").read_text(encoding="utf-8").split() == ["made-up-1/", "second"]


@bash
def test_setup_that_fails_says_why_and_hides_keys(mod, tmp_path, context, monkeypatch):
    monkeypatch.setenv("DEPLOY_TOKEN", "made-up-1")
    with pytest.raises(RuntimeError) as e:
        mod._prepare(_step(env_vars=["DEPLOY_TOKEN"], setup_command='echo "no such thing: $DEPLOY_TOKEN"\nfalse\ntouch after'), str(tmp_path), context)
    assert "no such thing: …" in str(e.value) and "made-up-1" not in str(e.value) and "ended with 1" in str(e.value)
    assert not (tmp_path / "after").exists()


@bash
def test_setup_has_a_time_limit(mod, tmp_path, context):
    with pytest.raises(RuntimeError, match="wasn't done after 1 seconds"):
        mod._prepare(_step(setup_command="sleep 4", timeout_seconds=1), str(tmp_path), context)


def test_websites_for_reading_pages(mod):
    allowed, limits = mod._claude_code_limits(_step(allowed_domains=["https://Docs.dagster.io/guides", "*.pypi.org"]), ["WebSearch", "WebFetch", "Read"])
    assert allowed == ["WebSearch", "Read", "WebFetch(domain:docs.dagster.io)", "WebFetch(domain:*.pypi.org)"] and limits is None
    assert mod._claude_code_limits(_step(allowed_domains=[]), ["WebFetch", "Read"]) == (["Read"], None)
    assert mod._claude_code_limits(_step(), ["WebFetch", "Bash"]) == (["WebFetch", "Bash"], None)
    with pytest.raises(ValueError, match="takes names like"):
        mod._claude_code_limits(_step(allowed_domains=["*"]), ["WebFetch"])


def test_websites_for_commands_never_run_without_the_limit(mod, monkeypatch, tmp_path):
    step = _step(allowed_domains=["pypi.org"], _origin=str(tmp_path))
    monkeypatch.setattr(mod.os, "name", "posix")
    sandbox = mod._claude_code_limits(step, ["Bash(uv *)"])[1]["sandbox"]
    assert sandbox["enabled"] and sandbox["failIfUnavailable"] and sandbox["allowUnsandboxedCommands"] is False
    assert sandbox["network"] == {"allowedDomains": ["pypi.org"], "strictAllowlist": True} and str(tmp_path) in sandbox["filesystem"]["allowWrite"]
    monkeypatch.setattr(mod.os, "name", "nt")
    with pytest.raises(ValueError, match="on Windows nothing can keep"):
        mod._claude_code_limits(step, ["Bash(uv *)"])


@pytest.mark.skipif(os.name != "nt" or not shutil.which("git"), reason="Git for Windows")
@pytest.mark.parametrize("folder", ["cmd", "bin", os.path.join("mingw64", "bin")])
def test_bash_is_found_from_any_of_gits_folders(mod, monkeypatch, tmp_path, folder):
    monkeypatch.delenv("CLAUDE_CODE_GIT_BASH_PATH", raising=False)
    for d in ("bin", folder):
        (tmp_path / d).mkdir(parents=True, exist_ok=True)
    (tmp_path / "bin" / "bash.exe").write_text("", encoding="utf-8")
    monkeypatch.setattr(shutil, "which", lambda name: str(tmp_path / folder / "git.exe"))
    assert mod._shell_for("x")[0] == str(tmp_path / "bin" / "bash.exe")


@pytest.mark.parametrize("said", [
    "Exit code 1\nbwrap: No permissions to create a new namespace, likely because the kernel does not allow it.",
    "Exit code 1\napply-seccomp: write /proc/self/setgroups: Permission denied",
    "Error: sandbox required but unavailable: bubblewrap (bwrap) not installed",
])
def test_a_machine_that_cannot_keep_commands_to_websites_says_so(mod, said):
    with pytest.raises(RuntimeError, match="can't keep the agent's commands to `allowed_domains`"):
        mod._no_wall(said)
    mod._no_wall("curl: (56) CONNECT tunnel failed, response 403")
    mod._no_wall("Setting up bubblewrap (0.9.0) ...")

import os
"""skill_run end to end with GitHub and the Blob store faked: the skill is a local folder, the commands a tiny script
that reads its input, fields and secrets and writes a status file, a report and a result."""
import json
import shutil
import sys
import types

import pytest

SCRIPT = r'''
import json, os, sys, pathlib
inp, work = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
names = sorted(p.name for p in inp.rglob("*") if p.is_file())
(work / "status.json").write_text(json.dumps({"phase": "working", "message": "read input", "log": ["saw " + ",".join(names)]}))
env = {k: v for k, v in os.environ.items() if k.startswith(("SKILL_", "LEAK"))}
(work / "report.json").write_text(json.dumps({"counts": {"converted": len(names), "failed": 0},
    "rows": [{"pipeline": n, "status": "converted"} for n in names], "env": env}))
(work / "result.zip").write_bytes(b"PK-result")
'''


class FakeBlob:
    def __init__(self):
        self.store, self.deleted = {}, []

    def get_blob(self, path, access=None):
        assert access == "private"
        return types.SimpleNamespace(body=self.store[path])

    def put_blob(self, path, body, access=None, allow_overwrite=False):
        assert access == "private"
        self.store[path] = body

    def delete_blob(self, path):
        self.deleted += path if isinstance(path, list) else [path]

    def query_blobs(self, prefix=""):
        return []


@pytest.fixture()
def setup(mod, tmp_path, monkeypatch):
    if not shutil.which("uv"):
        pytest.skip("uv not installed")
    skill = tmp_path / "skillrepo"
    (skill / "skills" / "demo").mkdir(parents=True)
    (skill / "skills" / "demo" / "run.py").write_text(SCRIPT, encoding="utf-8")

    def fake_fetch(self, repo, ref, dest, headers):
        shutil.copytree(skill, dest)
        return "a" * 40

    blob = FakeBlob()
    blob.store["tool/in/me/1/dags.zip"] = b"zipbytes"
    monkeypatch.setattr(mod.SkillRunComponent, "_fetch_github", fake_fetch)
    monkeypatch.setattr(mod.SkillRunComponent, "_blob", lambda self: blob)
    monkeypatch.setenv("SKILL_RUN_SECRET_KEY", "k" * 32)
    monkeypatch.setenv("LEAK_ME", "should-not-pass")
    return blob


def _component(mod, **kw):
    args = dict(asset_name="demo_tool", skill_repo="o/r", skill_path="skills/demo", python_version=f"{sys.version_info[0]}.{sys.version_info[1]}",
                commands=[["{python}", "{skill}/run.py", "{input}", "{work}"]])
    args.update(kw)
    return mod.SkillRunComponent(**args)


def _materialize(mod, comp, config):
    import dagster as dg
    defs = comp.build_defs(None)
    asset = list(defs.assets)[0]
    return dg.materialize([asset], run_config={"ops": {"demo_tool": {"config": config}}}, raise_on_error=False)


def test_secrets_roundtrip(mod):
    tok = mod.encrypt_secrets({"github_token": "x1"}, "key")
    assert "x1" not in tok and mod.decrypt_secrets(tok, "key") == {"github_token": "x1"}
    with pytest.raises(Exception):
        mod.decrypt_secrets(tok, "other")


def test_run_upload_end_to_end(mod, setup):
    blob = setup
    secrets = mod.encrypt_secrets({"api key": "s3cret"}, "k" * 32)
    res = _materialize(mod, _component(mod), {"input": "tool/in/me/1/dags.zip", "fields": json.dumps({"tool": "airflow"}),
                                             "secrets": secrets, "requested_by": "a@b.c"})
    assert res.success
    mat = res.asset_materializations_for_node("demo_tool")[0]
    md = mat.metadata
    assert md["skill_commit"].value == "a" * 40
    rep = md["report"].value
    assert rep["counts"]["converted"] == 1 and rep["rows"][0]["pipeline"] == "dags.zip"
    assert rep["env"]["SKILL_FIELD_TOOL"] == "airflow" and rep["env"]["SKILL_SECRET_API_KEY"] == "s3cret"
    assert rep["env"]["SKILL_COMMIT"] == "a" * 40 and "LEAK_ME" not in rep["env"]
    assert md["count_converted"].value == 1
    run_id = res.run_id
    assert blob.store[f"tool/out/{run_id}/result.zip"] == b"PK-result"
    assert md["result_pathname"].value == f"tool/out/{run_id}/result.zip"
    assert "tool/in/me/1/dags.zip" in blob.deleted                 # the upload is gone once downloaded


def test_failed_command_without_result_fails(mod, setup):
    comp = _component(mod, commands=[["{python}", "-c", "import sys; sys.exit(3)"]])
    res = _materialize(mod, comp, {"input": "tool/in/me/1/dags.zip"})
    assert not res.success


def test_secrets_without_key_fail(mod, setup, monkeypatch):
    monkeypatch.delenv("SKILL_RUN_SECRET_KEY")
    res = _materialize(mod, _component(mod), {"input": "", "secrets": "abc"})
    assert not res.success


def test_bad_input_rejected(mod, setup):
    res = _materialize(mod, _component(mod), {"input": "file:///etc/passwd"})
    assert not res.success


def test_progress_lines(mod):
    f = mod.SkillRunComponent._progress_line
    assert f(41.6) == "progress: 42%" and f(150) == "progress: 100%" and f({"done": 3, "total": 10}) == "progress: 3/10"
    assert f(None) is None and f(True) is None and f({"done": 1, "total": 0}) is None


ANALYZER = ("import json, pathlib, sys; w = pathlib.Path(sys.argv[1]); "
            "(w / 'report.json').write_text(json.dumps({'title': 'Data profile', 'summary': 'One file, 3 columns.', "
            "'checks': [{'name': 'schema', 'passed': True}], 'rows': [{'column': 'a', 'status': 'ok'}]})); "
            "(w / 'result.zip').write_bytes(b'html')")


def test_job_without_a_skill_repo(mod, setup):
    """Not every tool is a skill: an analyzer from `packages` or an inline script, no repo fetched."""
    comp = _component(mod, skill_repo=None, skill_path="", commands=[["{python}", "-c", ANALYZER, "{work}"]])
    res = _materialize(mod, comp, {"input": "tool/in/me/1/dags.zip"})
    assert res.success
    md = res.asset_materializations_for_node("demo_tool")[0].metadata
    assert "skill_commit" not in md and md["report"].value["checks"][0]["name"] == "schema"


def test_repo_placeholders_need_a_repo(mod):
    with pytest.raises(ValueError, match="skill_repo is not set"):
        _component(mod, skill_repo=None).build_defs(None)


def test_url_passed_through_when_not_fetched(mod, setup):
    """A video page or an API URL: the command gets the URL itself and fetches it its own way (yt-dlp, a client)."""
    script = ("import json, os, pathlib, sys; w = pathlib.Path(sys.argv[2]); "
              "(w / 'report.json').write_text(json.dumps({'url_arg': sys.argv[1], 'url_env': os.environ['SKILL_INPUT_URL']}))")
    comp = _component(mod, skill_repo=None, skill_path="", fetch_url_input=False, result_file=None,
                      commands=[["{python}", "-c", script, "{input_url}", "{work}"]])
    res = _materialize(mod, comp, {"input": "https://www.youtube.com/watch?v=abc"})
    assert res.success
    md = res.asset_materializations_for_node("demo_tool")[0].metadata
    assert md["report"].value == {"url_arg": "https://www.youtube.com/watch?v=abc", "url_env": "https://www.youtube.com/watch?v=abc"}
    assert md["input"].value == {"kind": "url_passed", "url": "https://www.youtube.com/watch?v=abc"}


def test_python_version_number_from_yaml(mod):
    assert _component(mod, python_version=3.12).python_version == "3.12"


def test_python_downloads_allowed_for_the_run_env(mod, setup, monkeypatch):
    """A code-location image may set UV_PYTHON_DOWNLOADS=0; the run's own virtualenv still gets its Python."""
    monkeypatch.setenv("UV_PYTHON_DOWNLOADS", "0")
    monkeypatch.setenv("UV_PROJECT_ENVIRONMENT", "/app/.venv")
    seen = []
    real = mod.subprocess.run

    def spy(cmd, *a, **kw):
        if len(cmd) > 1 and cmd[1] == "venv":
            seen.append(kw.get("env") or {})
        return real(cmd, *a, **kw)

    monkeypatch.setattr(mod.subprocess, "run", spy)
    res = _materialize(mod, _component(mod), {"input": "tool/in/me/1/dags.zip"})
    assert res.success and seen
    assert seen[0]["UV_PYTHON_DOWNLOADS"] == "automatic" and "UV_PROJECT_ENVIRONMENT" not in seen[0]


def test_work_dir_override_and_fallback(mod, tmp_path, monkeypatch):
    monkeypatch.delenv("SKILL_RUN_WORK_DIR", raising=False)
    picked = mod.pick_work_dir()
    assert os.path.isdir(picked) and os.access(picked, os.W_OK)
    monkeypatch.setenv("SKILL_RUN_WORK_DIR", str(tmp_path))
    assert mod.pick_work_dir() == str(tmp_path)


def test_caches_live_under_the_run_dir(mod, setup, tmp_path):
    script = "import json, os, pathlib, sys; w = pathlib.Path(sys.argv[1]); (w / 'report.json').write_text(json.dumps({k: os.environ.get(k, '') for k in ('UV_CACHE_DIR', 'TMPDIR')}))"
    comp = _component(mod, work_dir=str(tmp_path), result_file=None, commands=[["{python}", "-c", script, "{work}"]])
    res = _materialize(mod, comp, {"input": "tool/in/me/1/dags.zip"})
    assert res.success
    rep = res.asset_materializations_for_node("demo_tool")[0].metadata["report"].value
    assert all(v.startswith(str(tmp_path)) for v in rep.values()), rep


# --- agent mode: a fake Anthropic client plays Claude's turns; the shell and editor calls run for real ---------------

class _Block(types.SimpleNamespace):
    pass


def _tool(name, inp, i):
    return _Block(type="tool_use", name=name, input=inp, id=f"t{i}")


def _text(t):
    return _Block(type="text", text=t)


class FakeAnthropic:
    """Each turn is a function of the messages so far, returning (content, stop_reason)."""
    calls = []

    def __init__(self, turns):
        self.turns = list(turns)
        test = self

        class _Stream:
            def __init__(self, kw):
                self.kw = kw

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def get_final_message(self):
                test.calls.append(self.kw)
                content, stop = test.turns.pop(0)(self.kw["messages"])
                return types.SimpleNamespace(content=content, stop_reason=stop,
                                             usage=types.SimpleNamespace(input_tokens=100, output_tokens=10,
                                                                         cache_read_input_tokens=0, cache_creation_input_tokens=0))

        self.beta = types.SimpleNamespace(messages=types.SimpleNamespace(stream=lambda **kw: _Stream(kw)))


def _install_fake(monkeypatch, turns):
    FakeAnthropic.calls = []
    fake = types.ModuleType("anthropic")
    fake.Anthropic = lambda **kw: FakeAnthropic(turns)
    monkeypatch.setitem(sys.modules, "anthropic", fake)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-test-not-real")


def _results(messages):
    return {r["tool_use_id"]: r for r in messages[-1]["content"]}


@pytest.fixture()
def skill_md(setup, tmp_path):
    (tmp_path / "skillrepo" / "skills" / "demo" / "SKILL.md").write_text("# Demo skill\nWrite a report.\n", encoding="utf-8")
    return setup


def test_agent_mode_follows_the_skill(mod, skill_md, monkeypatch):
    if not shutil.which("bash"):
        pytest.skip("bash not installed")
    seen = {}

    def turn1(msgs):
        seen["task"] = msgs[0]["content"]
        return [_text("Reading the skill."),
                _tool("bash", {"command": "cd sub 2>/dev/null || mkdir sub && cd sub; pwd; env | grep -c ANTHROPIC || true"}, 1),
                _tool("str_replace_based_edit_tool", {"command": "view", "path": "../../etc/passwd"}, 2)], "tool_use"

    def turn2(msgs):
        r = _results(msgs)
        seen["bash"], seen["escape"] = r["t1"]["content"], r["t2"]
        return [_tool("bash", {"command": "pwd"}, 3),
                _tool("str_replace_based_edit_tool", {"command": "create", "path": "work/report.json",
                                                      "file_text": json.dumps({"counts": {"done": 1}, "rows": [{"name": "x", "status": "done"}]})}, 4)], "tool_use"

    def turn3(msgs):
        seen["pwd2"] = _results(msgs)["t3"]["content"]
        return [_text("Done: wrote the report.")], "end_turn"

    _install_fake(monkeypatch, [turn1, turn2, turn3])
    comp = _component(mod, mode="agent", commands=[], result_file=None)
    res = _materialize(mod, comp, {"input": "tool/in/me/1/dags.zip", "fields": json.dumps({"tool": "airflow"})})
    assert res.success
    md = res.asset_materializations_for_node("demo_tool")[0].metadata
    assert "SKILL.md" in seen["task"] and '"tool": "airflow"' in seen["task"]
    assert seen["bash"].splitlines()[-1].strip() == "0"                 # the API key never reaches the shell
    assert seen["escape"].get("is_error") and "outside" in seen["escape"]["content"]
    assert seen["pwd2"].strip().endswith("/sub")                         # the shell keeps its state between commands
    assert md["report"].value["counts"]["done"] == 1 and md["count_done"].value == 1
    agent = md["agent"].value
    assert agent["stop"] == "end_turn" and agent["turns"] == 3 and agent["summary"] == "Done: wrote the report."
    kw = FakeAnthropic.calls[0]
    assert kw["model"] == "claude-opus-5-5" and {t["name"] for t in kw["tools"]} == {"bash", "str_replace_based_edit_tool"}
    assert kw["extra_body"]["fallbacks"] == "default" and kw["output_config"] == {"effort": "high"}
    assert "sk-test" not in json.dumps(kw["messages"][0]) and "sk-test" not in kw["system"]


def test_script_then_agent_gets_the_scripts_results(mod, skill_md, monkeypatch):
    seen = {}

    def turn1(msgs):
        seen["task"] = msgs[0]["content"]
        return [_text("Nothing left to finish.")], "end_turn"

    _install_fake(monkeypatch, [turn1])
    comp = _component(mod, mode="script_then_agent", agent_tools=["editor"])
    res = _materialize(mod, comp, {"input": "tool/in/me/1/dags.zip"})
    assert res.success
    assert "already ran" in seen["task"] and "report.json" in seen["task"] and '"exit_code": 0' in seen["task"]
    md = res.asset_materializations_for_node("demo_tool")[0].metadata
    assert md["count_converted"].value == 1 and md["agent"].value["stop"] == "end_turn"


def test_agent_toggle_field_off_skips_the_agent(mod, skill_md, monkeypatch):
    _install_fake(monkeypatch, [])
    comp = _component(mod, mode="script_then_agent", agent_toggle_field="use_claude")
    res = _materialize(mod, comp, {"input": "tool/in/me/1/dags.zip", "fields": json.dumps({"use_claude": "false"})})
    assert res.success and FakeAnthropic.calls == []
    assert "agent" not in res.asset_materializations_for_node("demo_tool")[0].metadata


def test_agent_without_key_keeps_the_script_result(mod, skill_md, monkeypatch):
    _install_fake(monkeypatch, [])
    monkeypatch.delenv("ANTHROPIC_API_KEY")
    res = _materialize(mod, _component(mod, mode="script_then_agent"), {"input": "tool/in/me/1/dags.zip"})
    assert res.success
    md = res.asset_materializations_for_node("demo_tool")[0].metadata
    assert md["agent"].value["stop"] == "error" and "ANTHROPIC_API_KEY" in md["agent"].value["error"]
    assert md["result_pathname"].value.endswith("result.zip")


def test_agent_budget_stops_the_loop(mod, skill_md, monkeypatch):
    loop = lambda msgs: ([_tool("str_replace_based_edit_tool", {"command": "view", "path": "."}, len(msgs))], "tool_use")
    _install_fake(monkeypatch, [loop] * 10)
    comp = _component(mod, mode="script_then_agent", agent_max_turns=3)
    res = _materialize(mod, comp, {"input": "tool/in/me/1/dags.zip"})
    assert res.success and res.asset_materializations_for_node("demo_tool")[0].metadata["agent"].value["stop"] == "max_turns"
    assert len(FakeAnthropic.calls) == 3


def test_agent_mode_config_checks(mod):
    with pytest.raises(ValueError):
        mod.SkillRunComponent(asset_name="a", mode="script").build_defs(None)
    with pytest.raises(ValueError):
        mod.SkillRunComponent(asset_name="a", mode="agent").build_defs(None)
    mod.SkillRunComponent(asset_name="a", mode="agent", skill_repo="o/r").build_defs(None)


def test_missing_companion_skill_is_skipped(mod, skill_md, monkeypatch):
    seen = {}

    def turn1(msgs):
        seen["task"] = msgs[0]["content"]
        return [_text("Done.")], "end_turn"

    _install_fake(monkeypatch, [turn1])
    comp = _component(mod, mode="script_then_agent", agent_extra_skills=["skills/nope", "skills/demo"])
    res = _materialize(mod, comp, {"input": "tool/in/me/1/dags.zip"})
    assert res.success and res.asset_materializations_for_node("demo_tool")[0].metadata["agent"].value["stop"] == "end_turn"
    assert "nope" not in seen["task"] and "Companion skills" in seen["task"]


@pytest.mark.parametrize("agent_secrets,seen_count", [(None, "2"), (["github_token"], "1"), ([], "0")])
def test_agent_secrets_limits_what_the_agent_shell_sees(mod, skill_md, monkeypatch, agent_secrets, seen_count):
    if not shutil.which("bash"):
        pytest.skip("bash not installed")
    seen = {}

    def turn1(msgs):
        seen["task"] = msgs[0]["content"]
        return [_tool("bash", {"command": "env | grep -c '^SKILL_SECRET_' || true"}, 1)], "tool_use"

    def turn2(msgs):
        seen["bash"] = _results(msgs)["t1"]["content"]
        return [_text("Done.")], "end_turn"

    _install_fake(monkeypatch, [turn1, turn2])
    comp = _component(mod, mode="agent", commands=[], result_file=None, agent_secrets=agent_secrets)
    secrets = mod.encrypt_secrets({"github_token": "gh-x", "dbt_cloud_token": "dbt-x"}, "k" * 32)
    res = _materialize(mod, comp, {"input": "tool/in/me/1/dags.zip", "secrets": secrets})
    assert res.success
    assert seen["bash"].splitlines()[-1].strip() == seen_count
    assert ("SKILL_SECRET_DBT_CLOUD_TOKEN" in seen["task"]) == (agent_secrets is None)

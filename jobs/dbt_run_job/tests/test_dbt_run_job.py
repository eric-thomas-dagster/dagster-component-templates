"""dbt_run_job runs dbt through the inlined shared dbt CLI block (same code as
resources/dbt_command_resource). subprocess.Popen is faked: no dbt install needed."""
import importlib.util
import json
import os
import pathlib

import pytest

_spec = importlib.util.spec_from_file_location("_dbt_run_job_component", pathlib.Path(__file__).resolve().parent.parent / "component.py")
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


class FakePopen:
    calls = []
    exit_code = 0

    def __init__(self, cmd, cwd=None, env=None, **kwargs):
        FakePopen.calls.append({"cmd": cmd, "cwd": cwd})
        self.stdout = iter(["Running with dbt\n", "Done\n"])
        self.stderr = None
        self.returncode = None
        target = os.path.join(cmd[cmd.index("--project-dir") + 1], "target")
        os.makedirs(target, exist_ok=True)
        with open(os.path.join(target, "run_results.json"), "w", encoding="utf-8") as f:
            json.dump({"elapsed_time": 1.0, "results": [{"unique_id": "model.demo.a", "status": "success"}]}, f)

    def wait(self):
        self.returncode = FakePopen.exit_code
        return self.returncode

    def kill(self):
        pass


@pytest.fixture()
def project(monkeypatch, tmp_path):
    import subprocess

    FakePopen.calls = []
    FakePopen.exit_code = 0
    monkeypatch.setattr(subprocess, "Popen", FakePopen)
    (tmp_path / "dbt_project.yml").write_text("name: demo\n", encoding="utf-8")
    return tmp_path


def _run(component):
    job = component.build_defs(None).jobs[0]
    return job.execute_in_process(raise_on_error=False)


def test_job_uses_shared_dbt_implementation(project):
    comp = mod.DbtRunJobComponent(
        job_name="nightly_dbt", project_dir=str(project), command="build", select="tag:daily",
        exclude="tag:slow", target="prod", full_refresh=True, vars={"day": "2026-01-01"},
    )
    result = _run(comp)
    assert result.success
    (call,) = FakePopen.calls
    cmd = call["cmd"]
    assert cmd[:2] == ["dbt", "build"]
    assert cmd[cmd.index("--project-dir") + 1] == os.path.abspath(str(project))
    assert cmd[cmd.index("--select") + 1] == "tag:daily"
    assert cmd[cmd.index("--exclude") + 1] == "tag:slow"
    assert cmd[cmd.index("--target") + 1] == "prod"
    assert "--full-refresh" in cmd
    assert json.loads(cmd[cmd.index("--vars") + 1]) == {"day": "2026-01-01"}
    assert mod.build_dbt_args.__module__ == mod.__name__  # inlined, no other file loaded


def test_source_runs_source_freshness(project):
    result = _run(mod.DbtRunJobComponent(job_name="fresh", project_dir=str(project), command="source"))
    assert result.success
    assert FakePopen.calls[0]["cmd"][1:3] == ["source", "freshness"]


def test_nonzero_exit_fails_the_op(project):
    FakePopen.exit_code = 2
    result = _run(mod.DbtRunJobComponent(job_name="broken", project_dir=str(project)))
    assert not result.success
    failure = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"][0]
    assert "exit=2" in failure.event_specific_data.error.message


def test_schedule_is_built():
    defs = mod.DbtRunJobComponent(job_name="j", project_dir="p", schedule="0 2 * * *").build_defs(None)
    assert [s.cron_schedule for s in defs.schedules] == ["0 2 * * *"]

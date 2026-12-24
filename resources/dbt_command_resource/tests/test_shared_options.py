"""The options DbtCommandResource.run gained when it became the one dbt CLI implementation
(shared with dbt_command_asset and dbt_run_job). dry_run / a fake dbtRunner: no dbt needed."""
import json
import sys
import types

import dagster as dg
import pytest


def test_new_flags_default_off_keep_the_old_command(mod, tmp_path):
    res = mod.DbtCommandResource(project_dir=str(tmp_path))
    cmd = res.run(command="run", select="a b", vars={"x": 1}, dry_run=True)["command"].split()
    assert cmd[:2] == ["dbt", "run"]
    for flag in ("--profile", "--selector", "--fail-fast", "--threads", "--args", "--target-path"):
        assert flag not in cmd


def test_profile_selector_fail_fast_threads_and_executable(mod, tmp_path):
    res = mod.DbtCommandResource(project_dir=str(tmp_path))
    out = res.run(
        command="build", profile="analytics", selector="nightly", fail_fast=True, threads=4,
        dbt_executable="/opt/dbt/bin/dbt", dry_run=True,
    )
    cmd = out["command"].split()
    assert cmd[0] == "/opt/dbt/bin/dbt"
    assert cmd[cmd.index("--profile") + 1] == "analytics"
    assert cmd[cmd.index("--selector") + 1] == "nightly"
    assert cmd[cmd.index("--threads") + 1] == "4"
    assert "--fail-fast" in cmd


def test_macro_and_macro_args(mod, tmp_path):
    res = mod.DbtCommandResource(project_dir=str(tmp_path))
    out = res.run(command="run-operation", macro="grant_select", macro_args={"role": "bi"}, dry_run=True)
    assert out["command"].startswith("dbt run-operation grant_select --project-dir")
    assert '--args {"role": "bi"}' in out["command"]


def _fake_dbt_runner(monkeypatch, success=True):
    calls = []

    class Result:
        def __init__(self):
            self.success = success
            self.exception = None if success else RuntimeError("model failed")

    class dbtRunner:
        def invoke(self, args):
            calls.append(args)
            return Result()

    main_mod = types.ModuleType("dbt.cli.main")
    main_mod.dbtRunner = dbtRunner
    monkeypatch.setitem(sys.modules, "dbt", types.ModuleType("dbt"))
    monkeypatch.setitem(sys.modules, "dbt.cli", types.ModuleType("dbt.cli"))
    monkeypatch.setitem(sys.modules, "dbt.cli.main", main_mod)
    return calls


def test_use_dbt_runner_runs_in_process(mod, tmp_path, monkeypatch):
    calls = _fake_dbt_runner(monkeypatch)
    res = mod.DbtCommandResource(project_dir=str(tmp_path))
    out = res.run(command="deps", use_dbt_runner=True, env_vars={"DBT_X": "1"})
    assert out["exit_code"] == 0
    assert calls[0][:2] == ["deps", "--project-dir"]


def test_use_dbt_runner_failure_raises(mod, tmp_path, monkeypatch):
    _fake_dbt_runner(monkeypatch, success=False)
    res = mod.DbtCommandResource(project_dir=str(tmp_path))
    with pytest.raises(dg.Failure, match="exit=1"):
        res.run(command="deps", use_dbt_runner=True)


def test_summarise_dbt_artifact_lists_problems(mod, tmp_path):
    path = tmp_path / "run_results.json"
    path.write_text(json.dumps({"elapsed_time": 2, "results": [
        {"unique_id": "model.a", "status": "success"},
        {"unique_id": "model.b", "status": "error", "message": "boom"},
    ]}), encoding="utf-8")
    summary = mod.summarise_dbt_artifact(str(path))
    assert summary["status_counts"] == {"success": 1, "error": 1}
    assert summary["problems"] == [{"unique_id": "model.b", "status": "error", "message": "boom"}]
    assert mod._parse_run_results(str(tmp_path), ".") == {
        "node_count": 2, "status_counts": {"success": 1, "error": 1}, "elapsed_seconds": 2.0,
    }


def test_build_dbt_args_order(mod):
    args = mod.build_dbt_args(["docs", "generate"], "/p", select=["a", "b"], target_path="out", extra_args=["--quiet"])
    assert args == ["docs", "generate", "--project-dir", "/p", "--select", "a", "b", "--target-path", "out", "--quiet"]

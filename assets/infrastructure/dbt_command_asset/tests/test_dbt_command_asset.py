"""dbt is faked: subprocess.Popen is replaced by a fake process that records the command and (like dbt) writes
target/run_results.json into the project. dbtRunner is faked with a stub dbt.cli.main module."""
import json
import os
import sys
import types

import dagster as dg
import pytest

from .conftest import materialize, metadata_of


class FakePopen:
    calls = []
    exit_code = 0
    output = ["Running with dbt=1.9.0", "Completed successfully"]
    run_results = None

    def __init__(self, cmd, cwd=None, env=None, **kwargs):
        FakePopen.calls.append({"cmd": cmd, "cwd": cwd, "env": env})
        self.stdout = iter(line + "\n" for line in FakePopen.output)
        self.returncode = None
        if FakePopen.run_results is not None:
            target = os.path.join(cwd, "target")
            os.makedirs(target, exist_ok=True)
            name = "sources.json" if "freshness" in cmd else "run_results.json"
            with open(os.path.join(target, name), "w", encoding="utf-8") as f:
                json.dump(FakePopen.run_results, f)

    def wait(self):
        self.returncode = FakePopen.exit_code
        return self.returncode

    def kill(self):
        pass


@pytest.fixture()
def fake_dbt(monkeypatch, tmp_path):
    import subprocess

    FakePopen.calls = []
    FakePopen.exit_code = 0
    FakePopen.output = ["Running with dbt=1.9.0", "Completed successfully"]
    FakePopen.run_results = None
    monkeypatch.setattr(subprocess, "Popen", FakePopen)
    (tmp_path / "dbt_project.yml").write_text("name: demo\n", encoding="utf-8")
    return tmp_path


def _results(*statuses, elapsed=3.5):
    return {
        "elapsed_time": elapsed,
        "results": [
            {"unique_id": f"model.demo.m{i}", "status": s, "message": "boom" if s == "error" else None}
            for i, s in enumerate(statuses)
        ],
    }


def test_build_command_line_and_run_results_metadata(mod, fake_dbt):
    FakePopen.run_results = _results("success", "success", "pass")
    comp = mod.DbtCommandAssetComponent(
        asset_name="marts", command="build", project_dir=str(fake_dbt), profiles_dir="/p", target="prod",
        select="tag:daily +orders", exclude=["tag:slow"], vars={"run_date": "2026-12-12"}, full_refresh=True, threads=4,
        extra_args=["--warn-error"], env={"DBT_ENV_SECRET_X": "1"},
    )
    md = metadata_of(materialize(comp))
    cmd = FakePopen.calls[0]["cmd"]
    assert cmd[:2] == ["dbt", "build"]
    assert cmd[cmd.index("--project-dir") + 1] == str(fake_dbt)
    assert cmd[cmd.index("--select") + 1: cmd.index("--select") + 3] == ["tag:daily", "+orders"]
    assert cmd[cmd.index("--exclude") + 1] == "tag:slow"
    assert json.loads(cmd[cmd.index("--vars") + 1]) == {"run_date": "2026-12-12"}
    assert "--full-refresh" in cmd and cmd[cmd.index("--threads") + 1] == "4" and cmd[-1] == "--warn-error"
    assert cmd[cmd.index("--target") + 1] == "prod" and cmd[cmd.index("--profiles-dir") + 1] == "/p"
    assert FakePopen.calls[0]["cwd"] == str(fake_dbt)
    assert FakePopen.calls[0]["env"]["DBT_ENV_SECRET_X"] == "1"
    assert md["dbt_node_count"].value == 3
    assert md["dbt_status_counts"].value == {"success": 2, "pass": 1}
    assert md["dbt_elapsed_seconds"].value == 3.5
    assert md["exit_code"].value == 0
    assert "Completed successfully" in md["dbt_log_tail"].value


def test_nonzero_exit_fails_and_names_failing_nodes(mod, fake_dbt):
    FakePopen.run_results = _results("success", "error")
    FakePopen.exit_code = 1
    comp = mod.DbtCommandAssetComponent(asset_name="m", command="run", project_dir=str(fake_dbt))
    result = materialize(comp, raise_on_error=False)
    assert not result.success
    failure = [e for e in result.all_events if e.event_type_value == "STEP_FAILURE"][0]
    assert "exited with code 1" in failure.event_specific_data.error.message
    assert "model.demo.m1" in failure.event_specific_data.error.message


def test_stale_run_results_are_ignored(mod, fake_dbt):
    target = fake_dbt / "target"
    target.mkdir()
    (target / "run_results.json").write_text(json.dumps(_results("success")), encoding="utf-8")
    old = 1_000_000_000
    os.utime(target / "run_results.json", (old, old))
    md = metadata_of(materialize(mod.DbtCommandAssetComponent(asset_name="m", command="run", project_dir=str(fake_dbt))))
    assert "dbt_node_count" not in md


def test_run_operation_with_macro_args(mod, fake_dbt):
    comp = mod.DbtCommandAssetComponent(asset_name="m", command="run-operation", macro="grant_select", macro_args={"role": "bi"}, project_dir=str(fake_dbt))
    md = metadata_of(materialize(comp))
    cmd = FakePopen.calls[0]["cmd"]
    assert cmd[1:3] == ["run-operation", "grant_select"]
    assert json.loads(cmd[cmd.index("--args") + 1]) == {"role": "bi"}
    assert "dbt_node_count" not in md  # run-operation's run_results.json is not node execution


def test_source_freshness_summarises_sources_json(mod, fake_dbt):
    FakePopen.run_results = {"elapsed_time": 1.0, "results": [{"unique_id": "source.demo.raw.orders", "status": "pass"}, {"unique_id": "source.demo.raw.users", "status": "warn"}]}
    md = metadata_of(materialize(mod.DbtCommandAssetComponent(asset_name="m", command="dbt source freshness", project_dir=str(fake_dbt))))
    assert FakePopen.calls[0]["cmd"][1:3] == ["source", "freshness"]
    assert md["dbt_status_counts"].value == {"pass": 1, "warn": 1}
    assert md["dbt_problems"].value[0]["unique_id"] == "source.demo.raw.users"


def test_dry_run_runs_nothing(mod, fake_dbt):
    md = metadata_of(materialize(mod.DbtCommandAssetComponent(asset_name="m", command="seed", project_dir=str(fake_dbt), dry_run=True)))
    assert FakePopen.calls == []
    assert md["dbt_command"].value.startswith("dbt seed --project-dir")


def test_dbt_runner_mode(mod, fake_dbt, monkeypatch):
    invoked = {}

    class Res:
        success = False
        exception = None

    class FakeRunner:
        def invoke(self, args):
            invoked["args"] = args
            invoked["env"] = os.environ.get("DBT_X")
            return Res()

    dbt_pkg, cli_pkg, main_mod = types.ModuleType("dbt"), types.ModuleType("dbt.cli"), types.ModuleType("dbt.cli.main")
    main_mod.dbtRunner = FakeRunner
    monkeypatch.setitem(sys.modules, "dbt", dbt_pkg)
    monkeypatch.setitem(sys.modules, "dbt.cli", cli_pkg)
    monkeypatch.setitem(sys.modules, "dbt.cli.main", main_mod)
    monkeypatch.delenv("DBT_X", raising=False)
    comp = mod.DbtCommandAssetComponent(asset_name="m", command="test", project_dir=str(fake_dbt), use_dbt_runner=True, env={"DBT_X": "y"})
    result = materialize(comp, raise_on_error=False)
    assert not result.success  # res.success False -> failure
    assert invoked["args"][:3] == ["test", "--project-dir", str(fake_dbt)]
    assert invoked["env"] == "y" and "DBT_X" not in os.environ
    assert FakePopen.calls == []


def test_validation(mod, fake_dbt):
    with pytest.raises(Exception, match="needs macro"):
        mod.DbtCommandAssetComponent(asset_name="m", command="run-operation", project_dir=str(fake_dbt))
    with pytest.raises(Exception, match="only used with"):
        mod.DbtCommandAssetComponent(asset_name="m", command="run", macro="x", project_dir=str(fake_dbt))


def test_catalog_fields(mod, fake_dbt):
    comp = mod.DbtCommandAssetComponent(asset_name="a/b", project_dir=str(fake_dbt), deps="up1, up2", owners=["team:data"], group_name="g", retry_policy_max_retries=2)
    a = comp.build_defs(None).assets[0]
    spec = next(iter(a.specs))
    assert spec.key == dg.AssetKey(["a", "b"]) and spec.group_name == "g" and "dbt" in spec.kinds
    assert {d.asset_key for d in spec.deps} == {dg.AssetKey("up1"), dg.AssetKey("up2")}
    assert a.node_def.retry_policy.max_retries == 2


def test_profile_passes_dash_dash_profile(mod, fake_dbt):
    comp = mod.DbtCommandAssetComponent(asset_name="m", command="run-operation", macro="grant_all",
                                        project_dir=str(fake_dbt), profile="analytics_dbt_cloud_2", target="prod")
    materialize(comp)
    cmd = FakePopen.calls[0]["cmd"]
    assert cmd[cmd.index("--profile") + 1] == "analytics_dbt_cloud_2"
    assert cmd.index("--profile") < cmd.index("--target")
    plain = mod.DbtCommandAssetComponent(asset_name="m2", command="run", project_dir=str(fake_dbt))
    materialize(plain)
    assert "--profile" not in FakePopen.calls[1]["cmd"]

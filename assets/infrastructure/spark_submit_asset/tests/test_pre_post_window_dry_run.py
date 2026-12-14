"""pre_commands / post_commands, run window + on_window_closed, freshness, and a dry run with master_env_var
unset. spark-submit and the shell commands go through a fake subprocess.Popen that records each call."""
import dagster as dg
import pytest

from .conftest import materialize, metadata_of


class FakePopen:
    calls = []
    exit_codes = {}

    def __init__(self, cmd, cwd=None, env=None, shell=False, **kwargs):
        FakePopen.calls.append({"cmd": cmd, "shell": shell, "cwd": cwd})
        self.stdout = iter(["line\n"])
        self._cmd = cmd
        self.returncode = None

    def wait(self):
        key = self._cmd if isinstance(self._cmd, str) else "spark-submit"
        self.returncode = FakePopen.exit_codes.get(key, 0)
        return self.returncode

    def kill(self):
        pass


@pytest.fixture(autouse=True)
def fake_popen(monkeypatch):
    import subprocess

    FakePopen.calls = []
    FakePopen.exit_codes = {}
    monkeypatch.setattr(subprocess, "Popen", FakePopen)


def _shells():
    return [c["cmd"] for c in FakePopen.calls if c["shell"]]


def test_pre_and_post_commands_run_around_the_submit(mod):
    comp = mod.SparkSubmitAssetComponent(
        asset_name="s", application="app.py", working_dir="/work",
        pre_commands=["hdfs dfs -rm -r -f /out/{partition_key}"], post_commands=["touch /out/{partition_key}/_DONE"],
        template_vars=True, partition_type="static", partition_values="a,b",
    )
    md = metadata_of(materialize(comp, partition_key="b"))
    order = [("shell" if c["shell"] else "submit", c["cmd"] if c["shell"] else None) for c in FakePopen.calls]
    assert order == [("shell", "hdfs dfs -rm -r -f /out/b"), ("submit", None), ("shell", "touch /out/b/_DONE")]
    assert all(c["cwd"] == "/work" for c in FakePopen.calls)
    assert md["pre_commands"].value == ["hdfs dfs -rm -r -f /out/b"]


def test_failing_pre_command_stops_before_submit(mod):
    FakePopen.exit_codes["false-pre"] = 1
    comp = mod.SparkSubmitAssetComponent(asset_name="s", application="app.py", pre_commands=["false-pre"], post_commands=["post"])
    assert not materialize(comp, raise_on_error=False).success
    assert [c["cmd"] for c in FakePopen.calls] == ["false-pre"]


def test_post_commands_skipped_when_submit_fails(mod):
    FakePopen.exit_codes["spark-submit"] = 2
    comp = mod.SparkSubmitAssetComponent(asset_name="s", application="app.py", post_commands=["post"])
    assert not materialize(comp, raise_on_error=False).success
    assert _shells() == []


def test_failing_post_command_fails_the_asset(mod):
    FakePopen.exit_codes["post"] = 1
    comp = mod.SparkSubmitAssetComponent(asset_name="s", application="app.py", post_commands=["post"])
    assert not materialize(comp, raise_on_error=False).success


def test_dry_run_renders_without_master_env_var(mod, monkeypatch):
    monkeypatch.delenv("CTM_SPARK_MASTER", raising=False)
    comp = mod.SparkSubmitAssetComponent(
        asset_name="s", application="app.py", master_env_var="CTM_SPARK_MASTER", dry_run=True, pre_commands=["pre"],
    )
    md = metadata_of(materialize(comp))
    assert FakePopen.calls == []
    assert md["master_unresolved"].value == "CTM_SPARK_MASTER"
    assert "--master" not in md["spark_submit_command"].value
    # a real run still fails on the unset env var
    comp_real = mod.SparkSubmitAssetComponent(asset_name="s", application="app.py", master_env_var="CTM_SPARK_MASTER")
    assert not materialize(comp_real, raise_on_error=False).success


def test_closed_window_skips_or_continues(mod):
    closed = dict(run_window="00:00-00:00 UTC")  # an empty window: always closed
    skipped = materialize(mod.SparkSubmitAssetComponent(asset_name="s", application="app.py", **closed))
    assert skipped.success and skipped.get_asset_materialization_events() == []
    cont = materialize(mod.SparkSubmitAssetComponent(asset_name="s", application="app.py", on_window_closed="continue", **closed))
    assert metadata_of(cont)["skip_reason"].value == "window_closed"
    assert FakePopen.calls == []


def test_open_window_and_freshness(mod):
    comp = mod.SparkSubmitAssetComponent(
        asset_name="s", application="app.py", run_window="00:00-24:00 UTC", freshness_max_lag_minutes=90,
    )
    asset_def = comp.build_defs(context=None).assets[0]
    spec = next(iter(asset_def.specs))
    assert getattr(spec, "freshness_policy", None) is not None
    assert materialize(comp).success
    assert len(FakePopen.calls) == 1


def test_run_window_rules_validated(mod):
    with pytest.raises(ValueError, match="run_window_only_on"):
        mod.SparkSubmitAssetComponent(asset_name="s", application="app.py", run_window_only_on=["someday"])

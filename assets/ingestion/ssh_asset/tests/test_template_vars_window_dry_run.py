"""template_vars, run window + on_window_closed, pool, dry_run and success_exit_codes (same names and semantics as
shell_command_asset). paramiko is faked (see conftest.py); everything else runs through dg.materialize()."""
import dagster as dg
import pytest

from .conftest import FakeSSHClient, install_fake_paramiko, load_component_module


@pytest.fixture()
def mod(monkeypatch):
    install_fake_paramiko(monkeypatch, lambda: FakeSSHClient({}))
    return load_component_module()


def _component(mod, monkeypatch, **overrides):
    monkeypatch.setenv("FAKE_SSH_HOST", "ssh.example.com")
    monkeypatch.setenv("FAKE_SSH_USER", "demo")
    kwargs = dict(asset_name="ssh_job", host_env_var="FAKE_SSH_HOST", username_env_var="FAKE_SSH_USER", commands=["run.sh"])
    kwargs.update(overrides)
    return mod.SSHAssetComponent(**kwargs)


def _materialize(component, fake_client, monkeypatch, **kwargs):
    install_fake_paramiko(monkeypatch, lambda: fake_client)
    asset_def = component.build_defs(load_context=None).assets[0]
    return dg.materialize([asset_def], **kwargs)


def _md(result):
    return result.get_asset_materialization_events()[0].materialization.metadata


def test_template_vars_fill_commands_working_dir_and_environment(mod, monkeypatch):
    fake = FakeSSHClient({})
    comp = _component(
        mod, monkeypatch, template_vars=True, partition_type="daily", partition_start="2026-01-01",
        commands=["load.sh {ds_nodash} {partition_key} '{print $1}' ${HOME}"], working_dir="/data/{ds}",
        environment={"RUN": "{run_id}"},
    )
    result = _materialize(comp, fake, monkeypatch, partition_key="2026-03-04", raise_on_error=False)
    assert fake.exec_calls, result.all_events
    cmd = fake.exec_calls[0]
    assert cmd.startswith("export RUN=") and result.run_id in cmd
    assert cmd.endswith("cd /data/2026-03-04 && load.sh 20260304 2026-03-04 '{print $1}' ${HOME}")


def test_template_tokens_left_alone_by_default(mod, monkeypatch):
    fake = FakeSSHClient({"echo {ds}": ([], 0)})
    assert _materialize(_component(mod, monkeypatch, commands=["echo {ds}"]), fake, monkeypatch).success
    assert fake.exec_calls == ["echo {ds}"]


def test_dry_run_connects_to_nothing_and_needs_no_env_vars(mod, monkeypatch):
    fake = FakeSSHClient({})
    comp = _component(mod, monkeypatch, dry_run=True, commands=["a", "b"], working_dir="/w")
    monkeypatch.delenv("FAKE_SSH_HOST")
    result = _materialize(comp, fake, monkeypatch)
    assert result.success
    assert fake.exec_calls == []
    md = _md(result)
    assert md["dry_run"].value is True and md["commands"].value == ["cd /w && a", "cd /w && b"]


def test_success_exit_codes(mod, monkeypatch):
    fake = FakeSSHClient({"run.sh": ([], 3)})
    assert _materialize(_component(mod, monkeypatch, success_exit_codes=[3]), fake, monkeypatch).success
    fake = FakeSSHClient({"run.sh": ([], 3)})
    assert not _materialize(_component(mod, monkeypatch), fake, monkeypatch, raise_on_error=False).success


def test_closed_window_skips_or_continues(mod, monkeypatch):
    fake = FakeSSHClient({})
    skipped = _materialize(_component(mod, monkeypatch, run_window="00:00-00:00 UTC"), fake, monkeypatch)
    assert skipped.success and skipped.get_asset_materialization_events() == []
    cont = _materialize(_component(mod, monkeypatch, run_window="00:00-00:00 UTC", on_window_closed="continue"), fake, monkeypatch)
    assert _md(cont)["skip_reason"].value == "window_closed"
    assert fake.exec_calls == []


def test_pool_is_wired_and_window_rules_validated(mod, monkeypatch):
    asset_def = _component(mod, monkeypatch, pool="ctm_resource").build_defs(load_context=None).assets[0]
    assert asset_def.op.pool == "ctm_resource"
    with pytest.raises(ValueError, match="run_window_exclude_dates"):
        _component(mod, monkeypatch, run_window="09:00-17:00 UTC", run_window_exclude_dates=["nope"])

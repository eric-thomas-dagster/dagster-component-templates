"""template_vars: Airflow-style run-time values ({ds}, {ds_nodash}, {run_id}, ...) in command/script/cwd/env_vars,
on top of the {partition_key} substitution that always happened. Real subprocesses."""
import dagster as dg

from .conftest import materialize

DAILY = dict(partition_type="daily", partition_start="2026-01-01")


def test_ds_nodash_is_echoed_from_yaml(mod):
    component = mod.ShellCommandAssetComponent.resolve_from_yaml(
        "asset_name: t\ncommand: echo day={ds_nodash} prev={prev_ds} key={partition_key}\n"
        "partition_type: daily\npartition_start: '2026-01-01'\ntemplate_vars: true\n")
    result = materialize(component, partition_key="2026-01-03")
    assert result.success
    out = result.asset_materializations_for_node("t")[0].metadata["stdout_preview"].value
    assert "day=20260103 prev=2026-01-02 key=2026-01-03" in out


def test_awk_braces_and_shell_expansion_survive(mod):
    component = mod.ShellCommandAssetComponent(
        asset_name="t", template_vars=True, env_vars={"DS": "{ds}"}, **DAILY,
        command="ds=local; echo \"a b\" | awk '{print $2}'; echo ${ds} $DS {unknown}",
    )
    result = materialize(component, partition_key="2026-01-03")
    assert result.success
    out = result.asset_materializations_for_node("t")[0].metadata["stdout_preview"].value
    assert out.split() == ["b", "local", "2026-01-03", "{unknown}"]


def test_off_by_default_only_partition_key_is_substituted(mod):
    component = mod.ShellCommandAssetComponent(asset_name="t", command="echo {partition_key} {ds}", **DAILY)
    result = materialize(component, partition_key="2026-01-03")
    assert result.asset_materializations_for_node("t")[0].metadata["stdout_preview"].value.split() == ["2026-01-03", "{ds}"]


def test_unpartitioned_run_cannot_use_a_partition_name(mod):
    component = mod.ShellCommandAssetComponent(asset_name="t", command="echo {partition_date}", template_vars=True)
    asset_def = component.build_defs(context=None).assets[0]
    result = dg.materialize([asset_def], resources={"io_manager": dg.InMemoryIOManager()}, raise_on_error=False)
    assert not result.success

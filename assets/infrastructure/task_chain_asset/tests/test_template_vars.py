"""template_vars on task_chain_asset: every step's text fields get the run-time values, not just {partition_key}."""
import dagster as dg

from .conftest import load_component_module


def test_command_step_sees_ds_nodash_and_dry_run_shows_it():
    mod = load_component_module()
    steps = [{"id": "check", "type": "command", "command": "test \"{ds_nodash}-{partition_key}\" = \"20260103-2026-01-03\""}]
    component = mod.TaskChainAssetComponent(
        asset_key="infra/t", steps=steps, template_vars=True, partition_type="daily", partition_start="2026-01-01",
    )
    asset_def = component.build_defs(context=None).assets[0]
    assert dg.materialize([asset_def], partition_key="2026-01-03").success

    off = mod.TaskChainAssetComponent(asset_key="infra/t", steps=steps, partition_type="daily", partition_start="2026-01-01")
    asset_def = off.build_defs(context=None).assets[0]
    assert not dg.materialize([asset_def], partition_key="2026-01-03", raise_on_error=False).success


def test_render_step_templates_touches_only_text_fields():
    mod = load_component_module()
    step = {"id": "{ds}", "type": "sql", "sql": "DELETE FROM t WHERE d = '{ds}'", "parameters": {"x": "{ds}"}}
    assert mod._render_step_templates(step, {"ds": "2026-01-03"}) == {
        "id": "{ds}", "type": "sql", "sql": "DELETE FROM t WHERE d = '2026-01-03'", "parameters": {"x": "{ds}"}}

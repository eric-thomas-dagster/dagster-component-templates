"""Partition fields on trigger_job_asset: the trigger asset itself is ds-partitioned, and its
template_vars come from its own partition."""
import dagster as dg

from .conftest import IN_PROCESS_RUN_CONFIG


def test_own_partition_drives_triggered_partition_key(mod, instance, defs_module_spec):
    component = mod.TriggerJobAssetComponent(
        asset_key="d/trigger", definitions_module=defs_module_spec, job_name="named_job",
        run_config=IN_PROCESS_RUN_CONFIG, partition_key="{prev_ds}", template_vars=True,
        partition_type="daily", partition_start="2026-01-01",
    )
    asset_def = component.build_defs(context=None).assets[0]
    assert isinstance(asset_def.partitions_def, dg.DailyPartitionsDefinition)
    result = dg.materialize([asset_def], instance=instance, partition_key="2026-01-03")
    md = result.asset_materializations_for_node("d__trigger")[0].metadata
    assert result.success and md["triggered_partition_key"].value == "2026-01-02"


def test_unpartitioned_by_default(mod, defs_module_spec):
    component = mod.TriggerJobAssetComponent(asset_key="t", definitions_module=defs_module_spec, job_name="named_job")
    assert component.build_defs(context=None).assets[0].partitions_def is None

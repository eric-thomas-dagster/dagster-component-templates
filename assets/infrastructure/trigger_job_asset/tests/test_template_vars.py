"""template_vars: the triggered run's partition key computed from this run's partition at run time."""
import dagster as dg

from .conftest import IN_PROCESS_RUN_CONFIG


@dg.asset(partitions_def=dg.DailyPartitionsDefinition(start_date="2026-01-01"))
def daily_load():
    return 1


def _trigger_in_partitioned_run(mod, instance, run_partition, **attrs):
    component = mod.TriggerJobAssetComponent(asset_key="d/trigger", deps=["daily_load"], **attrs)
    result = dg.materialize([daily_load, component.build_defs(context=None).assets[0]],
                            resources={"io_manager": dg.InMemoryIOManager()}, instance=instance, partition_key=run_partition)
    md = result.asset_materializations_for_node("d__trigger")[0].metadata
    return result, md, instance.get_run_by_id(md["triggered_run_id"].value)


def test_previous_day_partition_key(mod, instance, defs_module_spec):
    result, md, triggered = _trigger_in_partitioned_run(
        mod, instance, "2026-01-03", definitions_module=defs_module_spec, job_name="named_job",
        run_config={**IN_PROCESS_RUN_CONFIG}, partition_key="{prev_ds}", template_vars=True,
        tags={"source_partition": "{partition_key}"},
    )
    assert result.success
    assert triggered.tags["dagster/partition"] == "2026-01-02"
    assert triggered.tags["source_partition"] == "2026-01-03"
    assert md["triggered_partition_key"].value == "2026-01-02"


def test_same_key_and_off_by_default(mod, instance, defs_module_spec):
    _, _, triggered = _trigger_in_partitioned_run(
        mod, instance, "2026-01-05", definitions_module=defs_module_spec, job_name="named_job",
        run_config=IN_PROCESS_RUN_CONFIG, partition_key="{partition_key}", template_vars=True,
    )
    assert triggered.tags["dagster/partition"] == "2026-01-05"
    _, _, literal = _trigger_in_partitioned_run(
        mod, instance, "2026-01-05", definitions_module=defs_module_spec, job_name="named_job",
        run_config=IN_PROCESS_RUN_CONFIG, partition_key="{prev_ds}",
    )
    assert literal.tags["dagster/partition"] == "{prev_ds}"

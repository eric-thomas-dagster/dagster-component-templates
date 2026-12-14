"""Asset shape: partition fields (incl. partition_rows), continue_on_failure + failure_check; job shape:
continue_on_failure, and the asset-only fields rejected."""
import dagster as dg
import pytest

from .conftest import load_component_module
from .test_dbt_cloud_trigger_job import FakeDbtCloudResource


@pytest.fixture
def mod():
    return load_component_module()


def test_partition_rows_fill_the_call(mod):
    comp = mod.DbtCloudTriggerJobComponent.resolve_from_yaml(
        "asset_name: mart/by_region\n"
        "dbt_cloud_job_id: 42\n"
        "cause: 'loop {partition.key}'\n"
        "steps_override: ['dbt build --select {partition.selector} --vars \"region: {partition.region}\"']\n"
        "partition_rows:\n"
        "  - {key: eu, selector: tag:eu, region: EU}\n"
        "  - {key: us, selector: tag:us, region: US}\n"
    )
    (asset_def,) = comp.build_defs(context=None).assets
    assert asset_def.partitions_def.get_partition_keys() == ["eu", "us"]
    resource = FakeDbtCloudResource()
    assert dg.materialize([asset_def], resources={"dbt_cloud_resource": resource}, partition_key="us").success
    call = resource.run_job_and_poll_calls[0]
    assert call["cause"] == "loop us"
    assert call["steps_override"] == ['dbt build --select tag:us --vars "region: US"']


def test_daily_partition_key_in_schema_override(mod):
    comp = mod.DbtCloudTriggerJobComponent(asset_name="m", dbt_cloud_job_id=1, partition_type="daily",
                                           partition_start="2026-01-01", schema_override="snap_{partition_key}")
    (asset_def,) = comp.build_defs(context=None).assets
    resource = FakeDbtCloudResource()
    assert dg.materialize([asset_def], resources={"dbt_cloud_resource": resource}, partition_key="2026-01-02").success
    assert resource.run_job_and_poll_calls[0]["schema_override"] == "snap_2026-01-02"


def test_unpartitioned_asset_keeps_text_as_written(mod):
    comp = mod.DbtCloudTriggerJobComponent(asset_name="m", dbt_cloud_job_id=1, cause="{partition_key}")
    (asset_def,) = comp.build_defs(context=None).assets
    assert asset_def.partitions_def is None
    resource = FakeDbtCloudResource()
    assert dg.materialize([asset_def], resources={"dbt_cloud_resource": resource}).success
    assert resource.run_job_and_poll_calls[0]["cause"] == "{partition_key}"


def test_asset_shape_continue_on_failure_and_failure_check(mod):
    comp = mod.DbtCloudTriggerJobComponent(asset_name="m", dbt_cloud_job_id=1, continue_on_failure=True, failure_check="warn")
    defs = comp.build_defs(context=None)
    result = dg.materialize([*defs.assets, *defs.asset_checks], resources={"dbt_cloud_resource": FakeDbtCloudResource(should_fail=True)},
                            instance=dg.DagsterInstance.ephemeral())
    assert result.success
    md = result.asset_materializations_for_node(defs.assets[0].node_def.name)[0].metadata
    assert md["failed"].value is True and "dbt Cloud run failed" in md["failure_reason"].value
    (evaluation,) = result.get_asset_check_evaluations()
    assert evaluation.check_name == "tolerated_failure" and not evaluation.passed
    assert evaluation.severity == dg.AssetCheckSeverity.WARN


def test_asset_shape_failure_fails_by_default(mod):
    defs = mod.DbtCloudTriggerJobComponent(asset_name="m", dbt_cloud_job_id=1).build_defs(context=None)
    assert not defs.asset_checks
    result = dg.materialize(defs.assets, resources={"dbt_cloud_resource": FakeDbtCloudResource(should_fail=True)}, raise_on_error=False)
    assert not result.success


def test_job_shape_continue_on_failure(mod):
    defs = mod.DbtCloudTriggerJobComponent(job_name="trig", dbt_cloud_job_id=1, continue_on_failure=True).build_defs(context=None)
    full = dg.Definitions(jobs=defs.jobs, resources={"dbt_cloud_resource": FakeDbtCloudResource(should_fail=True)})
    assert full.get_job_def("trig").execute_in_process().success


def test_asset_only_fields_rejected_on_job_shape(mod):
    with pytest.raises(ValueError, match="asset"):
        mod.DbtCloudTriggerJobComponent(job_name="trig", dbt_cloud_job_id=1, failure_check="warn")
    with pytest.raises(ValueError, match="asset"):
        mod.DbtCloudTriggerJobComponent(job_name="trig", dbt_cloud_job_id=1, partition_type="daily", partition_start="2026-01-01")

"""Real, committed tests for DbtCloudTriggerJobComponent.

Covers the asset-shape addition (migration-skills audit: "asset form with
deps") alongside the pre-existing op-job shape, using a fake
`DbtCloudResource` (mocking only the dbt Cloud client boundary, never dbt
Cloud itself).
"""
from types import SimpleNamespace

import dagster as dg
import pytest

from .conftest import load_component_module


@pytest.fixture
def mod():
    return load_component_module()


class FakeDbtCloudResource:
    def __init__(self, run_id=111, status="Success", should_fail=False):
        self.run_id = run_id
        self.status = status
        self.should_fail = should_fail
        self.run_job_and_poll_calls = []
        self.run_job_calls = []

    def run_job_and_poll(self, job_id, poll_interval, poll_timeout, **kwargs):
        self.run_job_and_poll_calls.append({"job_id": job_id, **kwargs})
        if self.should_fail:
            raise Exception("dbt Cloud run failed")
        return SimpleNamespace(
            run_details={"id": self.run_id, "href": "https://cloud.getdbt.com/run/111", "status_humanized": self.status},
            result=None,
        )

    def run_job(self, job_id, **kwargs):
        self.run_job_calls.append({"job_id": job_id, **kwargs})
        return {"id": self.run_id}

    def build_url_for_job(self, job_id):
        return f"https://cloud.getdbt.com/job/{job_id}"


def test_requires_job_name_or_asset_name(mod):
    with pytest.raises(Exception):
        mod.DbtCloudTriggerJobComponent(dbt_cloud_job_id=1)


def test_job_shape_still_works(mod):
    component = mod.DbtCloudTriggerJobComponent(job_name="trigger_dbt", dbt_cloud_job_id=67890)
    defs = component.build_defs(context=None)
    resource = FakeDbtCloudResource()
    full_defs = dg.Definitions(jobs=defs.jobs, resources={"dbt_cloud_resource": resource})
    result = full_defs.get_job_def("trigger_dbt").execute_in_process()
    assert result.success
    assert resource.run_job_and_poll_calls[0]["job_id"] == 67890


def test_asset_shape_materializes_with_deps(mod):
    component = mod.DbtCloudTriggerJobComponent(
        asset_name="mart/daily_summary", dbt_cloud_job_id=67890, deps=["raw/snowpipe_landing"],
    )
    defs = component.build_defs(context=None)
    asset_defs = list(defs.assets)
    assert len(asset_defs) == 1
    spec = next(iter(asset_defs[0].specs))
    assert spec.key == dg.AssetKey(["mart", "daily_summary"])
    assert dg.AssetKey(["raw", "snowpipe_landing"]) in {d.asset_key for d in spec.deps}

    resource = FakeDbtCloudResource(run_id=222)
    result = dg.materialize(asset_defs, resources={"dbt_cloud_resource": resource})
    assert result.success
    mats = result.asset_materializations_for_node(asset_defs[0].node_def.name)
    assert mats[0].metadata["dbt_cloud/run_id"].value == 222
    assert resource.run_job_and_poll_calls[0]["job_id"] == 67890


def test_asset_shape_forwards_cause_and_overrides(mod):
    component = mod.DbtCloudTriggerJobComponent(
        asset_name="mart/x", dbt_cloud_job_id=1, cause="triggered on snowpipe load",
        steps_override=["dbt build --select tag:hourly"], schema_override="branch_123",
        git_branch="feature/x", git_sha="abc123",
    )
    defs = component.build_defs(context=None)
    asset_defs = list(defs.assets)
    resource = FakeDbtCloudResource()
    dg.materialize(asset_defs, resources={"dbt_cloud_resource": resource})
    call = resource.run_job_and_poll_calls[0]
    assert call["cause"] == "triggered on snowpipe load"
    assert call["steps_override"] == ["dbt build --select tag:hourly"]
    assert call["schema_override"] == "branch_123"
    assert call["git_branch"] == "feature/x"
    assert call["git_sha"] == "abc123"


def test_asset_shape_raises_on_dbt_cloud_failure(mod):
    component = mod.DbtCloudTriggerJobComponent(asset_name="mart/x", dbt_cloud_job_id=1)
    defs = component.build_defs(context=None)
    asset_defs = list(defs.assets)
    resource = FakeDbtCloudResource(should_fail=True)
    result = dg.materialize(asset_defs, resources={"dbt_cloud_resource": resource}, raise_on_error=False)
    assert not result.success


def test_dry_run_skips_api_call_and_resource_lookup(mod):
    """dry_run=True must not call the dbt Cloud API, and must not even require the resource
    to be registered -- same convention as email_send_asset's own dry_run."""
    component = mod.DbtCloudTriggerJobComponent(
        asset_name="mart/dry", dbt_cloud_job_id=67890, dry_run=True,
    )
    defs = component.build_defs(context=None)
    asset_defs = list(defs.assets)
    # No resources= passed at all -- would raise if the resource were actually required.
    result = dg.materialize(asset_defs)
    assert result.success
    mats = result.asset_materializations_for_node(asset_defs[0].node_def.name)
    assert mats[0].metadata["dry_run"].value is True


def test_dry_run_job_shape(mod):
    component = mod.DbtCloudTriggerJobComponent(
        job_name="trigger_dbt_dry", dbt_cloud_job_id=67890, dry_run=True,
    )
    defs = component.build_defs(context=None)
    full_defs = dg.Definitions(jobs=defs.jobs)
    result = full_defs.get_job_def("trigger_dbt_dry").execute_in_process()
    assert result.success


def test_real_run_includes_dry_run_false_metadata(mod):
    component = mod.DbtCloudTriggerJobComponent(asset_name="mart/real", dbt_cloud_job_id=67890)
    defs = component.build_defs(context=None)
    asset_defs = list(defs.assets)
    resource = FakeDbtCloudResource()
    result = dg.materialize(asset_defs, resources={"dbt_cloud_resource": resource})
    mats = result.asset_materializations_for_node(asset_defs[0].node_def.name)
    assert mats[0].metadata["dry_run"].value is False


def test_pool_and_retry_policy_wired_on_asset(mod):
    component = mod.DbtCloudTriggerJobComponent(
        asset_name="mart/pooled", dbt_cloud_job_id=1,
        pool="dbt_cloud_concurrency", retry_policy_max_retries=3, retry_policy_delay_seconds=5,
    )
    defs = component.build_defs(context=None)
    asset_defs = list(defs.assets)
    assert asset_defs[0].op.pool == "dbt_cloud_concurrency"
    assert asset_defs[0].op.retry_policy is not None
    assert asset_defs[0].op.retry_policy.max_retries == 3
    assert asset_defs[0].op.retry_policy.delay == 5


def test_pool_and_retry_policy_wired_on_job_op(mod):
    component = mod.DbtCloudTriggerJobComponent(
        job_name="trigger_dbt_pooled", dbt_cloud_job_id=1,
        pool="dbt_cloud_concurrency", retry_policy_max_retries=2,
    )
    defs = component.build_defs(context=None)
    the_job = list(defs.jobs)[0]
    op_def = the_job.graph.node_defs[0]
    assert op_def.pool == "dbt_cloud_concurrency"
    assert op_def.retry_policy is not None
    assert op_def.retry_policy.max_retries == 2


# --- step_timeout_seconds -- Dagster's own `dagster/max_runtime` run-monitoring tag,
# an EXTERNAL wall-clock bound distinct from poll_timeout_seconds (which only bounds this
# op's own dbt-Cloud-API polling loop). -----------------------------------------------------

def test_step_timeout_seconds_unset_by_default(mod):
    component = mod.DbtCloudTriggerJobComponent(job_name="trigger_dbt_notimeout", dbt_cloud_job_id=1)
    the_job = list(component.build_defs(context=None).jobs)[0]
    assert "dagster/max_runtime" not in the_job.tags


def test_step_timeout_seconds_wired_onto_job_tags(mod):
    component = mod.DbtCloudTriggerJobComponent(
        job_name="trigger_dbt_timeout", dbt_cloud_job_id=1, step_timeout_seconds=90,
    )
    the_job = list(component.build_defs(context=None).jobs)[0]
    assert the_job.tags["dagster/max_runtime"] == "90"


def test_step_timeout_seconds_merges_with_explicit_job_tags(mod):
    component = mod.DbtCloudTriggerJobComponent(
        job_name="trigger_dbt_timeout_tags", dbt_cloud_job_id=1, step_timeout_seconds=30,
        tags={"team": "data-eng"},
    )
    the_job = list(component.build_defs(context=None).jobs)[0]
    assert the_job.tags["dagster/max_runtime"] == "30"
    assert the_job.tags["team"] == "data-eng"


def test_step_timeout_seconds_wired_as_op_tag_on_asset(mod):
    component = mod.DbtCloudTriggerJobComponent(
        asset_name="mart/timeout", dbt_cloud_job_id=1, step_timeout_seconds=45,
    )
    asset_defs = list(component.build_defs(context=None).assets)
    assert asset_defs[0].op.tags.get("dagster/max_runtime") == "45"


def test_step_timeout_seconds_tag_actually_populates_the_run(mod):
    """Proves the job-shape tag isn't just set on the JobDefinition in memory -- a real
    execution's own DagsterRun carries it too (what the run-monitoring daemon actually
    reads), using a fast FakeDbtCloudResource (no real sleeping needed to prove this part)."""
    component = mod.DbtCloudTriggerJobComponent(
        job_name="trigger_dbt_timeout_run", dbt_cloud_job_id=1, step_timeout_seconds=12,
    )
    the_job = list(component.build_defs(context=None).jobs)[0]
    with dg.instance_for_test() as instance:
        resource = FakeDbtCloudResource()
        result = the_job.execute_in_process(instance=instance, resources={"dbt_cloud_resource": resource})
        assert result.success
        run = instance.get_run_by_id(result.run_id)
        assert run.tags["dagster/max_runtime"] == "12"


def test_step_timeout_seconds_is_actually_enforced_by_dagster_run_monitoring(mod):
    """Uses Dagster's REAL run-monitoring enforcement code (check_run_timeout, the same
    function the run-monitoring daemon calls on every tick) rather than reimplementing the
    check -- proves this is Dagster's own execution machinery, not something this
    component fakes. A run that has been going for far longer than step_timeout_seconds
    (standing in for the 'op hung on a stuck socket' scenario a deliberately slow mock
    would reproduce -- the start_time is artificially aged instead of actually sleeping,
    so the test stays fast and non-flaky) must be force-failed; a fresh run with the same
    tag must not be touched."""
    import logging
    import time

    from dagster._core.storage.dagster_run import DagsterRunStatus
    from dagster._daemon.monitoring.run_monitoring import check_run_timeout

    component = mod.DbtCloudTriggerJobComponent(
        job_name="trigger_dbt_hung", dbt_cloud_job_id=1, step_timeout_seconds=5,
    )
    the_job = list(component.build_defs(context=None).jobs)[0]
    logger = logging.getLogger("test_step_timeout")

    with dg.instance_for_test() as instance:
        hung_run = instance.create_run_for_job(job_def=the_job, tags=the_job.tags, status=DagsterRunStatus.STARTED)
        hung_record = instance.get_run_record_by_id(hung_run.run_id)._replace(start_time=time.time() - 1000)
        check_run_timeout(instance, hung_record, logger, default_timeout_seconds=999999)
        assert instance.get_run_by_id(hung_run.run_id).status == DagsterRunStatus.FAILURE

        fresh_run = instance.create_run_for_job(job_def=the_job, tags=the_job.tags, status=DagsterRunStatus.STARTED)
        fresh_record = instance.get_run_record_by_id(fresh_run.run_id)
        check_run_timeout(instance, fresh_record, logger, default_timeout_seconds=999999)
        assert instance.get_run_by_id(fresh_run.run_id).status == DagsterRunStatus.STARTED

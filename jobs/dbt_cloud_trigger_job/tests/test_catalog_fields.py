"""description / owners / asset_tags on DbtCloudTriggerJobComponent."""
import dagster as dg
import pytest

from .conftest import load_component_module
from .test_dbt_cloud_trigger_job import FakeDbtCloudResource


@pytest.fixture
def mod():
    return load_component_module()


def _spec(component):
    return next(iter(list(component.build_defs(context=None).assets)[0].specs))


def test_asset_shape_description_owners_and_tags(mod):
    component = mod.DbtCloudTriggerJobComponent(
        asset_name="mart/daily", dbt_cloud_job_id=1, description="Nightly marts",
        owners="team:analytics, a@example.com", asset_tags=["tier=gold", "domain:finance"],
    )
    spec = _spec(component)
    assert spec.description == "Nightly marts"
    assert spec.owners == ["team:analytics", "a@example.com"]
    assert spec.tags["tier"] == "gold" and spec.tags["domain"] == "finance"
    result = dg.materialize(list(component.build_defs(context=None).assets), resources={"dbt_cloud_resource": FakeDbtCloudResource()})
    assert result.success


def test_asset_shape_defaults_unchanged(mod):
    spec = _spec(mod.DbtCloudTriggerJobComponent(asset_name="mart/daily", dbt_cloud_job_id=7))
    assert spec.description == "Triggers dbt Cloud job 7 and waits for completion."
    assert not spec.owners
    assert not {k for k in spec.tags if not k.startswith("dagster/")}


def test_job_shape_description(mod):
    component = mod.DbtCloudTriggerJobComponent(job_name="trigger_dbt", dbt_cloud_job_id=1, description="Kick off dbt")
    job = component.build_defs(context=None).jobs[0]
    assert job.description == "Kick off dbt"
    assert job.graph.node_defs[0].description == "Kick off dbt"
    plain = mod.DbtCloudTriggerJobComponent(job_name="trigger_dbt", dbt_cloud_job_id=1)
    assert plain.build_defs(context=None).jobs[0].description is None

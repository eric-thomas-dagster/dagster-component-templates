"""{partition_key} on a MultiPartitionKey substitutes a meaningless comma-joined composite
string ("2024-01-01,dc_01") into a Prefect flow parameter -- the same failure mode
dagster-prefect's own PipesPrefectDeploymentClient explicitly rejects (partition_parameter
raises on a MultiPartitionKey). Real dg.materialize() runs; only prefect.deployments.run_deployment
is stubbed (the actual external call)."""
import dagster as dg
import pytest

from .conftest import install_fake_prefect, load_component_module

DIMENSIONS = [
    {"name": "date", "type": "static", "values": ["2024-01-01", "2024-01-02"]},
    {"name": "site", "type": "static", "values": ["dc_01", "dc_02"]},
]


def _asset(parameters, flow_run_name=None):
    run_deployment = install_fake_prefect()
    mod = load_component_module()
    comp = mod.PrefectFlowRunAssetComponent(
        asset_name="infra",
        deployment_name="my-flow/my-deployment",
        parameters=parameters,
        flow_run_name=flow_run_name,
        wait_for_result=False,
        partition_dimensions=DIMENSIONS,
    )
    defs = comp.build_defs(None)
    asset = next(a for a in defs.assets if hasattr(a, "node_def"))
    return asset, run_deployment


def test_bare_partition_key_token_is_rejected_for_a_multi_dimensional_partition():
    asset, _ = _asset(parameters={"as_of": "{partition_key}"})
    with pytest.raises(dg.Failure, match="does not support multi-dimensional partitions"):
        dg.materialize(
            [asset],
            resources={"io_manager": dg.InMemoryIOManager()},
            partition_key=dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"}),
        )


def test_error_names_the_per_dimension_tokens_to_use_instead():
    asset, _ = _asset(parameters={"as_of": "{partition_key}"})
    with pytest.raises(dg.Failure, match=r"partition_date.*partition_site|partition_site.*partition_date"):
        dg.materialize(
            [asset],
            resources={"io_manager": dg.InMemoryIOManager()},
            partition_key=dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"}),
        )


def test_bare_partition_key_token_in_flow_run_name_is_also_rejected():
    asset, _ = _asset(parameters={}, flow_run_name="run-{partition_key}")
    with pytest.raises(dg.Failure, match="does not support multi-dimensional partitions"):
        dg.materialize(
            [asset],
            resources={"io_manager": dg.InMemoryIOManager()},
            partition_key=dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"}),
        )


def test_per_dimension_tokens_work_fine_for_a_multi_dimensional_partition():
    asset, run_deployment = _asset(parameters={"as_of": "{partition_date}", "site": "{partition_site}"})
    result = dg.materialize(
        [asset],
        resources={"io_manager": dg.InMemoryIOManager()},
        partition_key=dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"}),
    )
    assert result.success
    assert run_deployment.last_kwargs["parameters"] == {"as_of": "2024-01-01", "site": "dc_01"}


def test_bare_partition_key_token_still_works_for_a_single_dimension_partition():
    run_deployment = install_fake_prefect()
    mod = load_component_module()
    comp = mod.PrefectFlowRunAssetComponent(
        asset_name="infra",
        deployment_name="my-flow/my-deployment",
        parameters={"as_of": "{partition_key}"},
        wait_for_result=False,
        partition_type="daily",
        partition_start="2024-01-01",
    )
    defs = comp.build_defs(None)
    asset = next(a for a in defs.assets if hasattr(a, "node_def"))
    result = dg.materialize(
        [asset],
        resources={"io_manager": dg.InMemoryIOManager()},
        partition_key="2024-01-01",
    )
    assert result.success
    assert run_deployment.last_kwargs["parameters"] == {"as_of": "2024-01-01"}

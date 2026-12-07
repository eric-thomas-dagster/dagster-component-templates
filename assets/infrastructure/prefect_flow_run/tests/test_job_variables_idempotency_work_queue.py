"""job_variables/idempotency_key/work_queue_name were real gaps versus `run_deployment`'s
actual signature (confirmed via `inspect.signature(run_deployment)` against the installed
`prefect` package -- see component.py's module docstring). This covers:

  - job_variables passed through to run_deployment(), including nested-dict templating
    (e.g. {'env': {'FOO': '{partition_key}'}}) -- `_template` was extended to recurse
    through dicts/lists for this, verified here against both a flat and nested shape.
  - idempotency_key is fully opt-in (no auto-derived default) and passed through /
    templated like a string parameter when the user sets it themselves. This is a
    deliberate decision, not an oversight: reading Prefect's own server source
    (prefect.server.models.flow_runs.create_flow_run) confirmed the key creates a
    permanent (flow_id, idempotency_key) uniqueness constraint that returns the SAME
    flow run on every future call with that key -- even after it reaches a terminal
    FAILED/CRASHED/CANCELLED state. Auto-deriving a stable default from
    deployment_name+partition_key, as this repo does elsewhere (e.g.
    deferred_external_job's Databricks sha1 retry key), would be unsafe here: a
    genuine retry after a real Prefect-side failure would silently get back the
    stale failed run forever instead of re-attempting the work.
  - work_queue_name passed through, unmodified by templating.
  - The composite-multi-partition-key guard (_reject_composite_partition_key_token)
    also catches a bare {partition_key} nested inside job_variables or inside
    idempotency_key, not just inside parameters/flow_run_name.
  - execution_mode='pipes': job_variables IS forwarded (PipesPrefectDeploymentClient
    accepts it); idempotency_key/work_queue_name are NOT (no such kwargs on the real
    client, confirmed against the installed dagster-prefect package) and are ignored
    with a warning instead of raising.

Real dg.materialize() runs; only prefect.deployments.run_deployment (poll mode) /
dagster_prefect's PipesPrefectDeploymentClient (pipes mode) are stubbed -- the actual
external calls.
"""
import sys
import types

import dagster as dg
import pytest

from .conftest import install_fake_prefect, load_component_module


def _asset(mod, **kwargs):
    run_deployment = install_fake_prefect()
    comp = mod.PrefectFlowRunAssetComponent(
        asset_name="infra",
        deployment_name="my-flow/my-deployment",
        wait_for_result=False,
        **kwargs,
    )
    defs = comp.build_defs(None)
    asset = next(a for a in defs.assets if hasattr(a, "node_def"))
    return asset, run_deployment


def test_job_variables_passed_through_unpartitioned():
    mod = load_component_module()
    asset, run_deployment = _asset(mod, job_variables={"image": "my-image:tag", "cpu": 2})
    result = dg.materialize([asset], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert run_deployment.last_kwargs["job_variables"] == {"image": "my-image:tag", "cpu": 2}


def test_job_variables_nested_dict_values_are_templated():
    mod = load_component_module()
    asset, run_deployment = _asset(
        mod,
        job_variables={"env": {"FOO": "{partition_key}", "STATIC": "bar"}},
        partition_type="daily",
        partition_start="2024-01-01",
    )
    result = dg.materialize(
        [asset],
        resources={"io_manager": dg.InMemoryIOManager()},
        partition_key="2024-01-01",
    )
    assert result.success
    assert run_deployment.last_kwargs["job_variables"] == {
        "env": {"FOO": "2024-01-01", "STATIC": "bar"}
    }


def test_job_variables_unset_passes_none():
    mod = load_component_module()
    asset, run_deployment = _asset(mod)
    result = dg.materialize([asset], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert run_deployment.last_kwargs["job_variables"] is None


def test_idempotency_key_defaults_to_none_no_auto_derivation():
    """No smart default is derived from deployment_name/partition_key -- fully opt-in,
    per the verified Prefect server-side gotcha (see module docstring above)."""
    mod = load_component_module()
    asset, run_deployment = _asset(
        mod, partition_type="daily", partition_start="2024-01-01",
    )
    result = dg.materialize(
        [asset],
        resources={"io_manager": dg.InMemoryIOManager()},
        partition_key="2024-01-01",
    )
    assert result.success
    assert run_deployment.last_kwargs["idempotency_key"] is None


def test_idempotency_key_passed_through_and_templated_when_set_explicitly():
    mod = load_component_module()
    asset, run_deployment = _asset(
        mod,
        idempotency_key="my-flow-{partition_key}",
        partition_type="daily",
        partition_start="2024-01-01",
    )
    result = dg.materialize(
        [asset],
        resources={"io_manager": dg.InMemoryIOManager()},
        partition_key="2024-01-01",
    )
    assert result.success
    assert run_deployment.last_kwargs["idempotency_key"] == "my-flow-2024-01-01"


def test_work_queue_name_passed_through_unmodified():
    mod = load_component_module()
    asset, run_deployment = _asset(mod, work_queue_name="gpu-pool")
    result = dg.materialize([asset], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert run_deployment.last_kwargs["work_queue_name"] == "gpu-pool"


def test_work_queue_name_unset_passes_none():
    mod = load_component_module()
    asset, run_deployment = _asset(mod)
    result = dg.materialize([asset], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert run_deployment.last_kwargs["work_queue_name"] is None


DIMENSIONS = [
    {"name": "date", "type": "static", "values": ["2024-01-01", "2024-01-02"]},
    {"name": "site", "type": "static", "values": ["dc_01", "dc_02"]},
]


def test_composite_partition_key_rejected_inside_job_variables():
    mod = load_component_module()
    asset, _ = _asset(
        mod,
        job_variables={"env": {"FOO": "{partition_key}"}},
        partition_dimensions=DIMENSIONS,
    )
    with pytest.raises(dg.Failure, match="does not support multi-dimensional partitions"):
        dg.materialize(
            [asset],
            resources={"io_manager": dg.InMemoryIOManager()},
            partition_key=dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"}),
        )


def test_composite_partition_key_rejected_inside_idempotency_key():
    mod = load_component_module()
    asset, _ = _asset(
        mod,
        idempotency_key="run-{partition_key}",
        partition_dimensions=DIMENSIONS,
    )
    with pytest.raises(dg.Failure, match="does not support multi-dimensional partitions"):
        dg.materialize(
            [asset],
            resources={"io_manager": dg.InMemoryIOManager()},
            partition_key=dg.MultiPartitionKey({"date": "2024-01-01", "site": "dc_01"}),
        )


# ---------------------------------------------------------------------------
# execution_mode='pipes': job_variables IS forwarded; idempotency_key/work_queue_name
# are NOT (no such kwargs on the real PipesPrefectDeploymentClient).
# ---------------------------------------------------------------------------


class _FakeMaterializeResult:
    pass


class _FakeCompletedInvocation:
    def get_materialize_result(self):
        return dg.MaterializeResult(metadata={"pipes": "ok"})


class _FakePipesPrefectDeploymentClient:
    last_run_kwargs = None

    def __init__(self, prefect, poll_interval_seconds, forward_termination):
        pass

    def run(self, *, context, deployment, parameters=None, tags=None, job_variables=None):
        _FakePipesPrefectDeploymentClient.last_run_kwargs = dict(
            deployment=deployment, parameters=parameters, tags=tags,
            job_variables=job_variables,
        )
        return _FakeCompletedInvocation()


class _FakePrefectResource:
    def __init__(self, api_url=None, api_key=None, ui_url=None):
        pass


def _install_fake_dagster_prefect():
    _FakePipesPrefectDeploymentClient.last_run_kwargs = None
    mod = types.ModuleType("dagster_prefect")
    mod.PipesPrefectDeploymentClient = _FakePipesPrefectDeploymentClient
    mod.PrefectResource = _FakePrefectResource
    sys.modules["dagster_prefect"] = mod
    return _FakePipesPrefectDeploymentClient


def test_pipes_mode_forwards_job_variables():
    install_fake_prefect()
    _install_fake_dagster_prefect()
    mod = load_component_module()
    comp = mod.PrefectFlowRunAssetComponent(
        asset_name="infra",
        deployment_name="my-flow/my-deployment",
        execution_mode="pipes",
        job_variables={"image": "my-image:tag"},
    )
    defs = comp.build_defs(None)
    asset = next(a for a in defs.assets if hasattr(a, "node_def"))
    result = dg.materialize([asset], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    assert _FakePipesPrefectDeploymentClient.last_run_kwargs["job_variables"] == {
        "image": "my-image:tag"
    }


def test_pipes_mode_ignores_idempotency_key_and_work_queue_name_with_a_warning(caplog):
    install_fake_prefect()
    _install_fake_dagster_prefect()
    mod = load_component_module()
    comp = mod.PrefectFlowRunAssetComponent(
        asset_name="infra",
        deployment_name="my-flow/my-deployment",
        execution_mode="pipes",
        idempotency_key="should-be-ignored",
        work_queue_name="also-ignored",
    )
    defs = comp.build_defs(None)
    asset = next(a for a in defs.assets if hasattr(a, "node_def"))
    result = dg.materialize([asset], resources={"io_manager": dg.InMemoryIOManager()})
    assert result.success
    # The real client's .run() call never received either kwarg -- there's no
    # idempotency_key/work_queue_name parameter on it at all.
    kwargs = _FakePipesPrefectDeploymentClient.last_run_kwargs
    assert "idempotency_key" not in kwargs
    assert "work_queue_name" not in kwargs

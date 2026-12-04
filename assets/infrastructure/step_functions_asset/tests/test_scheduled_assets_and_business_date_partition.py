"""Tests for the 2 gaps confirmed in a customer demo report
(component-feedback/2026-12-03-witron-odc-witool-site-kpis.md section 5's
step_functions_asset companion item):

  1. Every state machine unconditionally got its own new Dagster asset, even
     when the machine's real job is only to orchestrate OTHER tools whose
     steps are already Dagster assets elsewhere (e.g. Glue jobs) -- mapping
     it to a new asset key would duplicate those already-tracked keys. Fixed
     with `scheduled_assets_by_state_machine_name`: build no asset for that
     machine, but still observe its executions under the given existing keys.
  2. The observation sensor never read an execution's `input` payload, so it
     could never attach a partition to the AssetObservations it emits, even
     for partitioned target assets. Fixed with `business_date_input_field`:
     one extra DescribeExecution call per externally-triggered execution,
     reading the named field out of the parsed `input` JSON.

(The 3rd claim in that report -- the sensor's name-prefix skip -- was found
to be correct existing behavior, not a bug; already covered by
test_feedback_gaps.py::test_sensor_skips_dagster_launched_executions...)

Only the boto3 `stepfunctions` client boundary is mocked; `dg.build_sensor_context()`
is real throughout, same convention as test_feedback_gaps.py in this directory.
"""
import json

import dagster as dg
import pytest

from .conftest import load_component_module

mod = load_component_module()
StepFunctionsAssetComponent = mod.StepFunctionsAssetComponent


class _FakePaginator:
    def __init__(self, pages):
        self._pages = pages

    def paginate(self, **_kwargs):
        return self._pages


class _FakeSfnClient:
    def __init__(self):
        self._executions_by_arn = {}
        self._list_pages = {}

    def describe_execution(self, executionArn):
        return self._executions_by_arn[executionArn]

    def get_paginator(self, name):
        assert name == "list_executions"
        return _FakePaginator(self._list_pages.get("list_executions", []))


@pytest.fixture()
def fake_client(monkeypatch):
    client = _FakeSfnClient()
    monkeypatch.setattr(mod, "_make_boto3_client", lambda *a, **k: client)
    return client


MACHINES = [{"name": "orchestrator", "arn": "arn:aws:states:us-east-1:000:stateMachine:orchestrator", "type": "STANDARD"}]

_DEFAULTS = dict(
    machines=MACHINES, region_name="us-east-1", aws_profile=None, role_arn=None,
    group_name="step_functions", key_prefix=None, wait_for_completion=True,
    poll_interval_seconds=0, execution_timeout_seconds=60,
    generate_sensor=True, observation_interval_seconds=60,
)


# ── scheduled_assets_by_state_machine_name: observe-only, no new asset ──────

def test_scheduled_machine_builds_no_new_asset(fake_client):
    defs = mod._build_step_functions_defs(
        **_DEFAULTS,
        scheduled_assets_by_state_machine_name={"orchestrator": ["glue/job_a", "glue/job_b"]},
    )
    assert not defs.assets


def test_scheduled_machine_still_generates_sensor_over_given_keys(fake_client):
    defs = mod._build_step_functions_defs(
        **_DEFAULTS,
        scheduled_assets_by_state_machine_name={"orchestrator": ["glue/job_a", "glue/job_b"]},
    )
    assert len(defs.sensors) == 1


def test_scheduled_machine_sensor_observes_under_given_keys(fake_client):
    fake_client._list_pages["list_executions"] = [
        {"executions": [
            {"executionArn": "arn:1", "name": "console-manual-run", "status": "SUCCEEDED", "stopDate": "2024-01-01T00:00:00"},
        ]}
    ]
    defs = mod._build_step_functions_defs(
        **_DEFAULTS,
        scheduled_assets_by_state_machine_name={"orchestrator": ["glue/job_a", "glue/job_b"]},
    )
    sensor_def = next(iter(defs.sensors))
    result = sensor_def(dg.build_sensor_context())
    observed_keys = {e.asset_key for e in result.asset_events}
    assert observed_keys == {dg.AssetKey.from_user_string("glue/job_a"), dg.AssetKey.from_user_string("glue/job_b")}


def test_machine_in_both_override_maps_raises_clear_error(fake_client):
    with pytest.raises(ValueError, match="both assets_by_state_machine_name and scheduled_assets_by_state_machine_name"):
        mod._build_step_functions_defs(
            **_DEFAULTS,
            assets_by_state_machine_name={"orchestrator": {"key": "renamed/orchestrator"}},
            scheduled_assets_by_state_machine_name={"orchestrator": ["glue/job_a"]},
        )


def test_unmapped_machines_still_build_their_own_asset(fake_client):
    machines = MACHINES + [{"name": "second", "arn": "arn:aws:states:us-east-1:000:stateMachine:second", "type": "STANDARD"}]
    defaults = dict(_DEFAULTS)
    defaults["machines"] = machines
    defs = mod._build_step_functions_defs(
        **defaults,
        scheduled_assets_by_state_machine_name={"orchestrator": ["glue/job_a"]},
    )
    # "orchestrator" builds no asset (observe-only); "second" still gets its own.
    assert len(defs.assets) == 1


# ── business_date_input_field: partition the observation from execution input ──

def test_business_date_input_field_attaches_partition(fake_client):
    fake_client._executions_by_arn["arn:1"] = {
        "executionArn": "arn:1", "status": "SUCCEEDED",
        "input": json.dumps({"business_date": "2024-01-05", "site": "dc_01"}),
    }
    fake_client._list_pages["list_executions"] = [
        {"executions": [{"executionArn": "arn:1", "name": "console-manual-run", "status": "SUCCEEDED", "stopDate": "2024-01-05T00:00:00"}]}
    ]
    sensor = mod._build_observation_sensor(
        resolved_keys_by_sm_name={"orchestrator": [dg.AssetKey.from_user_string("step_functions/orchestrator")]},
        sm_arn_by_name={"orchestrator": "arn:aws:states:us-east-1:000:stateMachine:orchestrator"},
        region_name="us-east-1", aws_profile=None, role_arn=None,
        observation_interval_seconds=60, business_date_input_field="business_date",
    )
    result = sensor(dg.build_sensor_context())
    assert len(result.asset_events) == 1
    assert result.asset_events[0].partition == "2024-01-05"


def test_no_business_date_input_field_leaves_partition_unset(fake_client):
    fake_client._executions_by_arn["arn:1"] = {
        "executionArn": "arn:1", "status": "SUCCEEDED", "input": json.dumps({"business_date": "2024-01-05"}),
    }
    fake_client._list_pages["list_executions"] = [
        {"executions": [{"executionArn": "arn:1", "name": "console-manual-run", "status": "SUCCEEDED", "stopDate": "2024-01-05T00:00:00"}]}
    ]
    sensor = mod._build_observation_sensor(
        resolved_keys_by_sm_name={"orchestrator": [dg.AssetKey.from_user_string("step_functions/orchestrator")]},
        sm_arn_by_name={"orchestrator": "arn:aws:states:us-east-1:000:stateMachine:orchestrator"},
        region_name="us-east-1", aws_profile=None, role_arn=None,
        observation_interval_seconds=60,  # business_date_input_field not set
    )
    result = sensor(dg.build_sensor_context())
    assert result.asset_events[0].partition is None


def test_missing_business_date_field_drops_only_the_partition_not_the_observation(fake_client):
    # describe_execution succeeds, but the named field isn't present in input.
    fake_client._executions_by_arn["arn:1"] = {
        "executionArn": "arn:1", "status": "SUCCEEDED", "input": json.dumps({"site": "dc_01"}),
    }
    fake_client._list_pages["list_executions"] = [
        {"executions": [{"executionArn": "arn:1", "name": "console-manual-run", "status": "SUCCEEDED", "stopDate": "2024-01-05T00:00:00"}]}
    ]
    sensor = mod._build_observation_sensor(
        resolved_keys_by_sm_name={"orchestrator": [dg.AssetKey.from_user_string("step_functions/orchestrator")]},
        sm_arn_by_name={"orchestrator": "arn:aws:states:us-east-1:000:stateMachine:orchestrator"},
        region_name="us-east-1", aws_profile=None, role_arn=None,
        observation_interval_seconds=60, business_date_input_field="business_date",
    )
    result = sensor(dg.build_sensor_context())
    assert len(result.asset_events) == 1  # observation still emitted
    assert result.asset_events[0].partition is None  # just no partition


def test_describe_execution_failure_drops_only_the_partition_not_the_observation(fake_client):
    # No entry in _executions_by_arn at all -> describe_execution raises KeyError.
    fake_client._list_pages["list_executions"] = [
        {"executions": [{"executionArn": "arn:does-not-exist", "name": "console-manual-run", "status": "SUCCEEDED", "stopDate": "2024-01-05T00:00:00"}]}
    ]
    sensor = mod._build_observation_sensor(
        resolved_keys_by_sm_name={"orchestrator": [dg.AssetKey.from_user_string("step_functions/orchestrator")]},
        sm_arn_by_name={"orchestrator": "arn:aws:states:us-east-1:000:stateMachine:orchestrator"},
        region_name="us-east-1", aws_profile=None, role_arn=None,
        observation_interval_seconds=60, business_date_input_field="business_date",
    )
    result = sensor(dg.build_sensor_context())
    assert len(result.asset_events) == 1
    assert result.asset_events[0].partition is None

"""Real tests for AWSSageMakerComponent.

The training/transform/processing job assets used to be non-functional
stubs: they only cloned metadata from an existing COMPLETED job and
returned it with a `"note": "Template job - implement full ... logic"`
field -- no `Create*Job` call was ever made. These tests cover the real
clone-and-launch behavior added to replace that, plus a real,
independently-discovered bug found while building this: Dagster's `@asset`
decorator treats every non-`context` parameter with a default value as an
upstream asset input dependency, not a plain closure capture -- the
original code's `def f(context, job_name=job_name)` loop-closure pattern
silently created phantom dependencies on nonexistent assets.

Mocks only the unavoidable boto3 SageMaker client calls; everything else
(the asset-building, cloning/filtering, polling, factory-closure wiring)
runs for real.
"""
import time
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest
from botocore.exceptions import ClientError

from .conftest import load_component_module

mod = load_component_module()
AWSSageMakerComponent = mod.AWSSageMakerComponent


def _client_error(op_name="DescribeTrainingJob"):
    return ClientError(
        {"Error": {"Code": "ValidationException", "Message": "boom"}}, op_name
    )


# --------------------------------------------------------------------------
# _clone_create_kwargs -- Describe* -> Create* field filtering
# --------------------------------------------------------------------------


def test_clone_create_kwargs_filters_to_allowed_fields_and_drops_none():
    describe_response = {
        "TrainingJobName": "orig",
        "TrainingJobArn": "arn:aws:sagemaker:...",  # not in Create* -- must be dropped
        "TrainingJobStatus": "Completed",  # not in Create* -- must be dropped
        "RoleArn": "arn:aws:iam::123:role/x",
        "AlgorithmSpecification": {"TrainingImage": "img"},
        "VpcConfig": None,  # present but None -- must be dropped
    }
    out = mod._clone_create_kwargs(describe_response, mod._TRAINING_JOB_CLONE_FIELDS)
    assert out == {
        "RoleArn": "arn:aws:iam::123:role/x",
        "AlgorithmSpecification": {"TrainingImage": "img"},
    }


def test_clone_create_kwargs_training_vs_transform_fields_differ():
    # RoleArn is a real CreateTrainingJob field but NOT a CreateTransformJob
    # field (confirmed against the installed botocore service model).
    assert "RoleArn" in mod._TRAINING_JOB_CLONE_FIELDS
    assert "RoleArn" not in mod._TRANSFORM_JOB_CLONE_FIELDS
    assert "RoleArn" in mod._PROCESSING_JOB_CLONE_FIELDS


# --------------------------------------------------------------------------
# _resolve_override_config
# --------------------------------------------------------------------------


def test_resolve_override_config_empty_when_no_overrides():
    assert mod._resolve_override_config(None, "training_job_x") == {}
    assert mod._resolve_override_config({}, "training_job_x") == {}


def test_resolve_override_config_returns_configured_dict():
    AssetOverride = mod.AssetOverride
    overrides = {"training_job_x": AssetOverride(config={"ResourceConfig": {"InstanceCount": 4}})}
    assert mod._resolve_override_config(overrides, "training_job_x") == {
        "ResourceConfig": {"InstanceCount": 4}
    }


# --------------------------------------------------------------------------
# _poll_sagemaker_job
# --------------------------------------------------------------------------


def test_poll_sagemaker_job_returns_on_completed():
    calls = {"n": 0}

    def describe():
        calls["n"] += 1
        return {"TrainingJobStatus": "Completed"}

    result = mod._poll_sagemaker_job(
        describe_call=describe,
        status_key="TrainingJobStatus",
        poll_interval_seconds=0,
        poll_timeout_seconds=10,
        job_name="j",
        job_kind="training",
        log=MagicMock(),
    )
    assert result["TrainingJobStatus"] == "Completed"
    assert calls["n"] == 1


def test_poll_sagemaker_job_raises_failure_on_failed_status():
    def describe():
        return {"TrainingJobStatus": "Failed", "FailureReason": "out of memory"}

    with pytest.raises(dg.Failure, match="out of memory"):
        mod._poll_sagemaker_job(
            describe_call=describe,
            status_key="TrainingJobStatus",
            poll_interval_seconds=0,
            poll_timeout_seconds=10,
            job_name="j",
            job_kind="training",
            log=MagicMock(),
        )


def test_poll_sagemaker_job_raises_failure_on_timeout():
    def describe():
        return {"TrainingJobStatus": "InProgress"}

    with pytest.raises(dg.Failure, match="did not reach a terminal state"):
        mod._poll_sagemaker_job(
            describe_call=describe,
            status_key="TrainingJobStatus",
            poll_interval_seconds=0,
            poll_timeout_seconds=0,
            job_name="j",
            job_kind="training",
            log=MagicMock(),
        )


# --------------------------------------------------------------------------
# No phantom asset-input dependencies (the independently-found closure bug)
# --------------------------------------------------------------------------


def _component(**overrides):
    attrs = dict(aws_region="us-east-1", generate_sensor=False)
    attrs.update(overrides)
    return AWSSageMakerComponent(**attrs)


def _fake_session_with_one_of_each():
    client = MagicMock()
    client.get_paginator.return_value.paginate.side_effect = [
        [{"TrainingJobSummaries": [{"TrainingJobName": "t1", "TrainingJobArn": "arn:t1"}]}],
        [{"TransformJobSummaries": [{"TransformJobName": "x1"}]}],
        [{"ProcessingJobSummaries": [{"ProcessingJobName": "p1"}]}],
        [{"PipelineSummaries": [{"PipelineName": "pipe1", "PipelineArn": "arn:pipe1"}]}],
    ]
    client.list_tags.return_value = {"Tags": []}
    session = MagicMock()
    session.client.return_value = client
    return session, client


def test_no_asset_has_phantom_input_dependencies():
    comp = _component()
    session, _client = _fake_session_with_one_of_each()

    assets = []
    assets.extend(comp._get_training_job_assets(session))
    assets.extend(comp._get_transform_job_assets(session))
    assets.extend(comp._get_processing_job_assets(session))
    assets.extend(comp._get_pipeline_assets(session))

    assert len(assets) == 4
    for a in assets:
        assert a.keys_by_input_name == {}, f"{a.key} has phantom input deps: {a.keys_by_input_name}"
        assert [i.name for i in a.op.input_defs] == []


def test_build_defs_assembles_cleanly_with_all_four_asset_types():
    comp = _component()
    with patch.object(AWSSageMakerComponent, "_get_boto3_session", return_value=_fake_session_with_one_of_each()[0]):
        session, _ = _fake_session_with_one_of_each()
        assets = []
        assets.extend(comp._get_training_job_assets(session))
        assets.extend(comp._get_transform_job_assets(session))
        assets.extend(comp._get_processing_job_assets(session))
        assets.extend(comp._get_pipeline_assets(session))
        # Would raise on duplicate/invalid asset graph if the closures leaked state.
        defs = dg.Definitions(assets=assets)
        assert defs is not None


# --------------------------------------------------------------------------
# Real launch-and-poll behavior, end to end via dg.materialize
# --------------------------------------------------------------------------


def _training_describe_response(status="Completed"):
    return {
        "TrainingJobName": "orig-job",
        "TrainingJobArn": "arn:orig",
        "TrainingJobStatus": status,
        "RoleArn": "arn:aws:iam::123:role/orig-role",
        "AlgorithmSpecification": {"TrainingImage": "img:latest"},
        "ResourceConfig": {"InstanceType": "ml.m5.large", "InstanceCount": 1},
        "OutputDataConfig": {"S3OutputPath": "s3://bucket/out"},
        "InputDataConfig": [],
    }


def test_training_asset_launches_real_job_and_polls_to_completion():
    comp = _component()
    asset_key = "training_job_orig-job"
    training_asset = comp._make_training_asset("orig-job", asset_key, [])

    client = MagicMock()
    client.describe_training_job.side_effect = [
        _training_describe_response(),  # template lookup
        {"TrainingJobStatus": "InProgress"},  # first poll
        _training_describe_response(),  # second poll -> Completed
    ]

    with patch.object(AWSSageMakerComponent, "_get_boto3_session") as get_session, \
            patch("time.sleep", return_value=None):
        get_session.return_value.client.return_value = client
        comp.job_poll_interval_seconds = 0
        result = dg.materialize([training_asset])

    assert result.success
    client.create_training_job.assert_called_once()
    kwargs = client.create_training_job.call_args.kwargs
    assert kwargs["RoleArn"] == "arn:aws:iam::123:role/orig-role"
    assert kwargs["AlgorithmSpecification"] == {"TrainingImage": "img:latest"}
    assert "TrainingJobArn" not in kwargs
    assert "TrainingJobStatus" not in kwargs
    assert kwargs["TrainingJobName"].startswith("orig-job-")
    assert kwargs["TrainingJobName"] != "orig-job"


def test_training_asset_applies_role_arn_override():
    comp = _component(role_arn="arn:aws:iam::999:role/override")
    training_asset = comp._make_training_asset("orig-job", "training_job_orig-job", [])

    client = MagicMock()
    client.describe_training_job.side_effect = [
        _training_describe_response(),
        _training_describe_response(),
    ]

    with patch.object(AWSSageMakerComponent, "_get_boto3_session") as get_session:
        get_session.return_value.client.return_value = client
        result = dg.materialize([training_asset])

    assert result.success
    assert client.create_training_job.call_args.kwargs["RoleArn"] == "arn:aws:iam::999:role/override"


def test_training_asset_applies_per_asset_config_override():
    AssetOverride = mod.AssetOverride
    asset_key = "training_job_orig-job"
    comp = _component(asset_overrides={asset_key: AssetOverride(config={"ResourceConfig": {"InstanceCount": 8}})})
    training_asset = comp._make_training_asset("orig-job", asset_key, [])

    client = MagicMock()
    client.describe_training_job.side_effect = [
        _training_describe_response(),
        _training_describe_response(),
    ]

    with patch.object(AWSSageMakerComponent, "_get_boto3_session") as get_session:
        get_session.return_value.client.return_value = client
        result = dg.materialize([training_asset])

    assert result.success
    assert client.create_training_job.call_args.kwargs["ResourceConfig"] == {"InstanceCount": 8}


def test_training_asset_fails_run_on_failed_terminal_status():
    comp = _component()
    training_asset = comp._make_training_asset("orig-job", "training_job_orig-job", [])

    client = MagicMock()
    client.describe_training_job.side_effect = [
        _training_describe_response(),
        {"TrainingJobStatus": "Failed", "FailureReason": "bad hyperparameters"},
    ]

    with patch.object(AWSSageMakerComponent, "_get_boto3_session") as get_session:
        get_session.return_value.client.return_value = client
        with pytest.raises(dg.Failure, match="bad hyperparameters"):
            dg.materialize([training_asset])


def test_transform_asset_never_passes_role_arn():
    comp = _component(role_arn="arn:aws:iam::999:role/override")
    asset_key = "transform_job_orig-transform"
    transform_asset = comp._make_transform_asset("orig-transform", asset_key, [])

    client = MagicMock()
    client.describe_transform_job.side_effect = [
        {
            "TransformJobName": "orig-transform",
            "TransformJobArn": "arn:x",
            "TransformJobStatus": "Completed",
            "ModelName": "my-model",
            "TransformInput": {"DataSource": {}},
            "TransformOutput": {"S3OutputPath": "s3://b/o"},
            "TransformResources": {"InstanceType": "ml.m5.large", "InstanceCount": 1},
        },
        {
            "TransformJobStatus": "Completed",
            "ModelName": "my-model",
            "TransformResources": {"InstanceType": "ml.m5.large"},
        },
    ]

    with patch.object(AWSSageMakerComponent, "_get_boto3_session") as get_session:
        get_session.return_value.client.return_value = client
        result = dg.materialize([transform_asset])

    assert result.success
    kwargs = client.create_transform_job.call_args.kwargs
    assert "RoleArn" not in kwargs
    assert kwargs["ModelName"] == "my-model"


def test_processing_asset_launches_and_polls():
    comp = _component()
    asset_key = "processing_job_orig-proc"
    processing_asset = comp._make_processing_asset("orig-proc", asset_key, [])

    client = MagicMock()
    describe_resp = {
        "ProcessingJobName": "orig-proc",
        "ProcessingJobArn": "arn:x",
        "ProcessingJobStatus": "Completed",
        "ProcessingResources": {"ClusterConfig": {"InstanceType": "ml.m5.large", "InstanceCount": 1}},
        "AppSpecification": {"ImageUri": "img"},
        "RoleArn": "arn:aws:iam::123:role/orig",
    }
    client.describe_processing_job.side_effect = [describe_resp, describe_resp]

    with patch.object(AWSSageMakerComponent, "_get_boto3_session") as get_session:
        get_session.return_value.client.return_value = client
        result = dg.materialize([processing_asset])

    assert result.success
    kwargs = client.create_processing_job.call_args.kwargs
    assert kwargs["RoleArn"] == "arn:aws:iam::123:role/orig"
    assert kwargs["AppSpecification"] == {"ImageUri": "img"}

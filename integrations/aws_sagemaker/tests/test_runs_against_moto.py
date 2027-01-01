"""The component against moto's imitation of SageMaker: real boto3 calls, checked against AWS's own request shapes."""
import json
import re

import dagster as dg
import pytest

boto3 = pytest.importorskip("boto3")
pytest.importorskip("moto")
from moto import mock_aws  # noqa: E402

from ..component import AWSSageMakerComponent, AssetOverride, _group_launches, _new_job_name  # noqa: E402

ROLE = "arn:aws:iam::123456789012:role/sagemaker"
CLUSTER = {"InstanceType": "ml.m5.large", "InstanceCount": 1, "VolumeSizeInGB": 10}


@pytest.fixture
def sagemaker(monkeypatch):
    for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(key, "testing")
    with mock_aws():
        client = boto3.client("sagemaker", region_name="us-east-1")
        client.create_training_job(
            TrainingJobName="churn", RoleArn=ROLE, AlgorithmSpecification={"TrainingImage": "img", "TrainingInputMode": "File"},
            OutputDataConfig={"S3OutputPath": "s3://b/out"}, ResourceConfig=CLUSTER, StoppingCondition={"MaxRuntimeInSeconds": 60},
            HyperParameters={"depth": "3"}, Tags=[{"Key": "team", "Value": "risk"}])
        client.create_model(ModelName="m", ExecutionRoleArn=ROLE, PrimaryContainer={"Image": "img"})
        client.create_transform_job(
            TransformJobName="score", ModelName="m", TransformOutput={"S3OutputPath": "s3://b/o"},
            TransformInput={"DataSource": {"S3DataSource": {"S3DataType": "S3Prefix", "S3Uri": "s3://b/i"}}},
            TransformResources={"InstanceType": "ml.m5.large", "InstanceCount": 1}, Tags=[{"Key": "other", "Value": "x"}])
        client.create_processing_job(
            ProcessingJobName="features", RoleArn=ROLE, AppSpecification={"ImageUri": "img"}, ProcessingResources={"ClusterConfig": CLUSTER})
        client.create_pipeline(
            PipelineName="nightly", ClientRequestToken="t" * 32, RoleArn=ROLE, Tags=[{"Key": "other", "Value": "x"}],
            PipelineDefinition=json.dumps({"Version": "2020-12-01", "Steps": []}))
        yield client


# moto forgets a processing job's machines; AWS doesn't.
MACHINES = {"processing_job_features": AssetOverride(config={"ProcessingResources": {"ClusterConfig": CLUSTER}})}


def _assets(**settings):
    settings = {"asset_overrides": MACHINES, **settings}
    component = AWSSageMakerComponent(**{"aws_region": "us-east-1", "generate_sensor": False, "job_poll_interval_seconds": 0, **settings})
    return {a.key.to_user_string(): a for a in component.build_defs(None).assets}


def test_every_kind_runs_and_a_run_is_not_one_more_asset(sagemaker):
    names = {"training_job_churn", "transform_job_score", "processing_job_features", "pipeline_nightly"}
    for _ in range(2):
        assets = _assets()
        assert set(assets) == names
        result = dg.materialize(list(assets.values()))
        assert result.success
    assert set(_assets()) == names
    jobs = [j["TrainingJobName"] for j in sagemaker.list_training_jobs()["TrainingJobSummaries"]]
    assert len(jobs) == 3 and all(re.fullmatch(r"churn(-dg\d{13})?", j) for j in jobs)
    assert sagemaker.describe_training_job(TrainingJobName=jobs[-1])["HyperParameters"] == {"depth": "3"}
    metadata = result.asset_materializations_for_node("pipeline_nightly")[0].metadata
    assert metadata["status"].value == "Succeeded"


def test_tag_filter_leaves_untagged_out(sagemaker):
    assert set(_assets(filter_by_tags="team")) == {"training_job_churn"}


def test_partition_reaches_the_job(sagemaker):
    assets = _assets(
        partition_type="daily", partition_start="2026-01-01",
        asset_overrides={"training_job_churn": AssetOverride(config={"HyperParameters": {"day": "{partition_key}"}}),
                         "pipeline_nightly": AssetOverride(config={"PipelineParameters": {"Day": "{partition_key}"}})})
    result = dg.materialize([assets["training_job_churn"], assets["pipeline_nightly"]], partition_key="2026-01-05")
    name = result.output_for_node("training_job_churn")["new_job_name"]
    assert sagemaker.describe_training_job(TrainingJobName=name)["HyperParameters"] == {"day": "2026-01-05"}
    arn = result.output_for_node("pipeline_nightly")["execution_arn"]
    assert sagemaker.list_pipeline_parameters_for_execution(PipelineExecutionArn=arn)["PipelineParameters"] == [{"Name": "Day", "Value": "2026-01-05"}]


def test_sensor_sees_jobs_started_elsewhere_only(sagemaker):
    dg.materialize([_assets()["training_job_churn"]])
    defs = AWSSageMakerComponent(aws_region="us-east-1", import_pipelines=False).build_defs(None)
    with dg.build_sensor_context() as context:
        events = list(defs.sensors)[0](context).asset_events
    assert {e.asset_key.to_user_string() for e in events} == {"training_job_churn", "transform_job_score", "processing_job_features"}


def test_names():
    long = "a" * 63
    assert len(_new_job_name(long)) == 63
    jobs = [{"N": n} for n in (long, _new_job_name(long), "x", "x-1700000000", "y-1700000000")]
    assert set(_group_launches(jobs, "N")) == {long, "x", "y-1700000000"}


def test_failed_pipeline_fails_the_run(sagemaker, monkeypatch):
    from moto.sagemaker.models import FakePipelineExecution
    start = FakePipelineExecution.__init__

    def failing(self, *args, **kwargs):
        start(self, *args, **kwargs)
        self.pipeline_execution_status = "Failed"

    monkeypatch.setattr(FakePipelineExecution, "__init__", failing)
    assert not dg.materialize([_assets()["pipeline_nightly"]], raise_on_error=False).success
    assert dg.materialize([_assets(wait_for_pipelines=False)["pipeline_nightly"]]).success

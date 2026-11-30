import json
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest


def _make_job(job_id="job-1", name="my-job", state="JOB_STATE_RUNNING"):
    from google.cloud import dataflow_v1beta3 as df

    job = MagicMock()
    job.id = job_id
    job.name = name
    job.current_state = getattr(df.JobState, state)
    return job


@patch("google.cloud.dataflow_v1beta3.JobsV1Beta3Client")
@patch("google.cloud.dataflow_v1beta3.TemplatesServiceClient")
def test_launch_classic_template_success(mock_templates_cls, mock_jobs_cls, mod):
    mock_templates = MagicMock()
    mock_templates_cls.return_value = mock_templates
    launched_job = _make_job(state="JOB_STATE_RUNNING")
    mock_templates.launch_template.return_value = MagicMock(job=launched_job)

    mock_jobs = MagicMock()
    mock_jobs_cls.return_value = mock_jobs
    mock_jobs.get_job.return_value = _make_job(state="JOB_STATE_DONE")

    resource = mod.DataflowResource(project_id="my-proj", location="us-central1")
    result = resource.launch_classic_template_and_wait(
        gcs_path="gs://bucket/templates/my-template",
        job_name="my-job",
        parameters={"input": "gs://in"},
        poll_interval_seconds=0,
        poll_timeout_seconds=5,
    )

    assert result["job_id"] == "job-1"
    assert result["final_state"] == "JOB_STATE_DONE"
    req = mock_templates.launch_template.call_args.kwargs["request"]
    assert req.project_id == "my-proj"
    assert req.gcs_path == "gs://bucket/templates/my-template"
    assert req.launch_parameters.job_name == "my-job"
    assert dict(req.launch_parameters.parameters) == {"input": "gs://in"}


@patch("google.cloud.dataflow_v1beta3.JobsV1Beta3Client")
@patch("google.cloud.dataflow_v1beta3.TemplatesServiceClient")
def test_launch_classic_template_failure_raises(mock_templates_cls, mock_jobs_cls, mod):
    mock_templates = MagicMock()
    mock_templates_cls.return_value = mock_templates
    mock_templates.launch_template.return_value = MagicMock(job=_make_job())

    mock_jobs = MagicMock()
    mock_jobs_cls.return_value = mock_jobs
    mock_jobs.get_job.return_value = _make_job(state="JOB_STATE_FAILED")

    resource = mod.DataflowResource(project_id="my-proj")
    with pytest.raises(dg.Failure):
        resource.launch_classic_template_and_wait(
            gcs_path="gs://bucket/templates/t", job_name="j",
            poll_interval_seconds=0, poll_timeout_seconds=5,
        )


@patch("google.cloud.dataflow_v1beta3.JobsV1Beta3Client")
@patch("google.cloud.dataflow_v1beta3.FlexTemplatesServiceClient")
def test_launch_flex_template_success(mock_flex_cls, mock_jobs_cls, mod):
    mock_flex = MagicMock()
    mock_flex_cls.return_value = mock_flex
    mock_flex.launch_flex_template.return_value = MagicMock(job=_make_job(job_id="flex-1"))

    mock_jobs = MagicMock()
    mock_jobs_cls.return_value = mock_jobs
    mock_jobs.get_job.return_value = _make_job(job_id="flex-1", state="JOB_STATE_DONE")

    resource = mod.DataflowResource(project_id="my-proj")
    result = resource.launch_flex_template_and_wait(
        container_spec_gcs_path="gs://bucket/flex/spec.json",
        job_name="flex-job",
        parameters={"foo": "bar"},
        poll_interval_seconds=0, poll_timeout_seconds=5,
    )

    assert result["job_id"] == "flex-1"
    assert result["final_state"] == "JOB_STATE_DONE"
    req = mock_flex.launch_flex_template.call_args.kwargs["request"]
    assert req.launch_parameter.container_spec_gcs_path == "gs://bucket/flex/spec.json"
    assert req.launch_parameter.job_name == "flex-job"


@patch("google.cloud.dataflow_v1beta3.JobsV1Beta3Client")
@patch("google.cloud.dataflow_v1beta3.TemplatesServiceClient")
def test_no_wait_skips_polling(mock_templates_cls, mock_jobs_cls, mod):
    mock_templates = MagicMock()
    mock_templates_cls.return_value = mock_templates
    mock_templates.launch_template.return_value = MagicMock(job=_make_job())

    resource = mod.DataflowResource(project_id="my-proj")
    result = resource.launch_classic_template_and_wait(
        gcs_path="gs://bucket/t", job_name="j", wait_for_completion=False,
    )

    assert "final_state" not in result
    mock_jobs_cls.return_value.get_job.assert_not_called()


@patch("google.cloud.dataflow_v1beta3.JobsV1Beta3Client")
@patch("google.cloud.dataflow_v1beta3.TemplatesServiceClient")
def test_poll_timeout_raises_failure(mock_templates_cls, mock_jobs_cls, mod):
    mock_templates = MagicMock()
    mock_templates_cls.return_value = mock_templates
    mock_templates.launch_template.return_value = MagicMock(job=_make_job())

    mock_jobs = MagicMock()
    mock_jobs_cls.return_value = mock_jobs
    mock_jobs.get_job.return_value = _make_job(state="JOB_STATE_RUNNING")

    resource = mod.DataflowResource(project_id="my-proj")
    with pytest.raises(dg.Failure, match="did not reach a terminal state"):
        resource.launch_classic_template_and_wait(
            gcs_path="gs://bucket/t", job_name="j",
            poll_interval_seconds=0, poll_timeout_seconds=0,
        )


@patch("google.cloud.dataflow_v1beta3.TemplatesServiceClient")
def test_environment_passthrough_builds_runtime_environment(mock_templates_cls, mod):
    mock_templates = MagicMock()
    mock_templates_cls.return_value = mock_templates
    mock_templates.launch_template.return_value = MagicMock(job=_make_job(state="JOB_STATE_DONE"))

    resource = mod.DataflowResource(project_id="my-proj")
    resource.launch_classic_template_and_wait(
        gcs_path="gs://bucket/t", job_name="j",
        environment={"max_workers": 5, "machine_type": "n1-standard-4"},
        wait_for_completion=False,
    )

    req = mock_templates.launch_template.call_args.kwargs["request"]
    assert req.launch_parameters.environment.max_workers == 5
    assert req.launch_parameters.environment.machine_type == "n1-standard-4"


def test_credentials_env_var_missing_raises(mod):
    resource = mod.DataflowResource(project_id="my-proj", credentials_env_var="NOT_SET_XYZ")
    with pytest.raises(ValueError, match="NOT_SET_XYZ"):
        resource._credentials()


@patch("google.oauth2.service_account.Credentials.from_service_account_info", return_value="fake-creds")
def test_credentials_env_var_resolves(mock_from_info, mod, monkeypatch):
    creds_json = {"type": "service_account", "project_id": "my-proj"}
    monkeypatch.setenv("MY_CREDS_ENV", json.dumps(creds_json))
    resource = mod.DataflowResource(project_id="my-proj", credentials_env_var="MY_CREDS_ENV")
    assert resource._credentials() == "fake-creds"
    mock_from_info.assert_called_once_with(creds_json)


def test_component_registers_resource(mod):
    component = mod.DataflowResourceComponent(project_id="my-proj", resource_key="my_dataflow")
    defs = component.build_defs(context=MagicMock())
    assert "my_dataflow" in defs.resources
    assert isinstance(defs.resources["my_dataflow"], mod.DataflowResource)

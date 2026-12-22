"""Each helper closes its Dataflow client's gRPC transport as soon as it is done with it --
on success and on failure."""
from unittest.mock import MagicMock, patch

import dagster as dg
import pytest

from .test_dataflow_resource import _make_job


@patch("google.cloud.dataflow_v1beta3.JobsV1Beta3Client")
@patch("google.cloud.dataflow_v1beta3.TemplatesServiceClient")
def test_classic_launch_closes_templates_and_jobs_clients(mock_templates_cls, mock_jobs_cls, mod):
    templates, jobs = MagicMock(), MagicMock()
    mock_templates_cls.return_value, mock_jobs_cls.return_value = templates, jobs
    templates.launch_template.return_value = MagicMock(job=_make_job())
    jobs.get_job.return_value = _make_job(state="JOB_STATE_DONE")

    r = mod.DataflowResource(project_id="p", location="us-central1")
    r.launch_classic_template_and_wait(gcs_path="gs://t", job_name="j", poll_interval_seconds=0, poll_timeout_seconds=5)

    templates.transport.close.assert_called_once_with()
    jobs.transport.close.assert_called_once_with()


@patch("google.cloud.dataflow_v1beta3.JobsV1Beta3Client")
@patch("google.cloud.dataflow_v1beta3.FlexTemplatesServiceClient")
def test_flex_launch_closes_its_clients(mock_flex_cls, mock_jobs_cls, mod):
    flex, jobs = MagicMock(), MagicMock()
    mock_flex_cls.return_value, mock_jobs_cls.return_value = flex, jobs
    flex.launch_flex_template.return_value = MagicMock(job=_make_job())
    jobs.get_job.return_value = _make_job(state="JOB_STATE_DONE")

    r = mod.DataflowResource(project_id="p", location="us-central1")
    r.launch_flex_template_and_wait(container_spec_gcs_path="gs://s", job_name="j", poll_interval_seconds=0, poll_timeout_seconds=5)

    flex.transport.close.assert_called_once_with()
    jobs.transport.close.assert_called_once_with()


@patch("google.cloud.dataflow_v1beta3.TemplatesServiceClient")
def test_templates_client_closed_when_launch_raises(mock_templates_cls, mod):
    templates = MagicMock()
    mock_templates_cls.return_value = templates
    templates.launch_template.side_effect = RuntimeError("quota")

    r = mod.DataflowResource(project_id="p", location="us-central1")
    with pytest.raises(RuntimeError, match="quota"):
        r.launch_classic_template_and_wait(gcs_path="gs://t", job_name="j")
    templates.transport.close.assert_called_once_with()


@patch("google.cloud.dataflow_v1beta3.JobsV1Beta3Client")
@patch("google.cloud.dataflow_v1beta3.TemplatesServiceClient")
def test_jobs_client_closed_when_polling_times_out(mock_templates_cls, mock_jobs_cls, mod):
    templates, jobs = MagicMock(), MagicMock()
    mock_templates_cls.return_value, mock_jobs_cls.return_value = templates, jobs
    templates.launch_template.return_value = MagicMock(job=_make_job())
    jobs.get_job.return_value = _make_job(state="JOB_STATE_RUNNING")

    r = mod.DataflowResource(project_id="p", location="us-central1")
    with pytest.raises(dg.Failure):
        r.launch_classic_template_and_wait(gcs_path="gs://t", job_name="j", poll_interval_seconds=0, poll_timeout_seconds=0)
    jobs.transport.close.assert_called_once_with()


@patch("google.cloud.dataflow_v1beta3.TemplatesServiceClient")
def test_close_error_does_not_mask_the_result(mock_templates_cls, mod):
    templates = MagicMock()
    mock_templates_cls.return_value = templates
    templates.launch_template.return_value = MagicMock(job=_make_job())
    templates.transport.close.side_effect = RuntimeError("close failed")

    r = mod.DataflowResource(project_id="p", location="us-central1")
    assert r.launch_classic_template_and_wait(gcs_path="gs://t", job_name="j", wait_for_completion=False)["job_id"] == "job-1"

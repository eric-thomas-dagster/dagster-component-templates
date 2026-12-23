"""DataflowResourceComponent.

Register a reusable `DataflowResource` exposing `launch_classic_template_and_wait`
/`launch_flex_template_and_wait` -- the Airflow `DataflowTemplatedJobStartOperator`
equivalent, as an injectable resource method rather than baked into a
single-purpose asset.

This is a DIFFERENT capability than `integrations/google_dataflow`'s
`GoogleDataflowComponent`: that component ENUMERATES jobs that already exist
in a project/location and builds one observable/materializable asset per
discovered job -- it never launches a NEW job (its own docstring used to
claim otherwise via a leftover "Template job" placeholder; that's now fixed
to point here). This resource is the one that actually calls Dataflow's
real template-launch APIs.

Verified directly against the installed `google-cloud-dataflow-client`
package (not guessed): `dataflow_v1beta3.TemplatesServiceClient.launch_template`
(classic templates, `LaunchTemplateRequest{project_id, gcs_path, location,
launch_parameters: LaunchTemplateParameters{job_name, parameters, environment:
RuntimeEnvironment}}`) and `dataflow_v1beta3.FlexTemplatesServiceClient.
launch_flex_template` (Flex templates, `LaunchFlexTemplateRequest{project_id,
location, launch_parameter: LaunchFlexTemplateParameter{job_name,
container_spec_gcs_path, parameters, environment: FlexTemplateRuntimeEnvironment}}`).
Both responses carry `.job` (a real `Job` with `.id`/`.name`/`.current_state`).
Completion is tracked via `JobsV1Beta3Client.get_job` polling `current_state`
against the real `JobState` enum's terminal values (`JOB_STATE_DONE`,
`JOB_STATE_FAILED`, `JOB_STATE_CANCELLED`, `JOB_STATE_UPDATED`,
`JOB_STATE_DRAINED`) -- there is no job-level webhook/callback, polling is
the only mechanism Dataflow's own client library exposes.
"""
from typing import Any, Dict, Optional

import dagster as dg
from pydantic import Field

_TERMINAL_FAILURE_STATES = {"JOB_STATE_FAILED", "JOB_STATE_CANCELLED"}
_TERMINAL_STATES = _TERMINAL_FAILURE_STATES | {
    "JOB_STATE_DONE", "JOB_STATE_UPDATED", "JOB_STATE_DRAINED",
}


def _resolve_dataflow_credentials(credentials, credentials_path, credentials_env_var):
    """Returns a `google.oauth2.service_account.Credentials` object, or None to
    let the Dataflow client fall back to Application Default Credentials
    (matches `integrations/google_dataflow`'s own `_get_client()` behavior --
    no credentials_path set means "let the client library discover ADC").
    """
    import json
    import os

    from google.oauth2 import service_account

    creds_dict = credentials
    if creds_dict is None and credentials_path:
        with open(credentials_path, "r", encoding="utf-8") as fh:
            creds_dict = json.load(fh)
    if creds_dict is None and credentials_env_var:
        raw = os.environ.get(credentials_env_var)
        if not raw:
            raise ValueError(f"Env var {credentials_env_var!r} (credentials_env_var) is not set.")
        creds_dict = json.loads(raw)
    if creds_dict is None:
        return None
    return service_account.Credentials.from_service_account_info(creds_dict)


def _close_client(client) -> None:
    """Release a google-cloud-dataflow (GAPIC) client's gRPC channel. Called as soon as a
    helper is done with its client; never raises (must not mask the helper's own result
    or error)."""
    try:
        client.transport.close()
    except Exception as e:  # noqa: BLE001
        dg.get_dagster_logger().warning(f"dataflow_resource: error closing a Dataflow client: {e}")


class DataflowResource(dg.ConfigurableResource):
    """Launch Dataflow jobs from classic or Flex templates and poll to completion --
    the Airflow `DataflowTemplatedJobStartOperator` equivalent. Injectable into any
    op or asset you write.
    """

    project_id: str
    location: str = "us-central1"
    credentials: Optional[Dict[str, Any]] = None
    credentials_path: Optional[str] = None
    credentials_env_var: Optional[str] = None

    def _credentials(self):
        return _resolve_dataflow_credentials(self.credentials, self.credentials_path, self.credentials_env_var)

    def _templates_client(self):
        from google.cloud import dataflow_v1beta3 as df

        creds = self._credentials()
        return df.TemplatesServiceClient(credentials=creds) if creds is not None else df.TemplatesServiceClient()

    def _flex_templates_client(self):
        from google.cloud import dataflow_v1beta3 as df

        creds = self._credentials()
        return df.FlexTemplatesServiceClient(credentials=creds) if creds is not None else df.FlexTemplatesServiceClient()

    def _jobs_client(self):
        from google.cloud import dataflow_v1beta3 as df

        creds = self._credentials()
        return df.JobsV1Beta3Client(credentials=creds) if creds is not None else df.JobsV1Beta3Client()

    def launch_classic_template_and_wait(
        self,
        gcs_path: str,
        job_name: str,
        parameters: Optional[Dict[str, str]] = None,
        environment: Optional[Dict[str, Any]] = None,
        location: Optional[str] = None,
        wait_for_completion: bool = True,
        poll_interval_seconds: float = 15.0,
        poll_timeout_seconds: Optional[float] = 1800.0,
        log=None,
    ) -> Dict[str, Any]:
        """Launch a job from a classic (JSON) Dataflow template.

        `environment` is passed straight through to `RuntimeEnvironment`
        (fields like `num_workers`, `max_workers`, `machine_type`,
        `service_account_email`, `temp_location`, `network`, `subnetwork`,
        `additional_experiments`, ... -- the real RuntimeEnvironment fields,
        verified against the installed client; any unrecognized key raises
        from the client library itself rather than being silently dropped).

        Returns `{job_id, job_name, initial_state, final_state?}`. Raises
        `dg.Failure` if the job ends in `JOB_STATE_FAILED`/`JOB_STATE_CANCELLED`.
        """
        from google.cloud import dataflow_v1beta3 as df

        loc = location or self.location
        client = self._templates_client()
        launch_parameters = df.LaunchTemplateParameters(
            job_name=job_name,
            parameters=parameters or {},
            environment=df.RuntimeEnvironment(**environment) if environment else None,
        )
        request = df.LaunchTemplateRequest(
            project_id=self.project_id,
            gcs_path=gcs_path,
            location=loc,
            launch_parameters=launch_parameters,
        )
        try:
            response = client.launch_template(request=request)
        finally:
            _close_client(client)
        job = response.job
        result: Dict[str, Any] = {
            "job_id": job.id,
            "job_name": job.name,
            "initial_state": job.current_state.name if job.current_state is not None else "UNKNOWN",
        }
        if log:
            log.info(f"dataflow_resource: launched classic template job {job.name!r} ({job.id})")
        if wait_for_completion:
            final_state = self._poll_job(job.id, loc, poll_interval_seconds, poll_timeout_seconds, log)
            result["final_state"] = final_state
            if final_state in _TERMINAL_FAILURE_STATES:
                raise dg.Failure(
                    description=f"Dataflow job {job.name!r} ({job.id}) ended in state {final_state!r}.",
                    metadata={"job_id": dg.MetadataValue.text(job.id), "job_name": dg.MetadataValue.text(job.name)},
                )
        return result

    def launch_flex_template_and_wait(
        self,
        container_spec_gcs_path: str,
        job_name: str,
        parameters: Optional[Dict[str, str]] = None,
        environment: Optional[Dict[str, Any]] = None,
        location: Optional[str] = None,
        wait_for_completion: bool = True,
        poll_interval_seconds: float = 15.0,
        poll_timeout_seconds: Optional[float] = 1800.0,
        log=None,
    ) -> Dict[str, Any]:
        """Launch a job from a Flex (container-based) Dataflow template.

        `environment` is passed through to `FlexTemplateRuntimeEnvironment`
        (its own, slightly different field set from classic templates'
        `RuntimeEnvironment` -- verified against the installed client;
        unrecognized keys raise from the client library itself).

        Returns `{job_id, job_name, initial_state, final_state?}`. Raises
        `dg.Failure` if the job ends in `JOB_STATE_FAILED`/`JOB_STATE_CANCELLED`.
        """
        from google.cloud import dataflow_v1beta3 as df

        loc = location or self.location
        client = self._flex_templates_client()
        launch_parameter = df.LaunchFlexTemplateParameter(
            job_name=job_name,
            container_spec_gcs_path=container_spec_gcs_path,
            parameters=parameters or {},
            environment=df.FlexTemplateRuntimeEnvironment(**environment) if environment else None,
        )
        request = df.LaunchFlexTemplateRequest(
            project_id=self.project_id,
            location=loc,
            launch_parameter=launch_parameter,
        )
        try:
            response = client.launch_flex_template(request=request)
        finally:
            _close_client(client)
        job = response.job
        result: Dict[str, Any] = {
            "job_id": job.id,
            "job_name": job.name,
            "initial_state": job.current_state.name if job.current_state is not None else "UNKNOWN",
        }
        if log:
            log.info(f"dataflow_resource: launched flex template job {job.name!r} ({job.id})")
        if wait_for_completion:
            final_state = self._poll_job(job.id, loc, poll_interval_seconds, poll_timeout_seconds, log)
            result["final_state"] = final_state
            if final_state in _TERMINAL_FAILURE_STATES:
                raise dg.Failure(
                    description=f"Dataflow job {job.name!r} ({job.id}) ended in state {final_state!r}.",
                    metadata={"job_id": dg.MetadataValue.text(job.id), "job_name": dg.MetadataValue.text(job.name)},
                )
        return result

    def _poll_job(
        self, job_id: str, location: str, poll_interval_seconds: float,
        poll_timeout_seconds: Optional[float], log,
    ) -> str:
        client = self._jobs_client()
        try:
            return self._poll_job_with(client, job_id, location, poll_interval_seconds, poll_timeout_seconds, log)
        finally:
            _close_client(client)

    def _poll_job_with(
        self, client, job_id: str, location: str, poll_interval_seconds: float,
        poll_timeout_seconds: Optional[float], log,
    ) -> str:
        import time

        from google.cloud import dataflow_v1beta3 as df

        deadline = (time.monotonic() + poll_timeout_seconds) if poll_timeout_seconds is not None else None
        while True:
            job = client.get_job(request=df.GetJobRequest(
                project_id=self.project_id, job_id=job_id, location=location,
            ))
            state_name = job.current_state.name if job.current_state is not None else "JOB_STATE_UNKNOWN"
            if log:
                log.info(f"dataflow_resource: polling job {job_id}: state={state_name}")
            if state_name in _TERMINAL_STATES:
                return state_name
            if deadline is not None and time.monotonic() >= deadline:
                raise dg.Failure(
                    description=(
                        f"Dataflow job {job_id} did not reach a terminal state within "
                        f"{poll_timeout_seconds}s (last state={state_name!r})."
                    ),
                    metadata={"job_id": dg.MetadataValue.text(job_id), "last_state": dg.MetadataValue.text(state_name)},
                )
            time.sleep(poll_interval_seconds)


class DataflowResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register a DataflowResource (launch Dataflow classic/Flex template jobs and
    poll to completion) for use by other components -- the Airflow
    `DataflowTemplatedJobStartOperator` equivalent as an injectable resource.
    """

    resource_key: str = Field(
        default="dataflow_resource",
        description="Key used to register this resource. Other components reference it via resource_key.",
    )
    project_id: str = Field(description="GCP project ID.")
    location: str = Field(default="us-central1", description="Default GCP region for Dataflow jobs.")
    credentials: Optional[Dict[str, Any]] = Field(
        default=None, description="Service-account JSON as a dict.",
    )
    credentials_path: Optional[str] = Field(
        default=None, description="Path to a service-account JSON file.",
    )
    credentials_env_var: Optional[str] = Field(
        default=None,
        description=(
            "Env var containing the service-account JSON as a string (same convention as "
            "bigquery_ddl_resource's/dataproc_resource's credentials_env_var). Checked after "
            "credentials and credentials_path; if none of the three are set, the client falls "
            "back to Application Default Credentials (GOOGLE_APPLICATION_CREDENTIALS, gcloud "
            "auth, or the metadata server)."
        ),
        json_schema_extra={"ui:widget": "env_var"},
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="Dataflow Resource", editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        resource = DataflowResource(
            project_id=self.project_id,
            location=self.location,
            credentials=self.credentials,
            credentials_path=self.credentials_path,
            credentials_env_var=self.credentials_env_var,
        )
        return dg.Definitions(resources={self.resource_key: resource})

"""Google Cloud Dataflow Component.

Import EXISTING Google Cloud Dataflow jobs as Dagster assets (one asset per
job discovered via `ListJobsRequest` at `build_defs` time) for observing
Apache Beam batch and streaming data pipelines -- this component does NOT
launch new Dataflow jobs. Materializing a `batch_job_*` asset re-observes
whatever job it was built from; it does not submit a template or trigger a
new run (a prior version of this docstring, and this component's own
`batch_job_asset` metadata, used to carry a leftover "Template job -
implement full Dataflow job launch logic" placeholder that incorrectly
implied launch support existed -- it didn't, and still doesn't here).

To actually LAUNCH a new Dataflow job from a classic or Flex template (the
Airflow `DataflowTemplatedJobStartOperator` equivalent), use
`resources/dataflow_resource`'s `DataflowResource.launch_classic_template_and_wait`
/`launch_flex_template_and_wait` instead -- a separate, resource-shaped
component built specifically for that, since launching is an action to take
from inside your own op/asset body, not something this component's
auto-discovery, build-time-only architecture can support.
"""

from dagster import AssetKey  # auto-added for hierarchical keys

import re
from dataclasses import dataclass
from typing import Optional, List, Dict, Any
from datetime import datetime, timedelta

from google.cloud import dataflow_v1beta3
from google.api_core import exceptions
from google.oauth2 import service_account

from dagster import (
    Component,
    ComponentLoadContext,
    Definitions,
    AssetExecutionContext,
    asset,
    sensor,
    SensorEvaluationContext,
    SensorResult,
    AssetMaterialization,
    Resolvable,
    Model,
    MetadataValue,
)
from pydantic import Field


# ─── Asset overrides (inline; kept per-component to preserve self-containment) ─
#
# Per-asset override applied after enumeration. Today supports `depends_on` —
# a list of upstream Dagster asset keys (strings; slash-delimited becomes a
# hierarchical AssetKey). Extend with more fields as needed (group, tags,
# description). Matches the pattern used by the official Databricks workspace
# component's `attributes.asset_overrides.<key>.depends_on`.


@dataclass
class AssetOverride(Resolvable):
    depends_on: Optional[List[str]] = None


def _resolve_override_deps(
    asset_overrides: Optional[Dict[str, "AssetOverride"]],
    lookup_key: str,
) -> List[AssetKey]:
    if not asset_overrides:
        return []
    ov = asset_overrides.get(lookup_key)
    if not ov or not ov.depends_on:
        return []
    return [AssetKey(d.split("/")) if "/" in d else AssetKey(d) for d in ov.depends_on]


class GoogleDataflowComponent(Component, Model, Resolvable):
    """Component for importing EXISTING Google Cloud Dataflow jobs as observable
    Dagster assets -- it does not launch new jobs (see the module docstring;
    use `resources/dataflow_resource` for that).

    Supports importing:
    - Batch Jobs (observe status of batch data processing pipelines)
    - Streaming Jobs (monitor streaming pipelines)

    Example:
        ```yaml
        type: dagster_community_components.GoogleDataflowComponent
        attributes:
          project_id: my-gcp-project
          location: us-central1
          credentials_path: "{{ env('GOOGLE_APPLICATION_CREDENTIALS') }}"
          import_batch_jobs: true
          import_streaming_jobs: true
        ```
    """

    project_id: str = Field(
        description="GCP project ID"
    )

    location: str = Field(
        default="us-central1",
        description="GCP location/region for Dataflow jobs"
    )

    credentials_path: Optional[str] = Field(
        default=None,
        description="Path to GCP service account credentials JSON file (optional if using default credentials)"
    )

    import_batch_jobs: bool = Field(
        default=True,
        description="Import batch job templates as materializable assets"
    )

    import_streaming_jobs: bool = Field(
        default=True,
        description="Import streaming jobs as observable assets"
    )

    filter_by_name_pattern: Optional[str] = Field(
        default=None,
        description="Regex pattern to filter entities by name"
    )

    exclude_name_pattern: Optional[str] = Field(
        default=None,
        description="Regex pattern to exclude entities by name"
    )

    poll_interval_seconds: int = Field(
        default=60,
        description="Sensor poll interval in seconds"
    )

    generate_sensor: bool = Field(
        default=True,
        description="Generate observation sensor for job status"
    )

    group_name: str = Field(
        default="google_dataflow",
        description="Asset group name for all imported assets"
    )

    description: Optional[str] = Field(
        default=None,
        description="Description for the Google Dataflow component"
    )

    asset_overrides: Optional[Dict[str, AssetOverride]] = Field(
        default=None,
        description=(
            "Per-asset overrides keyed by the emitted asset's name (e.g. "
            "`batch_job_load_events`, `streaming_job_pubsub_to_bq`). Today supports "
            "`depends_on: [upstream_key, ...]` to add Dagster asset dependencies. "
            "Matches the pattern used by the official Databricks workspace component."
        ),
    )

    def _get_client(self) -> dataflow_v1beta3.JobsV1Beta3Client:
        """Create Dataflow client."""
        if self.credentials_path:
            credentials = service_account.Credentials.from_service_account_file(
                self.credentials_path
            )
            return dataflow_v1beta3.JobsV1Beta3Client(credentials=credentials)
        else:
            return dataflow_v1beta3.JobsV1Beta3Client()

    def _matches_filters(self, name: str) -> bool:
        """Check if entity matches name filters."""
        # Name pattern filter
        if self.filter_by_name_pattern:
            if not re.search(self.filter_by_name_pattern, name):
                return False

        # Exclusion pattern
        if self.exclude_name_pattern:
            if re.search(self.exclude_name_pattern, name):
                return False

        return True

    def _list_jobs(self, client: dataflow_v1beta3.JobsV1Beta3Client, job_type: str = None) -> List[Dict[str, Any]]:
        """List Dataflow jobs."""
        jobs = []

        try:
            request = dataflow_v1beta3.ListJobsRequest(
                project_id=self.project_id,
                location=self.location,
            )

            # Apply filter for job type if specified
            if job_type:
                request.filter = f"CURRENT_STATE_TIME >= \"{(datetime.utcnow() - timedelta(days=30)).isoformat()}Z\""

            page_result = client.list_jobs(request=request)

            for job in page_result:
                job_name = job.name
                job_id = job.id

                # Filter by type if specified
                if job_type == "batch" and job.type_ != dataflow_v1beta3.JobType.JOB_TYPE_BATCH:
                    continue
                if job_type == "streaming" and job.type_ != dataflow_v1beta3.JobType.JOB_TYPE_STREAMING:
                    continue

                if self._matches_filters(job_name):
                    jobs.append({
                        "name": job_name,
                        "id": job_id,
                        "type": "BATCH" if job.type_ == dataflow_v1beta3.JobType.JOB_TYPE_BATCH else "STREAMING",
                        "state": job.current_state.name if job.current_state else "UNKNOWN",
                        "create_time": job.create_time,
                    })

                if len(jobs) >= 20:  # Limit results
                    break

        except exceptions.GoogleAPICallError as e:
            # May not have permissions or no jobs exist
            pass

        return jobs

    def _get_batch_job_assets(self, client: dataflow_v1beta3.JobsV1Beta3Client) -> List:
        """Generate batch job assets."""
        assets = []
        jobs = self._list_jobs(client, job_type="batch")

        for job_info in jobs:
            job_name = job_info["name"]
            safe_name = re.sub(r'[^a-zA-Z0-9_]', '_', job_name)
            asset_key = f"batch_job_{safe_name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)

            @asset(
                key=AssetKey.from_user_string(asset_key),
                deps=override_deps,
                group_name=self.group_name,
                metadata={
                    "job_name": job_name,
                    "job_id": job_info["id"],
                    "job_type": "BATCH",
                    "project": self.project_id,
                    "location": self.location,
                },
            )
            def batch_job_asset(context: AssetExecutionContext, job_info=job_info):
                """Observe an EXISTING Dataflow batch job -- does not launch a new run.

                See the module docstring: this component enumerates jobs that
                already exist at `build_defs` time; it never submits a
                template. Use `resources/dataflow_resource` to launch new jobs.
                """

                metadata = {
                    "job_name": job_info["name"],
                    "job_id": job_info["id"],
                    "job_type": job_info["type"],
                    "state": job_info["state"],
                    "create_time": str(job_info["create_time"]),
                    "note": "Observation only -- to launch a new job, use resources/dataflow_resource",
                }

                context.log.info(f"Observed batch job: {job_info['name']}")

                return metadata

            assets.append(batch_job_asset)

        return assets

    def _get_streaming_job_assets(self, client: dataflow_v1beta3.JobsV1Beta3Client) -> List:
        """Generate streaming job observable assets."""
        assets = []
        jobs = self._list_jobs(client, job_type="streaming")

        for job_info in jobs:
            job_name = job_info["name"]
            safe_name = re.sub(r'[^a-zA-Z0-9_]', '_', job_name)
            asset_key = f"streaming_job_{safe_name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)

            @asset(
                key=AssetKey.from_user_string(asset_key),
                deps=override_deps,
                group_name=self.group_name,
                metadata={
                    "job_name": job_name,
                    "job_id": job_info["id"],
                    "job_type": "STREAMING",
                    "project": self.project_id,
                    "location": self.location,
                },
            )
            def streaming_job_asset(context: AssetExecutionContext, job_info=job_info):
                """Observe Dataflow streaming job."""
                # Streaming jobs run continuously, so we just observe status

                metadata = {
                    "job_name": job_info["name"],
                    "job_id": job_info["id"],
                    "job_type": job_info["type"],
                    "state": job_info["state"],
                    "create_time": str(job_info["create_time"]),
                    "note": "Streaming jobs run continuously"
                }

                context.log.info(f"Streaming job: {job_info['name']} - State: {job_info['state']}")

                return metadata

            assets.append(streaming_job_asset)

        return assets

    def _get_observation_sensor(self, client: dataflow_v1beta3.JobsV1Beta3Client):
        """Generate sensor to observe Dataflow jobs."""

        @sensor(
            name=f"{self.group_name}_observation_sensor",
            minimum_interval_seconds=self.poll_interval_seconds,
        )
        def dataflow_observation_sensor(context: SensorEvaluationContext):
            """Sensor to observe Google Cloud Dataflow jobs.

            Returns AssetMaterializations via SensorResult — direct
            `yield AssetMaterialization` is silently dropped by Dagster.
            """
            # Observe all jobs (batch and streaming)
            jobs = self._list_jobs(client)

            asset_events: List[AssetMaterialization] = []
            for job_info in jobs:
                job_name = job_info["name"]
                job_type = job_info["type"]
                state = job_info["state"]

                # Emit materialization for active/completed jobs
                if state in ["JOB_STATE_RUNNING", "JOB_STATE_DONE", "JOB_STATE_FAILED"]:
                    safe_name = re.sub(r'[^a-zA-Z0-9_]', '_', job_name)

                    if job_type == "BATCH":
                        asset_key = f"batch_job_{safe_name}"
                    else:
                        asset_key = f"streaming_job_{safe_name}"

                    asset_events.append(AssetMaterialization(
                        asset_key=asset_key,
                        metadata={
                            "job_name": MetadataValue.text(job_name),
                            "job_id": MetadataValue.text(job_info["id"]),
                            "job_type": MetadataValue.text(job_type),
                            "state": MetadataValue.text(state),
                        },
                    ))

            return SensorResult(asset_events=asset_events)

        return dataflow_observation_sensor

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Google Dataflow', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Build Dagster definitions from this component."""
        client = self._get_client()

        assets = []
        sensors = []

        # Import batch jobs
        if self.import_batch_jobs:
            assets.extend(self._get_batch_job_assets(client))

        # Import streaming jobs
        if self.import_streaming_jobs:
            assets.extend(self._get_streaming_job_assets(client))

        # Generate observation sensor
        if self.generate_sensor:
            sensors.append(self._get_observation_sensor(client))

        return Definitions(
            assets=assets,
            sensors=sensors,
        )

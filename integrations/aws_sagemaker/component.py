"""AWS SageMaker Component.

Import AWS SageMaker training jobs, batch transform jobs, processing jobs, and pipelines
as Dagster assets for orchestrating machine learning workflows.

## Clone-and-launch, not purely observational

Materializing a `training_job_*` / `transform_job_*` / `processing_job_*` asset
clones a real, existing COMPLETED job's configuration (found via
`list_training_jobs`/etc., last 30 days) and launches a REAL new job via
`CreateTrainingJob`/`CreateTransformJob`/`CreateProcessingJob`, then polls it
to a terminal state. This requires at least one completed job of each kind
to already exist to use as a template -- there is no from-scratch job
authoring here (SageMaker's job configs are large, deeply-nested, and highly
workload-specific; cloning-and-overriding an existing job is the practical
shape, matching this component's existing "template" design rather than
hand-rolling a typed subset that would inevitably drop fields). Override any
cloned field via `asset_overrides.<asset_key>.config` (see `AssetOverride`).
"""

from dagster import AssetKey  # auto-added for hierarchical keys

import re
import time
from dataclasses import dataclass
from typing import Optional, List, Dict, Any
from datetime import datetime, timedelta, timezone

import boto3
from botocore.exceptions import ClientError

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
    Failure,
)
from pydantic import Field


# ─── Asset overrides (inline; kept per-component to preserve self-containment) ─
#
# Per-asset override applied after enumeration. Supports `depends_on` — a list
# of upstream Dagster asset keys (strings; slash-delimited becomes a
# hierarchical AssetKey) — and `config`, a dict of boto3 Create*Job kwargs
# that REPLACE the corresponding top-level key cloned from the template job
# (not a deep merge — a nested dict value fully replaces the template's
# version of that key, kept simple and honest about the tradeoff rather than
# half-implementing a recursive merge). Matches the pattern used by the
# official Databricks workspace component's
# `attributes.asset_overrides.<key>.depends_on`.


@dataclass
class AssetOverride(Resolvable):
    depends_on: Optional[List[str]] = None
    config: Optional[Dict[str, Any]] = None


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


def _resolve_override_config(
    asset_overrides: Optional[Dict[str, "AssetOverride"]],
    lookup_key: str,
) -> Dict[str, Any]:
    if not asset_overrides:
        return {}
    ov = asset_overrides.get(lookup_key)
    if not ov or not ov.config:
        return {}
    return dict(ov.config)


# ─── Real job-launch support (clone-from-template) ─────────────────────────
#
# SageMaker's CreateTrainingJob/CreateTransformJob/CreateProcessingJob APIs
# each accept a different subset of fields than their DescribeTrainingJob/
# DescribeTransformJob/DescribeProcessingJob responses return (the describe
# response also carries read-only/response-only fields like ARNs, status,
# timestamps that Create* rejects). These sets were confirmed directly
# against the installed botocore service model
# (`client.meta.service_model.operation_model('CreateTrainingJob').input_shape.members`,
# boto3 1.43.103 / botocore 1.43.117) rather than guessed — Create* accepts
# a STRICT subset of what Describe* returns, so cloning requires filtering,
# not just forwarding the describe response.

_TRAINING_JOB_CLONE_FIELDS = {
    "HyperParameters", "AlgorithmSpecification", "RoleArn", "InputDataConfig",
    "OutputDataConfig", "ResourceConfig", "VpcConfig", "StoppingCondition",
    "EnableNetworkIsolation", "EnableInterContainerTrafficEncryption",
    "EnableManagedSpotTraining", "CheckpointConfig", "DebugHookConfig",
    "DebugRuleConfigurations", "TensorBoardOutputConfig", "ExperimentConfig",
    "ProfilerConfig", "ProfilerRuleConfigurations", "Environment", "RetryStrategy",
    "RemoteDebugConfig", "InfraCheckConfig", "SessionChainingConfig",
    "ServerlessJobConfig", "MlflowConfig", "ModelPackageConfig",
}
_TRANSFORM_JOB_CLONE_FIELDS = {
    "ModelName", "MaxConcurrentTransforms", "ModelClientConfig", "MaxPayloadInMB",
    "BatchStrategy", "Environment", "TransformInput", "TransformOutput",
    "DataCaptureConfig", "TransformResources", "DataProcessing", "ExperimentConfig",
}
# CreateTransformJob has NO RoleArn parameter at all (confirmed against the
# service model) -- unlike training/processing, a transform job always runs
# under the model's own execution role. A component-level `role_arn`
# override is therefore silently irrelevant here, not applied.
_PROCESSING_JOB_CLONE_FIELDS = {
    "ProcessingInputs", "ProcessingOutputConfig", "ProcessingResources",
    "StoppingCondition", "AppSpecification", "Environment", "NetworkConfig",
    "RoleArn", "ExperimentConfig",
}

_TERMINAL_FAILURE_STATUSES = {"Failed", "Stopped"}


def _clone_create_kwargs(describe_response: Dict[str, Any], allowed_fields: set) -> Dict[str, Any]:
    """Filter a Describe*Job response down to the fields Create*Job actually
    accepts (strips ARNs/status/timestamps/other read-only response fields).
    """
    return {k: v for k, v in describe_response.items() if k in allowed_fields and v is not None}


def _poll_sagemaker_job(
    describe_call,
    status_key: str,
    poll_interval_seconds: int,
    poll_timeout_seconds: int,
    job_name: str,
    job_kind: str,
    log,
) -> Dict[str, Any]:
    """Poll a Describe*Job call until the job reaches a terminal state.

    Raises `Failure` if the job ends in Failed/Stopped, or if it doesn't
    reach a terminal state within `poll_timeout_seconds`. Returns the final
    describe response on success.
    """
    deadline = time.time() + poll_timeout_seconds
    while True:
        resp = describe_call()
        status = resp.get(status_key)
        if status in ("Completed",):
            return resp
        if status in _TERMINAL_FAILURE_STATUSES:
            raise Failure(
                description=(
                    f"SageMaker {job_kind} job {job_name!r} ended in status {status!r}: "
                    f"{resp.get('FailureReason', 'no failure reason given')}"
                ),
                metadata={"job_name": job_name, "status": status},
            )
        if time.time() > deadline:
            raise Failure(
                description=(
                    f"SageMaker {job_kind} job {job_name!r} did not reach a terminal "
                    f"state within {poll_timeout_seconds}s (last status: {status!r})"
                ),
                metadata={"job_name": job_name, "last_status": status or "unknown"},
            )
        time.sleep(poll_interval_seconds)


# BEGIN connection helper (inlined per component; keep copies identical, see tests/test_connection_helper.py)
def _use_connection(component, context, settings, required=(), service=None, key="resource_key"):
    """Fill the settings a step leaves empty from the connection its `resource_key` (or the setting in `key`) names.

    A connection is a resource component in this project's defs. Only its settings are copied: a key stays in the
    environment variable the connection names. `settings` maps this component's field to the connection's; a "$" in
    front means the connection has the variable's name and this field wants its value. `service` is what a service login
    has to be for. A step that practises until told otherwise (demo_mode) stops doing so."""
    import importlib
    import json
    import os
    import re
    from pathlib import Path

    import yaml

    chosen = getattr(component, key)

    def _env(match):
        value = os.environ.get(match.group(1))
        if value is None:
            raise ValueError(f"The connection {chosen!r} reads {match.group(1)}, which isn't set.")
        return value

    if chosen:
        here = Path(context.path)
        root = next((p for p in (here, *here.parents) if p.name == "defs"), here)
        found, others = None, []
        for path in sorted(root.rglob("*.yaml")):
            if path.name not in ("defs.yaml", "component.yaml"):
                continue
            text = path.read_text(encoding="utf-8")
            if "ResourceComponent" not in text:
                continue
            for doc in yaml.safe_load_all(text):
                if not isinstance(doc, dict) or not str(doc.get("type", "")).endswith("ResourceComponent"):
                    continue
                attributes = doc.get("attributes") or {}
                name = attributes.get("resource_key")
                if not name:  # left out: the connection goes by its component's default name
                    module, _, cls = doc["type"].rpartition(".")
                    try:
                        name = getattr(importlib.import_module(module), cls).model_fields["resource_key"].default
                    except (ImportError, AttributeError, KeyError, ValueError):
                        continue
                others.append(str(name))
                if name == chosen:
                    found = attributes
        if found is None:
            raise ValueError(
                f"{key}={chosen!r} doesn't name a connection in this project. "
                f"Connections here: {', '.join(sorted(others)) or 'none'}."
            )
        if service and found.get("service") != service:
            raise ValueError(f"The connection {chosen!r} is for {found.get('service') or 'something else'}. This step needs one for {service}.")
        updates = {}
        if "demo_mode" in type(component).model_fields and "demo_mode" not in component.model_fields_set:
            updates["demo_mode"] = False
        for mine, theirs in settings.items():
            now, field = getattr(component, mine), type(component).model_fields[mine]
            value = found.get(theirs.lstrip("$"))
            if value in (None, "") or not (now in (None, "") or now == field.default):
                continue
            if theirs.startswith("$"):
                value = os.environ.get(value)
                if value and "Dict" in str(field.annotation):
                    value = json.loads(value)
            elif isinstance(value, str):
                value = re.sub(r"\{\{\s*env(?:\.|\(['\"])(\w+)(?:['\"]\))?\s*\}\}", _env, value)
            if value is not None:
                updates[mine] = value
        component = component.model_copy(update=updates)
    missing = [name for name in required if getattr(component, name) in (None, "")]
    if missing:
        raise ValueError(f"{type(component).__name__}: set {', '.join(missing)}, or {key} to a connection that has it.")
    return component
# END connection helper


class AWSSageMakerComponent(Component, Model, Resolvable):
    """Component for importing AWS SageMaker entities as Dagster assets.

    Supports importing:
    - Training Jobs (start model training)
    - Batch Transform Jobs (batch inference)
    - Processing Jobs (data processing)
    - Pipelines (ML workflow orchestration)

    Example:
        ```yaml
        type: dagster_community_components.AWSSageMakerComponent
        attributes:
          aws_region: us-east-1
          aws_access_key_id: "{{ env('AWS_ACCESS_KEY_ID') }}"
          aws_secret_access_key: "{{ env('AWS_SECRET_ACCESS_KEY') }}"
          import_training_jobs: true
          import_transform_jobs: true
          import_processing_jobs: true
          import_pipelines: true
        ```
    """

    aws_region: str = Field(
        description="AWS region"
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Name (resource_key) of an AWS access key login in this project (a service_login_resource component). It fills in whichever of these are left empty: aws_access_key_id, aws_secret_access_key.",
        json_schema_extra={"ui:widget": "resource-picker"},
    )
    aws_access_key_id: Optional[str] = Field(
        default=None,
        description="AWS access key ID (optional if using IAM role)"
    )

    aws_secret_access_key: Optional[str] = Field(
        default=None,
        description="AWS secret access key (optional if using IAM role)"
    )

    aws_session_token: Optional[str] = Field(
        default=None,
        description="AWS session token for temporary credentials (optional)"
    )

    import_training_jobs: bool = Field(
        default=True,
        description="Import training job definitions as materializable assets"
    )

    import_transform_jobs: bool = Field(
        default=True,
        description="Import transform job definitions as materializable assets"
    )

    import_processing_jobs: bool = Field(
        default=True,
        description="Import processing job definitions as materializable assets"
    )

    import_pipelines: bool = Field(
        default=True,
        description="Import pipeline definitions as materializable assets"
    )

    filter_by_name_pattern: Optional[str] = Field(
        default=None,
        description="Regex pattern to filter entities by name"
    )

    exclude_name_pattern: Optional[str] = Field(
        default=None,
        description="Regex pattern to exclude entities by name"
    )

    filter_by_tags: Optional[str] = Field(
        default=None,
        description="Comma-separated tag keys to filter entities (e.g., 'env,team')"
    )

    poll_interval_seconds: int = Field(
        default=60,
        description="Sensor poll interval in seconds"
    )

    generate_sensor: bool = Field(
        default=True,
        description="Generate observation sensor for completed jobs"
    )

    role_arn: Optional[str] = Field(
        default=None,
        description=(
            "IAM execution role ARN override for newly-launched training/processing "
            "jobs. When unset, falls back to the template job's own RoleArn (the "
            "role the ORIGINAL completed job used). CreateTransformJob has no "
            "RoleArn parameter at all (confirmed against the SageMaker API) -- this "
            "override is silently irrelevant for transform jobs."
        ),
    )

    job_poll_interval_seconds: int = Field(
        default=30,
        description="Interval between DescribeTrainingJob/TransformJob/ProcessingJob polls while waiting for a launched job to reach a terminal state.",
    )

    job_poll_timeout_seconds: int = Field(
        default=3600,
        description="Hard timeout (seconds) for a launched job to reach a terminal state before the Dagster run fails.",
    )

    group_name: str = Field(
        default="aws_sagemaker",
        description="Asset group name for all imported assets"
    )

    description: Optional[str] = Field(
        default=None,
        description="Description for the AWS SageMaker component"
    )

    asset_overrides: Optional[Dict[str, AssetOverride]] = Field(
        default=None,
        description=(
            "Per-asset overrides keyed by the emitted asset's name (e.g. "
            "`training_job_xgboost_v1`, `pipeline_customer_scoring`). Today supports "
            "`depends_on: [upstream_key, ...]` to add Dagster asset dependencies. "
            "Matches the pattern used by the official Databricks workspace component."
        ),
    )

    def _get_boto3_session(self) -> boto3.Session:
        """Create boto3 session with credentials."""
        session_kwargs = {"region_name": self.aws_region}

        if self.aws_access_key_id and self.aws_secret_access_key:
            session_kwargs["aws_access_key_id"] = self.aws_access_key_id
            session_kwargs["aws_secret_access_key"] = self.aws_secret_access_key

        if self.aws_session_token:
            session_kwargs["aws_session_token"] = self.aws_session_token

        return boto3.Session(**session_kwargs)

    def _matches_filters(self, name: str, tags: Optional[List[Dict[str, str]]] = None) -> bool:
        """Check if entity matches name and tag filters."""
        # Name pattern filter
        if self.filter_by_name_pattern:
            if not re.search(self.filter_by_name_pattern, name):
                return False

        # Exclusion pattern
        if self.exclude_name_pattern:
            if re.search(self.exclude_name_pattern, name):
                return False

        # Tag filter
        if self.filter_by_tags and tags:
            required_keys = [k.strip() for k in self.filter_by_tags.split(",")]
            tag_dict = {tag["Key"]: tag["Value"] for tag in tags}
            if not all(key in tag_dict for key in required_keys):
                return False

        return True

    def _list_training_job_definitions(self, session: boto3.Session) -> List[str]:
        """List recent training jobs to use as templates."""
        sagemaker = session.client("sagemaker")
        job_names = []

        try:
            # Get recent training jobs (last 30 days)
            creation_time_after = datetime.now(timezone.utc) - timedelta(days=30)

            paginator = sagemaker.get_paginator("list_training_jobs")
            for page in paginator.paginate(
                CreationTimeAfter=creation_time_after,
                StatusEquals="Completed",
                MaxResults=100
            ):
                for job in page["TrainingJobSummaries"]:
                    job_name = job["TrainingJobName"]
                    tags_response = sagemaker.list_tags(ResourceArn=job["TrainingJobArn"])
                    tags = tags_response.get("Tags", [])

                    if self._matches_filters(job_name, tags):
                        job_names.append(job_name)

        except ClientError as e:
            raise Exception(f"Failed to list training jobs: {e}")

        return job_names

    def _list_transform_job_definitions(self, session: boto3.Session) -> List[str]:
        """List recent transform jobs to use as templates."""
        sagemaker = session.client("sagemaker")
        job_names = []

        try:
            creation_time_after = datetime.now(timezone.utc) - timedelta(days=30)

            paginator = sagemaker.get_paginator("list_transform_jobs")
            for page in paginator.paginate(
                CreationTimeAfter=creation_time_after,
                StatusEquals="Completed",
                MaxResults=100
            ):
                for job in page["TransformJobSummaries"]:
                    job_name = job["TransformJobName"]

                    if self._matches_filters(job_name):
                        job_names.append(job_name)

        except ClientError as e:
            raise Exception(f"Failed to list transform jobs: {e}")

        return job_names

    def _list_processing_job_definitions(self, session: boto3.Session) -> List[str]:
        """List recent processing jobs to use as templates."""
        sagemaker = session.client("sagemaker")
        job_names = []

        try:
            creation_time_after = datetime.now(timezone.utc) - timedelta(days=30)

            paginator = sagemaker.get_paginator("list_processing_jobs")
            for page in paginator.paginate(
                CreationTimeAfter=creation_time_after,
                StatusEquals="Completed",
                MaxResults=100
            ):
                for job in page["ProcessingJobSummaries"]:
                    job_name = job["ProcessingJobName"]

                    if self._matches_filters(job_name):
                        job_names.append(job_name)

        except ClientError as e:
            raise Exception(f"Failed to list processing jobs: {e}")

        return job_names

    def _list_pipelines(self, session: boto3.Session) -> List[Dict[str, str]]:
        """List SageMaker pipelines."""
        sagemaker = session.client("sagemaker")
        pipelines = []

        try:
            paginator = sagemaker.get_paginator("list_pipelines")
            for page in paginator.paginate():
                for pipeline in page["PipelineSummaries"]:
                    pipeline_name = pipeline["PipelineName"]

                    if self._matches_filters(pipeline_name):
                        pipelines.append({
                            "name": pipeline_name,
                            "arn": pipeline["PipelineArn"]
                        })

        except ClientError as e:
            raise Exception(f"Failed to list pipelines: {e}")

        return pipelines

    def _get_training_job_assets(self, session: boto3.Session) -> List:
        """Generate training job assets."""
        assets = []
        job_names = self._list_training_job_definitions(session)

        for job_name in job_names:
            asset_key = f"training_job_{job_name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)
            assets.append(self._make_training_asset(job_name, asset_key, override_deps))

        return assets

    def _make_training_asset(self, job_name: str, asset_key: str, override_deps: List[AssetKey]):
        """Factory for ONE training-job asset.

        Deliberately a separate method (not a function defined inline in the
        loop with `job_name=job_name`-style default params) -- Dagster's
        `@asset` decorator interprets EVERY non-`context` parameter with a
        default value as an upstream asset input dependency, not a plain
        closure capture. A loop body that did `def f(context, job_name=job_name)`
        would silently create a phantom dependency on a nonexistent asset
        named `job_name` (confirmed empirically: `AssetsDefinition.keys_by_input_name`
        showed `{'job_name': AssetKey(['job_name'])}`). A factory method gives
        each asset its own real Python closure over `job_name`/`asset_key`
        instead, with `context` as the compute function's only parameter.
        """

        @asset(
            key=AssetKey.from_user_string(asset_key),
            deps=override_deps,
            group_name=self.group_name,
            metadata={
                "job_name": job_name,
                "job_type": "training",
                "aws_region": self.aws_region,
            },
        )
        def training_asset(context: AssetExecutionContext):
            """Clone the template job's config and launch a REAL new training job
            (CreateTrainingJob), then poll it to a terminal state."""
            session = self._get_boto3_session()
            sagemaker = session.client("sagemaker")

            try:
                orig_job = sagemaker.describe_training_job(TrainingJobName=job_name)
                new_job_name = f"{job_name}-{int(datetime.now(timezone.utc).timestamp())}"

                create_kwargs = _clone_create_kwargs(orig_job, _TRAINING_JOB_CLONE_FIELDS)
                create_kwargs["TrainingJobName"] = new_job_name
                if self.role_arn:
                    create_kwargs["RoleArn"] = self.role_arn
                create_kwargs.update(_resolve_override_config(self.asset_overrides, asset_key))

                context.log.info(f"Launching training job: {new_job_name}")
                sagemaker.create_training_job(**create_kwargs)

                final = _poll_sagemaker_job(
                    describe_call=lambda: sagemaker.describe_training_job(TrainingJobName=new_job_name),
                    status_key="TrainingJobStatus",
                    poll_interval_seconds=self.job_poll_interval_seconds,
                    poll_timeout_seconds=self.job_poll_timeout_seconds,
                    job_name=new_job_name,
                    job_kind="training",
                    log=context.log,
                )

                return {
                    "original_job": job_name,
                    "new_job_name": new_job_name,
                    "status": final.get("TrainingJobStatus", ""),
                    "algorithm": final.get("AlgorithmSpecification", {}).get("TrainingImage", ""),
                    "instance_type": final.get("ResourceConfig", {}).get("InstanceType", ""),
                    "role_arn": create_kwargs.get("RoleArn", ""),
                }

            except ClientError as e:
                context.log.error(f"Failed to create training job: {e}")
                raise

        return training_asset

    def _get_transform_job_assets(self, session: boto3.Session) -> List:
        """Generate transform job assets."""
        assets = []
        job_names = self._list_transform_job_definitions(session)

        for job_name in job_names:
            asset_key = f"transform_job_{job_name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)
            assets.append(self._make_transform_asset(job_name, asset_key, override_deps))

        return assets

    def _make_transform_asset(self, job_name: str, asset_key: str, override_deps: List[AssetKey]):
        """Factory for ONE transform-job asset -- see `_make_training_asset`'s
        docstring for why this is a factory method, not an inline closure
        with default-param loop-variable capture."""

        @asset(
            key=AssetKey.from_user_string(asset_key),
            deps=override_deps,
            group_name=self.group_name,
            metadata={
                "job_name": job_name,
                "job_type": "transform",
                "aws_region": self.aws_region,
            },
        )
        def transform_asset(context: AssetExecutionContext):
            """Clone the template job's config and launch a REAL new transform job
            (CreateTransformJob), then poll it to a terminal state."""
            session = self._get_boto3_session()
            sagemaker = session.client("sagemaker")

            try:
                orig_job = sagemaker.describe_transform_job(TransformJobName=job_name)
                new_job_name = f"{job_name}-{int(datetime.now(timezone.utc).timestamp())}"

                # CreateTransformJob has no RoleArn param -- self.role_arn is
                # deliberately not applied here (see the field's own docstring).
                create_kwargs = _clone_create_kwargs(orig_job, _TRANSFORM_JOB_CLONE_FIELDS)
                create_kwargs["TransformJobName"] = new_job_name
                create_kwargs.update(_resolve_override_config(self.asset_overrides, asset_key))

                context.log.info(f"Launching transform job: {new_job_name}")
                sagemaker.create_transform_job(**create_kwargs)

                final = _poll_sagemaker_job(
                    describe_call=lambda: sagemaker.describe_transform_job(TransformJobName=new_job_name),
                    status_key="TransformJobStatus",
                    poll_interval_seconds=self.job_poll_interval_seconds,
                    poll_timeout_seconds=self.job_poll_timeout_seconds,
                    job_name=new_job_name,
                    job_kind="transform",
                    log=context.log,
                )

                return {
                    "original_job": job_name,
                    "new_job_name": new_job_name,
                    "status": final.get("TransformJobStatus", ""),
                    "model_name": final.get("ModelName", ""),
                    "instance_type": final.get("TransformResources", {}).get("InstanceType", ""),
                }

            except ClientError as e:
                context.log.error(f"Failed to create transform job: {e}")
                raise

        return transform_asset

    def _get_processing_job_assets(self, session: boto3.Session) -> List:
        """Generate processing job assets."""
        assets = []
        job_names = self._list_processing_job_definitions(session)

        for job_name in job_names:
            asset_key = f"processing_job_{job_name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)
            assets.append(self._make_processing_asset(job_name, asset_key, override_deps))

        return assets

    def _make_processing_asset(self, job_name: str, asset_key: str, override_deps: List[AssetKey]):
        """Factory for ONE processing-job asset -- see `_make_training_asset`'s
        docstring for why this is a factory method, not an inline closure
        with default-param loop-variable capture."""

        @asset(
            key=AssetKey.from_user_string(asset_key),
            deps=override_deps,
            group_name=self.group_name,
            metadata={
                "job_name": job_name,
                "job_type": "processing",
                "aws_region": self.aws_region,
            },
        )
        def processing_asset(context: AssetExecutionContext):
            """Clone the template job's config and launch a REAL new processing job
            (CreateProcessingJob), then poll it to a terminal state."""
            session = self._get_boto3_session()
            sagemaker = session.client("sagemaker")

            try:
                orig_job = sagemaker.describe_processing_job(ProcessingJobName=job_name)
                new_job_name = f"{job_name}-{int(datetime.now(timezone.utc).timestamp())}"

                create_kwargs = _clone_create_kwargs(orig_job, _PROCESSING_JOB_CLONE_FIELDS)
                create_kwargs["ProcessingJobName"] = new_job_name
                if self.role_arn:
                    create_kwargs["RoleArn"] = self.role_arn
                create_kwargs.update(_resolve_override_config(self.asset_overrides, asset_key))

                context.log.info(f"Launching processing job: {new_job_name}")
                sagemaker.create_processing_job(**create_kwargs)

                final = _poll_sagemaker_job(
                    describe_call=lambda: sagemaker.describe_processing_job(ProcessingJobName=new_job_name),
                    status_key="ProcessingJobStatus",
                    poll_interval_seconds=self.job_poll_interval_seconds,
                    poll_timeout_seconds=self.job_poll_timeout_seconds,
                    job_name=new_job_name,
                    job_kind="processing",
                    log=context.log,
                )

                return {
                    "original_job": job_name,
                    "new_job_name": new_job_name,
                    "status": final.get("ProcessingJobStatus", ""),
                    "instance_type": final.get("ProcessingResources", {}).get("ClusterConfig", {}).get("InstanceType", ""),
                    "role_arn": create_kwargs.get("RoleArn", ""),
                }

            except ClientError as e:
                context.log.error(f"Failed to create processing job: {e}")
                raise

        return processing_asset

    def _get_pipeline_assets(self, session: boto3.Session) -> List:
        """Generate pipeline assets."""
        assets = []
        pipelines = self._list_pipelines(session)

        for pipeline in pipelines:
            pipeline_name = pipeline["name"]
            asset_key = f"pipeline_{pipeline_name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)
            assets.append(self._make_pipeline_asset(pipeline_name, asset_key, override_deps))

        return assets

    def _make_pipeline_asset(self, pipeline_name: str, asset_key: str, override_deps: List[AssetKey]):
        """Factory for ONE pipeline asset -- see `_make_training_asset`'s
        docstring for why this is a factory method, not an inline closure
        with default-param loop-variable capture (this one was ALREADY
        broken this way before this fix: `pipeline_name=pipeline_name` made
        Dagster treat `pipeline_name` as a phantom upstream asset dependency)."""

        @asset(
            key=AssetKey.from_user_string(asset_key),
            deps=override_deps,
            group_name=self.group_name,
            metadata={
                "pipeline_name": pipeline_name,
                "aws_region": self.aws_region,
            },
        )
        def pipeline_asset(context: AssetExecutionContext):
            """Start SageMaker pipeline execution."""
            session = self._get_boto3_session()
            sagemaker = session.client("sagemaker")

            try:
                # Start pipeline execution
                response = sagemaker.start_pipeline_execution(
                    PipelineName=pipeline_name,
                    PipelineExecutionDisplayName=f"execution-{int(datetime.now(timezone.utc).timestamp())}"
                )

                execution_arn = response["PipelineExecutionArn"]
                context.log.info(f"Pipeline execution started: {execution_arn}")

                metadata = {
                    "pipeline_name": pipeline_name,
                    "execution_arn": execution_arn,
                    "status": "Executing"
                }

                return metadata

            except ClientError as e:
                context.log.error(f"Failed to start pipeline: {e}")
                raise

        return pipeline_asset

    def _get_observation_sensor(self, session: boto3.Session):
        """Generate sensor to observe SageMaker jobs and pipelines."""

        @sensor(
            name=f"{self.group_name}_observation_sensor",
            minimum_interval_seconds=self.poll_interval_seconds,
        )
        def sagemaker_observation_sensor(context: SensorEvaluationContext):
            """Sensor to observe AWS SageMaker jobs and pipeline executions.

            NOTE: Sensor evaluations must return SensorResult /
            RunRequest / SkipReason. Direct `yield AssetMaterialization`
            is silently dropped by Dagster.
            """
            sagemaker = session.client("sagemaker")

            # Get cursor (last check time)
            cursor = context.cursor
            if cursor:
                last_check = datetime.fromisoformat(cursor)
            else:
                last_check = datetime.now(timezone.utc) - timedelta(hours=1)

            now = datetime.now(timezone.utc)

            asset_events: List[AssetMaterialization] = []
            # Observe completed training jobs
            if self.import_training_jobs:
                try:
                    paginator = sagemaker.get_paginator("list_training_jobs")
                    for page in paginator.paginate(
                        StatusEquals="Completed",
                        LastModifiedTimeAfter=last_check,
                        LastModifiedTimeBefore=now
                    ):
                        for job in page["TrainingJobSummaries"]:
                            job_name = job["TrainingJobName"]

                            if self._matches_filters(job_name):
                                asset_key = f"training_job_{job_name}"

                                asset_events.append(AssetMaterialization(
                                    asset_key=asset_key,
                                    metadata={
                                        "job_name": MetadataValue.text(job_name),
                                        "status": MetadataValue.text("Completed"),
                                        "observed_at": MetadataValue.text(now.isoformat()),
                                    },
                                ))
                except ClientError as e:
                    context.log.warning(f"Failed to list training jobs: {e}")

            return SensorResult(
                asset_events=asset_events,
                cursor=now.isoformat(),
            )

        return sagemaker_observation_sensor

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='AWS Sage Maker', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Build Dagster definitions from this component."""
        self = _use_connection(self, context, {"aws_access_key_id": "$client_id_env_var", "aws_secret_access_key": "$secret_env_var"}, service="AWS access key")
        session = self._get_boto3_session()

        assets = []
        sensors = []

        # Import training jobs
        if self.import_training_jobs:
            assets.extend(self._get_training_job_assets(session))

        # Import transform jobs
        if self.import_transform_jobs:
            assets.extend(self._get_transform_job_assets(session))

        # Import processing jobs
        if self.import_processing_jobs:
            assets.extend(self._get_processing_job_assets(session))

        # Import pipelines
        if self.import_pipelines:
            assets.extend(self._get_pipeline_assets(session))

        # Generate observation sensor
        if self.generate_sensor:
            sensors.append(self._get_observation_sensor(session))

        return Definitions(
            assets=assets,
            sensors=sensors,
        )

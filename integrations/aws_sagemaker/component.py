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
from typing import Any, Dict, List, Optional, Union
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
    Output,
    SkipReason,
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


# A job this component launches is named <template>-dg<milliseconds>; before, it was <template>-<seconds>.
_OURS = re.compile(r"-dg\d{13}$")


def _new_job_name(name: str) -> str:
    """A name SageMaker takes (63 characters at most) and that no launch at the same moment shares."""
    return f"{name[:47].rstrip('-')}-dg{int(time.time() * 1000)}"


def _group_launches(jobs: List[Dict[str, Any]], name_key: str) -> Dict[str, str]:
    """{job: the latest run of it}. A run launched from here is another run of its template, not one more job."""
    names = [job[name_key] for job in jobs]
    originals = [n for n in names if not _OURS.search(n)]
    latest: Dict[str, Any] = {}
    for job in jobs:
        name = base = job[name_key]
        if _OURS.search(name):
            base = _OURS.sub("", name)
            base = next((n for n in originals if n[:47].rstrip("-") == base), base)
        elif re.sub(r"-\d{10}$", "", name) in originals:
            base = re.sub(r"-\d{10}$", "", name)
        created = job.get("CreationTime")
        if base not in latest or (created and latest[base][0] and created > latest[base][0]):
            latest[base] = (created, name)
    return {base: name for base, (_, name) in sorted(latest.items())}


def _create_training_job(sagemaker, create_kwargs: Dict[str, Any], log) -> None:
    """CreateTrainingJob. Amazon's own algorithms report metric definitions but refuse to be given any."""
    try:
        sagemaker.create_training_job(**create_kwargs)
    except ClientError as e:
        algorithm = create_kwargs.get("AlgorithmSpecification") or {}
        if "metric definitions" not in str(e).lower() or "MetricDefinitions" not in algorithm:
            raise
        log.info("This algorithm brings its own metric definitions; launching without the template's.")
        rest = {k: v for k, v in algorithm.items() if k != "MetricDefinitions"}
        sagemaker.create_training_job(**{**create_kwargs, "AlgorithmSpecification": rest})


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
        if status in ("Completed", "Succeeded"):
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
        # Read once per load of the project, and kept on that load: with hundreds of steps this is most of the loading time.
        tree = getattr(context, "component_tree", None)
        kept = getattr(tree, "_library_connections", None)
        if kept is None or kept[0] != root:
            kept = (root, [])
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
                    kept[1].append((name, attributes))
            try:
                object.__setattr__(tree, "_library_connections", kept)
            except (AttributeError, TypeError):
                pass  # no such object here (a test, another Dagster version): the next step reads them again
        found = next((a for n, a in reversed(kept[1]) if n == chosen), None)
        others = [str(n) for n, _ in kept[1]]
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


# BEGIN partitions-def builder (inlined per component; keep copies identical, see tests/test_partition_port.py)
def _build_partitions_def(
    partition_type,
    partition_start,
    partition_values,
    dynamic_partition_name,
    partition_dimensions,
    cron_schedule=None,
    cron_fmt="%Y-%m-%d",
    end_offset=0,
    timezone=None,
):
    """Construct a Dagster partitions_def from the canonical partition fields.

    Strict: raises ValueError on misconfigured combinations rather than
    silently picking a default. Specifically:
      - time-based partition_type without partition_start
      - partition_type=multi without partition_values
      - partition_type=dynamic without dynamic_partition_name
      - both partition_dimensions AND flat fields set (ambiguous intent)
    """
    from dagster import (
        DailyPartitionsDefinition, WeeklyPartitionsDefinition,
        MonthlyPartitionsDefinition, HourlyPartitionsDefinition,
        StaticPartitionsDefinition, MultiPartitionsDefinition,
        DynamicPartitionsDefinition,
    )

    # Both shapes set: ambiguous. Pick one.
    if partition_dimensions and partition_type:
        raise ValueError(
            "Set either partition_type (flat-fields shape) or "
            "partition_dimensions (multi-axis shape), not both."
        )

    def _build_axis(spec):
        t = spec.get("type")
        _end_offset = spec.get("end_offset", 0)
        _timezone = spec.get("timezone")
        if t in ("daily", "weekly", "monthly", "hourly") and not spec.get("start"):
            raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
        if t == "daily":
            return DailyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "weekly":
            return WeeklyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "monthly":
            return MonthlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "hourly":
            return HourlyPartitionsDefinition(start_date=spec["start"], end_offset=_end_offset, timezone=_timezone)
        if t == "cron":
            from dagster import TimeWindowPartitionsDefinition
            if not spec.get("start"):
                raise ValueError(f"partition dimension type={t!r} requires 'start' (ISO date)")
            if not spec.get("cron_schedule"):
                raise ValueError("partition dimension type='cron' requires 'cron_schedule'")
            return TimeWindowPartitionsDefinition(start=spec["start"], fmt=spec.get("fmt") or "%Y-%m-%d", cron_schedule=spec["cron_schedule"], end_offset=_end_offset, timezone=_timezone)
        if t == "static":
            vals = spec.get("values") or []
            if isinstance(vals, str):
                vals = [v.strip() for v in vals.split(",") if v.strip()]
            if not vals:
                raise ValueError("partition dimension type='static' requires non-empty 'values'")
            return StaticPartitionsDefinition(list(vals))
        if t == "dynamic":
            name = spec.get("dynamic_partition_name") or spec.get("name")
            if not name:
                raise ValueError("partition dimension type='dynamic' requires a name")
            return DynamicPartitionsDefinition(name=name)
        raise ValueError(f"unknown partition type: {t!r}")

    if partition_dimensions:
        if len(partition_dimensions) == 1:
            return _build_axis(partition_dimensions[0])
        axes = {d["name"]: _build_axis(d) for d in partition_dimensions}
        return MultiPartitionsDefinition(axes)

    if not partition_type:
        return None
    if isinstance(partition_values, (list, tuple)):
        _values = [str(v).strip() for v in partition_values if str(v).strip()]
    else:
        _values = [v.strip() for v in (str(partition_values) if partition_values else "").split(",") if v.strip()]
    if partition_type in ("daily", "weekly", "monthly", "hourly", "cron") and not partition_start:
        raise ValueError(
            f"partition_type={partition_type!r} requires partition_start (ISO date, e.g. '2024-01-01')."
        )
    if partition_type == "daily":
        return DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "weekly":
        return WeeklyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "monthly":
        return MonthlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "hourly":
        return HourlyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone)
    if partition_type == "cron":
        from dagster import TimeWindowPartitionsDefinition
        if not cron_schedule:
            raise ValueError(
                "partition_type='cron' requires cron_schedule, e.g. '0 0 * * 1-5' for weekdays only."
            )
        return TimeWindowPartitionsDefinition(start=partition_start, fmt=cron_fmt, cron_schedule=cron_schedule, end_offset=end_offset, timezone=timezone)
    if partition_type == "static":
        if not _values:
            raise ValueError("partition_type='static' requires partition_values (comma-separated).")
        return StaticPartitionsDefinition(_values)
    if partition_type == "dynamic":
        if not dynamic_partition_name:
            raise ValueError(
                "partition_type='dynamic' requires dynamic_partition_name."
            )
        return DynamicPartitionsDefinition(name=dynamic_partition_name)
    if partition_type == "multi":
        if not _values:
            raise ValueError("partition_type='multi' requires partition_values (comma-separated).")
        if not partition_start:
            raise ValueError("partition_type='multi' requires partition_start (the date axis start).")
        return MultiPartitionsDefinition({
            "date": DailyPartitionsDefinition(start_date=partition_start, end_offset=end_offset, timezone=timezone),
            "static_dim": StaticPartitionsDefinition(_values),
        })
    raise ValueError(f"unknown partition_type: {partition_type!r}")
# END partitions-def builder


# BEGIN partition-vars helper (inlined per component; keep copies identical, see tests/test_partition_vars.py)
def _partition_vars(context):
    """Tokens a partitioned run can use in its variables: {partition_key}, and for time partitions {partition_date}
    (YYYY-MM-DD), {partition_start} and {partition_end} (ISO datetimes); for a multi-partition also
    {partition_<dimension>}. Empty for an unpartitioned run."""
    import re as _re

    if not (context.has_partition_key or context.has_partition_key_range):
        return {}
    keys = list(context.partition_keys)
    tokens = {"partition_key": ",".join(str(k) for k in keys)}
    try:
        window = context.partition_time_window
        tokens["partition_start"] = window.start.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_end"] = window.end.strftime("%Y-%m-%dT%H:%M:%S")
        tokens["partition_date"] = window.start.strftime("%Y-%m-%d")
    except Exception:
        pass  # static / dynamic partitions have no time window
    if len(keys) == 1 and hasattr(keys[0], "keys_by_dimension"):
        for dimension, value in keys[0].keys_by_dimension.items():
            tokens["partition_" + _re.sub(r"\W", "_", str(dimension))] = str(value)
    return tokens


def _partition_env(tokens):
    """DAGSTER_PARTITION_* environment variables for a partitioned run (empty when unpartitioned)."""
    if not tokens:
        return {}
    env = {"DAGSTER_PARTITION_KEY": tokens["partition_key"]}
    for token, name in (("partition_date", "DAGSTER_PARTITION_DATE"), ("partition_start", "DAGSTER_PARTITION_START"),
                        ("partition_end", "DAGSTER_PARTITION_END")):
        if token in tokens:
            env[name] = tokens[token]
    return env


def _substitute_partition(value, tokens):
    """Replace {partition_*} tokens inside strings, recursively through dicts and lists. Only known tokens are
    replaced, so other braces (JSON, shell, templates) are left alone. A no-op for an unpartitioned run."""
    import re as _re

    if not tokens:
        return value
    if isinstance(value, str):
        return _re.sub(r"\{(partition_\w+)\}", lambda m: tokens.get(m.group(1), m.group(0)), value)
    if isinstance(value, dict):
        return {k: _substitute_partition(v, tokens) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return type(value)(_substitute_partition(v, tokens) for v in value)
    return value
# END partition-vars helper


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

    wait_for_pipelines: bool = Field(
        default=True,
        description="Wait for a started pipeline to end and fail with it. Off: the step is done as soon as the pipeline has started.",
    )

    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in asset_overrides config.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")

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
            "`depends_on: [upstream_key, ...]` to add Dagster asset dependencies and "
            "`config: {...}` to change what a run is launched with (for a pipeline: `PipelineParameters: {name: value}`). "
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
        if self.filter_by_tags:
            required_keys = [k.strip() for k in self.filter_by_tags.split(",")]
            tag_dict = {tag["Key"]: tag["Value"] for tag in tags or []}
            if not all(key in tag_dict for key in required_keys):
                return False

        return True

    def _tags(self, sagemaker, arn: Optional[str]) -> List[Dict[str, str]]:
        """An entity's tags, looked up only when there is a tag filter."""
        if not self.filter_by_tags or not arn:
            return []
        return sagemaker.list_tags(ResourceArn=arn).get("Tags", [])

    def _list_jobs(self, sagemaker, kind: str, **when) -> List[Dict[str, Any]]:
        """Completed jobs of one kind ('Training', 'Transform' or 'Processing') that pass the filters."""
        jobs = []
        for page in sagemaker.get_paginator(f"list_{kind.lower()}_jobs").paginate(StatusEquals="Completed", **when):
            for job in page[f"{kind}JobSummaries"]:
                if self._matches_filters(job[f"{kind}JobName"], self._tags(sagemaker, job.get(f"{kind}JobArn"))):
                    jobs.append(job)
        return jobs

    def _job_templates(self, session: boto3.Session, kind: str) -> Dict[str, str]:
        """{job: its latest run in the last 30 days, which new runs are copied from}."""
        try:
            since = datetime.now(timezone.utc) - timedelta(days=30)
            return _group_launches(self._list_jobs(session.client("sagemaker"), kind, CreationTimeAfter=since), f"{kind}JobName")
        except ClientError as e:
            raise Exception(f"Failed to list {kind.lower()} jobs: {e}")

    def _list_pipelines(self, session: boto3.Session) -> List[Dict[str, str]]:
        """List SageMaker pipelines."""
        sagemaker = session.client("sagemaker")
        pipelines = []

        try:
            paginator = sagemaker.get_paginator("list_pipelines")
            for page in paginator.paginate():
                for pipeline in page["PipelineSummaries"]:
                    pipeline_name = pipeline["PipelineName"]

                    if self._matches_filters(pipeline_name, self._tags(sagemaker, pipeline.get("PipelineArn"))):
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
        for name, job_name in self._job_templates(session, "Training").items():
            asset_key = f"training_job_{name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)
            assets.append(self._make_training_asset(job_name, asset_key, override_deps, name=name))

        return assets

    def _make_training_asset(self, job_name: str, asset_key: str, override_deps: List[AssetKey], name: Optional[str] = None):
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
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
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
                new_job_name = _new_job_name(name or job_name)

                create_kwargs = _clone_create_kwargs(orig_job, _TRAINING_JOB_CLONE_FIELDS)
                create_kwargs["TrainingJobName"] = new_job_name
                if self.role_arn:
                    create_kwargs["RoleArn"] = self.role_arn
                create_kwargs.update(_substitute_partition(_resolve_override_config(self.asset_overrides, asset_key), _partition_vars(context)))

                context.log.info(f"Launching training job: {new_job_name}")
                _create_training_job(sagemaker, create_kwargs, context.log)

                final = _poll_sagemaker_job(
                    describe_call=lambda: sagemaker.describe_training_job(TrainingJobName=new_job_name),
                    status_key="TrainingJobStatus",
                    poll_interval_seconds=self.job_poll_interval_seconds,
                    poll_timeout_seconds=self.job_poll_timeout_seconds,
                    job_name=new_job_name,
                    job_kind="training",
                    log=context.log,
                )

                result = {
                    "original_job": job_name,
                    "new_job_name": new_job_name,
                    "status": final.get("TrainingJobStatus", ""),
                    "algorithm": final.get("AlgorithmSpecification", {}).get("TrainingImage", ""),
                    "instance_type": final.get("ResourceConfig", {}).get("InstanceType", ""),
                    "role_arn": create_kwargs.get("RoleArn", ""),
                }
                return Output(result, metadata=result)

            except ClientError as e:
                context.log.error(f"Failed to create training job: {e}")
                raise

        return training_asset

    def _get_transform_job_assets(self, session: boto3.Session) -> List:
        """Generate transform job assets."""
        assets = []
        for name, job_name in self._job_templates(session, "Transform").items():
            asset_key = f"transform_job_{name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)
            assets.append(self._make_transform_asset(job_name, asset_key, override_deps, name=name))

        return assets

    def _make_transform_asset(self, job_name: str, asset_key: str, override_deps: List[AssetKey], name: Optional[str] = None):
        """Factory for ONE transform-job asset -- see `_make_training_asset`'s
        docstring for why this is a factory method, not an inline closure
        with default-param loop-variable capture."""

        @asset(
            key=AssetKey.from_user_string(asset_key),
            deps=override_deps,
            group_name=self.group_name,
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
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
                new_job_name = _new_job_name(name or job_name)

                # CreateTransformJob has no RoleArn param -- self.role_arn is
                # deliberately not applied here (see the field's own docstring).
                create_kwargs = _clone_create_kwargs(orig_job, _TRANSFORM_JOB_CLONE_FIELDS)
                create_kwargs["TransformJobName"] = new_job_name
                create_kwargs.update(_substitute_partition(_resolve_override_config(self.asset_overrides, asset_key), _partition_vars(context)))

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

                result = {
                    "original_job": job_name,
                    "new_job_name": new_job_name,
                    "status": final.get("TransformJobStatus", ""),
                    "model_name": final.get("ModelName", ""),
                    "instance_type": final.get("TransformResources", {}).get("InstanceType", ""),
                }
                return Output(result, metadata=result)

            except ClientError as e:
                context.log.error(f"Failed to create transform job: {e}")
                raise

        return transform_asset

    def _get_processing_job_assets(self, session: boto3.Session) -> List:
        """Generate processing job assets."""
        assets = []
        for name, job_name in self._job_templates(session, "Processing").items():
            asset_key = f"processing_job_{name}"
            override_deps = _resolve_override_deps(self.asset_overrides, asset_key)
            assets.append(self._make_processing_asset(job_name, asset_key, override_deps, name=name))

        return assets

    def _make_processing_asset(self, job_name: str, asset_key: str, override_deps: List[AssetKey], name: Optional[str] = None):
        """Factory for ONE processing-job asset -- see `_make_training_asset`'s
        docstring for why this is a factory method, not an inline closure
        with default-param loop-variable capture."""

        @asset(
            key=AssetKey.from_user_string(asset_key),
            deps=override_deps,
            group_name=self.group_name,
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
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
                new_job_name = _new_job_name(name or job_name)

                create_kwargs = _clone_create_kwargs(orig_job, _PROCESSING_JOB_CLONE_FIELDS)
                create_kwargs["ProcessingJobName"] = new_job_name
                if self.role_arn:
                    create_kwargs["RoleArn"] = self.role_arn
                create_kwargs.update(_substitute_partition(_resolve_override_config(self.asset_overrides, asset_key), _partition_vars(context)))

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

                result = {
                    "original_job": job_name,
                    "new_job_name": new_job_name,
                    "status": final.get("ProcessingJobStatus", ""),
                    "instance_type": final.get("ProcessingResources", {}).get("ClusterConfig", {}).get("InstanceType", ""),
                    "role_arn": create_kwargs.get("RoleArn", ""),
                }
                return Output(result, metadata=result)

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
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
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
                start_kwargs: Dict[str, Any] = {
                    "PipelineName": pipeline_name,
                    "PipelineExecutionDisplayName": f"execution-{int(time.time() * 1000)}",
                }
                start_kwargs.update(_substitute_partition(_resolve_override_config(self.asset_overrides, asset_key), _partition_vars(context)))
                parameters = start_kwargs.get("PipelineParameters")
                if isinstance(parameters, dict):  # {name: value} is enough
                    start_kwargs["PipelineParameters"] = [{"Name": str(k), "Value": str(v)} for k, v in parameters.items()]
                execution_arn = sagemaker.start_pipeline_execution(**start_kwargs)["PipelineExecutionArn"]
                context.log.info(f"Pipeline execution started: {execution_arn}")

                status = "Executing"
                if self.wait_for_pipelines:
                    status = _poll_sagemaker_job(
                        describe_call=lambda: sagemaker.describe_pipeline_execution(PipelineExecutionArn=execution_arn),
                        status_key="PipelineExecutionStatus",
                        poll_interval_seconds=self.job_poll_interval_seconds,
                        poll_timeout_seconds=self.job_poll_timeout_seconds,
                        job_name=pipeline_name,
                        job_kind="pipeline",
                        log=context.log,
                    )["PipelineExecutionStatus"]
                result = {"pipeline_name": pipeline_name, "execution_arn": execution_arn, "status": status}
                return Output(result, metadata=result)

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
            for kind, wanted in (
                ("Training", self.import_training_jobs),
                ("Transform", self.import_transform_jobs),
                ("Processing", self.import_processing_jobs),
            ):
                if not wanted:
                    continue
                try:
                    jobs = self._list_jobs(sagemaker, kind, LastModifiedTimeAfter=last_check, LastModifiedTimeBefore=now)
                except ClientError as e:
                    context.log.warning(f"Failed to list {kind.lower()} jobs: {e}")
                    return SkipReason(f"Couldn't list {kind.lower()} jobs, trying the same period again next time: {e}")
                for job in jobs:
                    job_name = job[f"{kind}JobName"]
                    if _OURS.search(job_name):  # launched from here: its own run wrote it down
                        continue
                    asset_events.append(AssetMaterialization(
                        asset_key=AssetKey.from_user_string(f"{kind.lower()}_job_{job_name}"),
                        metadata={
                            "job_name": MetadataValue.text(job_name),
                            "status": MetadataValue.text("Completed"),
                            "observed_at": MetadataValue.text(now.isoformat()),
                        },
                    ))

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

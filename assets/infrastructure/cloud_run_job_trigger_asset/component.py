"""CloudRunJobTriggerAssetComponent — trigger a deployed Cloud Run job and wait.

Submits an `Execution` against an existing Cloud Run Jobs resource,
polls until it terminates, surfaces the execution result + log link
as Dagster metadata. Same shape as the rest of the run-and-poll
components in the registry (matillion_run_asset, rivery_run_asset,
precisely_run_asset, etc.).

Use the existing `google_cloud_run_jobs` integration component for
multi-job batch IMPORT (one Dagster asset per discovered Cloud Run
job). Use this single-job variant when you want one focused asset
that triggers one specific job with optional environment overrides.
"""

import json
import os
import time
from typing import Any, Dict, List, Optional

import pandas as pd

from dagster import (
    AssetExecutionContext,
    AssetKey,
    Component,
    ComponentLoadContext,
    Definitions,
    MetadataValue,
    Model,
    Output,
    Resolvable,
    asset,
)
from pydantic import Field



# BEGIN field-shape normalization (inlined per component; keep copies identical — see tests/test_field_shapes.py)
from typing import Any, Dict, List, Optional, Union  # noqa: E402,F401
from pydantic import model_validator  # noqa: E402,F401


def coerce_field_shapes(data, *, lists=(), csv=(), tags=(), strs=()):
    """Accept the shapes people (and LLMs) naturally write for common boilerplate fields."""
    if not isinstance(data, dict):
        return data
    out = dict(data)
    for k in lists:  # List[str]: "a" / "a, b" -> ["a", "b"]; strip + drop empties
        v = out.get(k)
        if isinstance(v, str):
            v = v.split(",")
        if isinstance(v, (list, tuple)):
            out[k] = [x.strip() if isinstance(x, str) else x for x in v if not (isinstance(x, str) and not x.strip())]
    for k in csv:  # comma-separated str given as a list -> "a,b"
        v = out.get(k)
        if isinstance(v, (list, tuple, set)):
            out[k] = ",".join(str(x).strip() for x in v)
    for k in tags:  # Dict[str, str]: scalars -> str, ["k=v"] / ["k:v"] -> {k: v}
        v = out.get(k)
        if k.endswith("tags") and isinstance(v, (list, tuple)) and v and all(isinstance(x, str) for x in v):  # a plain "a" is a tag without a value
            v = [x if "=" in x or ":" in x else x + "=" for x in v]
        if isinstance(v, (list, tuple)) and v and all(isinstance(x, str) and ("=" in x or ":" in x) for x in v):
            v = dict((p.strip() for p in (x.split("=", 1) if "=" in x else x.split(":", 1))) for x in v)
        if isinstance(v, dict):
            out[k] = {str(a).strip(): (str(b).lower() if isinstance(b, bool) else str(b)) for a, b in v.items() if b is not None}
    for k in strs:  # str (or Dict[str, str]) fields: a numeric-looking YAML scalar resolves to int/float/bool
        v = out.get(k)
        if isinstance(v, bool):
            out[k] = "true" if v else "false"
        elif isinstance(v, (int, float)):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = {str(a): (("true" if b is True else "false") if isinstance(b, bool) else (str(b) if isinstance(b, (int, float)) else b)) for a, b in v.items()}
    return out
# END field-shape normalization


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


# BEGIN google sign-in (inlined per component; keep copies identical, see tests/test_google_sign_in.py)
def _google_key(component):
    """The key's own settings when they are at hand, otherwise {}: a project opens without the key, and the run signs in."""
    import json
    import os

    if component.credentials:
        return dict(component.credentials)
    try:
        with open(component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS") or "", encoding="utf-8") as f:
            found = json.load(f)
    except (OSError, ValueError):
        return {}
    return found if isinstance(found, dict) else {}


def _google_credentials(component, key, scopes=None):
    """Sign in to Google when the step runs: with the key, or the way this computer is signed in (a service account
    attached to the machine or pod, workload identity, `gcloud auth application-default login`)."""
    import os

    asked = {"scopes": scopes} if scopes else {}
    path = component.credentials_path or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not key and path:
        raise ValueError(f"The Google key file {path!r} isn't there, or isn't a key.")
    if key and key.get("type", "service_account") == "service_account":
        from google.oauth2 import service_account

        signed_in, project = service_account.Credentials.from_service_account_info(key, **asked), key.get("project_id")
    elif key:  # what gcloud and workload identity write
        import google.auth

        signed_in, project = google.auth.load_credentials_from_dict(key, **asked)
    else:
        import google.auth
        from google.auth.exceptions import DefaultCredentialsError

        try:
            signed_in, project = google.auth.default(**asked)
        except DefaultCredentialsError as e:
            raise ValueError(
                "Not signed in to Google: set credentials or credentials_path, pick a connection whose key variable is set, "
                "set GOOGLE_APPLICATION_CREDENTIALS, or run where Google already knows the computer."
            ) from e
    if "project_id" in type(component).model_fields and not component.project_id and not (key or {}).get("project_id"):
        raise ValueError(f"Set project_id{f' (this sign-in belongs to {project!r})' if project else ''}: the key doesn't say which Google Cloud project to use.")
    return signed_in
# END google sign-in


class CloudRunJobTriggerAssetComponent(Component, Model, Resolvable):
    """Trigger a single deployed Cloud Run job and wait for it to finish."""

    asset_name: str = Field(description="Output asset name.")
    credentials: Optional[Dict[str, Any]] = Field(default=None)
    credentials_path: Optional[str] = Field(default=None, description="Left empty: GOOGLE_APPLICATION_CREDENTIALS, then however this computer is signed in to Google.")

    project_id: Optional[str] = Field(default=None)
    location: str = Field(default="us-central1", description="Cloud Run region (e.g. us-central1, europe-west1).")
    job_name: str = Field(description="Cloud Run job name (no `projects/.../jobs/` prefix).")

    # Per-execution overrides
    container_overrides: Optional[List[Dict[str, Any]]] = Field(
        default=None,
        description=(
            "List of {name, args?, env?} per container override. "
            "name is the container name; env is [{name, value}, ...]; args is "
            "the container's command-line argv override."
        ),
    )
    task_count: Optional[int] = Field(default=None, description="Override task_count for this execution.")
    task_timeout_seconds: Optional[int] = Field(default=None, description="Override per-task timeout.")

    # Polling
    poll_interval_seconds: float = Field(default=5.0)
    timeout_seconds: float = Field(default=3600.0)

    description: Optional[str] = Field(default=None)
    partition_type: Optional[str] = Field(
        default=None,
        description="Run once per partition: 'daily', 'weekly', 'monthly', 'hourly', 'static', 'multi', 'dynamic', 'cron', or None. Each run can use {partition_key}, {partition_date}, {partition_start} and {partition_end} in the args and env of container_overrides.",
    )
    partition_start: Optional[str] = Field(default=None, description="First partition date, e.g. '2026-01-01'. Needed for time-based partitions.")
    partition_values: Optional[Union[str, List[str]]] = Field(default=None, description="Values for static or multi partitions, e.g. 'north,south'.")
    dynamic_partition_name: Optional[str] = Field(default=None, description="Name of the dynamic partition set (partition_type='dynamic').")
    partition_dimensions: Optional[List[Dict[str, Any]]] = Field(default=None, description="Several partition axes: a list of {name, type, start, values, dynamic_partition_name}. Use instead of partition_type.")
    partition_cron_schedule: Optional[str] = Field(default=None, description="Required when partition_type='cron': when each partition ends, e.g. '0 0 * * 1-5' for weekdays only.")
    partition_cron_fmt: Optional[str] = Field(default="%Y-%m-%d", description="Format of the partition keys when partition_type='cron'.")
    partition_end_offset: int = Field(default=0, description="0 offers only finished periods (yesterday and before). 1 also offers the current one.")
    partition_timezone: Optional[str] = Field(default=None, description="Timezone of the partitions, e.g. 'America/New_York' (default UTC).")
    group_name: Optional[str] = Field(default=None)
    deps: Optional[List[str]] = Field(default=None)
    tags: Optional[Union[Dict[str, Any], List[str]]] = Field(default=None)
    owners: Optional[List[str]] = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('deps', 'owners'), csv=('partition_values',), tags=('tags',))

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Cloud Run Job Trigger Asset', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        creds_dict = _google_key(self)

        asset_name = self.asset_name
        project_id = self.project_id or creds_dict.get("project_id")
        location = self.location
        job_name = self.job_name
        container_overrides = self.container_overrides or []
        task_count = self.task_count
        task_timeout_seconds = self.task_timeout_seconds
        poll_interval = self.poll_interval_seconds
        timeout_seconds = self.timeout_seconds

        @asset(
            partitions_def=_build_partitions_def(
                self.partition_type, self.partition_start, self.partition_values, self.dynamic_partition_name, self.partition_dimensions,
                cron_schedule=self.partition_cron_schedule, cron_fmt=self.partition_cron_fmt or "%Y-%m-%d",
                end_offset=self.partition_end_offset, timezone=self.partition_timezone,
            ),
            key=AssetKey.from_user_string(asset_name),
            description=self.description or f"Cloud Run job: projects/{project_id}/locations/{location}/jobs/{job_name}",
            group_name=self.group_name,
            kinds={"google", "cloud-run"},
            tags=self.tags or None,
            owners=self.owners or None,
            deps=[AssetKey.from_user_string(k) for k in (self.deps or [])] or None,
        )
        def _asset(context: AssetExecutionContext):
            try:
                from google.cloud import run_v2
                from google.api_core.exceptions import NotFound, PermissionDenied
            except ImportError:
                raise ImportError("pip install google-cloud-run google-auth")

            sa_creds = _google_credentials(self, creds_dict)
            client = run_v2.JobsClient(credentials=sa_creds)
            job_path = client.job_path(project_id, location, job_name)

            # Build Overrides if needed.
            overrides = None
            if container_overrides or task_count is not None or task_timeout_seconds is not None:
                co_list = []
                for co in _substitute_partition(container_overrides, _partition_vars(context)):
                    co_kwargs: Dict[str, Any] = {}
                    if "name" in co:
                        co_kwargs["name"] = co["name"]
                    if "args" in co:
                        co_kwargs["args"] = list(co["args"])
                    if "env" in co:
                        co_kwargs["env"] = [run_v2.EnvVar(name=e["name"], value=str(e.get("value", ""))) for e in co["env"]]
                    co_list.append(run_v2.RunJobRequest.Overrides.ContainerOverride(**co_kwargs))
                overrides_kwargs: Dict[str, Any] = {"container_overrides": co_list}
                if task_count is not None:
                    overrides_kwargs["task_count"] = task_count
                if task_timeout_seconds is not None:
                    from google.protobuf.duration_pb2 import Duration
                    d = Duration()
                    d.FromSeconds(task_timeout_seconds)
                    overrides_kwargs["timeout"] = d
                overrides = run_v2.RunJobRequest.Overrides(**overrides_kwargs)

            # Submit the run.
            request = run_v2.RunJobRequest(name=job_path, overrides=overrides) if overrides else run_v2.RunJobRequest(name=job_path)
            context.log.info(f"Triggering Cloud Run job {job_path}")
            try:
                op = client.run_job(request=request)
            except NotFound:
                context.log.error(
                    f"Cloud Run job {job_path!r} not found. Check job_name + location, or "
                    f"create the job first via `gcloud run jobs create {job_name} ...`"
                )
                raise
            except PermissionDenied:
                sa = creds_dict.get("client_email", "<sa>")
                context.log.error(
                    f"403 PERMISSION_DENIED. SA {sa!r} needs roles/run.invoker on the job, "
                    f"AND roles/iam.serviceAccountUser on the runtime SA the job uses."
                )
                raise

            # Wait on the long-running operation. The op completes when the
            # Execution resource is fully resolved; client wait_op + result
            # blocks until done.
            started_at = time.monotonic()
            while not op.done():
                if time.monotonic() - started_at > timeout_seconds:
                    raise TimeoutError(
                        f"Cloud Run job {job_path!r} did not finish within {timeout_seconds}s."
                    )
                time.sleep(poll_interval)
            execution = op.result()

            # Inspect the resulting Execution.
            row: Dict[str, Any] = {
                "execution_name":     execution.name,
                "job":                job_path,
                "succeeded_count":    int(getattr(execution, "succeeded_count", 0) or 0),
                "failed_count":       int(getattr(execution, "failed_count", 0) or 0),
                "running_count":      int(getattr(execution, "running_count", 0) or 0),
                "task_count":         int(getattr(execution, "task_count", 0) or 0),
                "completion_time":    execution.completion_time.isoformat() if getattr(execution, "completion_time", None) else None,
                "start_time":         execution.start_time.isoformat() if getattr(execution, "start_time", None) else None,
                "log_uri":            getattr(execution, "log_uri", None),
            }
            df = pd.DataFrame([row])

            md = {
                "execution_name":   MetadataValue.text(row["execution_name"]),
                "succeeded":        MetadataValue.int(row["succeeded_count"]),
                "failed":           MetadataValue.int(row["failed_count"]),
                "task_count":       MetadataValue.int(row["task_count"]),
            }
            if row["log_uri"]:
                md["log_uri"] = MetadataValue.url(row["log_uri"])

            # Fail-fast if any tasks failed.
            if row["failed_count"] > 0 and row["succeeded_count"] == 0:
                raise RuntimeError(
                    f"Cloud Run job {job_name!r} execution failed "
                    f"({row['failed_count']}/{row['task_count']} tasks). "
                    f"Logs: {row['log_uri']}"
                )

            return Output(value=df, metadata=md)

        return Definitions(assets=[_asset])

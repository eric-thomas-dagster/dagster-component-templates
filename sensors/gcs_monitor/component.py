"""GCS Monitor Sensor Component.

Monitors a Google Cloud Storage bucket prefix for new objects and triggers
jobs when objects are detected. Passes object information via run_config to downstream assets.

The cursor is a time watermark PLUS the set of object identities (`name-etag`) already
seen AT that exact watermark timestamp (see `_parse_cursor`'s docstring) -- a bare
"<= watermark" comparison would silently drop any object sharing the watermark's EXACT
`updated` timestamp but discovered on a LATER tick than the object that originally set it
(e.g. two objects uploaded in the same poll window, found one tick apart). This does NOT
solve every case a forward-only time cursor can miss: an object whose `updated` somehow
predates the current watermark (not expected -- GCS object writes are atomic and always
stamp the current time) is still unseeable in principle.
"""

import json
import re
from datetime import datetime, timezone
from typing import Optional

from dagster import (
    Component,
    ComponentLoadContext,
    Definitions,
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    sensor,
    Resolvable,
    Model,
)
from dagster._core.definitions.sensor_definition import DefaultSensorStatus
from pydantic import Field


# BEGIN run settings helper (inlined per sensor; keep copies identical, see tests/test_sensor_starts_any_job.py)
def _for_any_job(request):
    """The run request, with settings any job can take.

    Without an op_name, what happened was put on an op called "config". Dagster allows no op of that name, so every such
    run failed before it started. The run gets the same values as JSON in its tag "sensor/event" instead. A tag has to be
    short, so past 4,000 characters the longest values are left out and named in "left_out"."""
    import json

    settings = dict(request.run_config or {})
    ops = dict(settings.get("ops") or {})
    if "config" not in ops:
        return request
    event = ops.pop("config")
    event = event.get("config", event) if isinstance(event, dict) else event
    settings = {**settings, "ops": ops} if ops else {k: v for k, v in settings.items() if k != "ops"}
    text, left_out = json.dumps(event, default=str), []
    while len(text) > 4000 and isinstance(event, dict) and event:
        longest = max(event, key=lambda name: len(json.dumps(event[name], default=str)))
        event = {name: value for name, value in event.items() if name != longest}
        left_out.append(longest)
        text = json.dumps({**event, "left_out": left_out}, default=str)
    return type(request)(
        run_key=request.run_key,
        run_config=settings,
        tags={**request.tags, "sensor/event": text[:4000]},
        job_name=request.job_name,
        partition_key=request.partition_key,
    )
# END run settings helper


def _parse_cursor(cursor_raw):
    """Parse the sensor cursor into (watermark: datetime, seen_at_watermark: set[str]).

    A bare time watermark (`if updated <= watermark: skip`) silently drops any object
    that shares the watermark's EXACT timestamp but wasn't the one that set it -- e.g.
    two objects uploaded in the same poll window, discovered across two separate ticks.
    Tracking which object identities (`name-etag`) were already seen AT the watermark
    timestamp closes that gap: an object at the watermark is only skipped if its own
    identity is already in the seen-set, never just because its timestamp matches.

    This does NOT fix every case a forward-only time cursor can miss -- an object that
    somehow carries an OLDER `updated` timestamp than the current watermark is still
    unseeable in principle (GCS object writes are atomic and always stamp the current
    time, so this is not expected in practice, but a cross-bucket copy of metadata could
    in theory produce it).

    Accepts the current JSON shape `{"watermark": iso, "seen_at_watermark": [...]}` and
    falls back to treating a bare ISO string (the cursor shape before this fix) as the
    watermark with an empty seen-set, so an already-running sensor instance upgrades
    smoothly on its next tick instead of erroring on its stored cursor.
    """
    if not cursor_raw:
        return datetime(1970, 1, 1, tzinfo=timezone.utc), set()
    try:
        obj = json.loads(cursor_raw)
        if isinstance(obj, dict) and "watermark" in obj:
            wm = datetime.fromisoformat(obj["watermark"])
            if wm.tzinfo is None:
                wm = wm.replace(tzinfo=timezone.utc)
            return wm, set(obj.get("seen_at_watermark") or [])
    except (json.JSONDecodeError, TypeError, ValueError):
        pass
    wm = datetime.fromisoformat(cursor_raw)
    if wm.tzinfo is None:
        wm = wm.replace(tzinfo=timezone.utc)
    return wm, set()


def _serialize_cursor(watermark, seen_at_watermark):
    return json.dumps({
        "watermark": watermark.isoformat(),
        "seen_at_watermark": sorted(seen_at_watermark),
    })


class GCSMonitorSensorComponent(Component, Model, Resolvable):
    """Component for monitoring a Google Cloud Storage bucket prefix for new objects.

    This sensor monitors a GCS bucket prefix for new objects and triggers
    jobs when objects are detected. Object information is passed to downstream
    assets via run_config.

    Authentication uses Application Default Credentials (ADC) by default, which
    supports Workload Identity (GKE), service account key files
    (GOOGLE_APPLICATION_CREDENTIALS env var), and gcloud CLI login.

    Example:
        ```yaml
        type: dagster_community_components.GCSMonitorSensorComponent
        attributes:
          sensor_name: gcs_data_sensor
          bucket_name: my-data-bucket
          prefix: incoming/
          blob_pattern: ".*\\.parquet$"
          job_name: process_gcs_objects_job
          minimum_interval_seconds: 60
        ```
    """

    sensor_name: str = Field(
        description="Unique name for this sensor"
    )

    bucket_name: str = Field(
        description="Name of the GCS bucket to monitor"
    )

    prefix: str = Field(
        default="",
        description="Object prefix to scope monitoring (e.g., 'incoming/' or 'data/2024/')"
    )

    blob_pattern: str = Field(
        default=".*",
        description="Regex pattern to match object names relative to the prefix (e.g., '.*\\.parquet$').",
    )

    job_name: str = Field(
        description="Name of the job to trigger when objects are detected"
    )

    minimum_interval_seconds: int = Field(
        default=30,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    project: Optional[str] = Field(
        default=None,
        description="GCP project ID. Uses the project from ADC if not set."
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a Google Cloud Storage connection in this project. Its login is used "
            "instead of the connection settings here."
        ),
    )

    default_status: str = Field(
        default="running",
        description="Default status of the sensor (running or stopped)"
    )

    partition_mode: str = Field(
        default="run_config",
        description=(
            "How the sensor surfaces detected GCS objects: 'run_config' "
            "(default, embeds metadata in run_config), 'dynamic_partition' "
            "(registers each new blob name as a dynamic partition + yields "
            "RunRequest(partition_key=...)), or 'both'. Pair with "
            "`file_ingestion`'s matching input mode."
        ),
    )
    dynamic_partitions_name: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_mode is 'dynamic_partition' or 'both'. "
            "Must match the asset's `dynamic_partition_name:` field."
        ),
    )
    partition_key_template: str = Field(
        default="{name}",
        description=(
            "Template for the partition key per detected object. Fields: "
            "{bucket}, {name}, {prefix}. Default `{name}` makes the partition "
            "key equal to the blob name. Use `gs://{bucket}/{name}` for the "
            "full URI as the partition key."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='GCS Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        sensor_name = self.sensor_name
        bucket_name = self.bucket_name
        prefix = self.prefix
        blob_pattern = self.blob_pattern
        job_name = self.job_name
        minimum_interval_seconds = self.minimum_interval_seconds
        project = self.project
        default_status_str = self.default_status
        resource_key = self.resource_key
        partition_mode = (self.partition_mode or "run_config").lower()
        dynamic_partitions_name = self.dynamic_partitions_name
        partition_key_template = self.partition_key_template or "{name}"
        if partition_mode not in ("run_config", "dynamic_partition", "both"):
            raise ValueError(
                f"partition_mode must be 'run_config' | 'dynamic_partition' | "
                f"'both', got {partition_mode!r}"
            )
        if partition_mode in ("dynamic_partition", "both") and not dynamic_partitions_name:
            raise ValueError(
                f"partition_mode={partition_mode!r} requires dynamic_partitions_name."
            )

        default_status = (
            DefaultSensorStatus.RUNNING
            if default_status_str == "running"
            else DefaultSensorStatus.STOPPED
        )

        required_resource_keys = {resource_key} if resource_key else set()

        @sensor(
            name=sensor_name,
            minimum_interval_seconds=minimum_interval_seconds,
            default_status=default_status,
            job_name=job_name,
            required_resource_keys=required_resource_keys,
        )
        def gcs_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that monitors a GCS bucket prefix for new objects."""
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and connection is None:
                return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
            try:
                from google.cloud import storage as gcs
            except ImportError:
                return SensorResult(
                    skip_reason="google-cloud-storage is not installed. Run: pip install google-cloud-storage"
                )

            # Cursor: a time watermark PLUS the identities already seen at that
            # exact timestamp (see _parse_cursor's docstring for why).
            last_processed_time, seen_at_watermark = _parse_cursor(context.cursor)

            # Compile blob pattern
            try:
                pattern = re.compile(blob_pattern)
            except re.error as e:
                context.log.error(f"Invalid regex pattern: {blob_pattern}. Error: {e}")
                return SensorResult(skip_reason=f"Invalid regex pattern: {blob_pattern}")

            # Connect to GCS
            try:
                client = gcs.Client(project=project) if connection is None else connection
                bucket = client.bucket(bucket_name)
            except Exception as e:
                context.log.error(f"Failed to create GCS client: {e}")
                return SensorResult(skip_reason=f"Failed to create GCS client: {e}")

            # List and process objects
            run_requests = []
            new_partition_keys: list = []
            latest_time = last_processed_time
            new_seen_at_watermark = set(seen_at_watermark)
            from dagster import AddDynamicPartitionsRequest  # local import

            try:
                blobs = client.list_blobs(bucket_name, prefix=prefix)

                for blob in blobs:
                    updated = blob.updated
                    if updated is None:
                        continue

                    # Normalize timezone
                    if updated.tzinfo is None:
                        updated = updated.replace(tzinfo=timezone.utc)

                    identity = f"{blob.name}-{blob.etag or ''}"

                    # Skip only if strictly older than the watermark, or exactly at
                    # it but already seen -- never just because the timestamp
                    # matches (see _parse_cursor's docstring).
                    if updated < last_processed_time:
                        continue
                    if updated == last_processed_time and identity in seen_at_watermark:
                        continue

                    # Match pattern against name relative to prefix
                    relative_name = blob.name[len(prefix):] if blob.name.startswith(prefix) else blob.name

                    # Skip "directory" placeholder blobs (zero-byte objects ending in /)
                    if blob.name.endswith("/"):
                        continue

                    if not pattern.search(relative_name):
                        continue

                    config_block = {
                        "bucket": bucket_name,
                        "name": blob.name,
                        "size": blob.size or 0,
                        "etag": blob.etag or "",
                        "updated": updated.isoformat(),
                        "content_type": blob.content_type or "",
                        "prefix": prefix,
                        "project": project or "",
                    }
                    if partition_mode in ("dynamic_partition", "both"):
                        from pathlib import PurePosixPath as _PP
                        _p = _PP(blob.name)
                        _rel = blob.name[len(prefix):] if prefix and blob.name.startswith(prefix) else blob.name
                        partition_key = partition_key_template.format(
                            bucket=bucket_name, name=blob.name, prefix=prefix,
                            file_stem=_p.stem,
                            file_name=_p.name,
                            name_stem=str(_PP(_rel).with_suffix("")),
                        )
                        new_partition_keys.append(partition_key)
                        run_requests.append(
                            _for_any_job(RunRequest(
                                run_key=f"{bucket_name}/{blob.name}-{blob.etag}",
                                partition_key=partition_key,
                                run_config=(
                                    {"ops": {"config": config_block}}
                                    if partition_mode == "both" else None
                                ),
                            ))
                        )
                    else:
                        run_requests.append(
                            _for_any_job(RunRequest(
                                run_key=f"{bucket_name}/{blob.name}-{blob.etag}",
                                run_config={"ops": {"config": config_block}},
                            ))
                        )
                    if updated > latest_time:
                        latest_time = updated
                        new_seen_at_watermark = {identity}
                    elif updated == latest_time:
                        new_seen_at_watermark.add(identity)

            except Exception as e:
                context.log.error(f"Error listing GCS objects in {bucket_name}/{prefix}: {e}")
                return SensorResult(skip_reason=f"Error listing GCS objects: {e}")

            if run_requests:
                context.log.info(
                    f"Found {len(run_requests)} new GCS object(s) in {bucket_name}/{prefix} "
                    f"(partition_mode={partition_mode})"
                )
                dynamic_partitions_requests = (
                    [AddDynamicPartitionsRequest(
                        partitions_def_name=dynamic_partitions_name or "",
                        partition_keys=new_partition_keys,
                    )]
                    if new_partition_keys and dynamic_partitions_name else []
                )
                return SensorResult(
                    run_requests=run_requests,
                    dynamic_partitions_requests=dynamic_partitions_requests,
                    cursor=_serialize_cursor(latest_time, new_seen_at_watermark),
                )

            return SensorResult(skip_reason="No new GCS objects found")

        return Definitions(sensors=[gcs_sensor])

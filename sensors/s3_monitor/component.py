"""S3 Monitor Sensor Component.

Monitors an Amazon S3 bucket prefix for new objects and triggers jobs when objects are detected.
Passes object information via run_config to downstream assets.

The cursor is a time watermark PLUS the set of object identities (`key-etag`) already
seen AT that exact watermark timestamp (see `_parse_cursor`'s docstring) -- a bare
"<= watermark" comparison would silently drop any object sharing the watermark's EXACT
LastModified but discovered on a LATER tick than the object that originally set it (e.g.
two objects uploaded in the same poll window, found one tick apart). This does NOT solve
every case a forward-only time cursor can miss: an object whose LastModified somehow
predates the current watermark (not expected from a normal PUT/CopyObject, which always
stamps the current time, but theoretically possible via a cross-region replica or a
hand-crafted metadata copy) is still unseeable in principle.
"""

import json
import os
import re
from datetime import datetime, timedelta, timezone
from typing import List, Optional

from dagster import (
    AssetKey,
    AssetMaterialization,
    AssetObservation,
    Component,
    ComponentLoadContext,
    Definitions,
    MultiPartitionKey,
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
def _s3_client_of(connection):
    """The boto3 client of an S3 connection. For dagster-aws's S3Resource, Dagster hands a step the client itself."""
    return connection.get_client() if hasattr(connection, "get_client") else connection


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


# BEGIN dynamic-partition pruning (inlined per component; keep copies identical — see tests/test_dynamic_partition_pruning.py)
def _read_prune_state(state_path):
    """{partition_key: first_seen_iso} from state_path: a local file, or (with '://') any
    fsspec URL such as s3://bucket/state.json -- the durable choice on Dagster+ Serverless /
    Kubernetes, where a local file is lost whenever the code server restarts. Missing or
    unreadable state reads as {}."""
    try:
        if "://" in str(state_path):
            import fsspec

            fs, path = fsspec.core.url_to_fs(state_path)
            if not fs.exists(path):
                return {}
            with fs.open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        if not os.path.exists(state_path):
            return {}
        with open(state_path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return {}


def _prune_stale_dynamic_partitions(state_path, keep_days, now, newly_added_keys):
    """Tracks {partition_key: first_seen_iso} in a small JSON state file (independent of the
    sensor's own cursor; local path or fsspec URL, see _read_prune_state) and returns
    (stale_keys, updated_state) -- the caller issues a DeleteDynamicPartitionsRequest for
    stale_keys and persists updated_state. Dynamic partitions otherwise accumulate forever.
    Returns ([], {}) immediately (no file I/O) when keep_days is falsy -- pruning is opt-in."""
    if not keep_days:
        return [], {}
    state = _read_prune_state(state_path)
    for k in newly_added_keys:
        state.setdefault(k, now.isoformat())
    cutoff = now - timedelta(days=keep_days)
    stale = [k for k, seen in state.items() if datetime.fromisoformat(seen) < cutoff]
    for k in stale:
        state.pop(k, None)
    return stale, state


def _write_prune_state(state_path, state):
    try:
        if "://" in str(state_path):
            import fsspec

            with fsspec.open(state_path, "w", encoding="utf-8") as f:
                json.dump(state, f)
            return
        with open(state_path, "w", encoding="utf-8") as f:
            json.dump(state, f)
    except Exception:  # noqa: BLE001
        pass
# END dynamic-partition pruning


def _parse_cursor(cursor_raw):
    """Parse the sensor cursor into (watermark: datetime, seen_at_watermark: set[str]).

    A bare time watermark (`if last_modified <= watermark: skip`) silently drops any
    object that shares the watermark's EXACT timestamp but wasn't the one that set it --
    e.g. two objects uploaded in the same poll window, discovered across two separate
    ticks. Tracking which object identities (`key-etag`) were already seen AT the
    watermark timestamp closes that gap: an object at the watermark is only skipped if
    its own identity is already in the seen-set, never just because its timestamp
    matches.

    This does NOT fix every case a forward-only time cursor can miss -- an object moved/
    renamed into the bucket that somehow carries an OLDER LastModified than the current
    watermark (object storage does not generally allow this, since PUT/CopyObject always
    stamps the current time, but a cross-region replica or a hand-crafted metadata copy
    could) is still unseeable in principle, since there is no way to know "this old-
    looking timestamp is actually new" from the timestamp alone.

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


class S3MonitorSensorComponent(Component, Model, Resolvable):
    """Component for monitoring an S3 bucket prefix for new objects.

    This sensor monitors an S3 bucket prefix for new objects and triggers
    jobs when objects are detected. Object information is passed to downstream
    assets via run_config.

    Example:
        ```yaml
        type: dagster_community_components.S3MonitorSensorComponent
        attributes:
          sensor_name: s3_data_sensor
          bucket_name: my-data-bucket
          prefix: incoming/
          key_pattern: ".*\\.parquet$"
          job_name: process_s3_objects_job
          minimum_interval_seconds: 60
        ```
    """

    sensor_name: str = Field(
        description="Unique name for this sensor"
    )

    bucket_name: str = Field(
        description="Name of the S3 bucket to monitor"
    )

    prefix: str = Field(
        default="",
        description="S3 key prefix to scope monitoring (e.g., 'incoming/' or 'data/2024/')"
    )

    key_pattern: str = Field(
        default=".*",
        description="Regex pattern to match object keys (e.g., '.*\\.parquet$' for Parquet files).",
    )

    job_name: str = Field(
        description="Name of the job to trigger when objects are detected"
    )

    minimum_interval_seconds: int = Field(
        default=30,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    region_name: Optional[str] = Field(
        default=None,
        description="AWS region name (e.g., 'us-east-1'). Uses default boto3 region if not set.",
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Optional Dagster resource key providing an AWS client. When set, "
                    "context.resources.<resource_key>.get_client() is used instead of creating "
                    "a boto3 client from the other fields. Compatible with dagster-aws S3Resource."
    )

    default_status: str = Field(
        default="running",
        description="Default status of the sensor (running or stopped)"
    )

    partition_mode: str = Field(
        default="run_config",
        description=(
            "How the sensor surfaces detected S3 objects to downstream assets:\n"
            "  'run_config' (default) — yields RunRequest with full S3 metadata "
            "in run_config (bucket, key, size, etag, last_modified, prefix, region). "
            "Pair with `file_ingestion.from_run_config`.\n"
            "  'dynamic_partition' — registers each new S3 key as a dynamic "
            "partition via context.instance.add_dynamic_partitions(), then yields "
            "RunRequest(partition_key=key). Pair with `file_ingestion` where "
            "`partition_type: dynamic` and `from_run_config.uri_template` uses "
            "`{partition_key}`. Lets you track every processed file and re-run "
            "any specific one on demand from the UI.\n"
            "  'both' — does both: registers a dynamic partition AND embeds the "
            "S3 metadata in run_config. Most info but the asset's config class "
            "must accept those fields.\n"
            "  'business_key_batch' — for many-tenant file drops (e.g. ~100 banks "
            "each dropping files every few minutes) where one dynamic partition "
            "per file would blow past Dagster's documented partition-count "
            "guidance (~100k OSS-recommended, ~250k Dagster+ soft ceiling — "
            "https://github.com/dagster-io/dagster/discussions/17809) within "
            "months. Extracts a business-key value per object via "
            "`business_key_template`, groups this tick's new objects by that key, "
            "and yields ONE RunRequest per key-with-new-objects-this-tick, "
            "targeting a MultiPartitionKey of (business_key_dimension_name, "
            "batch_dimension_name) with run_config listing exactly that tick's "
            "objects for that key under `{'ops': {op_name: {'config': {'files': "
            "[...]}}}}`. Pair with an asset on a matching "
            "`MultiPartitionsDefinition({business_key_dimension_name: "
            "StaticPartitionsDefinition(business_keys), batch_dimension_name: "
            "DailyPartitionsDefinition(..., end_offset=1)})` — the `end_offset=1` "
            "is required so the in-progress day is a valid, re-materializable "
            "partition key, not just completed days. File-level visibility comes "
            "from each tick's own materialization metadata (every tick "
            "re-materializes the same (business_key, batch) partition — Dagster "
            "caps partition KEYS, not materialization EVENTS per key), not from "
            "a partition per file."
        ),
    )
    dynamic_partitions_name: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_mode is 'dynamic_partition' or 'both'. "
            "Must match the asset's `dynamic_partition_name:` field."
        ),
    )
    dynamic_partition_keep_days: Optional[int] = Field(
        default=None,
        description=(
            "When set (partition_mode='dynamic_partition' or 'both'), partitions this sensor "
            "registered are deleted once older than this many days -- dynamic partitions "
            "otherwise accumulate forever. Tracked via a small JSON state file "
            "(dynamic_partition_state_path), independent of the sensor's own cursor. Unset "
            "(default): no pruning."
        ),
    )
    dynamic_partition_state_path: Optional[str] = Field(
        default=None,
        description=(
            "Where dynamic_partition_keep_days persists its {partition_key: first_seen} "
            "state. Defaults to './{sensor_name}_dynamic_partition_state.json'. Ignored "
            "when dynamic_partition_keep_days is unset. "
            "Accepts a local path or an fsspec URL (s3://bucket/state.json, gs://..., az://...; needs the matching fsspec "
            "filesystem package). The local default does not survive code-server restarts or redeploys (Dagster+ Serverless "
            "and Kubernetes start fresh containers), so ages reset and pruning may never fire there: use an object-store URL."
        ),
    )
    partition_key_template: str = Field(
        default="{key}",
        description=(
            "Template for the partition key registered per detected S3 object. "
            "Available fields: `{bucket}`, `{key}` (full S3 key), `{prefix}`, "
            "`{file_stem}` (filename without extension, e.g. `event-abc123`), "
            "`{file_name}` (full filename with extension, e.g. `event-abc123.json`), "
            "`{key_stem}` (key relative to prefix, with extension stripped — "
            "e.g. `2026/08/event-abc123` when prefix is `inbox/`). Default "
            "`{key}` makes the partition key equal to the full S3 object key "
            "(may contain slashes — valid but awkward for asset selectors). "
            "For a slash-free key parity with FilesystemMonitorSensorComponent, "
            "use `{file_stem}`."
        ),
    )

    business_key_template: str = Field(
        default="{key_parts[0]}",
        description=(
            "Required when partition_mode='business_key_batch'. Template "
            "extracting a business-key value (e.g. a bank code) from each "
            "detected object's key -- same template fields as "
            "`partition_key_template` (`{bucket}`, `{key}`, `{prefix}`, "
            "`{file_stem}`, `{file_name}`, `{key_stem}`), plus `{key_parts[N]}` "
            "(0-indexed path components of the key relative to `prefix`, e.g. "
            "`{key_parts[0]}` is `bank_alpha` for key `incoming/bank_alpha/"
            "file.enc` with prefix `incoming/`). Default `{key_parts[0]}` covers "
            "the common `<prefix>/<business_key>/<file>` layout."
        ),
    )
    business_key_dimension_name: str = Field(
        default="business_key",
        description=(
            "Name of the business-key dimension in the downstream asset's "
            "`MultiPartitionsDefinition` (e.g. 'bank'). Only used when "
            "partition_mode='business_key_batch'."
        ),
    )
    business_keys: Optional[List[str]] = Field(
        default=None,
        description=(
            "Required when partition_mode='business_key_batch'. The FIXED list "
            "of valid business-key values -- must match the downstream asset's "
            "`StaticPartitionsDefinition` values exactly. Unlike dynamic "
            "partitions, static partition values can't be registered at "
            "runtime, so this is declared, not discovered. An object whose "
            "extracted business key isn't in this list is SKIPPED (logged as a "
            "warning, not a sensor failure) rather than raising, so one "
            "unexpected object doesn't block every other key's batch this tick."
        ),
    )
    batch_dimension_name: str = Field(
        default="batch_day",
        description=(
            "Name of the time-window dimension in the downstream asset's "
            "`MultiPartitionsDefinition` (e.g. 'batch_day'). Only used when "
            "partition_mode='business_key_batch'."
        ),
    )
    batch_window: str = Field(
        default="daily",
        description=(
            "Time-window granularity for the batch dimension when "
            "partition_mode='business_key_batch'. Only 'daily' is supported "
            "today (pair with a `DailyPartitionsDefinition(..., end_offset=1)` "
            "on the downstream asset). Hourly batching is possible via the same "
            "mechanism but isn't exposed yet -- at real multi-tenant scale (e.g. "
            "100 keys) hourly batching reaches Dagster's partition-count "
            "guidance in months (100 x 24 x 365 = 876,000/year) where daily "
            "stays comfortably under it for years (100 x 365 = 36,500/year); "
            "daily is the recommended default, not just the only option today."
        ),
    )

    op_name: Optional[str] = Field(
        default="config",
        description=(
            "Name of the op to give what happened to, as `{'ops': {op_name: {'config': {...}}}}`. Leave it as 'config' and the run gets it as JSON in its tag sensor/event instead, which works for any job."
        ),
    )

    source_asset_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional asset key (e.g. 's3_landing_zone') to receive an "
            "AssetObservation on every tick that yields new objects. Metadata "
            "includes bucket, prefix, new_objects, last_key, last_modified — "
            "lets an observable-source asset in the graph show a live timeline "
            "of object arrivals in the Dagster UI."
        ),
    )

    emit_materialization: bool = Field(
        default=True,
        description=(
            "When True (default), emit AssetMaterialization on the target "
            "asset key. External assets show healthy/green in the Dagster UI "
            "and downstream AutomationCondition.eager() fires naturally on "
            "parent updates. When False, emit AssetObservation — free of "
            "Dagster+ credit charges, but the target asset renders as "
            "observed-external (dashed border, gray) and downstream "
            "conditions that gate on ~any_deps_missing() (including "
            "eager()) will not fire. Both event types carry the same "
            "dagster/data_version tag."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='S3 Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        sensor_name = self.sensor_name
        bucket_name = self.bucket_name
        prefix = self.prefix
        key_pattern = self.key_pattern
        job_name = self.job_name
        minimum_interval_seconds = self.minimum_interval_seconds
        region_name = self.region_name
        resource_key = self.resource_key
        default_status_str = self.default_status
        partition_mode = (self.partition_mode or "run_config").lower()
        dynamic_partitions_name = self.dynamic_partitions_name
        dynamic_partition_keep_days = self.dynamic_partition_keep_days
        dynamic_partition_state_path = self.dynamic_partition_state_path or f"./{sensor_name}_dynamic_partition_state.json"
        partition_key_template = self.partition_key_template or "{key}"
        op_name = self.op_name or "config"
        source_asset_key = self.source_asset_key
        business_key_template = self.business_key_template or "{key_parts[0]}"
        business_key_dimension_name = self.business_key_dimension_name or "business_key"
        business_keys = self.business_keys
        batch_dimension_name = self.batch_dimension_name or "batch_day"
        batch_window = (self.batch_window or "daily").lower()

        if partition_mode not in ("run_config", "dynamic_partition", "both", "business_key_batch"):
            raise ValueError(
                f"partition_mode must be 'run_config' | 'dynamic_partition' | "
                f"'both' | 'business_key_batch', got {partition_mode!r}"
            )
        if partition_mode in ("dynamic_partition", "both") and not dynamic_partitions_name:
            raise ValueError(
                f"partition_mode={partition_mode!r} requires dynamic_partitions_name "
                "to match the downstream asset's dynamic_partition_name field."
            )
        if partition_mode == "business_key_batch":
            if not business_keys:
                raise ValueError(
                    "partition_mode='business_key_batch' requires a non-empty "
                    "business_keys list matching the downstream asset's "
                    "StaticPartitionsDefinition values."
                )
            if dynamic_partitions_name:
                raise ValueError(
                    "partition_mode='business_key_batch' uses a static business-key "
                    "dimension, not dynamic partitions -- dynamic_partitions_name "
                    "doesn't apply here and must be left unset."
                )
            if batch_window != "daily":
                raise ValueError(
                    f"batch_window currently only supports 'daily', got {batch_window!r}."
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
        def s3_sensor(context: SensorEvaluationContext, **_resources):
            _event_cls = AssetMaterialization if self.emit_materialization else AssetObservation
            """Sensor that monitors an S3 bucket prefix for new objects."""
            try:
                import boto3
            except ImportError:
                return SensorResult(skip_reason="boto3 is not installed. Run: pip install boto3")

            # Cursor: a time watermark PLUS the identities already seen at that
            # exact timestamp (see _parse_cursor's docstring for why).
            last_processed_time, seen_at_watermark = _parse_cursor(context.cursor)

            # Compile key pattern
            try:
                pattern = re.compile(key_pattern)
            except re.error as e:
                context.log.error(f"Invalid regex pattern: {key_pattern}. Error: {e}")
                return SensorResult(skip_reason=f"Invalid regex pattern: {key_pattern}")

            # Connect to S3 — via resource or inline
            try:
                if resource_key:
                    s3_client = _s3_client_of(getattr(context.resources, resource_key))
                else:
                    s3_client = boto3.client("s3", region_name=region_name)
            except Exception as e:
                context.log.error(f"Failed to create S3 client: {e}")
                return SensorResult(skip_reason=f"Failed to create S3 client: {e}")

            # List and process objects
            run_requests = []
            new_partition_keys: list = []
            new_files_by_business_key: dict = {}
            skipped_unknown_keys: dict = {}
            latest_time = last_processed_time
            new_seen_at_watermark = set(seen_at_watermark)
            last_key: Optional[str] = None
            last_modified_iso: Optional[str] = None
            from dagster import AddDynamicPartitionsRequest  # local import — only needed for non-default modes

            try:
                paginator = s3_client.get_paginator("list_objects_v2")
                pages = paginator.paginate(Bucket=bucket_name, Prefix=prefix)

                for page in pages:
                    for obj in page.get("Contents", []):
                        key = obj["Key"]
                        last_modified = obj["LastModified"]
                        size = obj["Size"]
                        etag = obj.get("ETag", "").strip('"')
                        identity = f"{key}-{etag}"

                        # Skip only if strictly older than the watermark, or exactly at
                        # it but already seen -- never just because the timestamp
                        # matches (see _parse_cursor's docstring).
                        if last_modified < last_processed_time:
                            continue
                        if last_modified == last_processed_time and identity in seen_at_watermark:
                            continue

                        # Check pattern against key (relative to prefix)
                        relative_key = key[len(prefix):] if key.startswith(prefix) else key
                        if not pattern.search(relative_key):
                            continue

                        # Build the metadata block once — both modes use parts of it.
                        config_block = {
                            "bucket": bucket_name,
                            "key": key,
                            "size": size,
                            "etag": etag,
                            "last_modified": last_modified.isoformat(),
                            "prefix": prefix,
                            "region": region_name or "",
                        }

                        if partition_mode == "business_key_batch":
                            from pathlib import PurePosixPath as _PP
                            _p = _PP(key)
                            _rel = key[len(prefix):] if prefix and key.startswith(prefix) else key
                            _rel_parts = _PP(_rel).parts
                            try:
                                business_key = business_key_template.format(
                                    bucket=bucket_name, key=key, prefix=prefix,
                                    file_stem=_p.stem,
                                    file_name=_p.name,
                                    key_stem=str(_PP(_rel).with_suffix("")),
                                    key_parts=_rel_parts,
                                )
                            except (IndexError, KeyError) as e:
                                context.log.warning(
                                    f"business_key_template {business_key_template!r} could not "
                                    f"be applied to key {key!r}: {e}. Skipping this object."
                                )
                                business_key = None
                            if business_key is not None and business_key not in business_keys:
                                skipped_unknown_keys[key] = business_key
                                business_key = None
                            if business_key is not None:
                                new_files_by_business_key.setdefault(business_key, []).append(config_block)
                        elif partition_mode in ("dynamic_partition", "both"):
                            from pathlib import PurePosixPath as _PP
                            _p = _PP(key)
                            _rel = key[len(prefix):] if prefix and key.startswith(prefix) else key
                            partition_key = partition_key_template.format(
                                bucket=bucket_name, key=key, prefix=prefix,
                                file_stem=_p.stem,
                                file_name=_p.name,
                                key_stem=str(_PP(_rel).with_suffix("")),
                            )
                            new_partition_keys.append(partition_key)
                            run_requests.append(
                                _for_any_job(RunRequest(
                                    run_key=f"{bucket_name}/{key}-{etag}",
                                    partition_key=partition_key,
                                    run_config=(
                                        {"ops": {op_name: {"config": config_block}}}
                                        if partition_mode == "both" else None
                                    ),
                                ))
                            )
                        else:  # run_config (default — existing behavior)
                            run_requests.append(
                                _for_any_job(RunRequest(
                                    run_key=f"{bucket_name}/{key}-{etag}",
                                    run_config={"ops": {op_name: {"config": config_block}}},
                                ))
                            )

                        if last_modified > latest_time:
                            latest_time = last_modified
                            new_seen_at_watermark = {identity}
                        elif last_modified == latest_time:
                            new_seen_at_watermark.add(identity)
                        last_key = key
                        last_modified_iso = last_modified.isoformat()

            except Exception as e:
                context.log.error(f"Error listing S3 objects in {bucket_name}/{prefix}: {e}")
                return SensorResult(skip_reason=f"Error listing S3 objects: {e}")

            if skipped_unknown_keys:
                context.log.warning(
                    f"Skipped {len(skipped_unknown_keys)} object(s) whose business key "
                    f"wasn't in business_keys: {skipped_unknown_keys}"
                )

            if partition_mode == "business_key_batch" and new_files_by_business_key:
                # One RunRequest per business key that has new objects THIS TICK --
                # never one per file. batch_window='daily' is the only supported
                # value today (validated above), so the batch value is simply
                # today's UTC date; the downstream asset's DailyPartitionsDefinition
                # must set end_offset=1 so "today" (in progress) is a valid,
                # re-materializable partition key rather than only completed days.
                batch_value = datetime.now(timezone.utc).date().isoformat()
                tick_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
                for business_key, files in new_files_by_business_key.items():
                    partition_key = MultiPartitionKey(
                        {
                            business_key_dimension_name: business_key,
                            batch_dimension_name: batch_value,
                        }
                    )
                    run_requests.append(
                        _for_any_job(RunRequest(
                            run_key=f"{bucket_name}/{business_key}/{batch_value}-{tick_id}",
                            partition_key=partition_key,
                            run_config={"ops": {op_name: {"config": {"files": files}}}},
                        ))
                    )

            dynamic_partitions_requests = (
                [AddDynamicPartitionsRequest(
                    partitions_def_name=dynamic_partitions_name or "",
                    partition_keys=new_partition_keys,
                )]
                if new_partition_keys and dynamic_partitions_name else []
            )

            # Pruning runs every tick (not just when new objects are found) -- stale
            # partitions must age out even on a quiet tick.
            if dynamic_partition_keep_days and dynamic_partitions_name:
                stale_keys, pruned_state = _prune_stale_dynamic_partitions(
                    dynamic_partition_state_path, dynamic_partition_keep_days,
                    datetime.now(timezone.utc), new_partition_keys,
                )
                if stale_keys:
                    from dagster import DeleteDynamicPartitionsRequest
                    dynamic_partitions_requests.append(
                        DeleteDynamicPartitionsRequest(
                            partitions_def_name=dynamic_partitions_name, partition_keys=stale_keys,
                        )
                    )
                    context.log.info(f"Pruned {len(stale_keys)} dynamic partition(s) older than {dynamic_partition_keep_days}d")
                _write_prune_state(dynamic_partition_state_path, pruned_state)

            if run_requests:
                context.log.info(
                    f"Found {len(run_requests)} new S3 object(s) in {bucket_name}/{prefix} "
                    f"(partition_mode={partition_mode})"
                )
                asset_events = (
                    [_event_cls(
                        asset_key=AssetKey.from_user_string(source_asset_key),
                        metadata={
                            "bucket": bucket_name,
                            "prefix": prefix,
                            "new_objects": len(run_requests),
                            "last_key": last_key or "",
                            "last_modified": last_modified_iso or "",
                        },
                    )]
                    if source_asset_key else []
                )
                return SensorResult(
                    run_requests=run_requests,
                    dynamic_partitions_requests=dynamic_partitions_requests,
                    cursor=_serialize_cursor(latest_time, new_seen_at_watermark),
                    asset_events=asset_events,
                )

            if dynamic_partitions_requests:
                return SensorResult(dynamic_partitions_requests=dynamic_partitions_requests)

            return SensorResult(skip_reason="No new S3 objects found")

        return Definitions(sensors=[s3_sensor])

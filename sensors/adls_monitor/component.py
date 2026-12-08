"""ADLS Monitor Sensor Component.

Monitors an Azure Data Lake Storage Gen2 container for new files and triggers
jobs when files are detected. Passes file information via run_config to downstream assets.

The cursor is a time watermark PLUS the set of file paths already seen AT that exact
watermark timestamp (see `_parse_cursor`'s docstring) -- a bare "<= watermark" comparison
would silently drop any file sharing the watermark's EXACT last_modified but discovered
on a LATER tick than the file that originally set it (e.g. two files uploaded in the same
poll window, found one tick apart). This does NOT solve every case a forward-only time
cursor can miss: a file whose last_modified somehow predates the current watermark is
still unseeable in principle.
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


def _parse_cursor(cursor_raw):
    """Parse the sensor cursor into (watermark: datetime, seen_at_watermark: set[str]).

    A bare time watermark (`if last_modified <= watermark: skip`) silently drops any
    file that shares the watermark's EXACT timestamp but wasn't the one that set it --
    e.g. two files uploaded in the same poll window, discovered across two separate
    ticks. Tracking which file paths were already seen AT the watermark timestamp closes
    that gap: a file at the watermark is only skipped if its own path is already in the
    seen-set, never just because its timestamp matches.

    This does NOT fix every case a forward-only time cursor can miss -- a file moved/
    renamed into the container that somehow carries an OLDER last_modified than the
    current watermark is still unseeable in principle, since there is no way to know
    "this old-looking timestamp is actually new" from the timestamp alone.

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


class ADLSMonitorSensorComponent(Component, Model, Resolvable):
    """Component for monitoring Azure Data Lake Storage Gen2 for new files.

    This sensor monitors an ADLS Gen2 container directory for new files and triggers
    jobs when files are detected. File information is passed to downstream assets
    via run_config.

    Authentication uses DefaultAzureCredential by default, which supports managed
    identity, environment variables (AZURE_CLIENT_ID, AZURE_TENANT_ID,
    AZURE_CLIENT_SECRET), and az CLI login. Alternatively, provide a connection
    string via the AZURE_STORAGE_CONNECTION_STRING environment variable.

    Example:
        ```yaml
        type: dagster_community_components.ADLSMonitorSensorComponent
        attributes:
          sensor_name: adls_data_sensor
          storage_account_name: mydatalake
          container_name: raw
          directory_path: incoming/
          file_pattern: ".*\\.parquet$"
          job_name: process_adls_files_job
          minimum_interval_seconds: 60
        ```
    """

    sensor_name: str = Field(
        description="Unique name for this sensor"
    )

    storage_account_name: str = Field(
        description="Azure Storage account name (e.g., 'mydatalake')"
    )

    container_name: str = Field(
        description="Name of the ADLS Gen2 container (filesystem) to monitor"
    )

    directory_path: str = Field(
        default="",
        description="Directory path within the container to monitor (e.g., 'incoming/' or 'data/2024/')"
    )

    file_pattern: str = Field(
        default=".*",
        description="Regex pattern to match file names (e.g., '.*\\.parquet$' for Parquet files)"
    )

    job_name: str = Field(
        description="Name of the job to trigger when files are detected"
    )

    target_op_name: Optional[str] = Field(
        default=None,
        description=(
            "When the target job materializes a single config-aware op/asset, set this to "
            "the op's name (e.g. the asset name from adls_to_database_asset). The sensor "
            "will emit run_config nested under `ops.<target_op_name>.config.{container_name, "
            "blob_name, blob_size}` so the asset's Config picks up the values directly. "
            "When None, the legacy generic shape (`ops.config.<keys>`) is emitted."
        ),
    )

    minimum_interval_seconds: int = Field(
        default=30,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    recursive: bool = Field(
        default=False,
        description="Whether to recursively list files in subdirectories"
    )

    connection_string_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing the storage connection string. "
                    "If not provided, DefaultAzureCredential is used.",
                    json_schema_extra={"ui:widget": "env_var"},
    )

    resource_key: Optional[str] = Field(
        default=None,
        description="Optional Dagster resource key providing a pre-configured client. "
                    "When set, context.resources.<resource_key> is used instead of creating "
                    "a connection from the other fields. See README for the expected interface."
    )

    default_status: str = Field(
        default="running",
        description="Default status of the sensor (running or stopped)"
    )

    partition_mode: str = Field(
        default="run_config",
        description=(
            "How the sensor surfaces detected ADLS files: 'run_config' "
            "(default, embeds metadata in run_config), 'dynamic_partition' "
            "(registers each new file path as a dynamic partition + yields "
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
        default="{file_path}",
        description=(
            "Template for the partition key per detected file. Fields: "
            "{storage_account}, {container}, {file_path}, {file_name}. "
            "Default `{file_path}` makes the partition key equal to the "
            "ADLS file path inside the container."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='ADLS Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        sensor_name = self.sensor_name
        storage_account_name = self.storage_account_name
        container_name = self.container_name
        directory_path = self.directory_path
        file_pattern = self.file_pattern
        job_name = self.job_name
        minimum_interval_seconds = self.minimum_interval_seconds
        recursive = self.recursive
        connection_string_env_var = self.connection_string_env_var
        default_status_str = self.default_status
        resource_key = self.resource_key
        target_op_name = self.target_op_name
        partition_mode = (self.partition_mode or "run_config").lower()
        dynamic_partitions_name = self.dynamic_partitions_name
        partition_key_template = self.partition_key_template or "{file_path}"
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
        def adls_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that monitors an ADLS Gen2 container for new files."""
            import os

            try:
                from azure.storage.filedatalake import DataLakeServiceClient
            except ImportError:
                return SensorResult(
                    skip_reason="azure-storage-file-datalake is not installed. "
                                "Run: pip install azure-storage-file-datalake azure-identity"
                )

            # Cursor: a time watermark PLUS the file paths already seen at that
            # exact timestamp (see _parse_cursor's docstring for why).
            last_processed_time, seen_at_watermark = _parse_cursor(context.cursor)

            # Compile file pattern
            try:
                pattern = re.compile(file_pattern)
            except re.error as e:
                context.log.error(f"Invalid regex pattern: {file_pattern}. Error: {e}")
                return SensorResult(skip_reason=f"Invalid regex pattern: {file_pattern}")

            # Build ADLS client
            try:
                if connection_string_env_var:
                    conn_str = os.environ.get(connection_string_env_var)
                    if not conn_str:
                        return SensorResult(
                            skip_reason=f"Environment variable '{connection_string_env_var}' is not set"
                        )
                    service_client = DataLakeServiceClient.from_connection_string(conn_str)
                else:
                    from azure.identity import DefaultAzureCredential
                    account_url = f"https://{storage_account_name}.dfs.core.windows.net"
                    service_client = DataLakeServiceClient(
                        account_url=account_url,
                        credential=DefaultAzureCredential(),
                    )
            except Exception as e:
                context.log.error(f"Failed to create ADLS client: {e}")
                return SensorResult(skip_reason=f"Failed to create ADLS client: {e}")

            # List files
            run_requests = []
            new_partition_keys: list = []
            latest_time = last_processed_time
            new_seen_at_watermark = set(seen_at_watermark)
            from dagster import AddDynamicPartitionsRequest  # local import

            try:
                fs_client = service_client.get_file_system_client(container_name)
                paths = fs_client.get_paths(
                    path=directory_path or "/",
                    recursive=recursive,
                )

                for path_item in paths:
                    # Skip directories
                    if path_item.is_directory:
                        continue

                    file_path = path_item.name
                    file_name = file_path.split("/")[-1]
                    last_modified = path_item.last_modified
                    size = path_item.content_length or 0

                    if last_modified is None:
                        continue

                    # Normalize timezone
                    if last_modified.tzinfo is None:
                        last_modified = last_modified.replace(tzinfo=timezone.utc)

                    # Skip only if strictly older than the watermark, or exactly at
                    # it but already seen -- never just because the timestamp
                    # matches (see _parse_cursor's docstring).
                    if last_modified < last_processed_time:
                        continue
                    if last_modified == last_processed_time and file_path in seen_at_watermark:
                        continue

                    # Check pattern against file name
                    if not pattern.search(file_name):
                        continue

                    if target_op_name:
                        # Emit asset-targeted run_config matching the asset's
                        # Config field names (e.g. `adls_to_database_asset.ADLSFileConfig`).
                        op_config = {
                            "container_name": container_name,
                            "blob_name": file_path,
                            "blob_size": size,
                        }
                        rc = {"ops": {target_op_name: {"config": op_config}}}
                    else:
                        # Legacy generic shape — works for op-jobs whose op is named "config".
                        rc = {
                            "ops": {
                                "config": {
                                    "storage_account": storage_account_name,
                                    "container": container_name,
                                    "file_path": file_path,
                                    "file_name": file_name,
                                    "size": size,
                                    "last_modified": last_modified.isoformat(),
                                    "directory_path": directory_path,
                                }
                            }
                        }
                    if partition_mode in ("dynamic_partition", "both"):
                        from pathlib import PurePosixPath as _PP
                        _p = _PP(file_path)
                        partition_key = partition_key_template.format(
                            storage_account=storage_account_name,
                            container=container_name,
                            file_path=file_path,
                            file_name=file_name,
                            file_stem=_p.stem,
                            path_stem=str(_p.with_suffix("")),
                        )
                        new_partition_keys.append(partition_key)
                        run_requests.append(
                            RunRequest(
                                run_key=f"{storage_account_name}/{container_name}/{file_path}-{last_modified.isoformat()}",
                                partition_key=partition_key,
                                run_config=rc if partition_mode == "both" else None,
                            )
                        )
                    else:
                        run_requests.append(
                            RunRequest(
                                run_key=f"{storage_account_name}/{container_name}/{file_path}-{last_modified.isoformat()}",
                                run_config=rc,
                            )
                        )

                    if last_modified > latest_time:
                        latest_time = last_modified
                        new_seen_at_watermark = {file_path}
                    elif last_modified == latest_time:
                        new_seen_at_watermark.add(file_path)

            except Exception as e:
                context.log.error(
                    f"Error listing files in {storage_account_name}/{container_name}/{directory_path}: {e}"
                )
                return SensorResult(skip_reason=f"Error listing ADLS files: {e}")

            if run_requests:
                context.log.info(
                    f"Found {len(run_requests)} new file(s) in "
                    f"{storage_account_name}/{container_name}/{directory_path} "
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

            return SensorResult(skip_reason="No new ADLS files found")

        return Definitions(sensors=[adls_sensor])

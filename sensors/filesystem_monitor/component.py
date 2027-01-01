"""Filesystem Monitor Sensor Component.

Monitors a folder, on this machine or in cloud storage, for new files and triggers jobs when files are detected.
Can hand the detected file to the launched job (run_config_template), or record it as an asset (emit: materialization).
"""

import hashlib
import json
import os
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Optional
import re

from dagster import (
    AddDynamicPartitionsRequest,
    AssetKey,
    AssetMaterialization,
    AssetSelection,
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


# BEGIN bucket login (inlined per component; keep copies identical, see tests/test_bucket_connections.py)
import contextvars  # noqa: E402

_BUCKET_LOGIN = contextvars.ContextVar("bucket_login", default=None)


def _bucket_login(connection) -> dict:
    """How to open the buckets of a connection: {"protocols": the URLs it is for, "options": what fsspec's driver takes}."""
    import json
    import os

    def get(name):
        """A setting of the connection, or the variable its `<name>_env_var` names."""
        value = getattr(connection, name, None)
        variable = None if value else getattr(connection, f"{name}_env_var", None)
        if variable:
            value = os.environ.get(variable)
            if not value:
                raise ValueError(f"The bucket connection reads {name} from {variable!r}, which is not set.")
        return value or None

    def filled(**options):
        return {k: v for k, v in options.items() if v not in (None, "", {})}

    has = lambda *names: any(hasattr(connection, n) for n in names)  # noqa: E731
    if has("storage_options"):  # a connection of one's own
        own = connection.storage_options
        return {"protocols": None, "options": dict((own() if callable(own) else own) or {})}
    # The address of a store goes into client_kwargs: s3fs before 2023.9 takes it nowhere else.
    if has("access_key") and has("endpoint"):  # MinIO
        address = connection.endpoint if "://" in connection.endpoint else f"{'https' if connection.secure else 'http'}://{connection.endpoint}"
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("access_key"), secret=get("secret_key"), client_kwargs={"endpoint_url": address}, config_kwargs={"s3": {"addressing_style": "path"}})}
    if has("aws_access_key_id", "aws_access_key_id_env_var"):
        style = getattr(connection, "addressing_style", None)
        client = filled(endpoint_url=get("endpoint_url"), region_name=get("region_name"), verify=getattr(connection, "verify", None))
        return {"protocols": ("s3", "s3a"), "options": filled(
            key=get("aws_access_key_id"), secret=get("aws_secret_access_key"), token=get("aws_session_token"), profile=get("profile_name"),
            client_kwargs=client, anon=getattr(connection, "use_unsigned_session", None) or None,
            use_ssl=False if getattr(connection, "use_ssl", True) is False else None,
            config_kwargs={"s3": {"addressing_style": style}} if style and style != "auto" else None)}
    if has("storage_account_name", "storage_account"):  # Azure: the first way that is filled in, as the connection itself does
        account = get("storage_account_name") or getattr(connection, "storage_account", None)
        if get("connection_string"):
            options = {"connection_string": get("connection_string")}
        elif get("account_key"):
            options = {"account_name": account, "account_key": get("account_key")}
        elif get("sas_token"):
            options = {"account_name": account, "sas_token": get("sas_token")}
        elif get("tenant_id") and get("client_id") and get("client_secret"):
            options = {"account_name": account, "tenant_id": get("tenant_id"), "client_id": get("client_id"), "client_secret": get("client_secret")}
        else:
            options = {"account_name": account, "anon": False}  # this machine's own sign-in
        return {"protocols": ("abfs", "abfss", "az", "adl"), "options": options}
    if has("gcp_credentials", "credentials_env_var", "project"):  # a key's JSON, or the path of its file
        key = getattr(connection, "gcp_credentials", None) or get("credentials")
        return {"protocols": ("gs", "gcs"), "options": filled(
            project=get("project"), token=json.loads(key) if key and key.lstrip().startswith("{") else key)}
    raise TypeError(f"bucket_resource_key: {type(connection).__name__} is not a connection to a bucket. Choose one for S3, MinIO, Google Cloud "
                    "Storage or Azure, or give yours a storage_options() that returns what fsspec's driver takes.")


def _sign_in_to_buckets(context, resource_key) -> None:
    """Whatever opens a bucket starts with this, so it never keeps the sign-in of another component."""
    login = None
    if resource_key:
        # An op gets the client of some connections (dagster-aws, dagster-gcp) in their place: the connection itself is kept beside it.
        kept = getattr(context.resources, "original_resource_dict", None) or {}
        login = _bucket_login(kept.get(resource_key) or getattr(context.resources, resource_key))
    _BUCKET_LOGIN.set(login)


def _bucket_options(url: str) -> dict:
    login = _BUCKET_LOGIN.get()
    return login["options"] if login and (login["protocols"] is None or url.split("://", 1)[0] in login["protocols"]) else {}


def _open_bucket(url: str):
    """fsspec's (filesystem, path) of a bucket URL. Drivers remember listings, and other machines write here too."""
    import fsspec

    fs, path = fsspec.core.url_to_fs(url, **_bucket_options(url))
    fs.invalidate_cache()
    return fs, path
# END bucket login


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


# BEGIN file-size-stability check (local to this component -- see min_age_seconds/min_size_bytes/require_stable_size)
def _check_file_size_stability(state_path, current_sizes: dict) -> tuple:
    """Tracks {file_path: last_seen_size_bytes} in a local JSON state file (independent of the
    sensor's own mtime cursor) across ticks. Returns (stable_paths, updated_state): a path is
    "stable" when its size in `current_sizes` exactly matches what was recorded on a PRIOR tick --
    i.e. the file hasn't grown or shrunk since the last time this sensor looked, so it isn't still
    being written to or transferred in. A path seen for the first time is never stable (nothing to
    compare against yet), so every file gets at least one full tick of delay before it can fire.
    `updated_state` keeps only paths present in `current_sizes` this tick, so entries for files
    that were processed, deleted, or renamed don't accumulate forever."""
    state = {}
    if os.path.exists(state_path):
        try:
            with open(state_path, encoding="utf-8") as f:
                state = json.load(f)
        except Exception:  # noqa: BLE001
            state = {}
    stable = {path for path, size in current_sizes.items() if state.get(path) == size}
    return stable, dict(current_sizes)


def _write_json_state(state_path, state):
    try:
        with open(state_path, "w", encoding="utf-8") as f:
            json.dump(state, f)
    except Exception:  # noqa: BLE001
        pass
# END file-size-stability check


def _file_run_config(template, file_path: str, directory_path: str, size, mtime):
    """run_config_template with the detected file filled in; None when unset. Only the known names are
    replaced, in one pass, so other braces and a file name that contains braces stay as they are."""
    if not template:
        return None
    file_name = os.path.basename(file_path)
    values = {
        "file_path": file_path, "file_name": file_name, "file_stem": os.path.splitext(file_name)[0],
        "directory_path": directory_path, "file_size": size, "modified_time": int(mtime),
    }
    pattern = re.compile(r"\{(" + "|".join(values) + r")\}")

    def fill(node):
        if isinstance(node, dict):
            return {k: fill(v) for k, v in node.items()}
        if isinstance(node, list):
            return [fill(v) for v in node]
        if isinstance(node, str):
            if node in ("{file_size}", "{modified_time}"):
                return values[node[1:-1]]
            return pattern.sub(lambda m: str(values[m.group(1)]), node)
        return node

    return fill(template)


def _files_in_bucket(url: str, recursive: bool) -> dict:
    """{address: (its path in the folder, when it was changed, its size)} of a folder in cloud storage. An object is only there
    once all of it has arrived. A folder that nothing was put in yet doesn't exist, which is the same as an empty one."""
    fs, root = _open_bucket(url.rstrip("/"))
    root = root.rstrip("/")
    try:
        found = fs.find(root, detail=True).values() if recursive else fs.ls(root, detail=True)
    except FileNotFoundError:
        return {}
    files = {}
    for info in found:
        path = info["name"].rstrip("/")
        if info.get("type") == "directory" or info["name"].endswith("/") or not path.lstrip("/").startswith(root.lstrip("/") + "/"):
            continue
        changed = next((info[k] for k in ("LastModified", "last_modified", "mtime", "updated", "created") if info.get(k)), 0)
        if isinstance(changed, str):
            changed = datetime.fromisoformat(changed.replace("Z", "+00:00"))
        within = path.lstrip("/")[len(root.lstrip("/")) + 1:]
        files[f"{url.rstrip('/')}/{within}"] = (within, changed.timestamp() if hasattr(changed, "timestamp") else float(changed), info.get("size") or 0)
    return files


# BEGIN move-after-processing (local to this component -- see move_after_processing/archive_directory)
def _archive_file(file_path: str, archive_directory: str, mtime: float) -> str:
    """Moves file_path into archive_directory and returns the final archived path.

    Collision handling: if a file with the same name is already sitting in
    archive_directory (e.g. the same filename landed on two different days), it is NOT
    silently overwritten (would destroy the earlier file) and does NOT raise (a same-name
    re-arrival is a completely normal occurrence for a watched drop directory, not an error
    condition). Instead the moved file is suffixed with its own mtime
    (YYYYMMDDTHHMMSS, UTC) -- `invoice.csv` -> `invoice_20251207T140512.csv`. In the
    vanishingly unlikely case that suffix *also* collides (two same-named files with
    identical to-the-second mtimes), an incrementing counter is appended until the
    destination is free.

    shutil.move (not os.rename) because os.rename raises OSError across filesystems/devices,
    and archive_directory living on a different mount or network share than directory_path
    is an entirely plausible deployment (e.g. watched dir on local disk, archive on a mounted
    NAS/S3-backed volume). shutil.move detects that case itself and falls back to a
    copy-then-delete, so the move always succeeds for any directory layout this sensor can be
    pointed at, at the cost of not being atomic on a same-filesystem move the way os.rename
    is -- an acceptable tradeoff since the caller (see build_defs) only ever treats this as
    "processed" after it returns successfully.
    """
    file_name = os.path.basename(file_path)
    dest = os.path.join(archive_directory, file_name)
    if os.path.exists(dest):
        stem, ext = os.path.splitext(file_name)
        suffix = datetime.fromtimestamp(mtime, tz=timezone.utc).strftime("%Y%m%dT%H%M%S")
        dest = os.path.join(archive_directory, f"{stem}_{suffix}{ext}")
        counter = 1
        while os.path.exists(dest):
            dest = os.path.join(archive_directory, f"{stem}_{suffix}_{counter}{ext}")
            counter += 1
    shutil.move(file_path, dest)
    return dest
# END move-after-processing


class FilesystemMonitorSensorComponent(Component, Model, Resolvable):
    """Component for monitoring a folder for new files, on this machine or in cloud storage.

    This sensor monitors a directory, or a folder in a bucket (s3://, gs://, az://), for new files matching a pattern and triggers
    jobs when files are detected. Set run_config_template to pass the file to the job.

    Example:
        ```yaml
        type: dagster_community_components.FilesystemMonitorSensorComponent
        attributes:
          sensor_name: data_files_sensor
          directory_path: /data/incoming
          file_pattern: ".*\\.csv$"
          job_name: process_files_job
          minimum_interval_seconds: 30
        ```
    """

    sensor_name: str = Field(
        description="Unique name for this sensor"
    )

    directory_path: str = Field(
        description=(
            "The folder to monitor for new files: a path on this machine, or a folder in cloud storage, such as "
            "s3://my-bucket/incoming, gs://my-bucket/incoming or az://container/incoming"
        ),
    )

    bucket_resource_key: Optional[str] = Field(default=None, description="Name (resource_key) of the bucket connection to use, set up once in this project: S3 (and what speaks S3), MinIO, Google Cloud Storage or Azure. directory_path is in a bucket of that kind. Default: the machine's own sign-in.")

    file_pattern: str = Field(
        default=".*",
        description="Regex pattern to match files (e.g., '.*\\.csv$' for CSV files)"
    )

    job_name: Optional[str] = Field(
        default=None,
        description="Required when emit='run_request'. Name of the job to trigger when files are detected."
    )

    emit: str = Field(
        default="run_request",
        description=(
            "'run_request' (default) launches job_name via RunRequest for each detected file -- "
            "this sensor causes execution. 'materialization' instead emits an AssetMaterialization "
            "for asset_key -- for files another scheduler or process already wrote (e.g. a nightly "
            "export landed by a different system); this sensor only RECORDS that the file arrived, "
            "it never triggers a run. Requires asset_key when set."
        ),
    )
    asset_key: Optional[str] = Field(
        default=None,
        description="Required when emit='materialization'. Dagster asset key to materialize once a matching file is detected.",
    )

    minimum_interval_seconds: int = Field(
        default=30,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    recursive: bool = Field(
        default=False,
        description="Whether to recursively search subdirectories"
    )

    default_status: str = Field(
        default="running",
        description="Default status of the sensor (running or stopped)"
    )

    partition_mode: str = Field(
        default="run_config",
        description=(
            "How the sensor surfaces detected files: 'run_config' (default — "
            "one unpartitioned run per file; set run_config_template to hand it the file), 'static_partition' (yield "
            "RunRequest(partition_key=<from partition_key_template>) — use when "
            "the target asset has a static/dynamic partitions_def), or "
            "'dynamic_partition' (also registers each key on the given "
            "DynamicPartitionsDefinition first)."
        ),
    )
    run_config_template: Optional[Dict[str, Any]] = Field(
        default=None,
        description=(
            "Run config for each launched run, with the detected file filled in: {file_path} (where the file is after "
            "archiving, when move_after_processing is set), {file_name}, {file_stem}, {directory_path}, {file_size}, "
            "{modified_time}. E.g. {ops: {load_file: {config: {IN_FILE: '{file_path}'}}}}. A value that is only one of "
            "{file_size} / {modified_time} is passed as a number. Not with batch_into_one_run or emit='materialization'."
        ),
    )
    partition_key_template: str = Field(
        default="{file_stem}",
        description=(
            "Template for the partition key per detected file. Fields: "
            "{file_path}, {file_name}, {file_stem} (filename without extension). "
            "Default `{file_stem}` — e.g. `/tmp/approvals/t3.json` → `t3`."
        ),
    )
    partition_dimensions: Optional[list] = Field(
        default=None,
        description=(
            "Named regex groups in file_pattern to combine into a MultiPartitionKey, for a "
            "multi-dimension partitions_def -- e.g. partition_dimensions: [site, date] with "
            "file_pattern: '(?P<site>dc_\\d+)/(?P<date>\\d{4}-\\d{2}-\\d{2})/.*\\.csv'. When set, "
            "file_pattern is matched against the file's path RELATIVE TO directory_path (so it can "
            "span subdirectory segments like site/date), not just the basename, and "
            "partition_key_template is ignored -- the MultiPartitionKey is built directly from the "
            "named groups' matched values. Used with partition_mode in ('static_partition', "
            "'dynamic_partition') or emit='materialization'."
        ),
    )
    dynamic_partitions_name: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_mode='dynamic_partition'. Must match the "
            "downstream asset's `dynamic_partition_name:` field."
        ),
    )
    dynamic_partition_keep_days: Optional[int] = Field(
        default=None,
        description=(
            "When set (partition_mode='dynamic_partition'), partitions this sensor "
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

    min_age_seconds: Optional[int] = Field(
        default=None,
        description=(
            "Skip a file whose mtime is younger than this many seconds -- it may still be "
            "being written or transferred in. Checked against the file's mtime at the time of "
            "this tick, not when it first appeared. Unset (default): no age check."
        ),
    )
    min_size_bytes: Optional[int] = Field(
        default=None,
        description="Skip a file smaller than this many bytes -- catches a file that exists but hasn't finished being written/copied yet. Unset (default): no size check.",
    )
    require_stable_size: bool = Field(
        default=False,
        description=(
            "Skip a file whose size has changed since the last tick this sensor ran (tracked "
            "via file_stability_state_path, independent of the mtime cursor) -- catches an "
            "in-progress write/transfer even when mtime keeps advancing (e.g. a slow copy that "
            "touches the file continuously) and min_age_seconds alone wouldn't. A file seen for "
            "the first time is always skipped and re-checked next tick, so every file gets at "
            "least one full tick of delay before it can ever fire."
        ),
    )
    file_stability_state_path: Optional[str] = Field(
        default=None,
        description=(
            "Where require_stable_size persists its {file_path: last_seen_size} state. Defaults "
            "to './{sensor_name}_file_stability_state.json'. Ignored when require_stable_size is "
            "false."
        ),
    )

    move_after_processing: bool = Field(
        default=False,
        description=(
            "After a matching file is successfully identified as new and its RunRequest/"
            "AssetMaterialization has been built for this tick, move it out of "
            "directory_path into archive_directory -- so it physically can't be rescanned "
            "or reprocessed. Requires archive_directory. Default false preserves existing "
            "behavior for every current user: files are left in place, and the mtime cursor "
            "alone is what keeps them from firing twice."
        ),
    )
    archive_directory: Optional[str] = Field(
        default=None,
        description=(
            "Required when move_after_processing is true. Directory a matching file is moved "
            "into once it has triggered -- created automatically if it doesn't exist. The move "
            "happens BEFORE the RunRequest/AssetMaterialization is emitted and the cursor is "
            "advanced past that file: if the move fails, nothing fires for that file and it is "
            "left untouched in directory_path for a clean retry on the next tick, instead of "
            "firing a run for a file that was never actually archived. A filename collision in "
            "archive_directory (the same filename arriving again, e.g. on a later day) is "
            "resolved by suffixing the moved file with its own mtime, never by overwriting the "
            "earlier file or erroring."
        ),
    )

    batch_into_one_run: bool = Field(
        default=False,
        description=(
            "Launch ONE run per check that found new files, instead of one per file -- for a job that processes the whole "
            "folder each time (e.g. an extractor listing a directory), where a run per file would repeat the same work. "
            "While a run of the job is still going the sensor waits (without moving its cursor), so files that arrive "
            "meanwhile are picked up by the next run rather than processed twice. Only with partition_mode='run_config'."
        ),
    )

    track_each_file: bool = Field(
        default=False,
        description=(
            "Remember each file instead of the newest modification time. Use it for a folder people drop files into: a "
            "copied file keeps its old modification time, and would be missed otherwise. A file is new when it wasn't "
            "there at the last check, or was changed since."
        ),
    )

    @classmethod
    def get_form_config(cls):
        """UI-editable via the Dagster / Dagster+ Components tab
        (dagster>=1.13.8 + `flagComponentInstanceUI`)."""
        from dagster.components.resolved.form_config import ComponentFormConfig

        return ComponentFormConfig(label="Filesystem Monitor Sensor", editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        sensor_name = self.sensor_name
        directory_path = self.directory_path
        file_pattern = self.file_pattern
        job_name = self.job_name
        minimum_interval_seconds = self.minimum_interval_seconds
        recursive = self.recursive
        default_status_str = self.default_status
        partition_mode = self.partition_mode
        partition_key_template = self.partition_key_template
        partition_dimensions = self.partition_dimensions
        emit = self.emit
        asset_key_str = self.asset_key
        dynamic_partitions_name = self.dynamic_partitions_name
        dynamic_partition_keep_days = self.dynamic_partition_keep_days
        dynamic_partition_state_path = self.dynamic_partition_state_path or f"./{sensor_name}_dynamic_partition_state.json"
        batch_into_one_run = self.batch_into_one_run
        track_each_file = self.track_each_file
        min_age_seconds = self.min_age_seconds
        min_size_bytes = self.min_size_bytes
        require_stable_size = self.require_stable_size
        file_stability_state_path = self.file_stability_state_path or f"./{sensor_name}_file_stability_state.json"
        move_after_processing = self.move_after_processing
        archive_directory = self.archive_directory
        run_config_template = self.run_config_template

        in_bucket = "://" in directory_path
        if in_bucket and move_after_processing:
            raise ValueError(
                "filesystem_monitor: move_after_processing moves files on this machine. For a folder in cloud storage, end the "
                "job with an object_store_copy_asset that has after_transfer: delete."
            )
        if move_after_processing and not archive_directory:
            raise ValueError(
                "filesystem_monitor: move_after_processing=True requires archive_directory to be set."
            )

        if batch_into_one_run and partition_mode != "run_config":
            raise ValueError(
                "filesystem_monitor: batch_into_one_run launches a single unpartitioned run per check, so it needs "
                f"partition_mode='run_config' (got {partition_mode!r})."
            )

        if partition_mode == "dynamic_partition" and not dynamic_partitions_name:
            raise ValueError(
                "filesystem_monitor: partition_mode='dynamic_partition' requires "
                "dynamic_partitions_name (must match downstream asset's "
                "dynamic_partition_name)."
            )

        if run_config_template and (batch_into_one_run or emit == "materialization"):
            raise ValueError(
                "filesystem_monitor: run_config_template describes one file's run, so it can't be combined with "
                "batch_into_one_run or emit='materialization'."
            )

        if emit == "run_request" and not job_name:
            raise ValueError("filesystem_monitor: job_name is required when emit='run_request' (the default).")
        if emit == "materialization" and not asset_key_str:
            raise ValueError("filesystem_monitor: asset_key is required when emit='materialization'.")
        if emit not in ("run_request", "materialization"):
            raise ValueError(f"filesystem_monitor: emit must be 'run_request' or 'materialization', got {emit!r}.")

        asset_key = AssetKey.from_user_string(asset_key_str) if asset_key_str else None

        # Convert default_status string to enum
        default_status = (
            DefaultSensorStatus.RUNNING
            if default_status_str == "running"
            else DefaultSensorStatus.STOPPED
        )

        _sensor_kwargs = dict(
            name=sensor_name,
            minimum_interval_seconds=minimum_interval_seconds,
            default_status=default_status,
        )
        if self.bucket_resource_key:
            _sensor_kwargs["required_resource_keys"] = {self.bucket_resource_key}
        if emit == "run_request":
            _sensor_kwargs["job_name"] = job_name
        else:
            _sensor_kwargs["asset_selection"] = AssetSelection.assets(asset_key)

        @sensor(**_sensor_kwargs)
        def filesystem_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that monitors a directory for new files."""

            # Ensure directory exists
            listed: dict = {}
            if in_bucket:
                _sign_in_to_buckets(context, self.bucket_resource_key)
                listed = _files_in_bucket(directory_path, recursive)
            elif not os.path.exists(directory_path):
                context.log.warning(f"Directory does not exist: {directory_path}")
                return SensorResult(skip_reason=f"Directory does not exist: {directory_path}")

            if not in_bucket and not os.path.isdir(directory_path):
                context.log.warning(f"Path is not a directory: {directory_path}")
                return SensorResult(skip_reason=f"Path is not a directory: {directory_path}")

            if move_after_processing:
                try:
                    os.makedirs(archive_directory, exist_ok=True)
                except Exception as e:
                    context.log.warning(f"Could not create archive_directory {archive_directory}: {e}")
                    return SensorResult(skip_reason=f"Could not create archive_directory {archive_directory}: {e}")

            if batch_into_one_run:
                from dagster import DagsterRunStatus, RunsFilter

                in_progress = [
                    DagsterRunStatus.QUEUED,
                    DagsterRunStatus.NOT_STARTED,
                    DagsterRunStatus.MANAGED,
                    DagsterRunStatus.STARTING,
                    DagsterRunStatus.STARTED,
                ]
                if context.instance.get_runs(filters=RunsFilter(job_name=job_name, statuses=in_progress), limit=1):
                    return SensorResult(
                        skip_reason=f"A run of {job_name} is still in progress; new files are picked up when it finishes"
                    )

            # Get cursor (last processed file timestamp)
            cursor = context.cursor or "0"
            # {path: mtime} of the files done, with track_each_file; a number otherwise. Either can be switched to later.
            seen = json.loads(cursor) if cursor.startswith("{") else None
            last_processed_time = max(seen.values(), default=0.0) if seen is not None else float(cursor)
            done_files: dict = {}

            # Compile regex pattern
            try:
                pattern = re.compile(file_pattern)
            except re.error as e:
                context.log.error(f"Invalid regex pattern: {file_pattern}. Error: {e}")
                return SensorResult(skip_reason=f"Invalid regex pattern: {file_pattern}")

            # Find new files
            run_requests = []
            asset_events = []
            latest_mtime = last_processed_time

            # Get all files
            if in_bucket:
                files = list(listed)
            elif recursive:
                files = []
                for root, _, filenames in os.walk(directory_path):
                    for filename in filenames:
                        files.append(os.path.join(root, filename))
            else:
                files = [
                    os.path.join(directory_path, f)
                    for f in os.listdir(directory_path)
                    if os.path.isfile(os.path.join(directory_path, f))
                ]

            # Process each file
            new_partition_keys: list = []
            # Pass 1: stat every candidate file (pattern match + mtime-cursor + age/size checks).
            # Arrival-stability (require_stable_size) needs every candidate's size collected
            # BEFORE deciding which are stable -- one state-file read/write per tick, not one
            # per file -- so it's applied as a second pass below, not inline here.
            now_ts = datetime.now(timezone.utc).timestamp()
            candidates: list = []  # (file_path, mtime, size, file_name, file_stem, match)
            for file_path in files:
                try:
                    # partition_dimensions' named groups (e.g. site/date) can span
                    # subdirectory segments, so the pattern must match the path relative to
                    # directory_path, not just the basename -- the only way those groups
                    # could exist in the match at all.
                    if partition_dimensions:
                        match_target = listed[file_path][0] if in_bucket else os.path.relpath(file_path, directory_path).replace(os.sep, "/")
                    else:
                        match_target = os.path.basename(file_path)
                    match = pattern.search(match_target)
                    if not match:
                        continue

                    # Get file stats
                    if in_bucket:
                        _, mtime, size = listed[file_path]
                    else:
                        stat = os.stat(file_path)
                        mtime, size = stat.st_mtime, stat.st_size

                    # Skip if already processed
                    if track_each_file and seen is not None:
                        if seen.get(file_path) == mtime:
                            done_files[file_path] = mtime
                            continue
                    elif mtime <= last_processed_time:
                        done_files[file_path] = mtime
                        continue

                    # Skip a file that might still be being written/transferred in.
                    if min_age_seconds and (now_ts - mtime) < min_age_seconds:
                        continue
                    if min_size_bytes and size < min_size_bytes:
                        continue

                    file_name = os.path.basename(file_path)
                    file_stem = os.path.splitext(file_name)[0]
                    candidates.append((file_path, mtime, size, file_name, file_stem, match))
                except Exception as e:
                    context.log.error(f"Error processing file {file_path}: {e}")
                    continue

            # Pass 2: arrival-stability -- only a file whose size matches what was recorded on a
            # PRIOR tick counts as done writing. A file seen for the first time is held back
            # (added to the state file, but filtered out of candidates) until at least one more
            # tick confirms its size stopped changing.
            if require_stable_size and candidates:
                stable_paths, updated_stability_state = _check_file_size_stability(
                    file_stability_state_path, {c[0]: c[2] for c in candidates}
                )
                _write_json_state(file_stability_state_path, updated_stability_state)
                candidates = [c for c in candidates if c[0] in stable_paths]

            for file_path, mtime, size, file_name, file_stem, match in candidates:
                try:
                    partition_key = None
                    if partition_dimensions:
                        partition_key = MultiPartitionKey({dim: match.group(dim) for dim in partition_dimensions})
                    elif partition_mode in ("static_partition", "dynamic_partition") or emit == "materialization":
                        partition_key = partition_key_template.format(
                            file_path=file_path,
                            file_name=file_name,
                            file_stem=file_stem,
                        )
                    if partition_key is not None:
                        new_partition_keys.append(partition_key)

                    # move_after_processing: move the file BEFORE building the RunRequest/
                    # AssetMaterialization and BEFORE advancing latest_mtime for it --
                    # deliberately in that order, not the reverse. Reasoning (also see
                    # _archive_file's docstring and the README):
                    #
                    # A sensor tick's side effects only become real once this function
                    # returns a SensorResult (that's when the cursor is persisted and the
                    # RunRequest/AssetMaterialization is committed) -- but a filesystem move
                    # is NOT transactional with that; it either already happened or it
                    # didn't by the time we get there. That asymmetry means "fire first,
                    # archive second" and "archive first, fire second" fail differently:
                    #
                    #   - fire-then-move: if the move then fails (permissions, disk full,
                    #     cross-device edge case), the RunRequest/cursor-advance for this
                    #     file is already decided -- so it ships and the cursor moves past
                    #     this file's mtime. The file is now stuck in directory_path forever,
                    #     unarchived, with no retry and no visible signal -- a silent,
                    #     permanent partial failure of the exact guarantee
                    #     move_after_processing promises.
                    #   - move-then-fire (chosen): if the move fails, we skip this file
                    #     entirely this tick (no RunRequest/materialization, latest_mtime
                    #     NOT advanced past it) -- it's simply retried next tick, exactly
                    #     like any other transient per-file error this sensor already
                    #     tolerates (see the except below). If the move succeeds, we commit
                    #     to firing for it.
                    #
                    # This does not make the two operations atomic with each other --
                    # nothing can, short of a two-phase-commit ledger this component doesn't
                    # implement, since Dagster gives a sensor tick no way to persist a
                    # partial result. If the whole process crashes between archiving one
                    # file and this tick's `return SensorResult(...)` below, that one file's
                    # move already happened but its RunRequest/cursor-advance did not, and it
                    # will not be rediscovered (it's no longer in directory_path to rescan).
                    # That narrow window is an accepted, documented limitation -- the
                    # alternative ordering doesn't close it either (it just turns "possibly
                    # lost on a process crash" into "silently un-archived forever on an
                    # ordinary move failure", which is worse and far more likely).
                    final_file_path = file_path
                    if move_after_processing:
                        try:
                            final_file_path = _archive_file(file_path, archive_directory, mtime)
                        except Exception as e:
                            context.log.error(
                                f"filesystem_monitor: failed to archive {file_path} into "
                                f"{archive_directory} ({e}); not firing a run for it this tick "
                                "so it's retried cleanly (file left in place) next tick."
                            )
                            continue

                    if emit == "materialization":
                        # Record arrival only -- never triggers a run. For files another
                        # scheduler/process already wrote.
                        asset_events.append(
                            AssetMaterialization(
                                asset_key=asset_key,
                                partition=partition_key,
                                metadata={
                                    "file_path": final_file_path,
                                    "file_name": file_name,
                                    "mtime": mtime,
                                    "size_bytes": size,
                                },
                            )
                        )
                    elif partition_mode in ("static_partition", "dynamic_partition") or partition_dimensions:
                        # Materialize a specific partition of the downstream asset(s).
                        run_requests.append(
                            RunRequest(
                                run_key=f"{partition_key}-{mtime}",
                                partition_key=partition_key,
                                run_config=_file_run_config(run_config_template, final_file_path, directory_path, size, mtime),
                                tags={"dagster/filesystem_monitor_archived_path": final_file_path}
                                if move_after_processing else None,
                            )
                        )
                    else:
                        # One unpartitioned run per file. Run config is keyed by op name, which a
                        # job_name alone doesn't give, so the file is passed only through the
                        # user's own `run_config_template`. When move_after_processing is set, the
                        # archived path is also available via this tag.
                        run_requests.append(
                            RunRequest(
                                run_key=f"{file_path}-{mtime}",
                                run_config=_file_run_config(run_config_template, final_file_path, directory_path, size, mtime),
                                tags={"dagster/filesystem_monitor_archived_path": final_file_path}
                                if move_after_processing else None,
                            )
                        )

                    # Track latest modification time -- only for files that actually made it
                    # all the way through (including the archive move, when enabled).
                    latest_mtime = max(latest_mtime, mtime)
                    if not move_after_processing:
                        done_files[file_path] = mtime

                except Exception as e:
                    context.log.error(f"Error processing file {file_path}: {e}")
                    continue

            new_cursor = json.dumps(done_files, sort_keys=True) if track_each_file else str(latest_mtime)
            dynamic_partitions_requests = (
                [AddDynamicPartitionsRequest(
                    partitions_def_name=dynamic_partitions_name or "",
                    partition_keys=new_partition_keys,
                )]
                if new_partition_keys and dynamic_partitions_name else []
            )

            # Pruning runs every tick (not just when new files are found) -- stale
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

            if asset_events:
                context.log.info(f"Found {len(asset_events)} new file(s) matching pattern")
                return SensorResult(
                    asset_events=asset_events,
                    cursor=new_cursor,
                    dynamic_partitions_requests=dynamic_partitions_requests,
                )

            if run_requests:
                context.log.info(f"Found {len(run_requests)} new file(s) matching pattern")
                if batch_into_one_run:
                    run_requests = [RunRequest(run_key=(
                        "batch-" + hashlib.sha256(new_cursor.encode("utf-8")).hexdigest()[:16] if track_each_file
                        else f"batch-{latest_mtime}-{len(run_requests)}"
                    ))]
                return SensorResult(
                    run_requests=run_requests,
                    cursor=new_cursor,
                    dynamic_partitions_requests=dynamic_partitions_requests,
                )

            if track_each_file and new_cursor != cursor:
                context.update_cursor(new_cursor)  # files that were removed are forgotten, so they count as new when they return
            if dynamic_partitions_requests:
                return SensorResult(dynamic_partitions_requests=dynamic_partitions_requests)

            return SensorResult(skip_reason="No new files found")

        return Definitions(sensors=[filesystem_sensor])

"""SFTP Monitor Sensor Component.

Monitors an SFTP directory for new files and triggers a job
when new files are detected. Extremely common in regulated industries
(finance, healthcare, insurance) for file-based integrations.

resource_key, when set, genuinely drives the connection via a registered
SFTPResourceComponent's own get_client() method (a paramiko SFTPClient) --
previously this field was declared and wired into required_resource_keys
but never actually read, so setting it silently had no effect and the
sensor always built its own ad-hoc paramiko connection from
username_env_var/password_env_var/private_key_env_var regardless.

Fixed two real bugs found against this exact deployment pattern
(sftp -> a downstream asset, confirmed by actually running both against a
fake SFTP server):

1. The cursor used to be a plain string, and `run_key <= cursor` compared
   `"<name>-<mtime>"` strings -- so a file ordered lower by NAME (not time)
   compared as already-seen and was skipped forever, even with a newer
   mtime. Fixed to match the already-correct pattern this component's own
   siblings (`s3_monitor`, `gcs_monitor`) use: a real ISO-datetime
   watermark, compared as actual datetimes. `run_key` is still
   `name-mtime`, but only for RunRequest dedup identity, never for the
   skip decision.
2. The run_config this sensor emits used to hardcode `{"ops": {"config":
   {...}}}` with field names (`file_name`, `full_path`, `size_bytes`,
   `modified_timestamp`) that never matched `sftp_to_database_asset`'s own
   `SFTPFileConfig` (`remote_path` as the FULL file path, `filename`,
   `file_size`, `modified_time`) or its real op name (named after
   `asset_name`, never literally `"config"`) -- the two components could
   never actually work together. Fixed by adding the same `op_name` field
   `s3_monitor`/`gcs_monitor` already expose, and by matching the asset's
   real field names/semantics exactly.
3. The real ISO-datetime watermark from fix #1 is STILL a bare
   "<= watermark" comparison, which silently drops any file sharing the
   watermark's EXACT mtime but discovered on a LATER tick than the file
   that originally set it (e.g. two files landing in the same second,
   found one poll apart). Fixed by tracking which file identities
   (`name-mtime`) were already seen AT the watermark's exact timestamp
   (see `_parse_cursor`'s docstring) -- same fix applied to `s3_monitor`/
   `gcs_monitor`. This does NOT solve every case a forward-only time
   cursor can miss: a file moved/renamed into the watched directory from
   a staging area keeps its ORIGINAL mtime on most filesystems, which can
   be OLDER than the current watermark if a newer file was already
   processed -- such a file is still unseeable in principle, since
   there's no way to know "this old-looking mtime is actually new" from
   the mtime alone. If this matters for your deployment, stage uploads
   outside the watched directory and only move the FINAL file in after
   it's complete, or watch a directory where every arriving file is
   guaranteed to get a fresh mtime (a true upload, not a rename).
"""
import json
import stat
from datetime import datetime, timezone
from typing import Optional

import dagster as dg
from dagster import RunRequest, SensorEvaluationContext, SensorResult, sensor
from dagster._core.definitions.sensor_definition import DefaultSensorStatus
from pydantic import Field, model_validator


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

    A bare time watermark (`if modified <= watermark: skip`) silently drops any file
    that shares the watermark's EXACT mtime but wasn't the one that set it -- e.g. two
    files landing in the same second, discovered across two separate poll ticks.
    Tracking which file identities (`name-mtime`) were already seen AT the watermark
    timestamp closes that gap: a file at the watermark is only skipped if its own
    identity is already in the seen-set, never just because its mtime matches.

    This does NOT fix every case a forward-only time cursor can miss -- a file moved/
    renamed into the watched directory from a staging area keeps its ORIGINAL mtime on
    most filesystems, which can be OLDER than the current watermark if a newer file was
    already processed; such a file is still unseeable in principle, since there's no way
    to know "this old-looking mtime is actually new" from the mtime alone.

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


class SftpMonitorSensorComponent(dg.Component, dg.Model, dg.Resolvable):
    """Monitor an SFTP directory for new files.

    Targets a job/asset whose op config matches `sftp_to_database_asset`'s
    `SFTPFileConfig` shape exactly: `{remote_path (full file path),
    filename, file_size, modified_time}`. Set `op_name` to the real op
    name of your target (defaults to `"config"` for backward compat with
    a bare `@op` literally named `config` -- almost always wrong for an
    `@asset`, which is named after its own `asset_name`; set this field).

    Example:
        ```yaml
        type: dagster_community_components.SftpMonitorSensorComponent
        attributes:
          sensor_name: sftp_drop_zone_monitor
          host: sftp.partner.com
          username_env_var: SFTP_USERNAME
          password_env_var: SFTP_PASSWORD
          remote_path: /incoming/orders
          job_name: process_sftp_file_job
          op_name: sftp_orders_ingest
        ```
    """

    sensor_name: str = Field(description="Unique sensor name")
    host: Optional[str] = Field(default=None, description="SFTP host. Required unless resource_key is set.")
    port: int = Field(default=22, description="SFTP port. Ignored when resource_key is set.")
    username_env_var: Optional[str] = Field(default=None, description="Env var with SFTP username. Required unless resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with SFTP password. Ignored when resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    private_key_env_var: Optional[str] = Field(default=None, description="Env var with path to SSH private key file. Ignored when resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    remote_path: str = Field(description="Remote directory path to monitor")
    file_pattern: str = Field(default="*", description="Glob-style filename filter (e.g. '*.csv')")
    job_name: str = Field(description="Job to trigger when new files are detected")
    op_name: Optional[str] = Field(
        default="config",
        description=(
            "Name of the op to give what happened to, as `{'ops': {op_name: {'config': {...}}}}`. Leave it as 'config' and the run gets it as JSON in its tag sensor/event instead, which works for any job."
        ),
    )
    minimum_interval_seconds: int = Field(default=300, description="Seconds between polls")
    min_file_age_seconds: int = Field(
        default=60,
        description=(
            "Skip a file whose modification time is more recent than this many "
            "seconds ago -- guards against triggering on a file that's still being "
            "written/uploaded. Set to 0 to disable (not recommended against a real "
            "SFTP drop zone)."
        ),
    )
    default_status: str = Field(default="running", description="running or stopped")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional resource key registered by an SFTPResourceComponent. When set, the "
            "connection comes from that resource's own get_client() method instead of the "
            "inline host/username_env_var/password_env_var/private_key_env_var below."
        ),
    )
    known_hosts_path: Optional[str] = Field(
        default=None,
        description=(
            "Path to a known_hosts file for strict host-key verification (ignored when "
            "resource_key is set -- the resource owns its own host-key policy). If unset, "
            "the system known_hosts (~/.ssh/known_hosts) is loaded. Matches "
            "SFTPResourceComponent's own field name/semantics."
        ),
    )
    auto_accept_unknown_host_key: bool = Field(
        default=False,
        description=(
            "If True, automatically accept unknown host keys (insecure -- enables MITM). "
            "Default False rejects unknown hosts, matching SFTPResourceComponent's own "
            "default. Ignored when resource_key is set."
        ),
    )

    @model_validator(mode="after")
    def _check_credentials(self):
        if not self.resource_key and not (self.host and self.username_env_var):
            raise ValueError(
                "SftpMonitorSensorComponent: supply resource_key (a registered "
                "SFTPResourceComponent) OR both host and username_env_var."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Sftp Monitor Sensor', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        resource_key = self.resource_key
        op_name = self.op_name or "config"
        min_file_age_seconds = self.min_file_age_seconds
        required_resource_keys = {resource_key} if resource_key else set()
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running"
            else DefaultSensorStatus.STOPPED
        )

        @sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.minimum_interval_seconds,
            default_status=default_status,
            job_name=_self.job_name,
            required_resource_keys=required_resource_keys,
        )
        def sftp_sensor(context: SensorEvaluationContext, **_resources):
            import fnmatch
            ssh = None

            if resource_key:
                _res = getattr(context.resources, resource_key, None)
                if _res is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    sftp = _res.get_client()
                except Exception as e:
                    return SensorResult(skip_reason=f"SFTP connect failed (via resource '{resource_key}'): {e}")
            else:
                import os
                try:
                    import paramiko
                except ImportError:
                    return SensorResult(skip_reason="paramiko not installed. Run: pip install paramiko")

                username = os.environ.get(_self.username_env_var, "")
                password = os.environ.get(_self.password_env_var) if _self.password_env_var else None
                key_path = os.environ.get(_self.private_key_env_var) if _self.private_key_env_var else None

                try:
                    ssh = paramiko.SSHClient()
                    if _self.known_hosts_path:
                        ssh.load_host_keys(_self.known_hosts_path)
                    else:
                        ssh.load_system_host_keys()
                    if _self.auto_accept_unknown_host_key:
                        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                    else:
                        ssh.set_missing_host_key_policy(paramiko.RejectPolicy())
                    connect_kwargs = {"username": username, "port": _self.port, "timeout": 30}
                    if password:
                        connect_kwargs["password"] = password
                    if key_path:
                        connect_kwargs["key_filename"] = key_path
                    ssh.connect(_self.host, **connect_kwargs)
                    sftp = ssh.open_sftp()
                except Exception as e:
                    return SensorResult(skip_reason=f"SFTP connect failed: {e}")

            # Cursor: a time watermark PLUS the identities already seen at that
            # exact timestamp (see _parse_cursor's docstring for why). Real
            # ISO-datetime watermark, not a string-ordering hack (see module
            # docstring, bug 1a) -- compared as actual datetimes, same pattern
            # s3_monitor/gcs_monitor already use correctly.
            last_processed_time, seen_at_watermark = _parse_cursor(context.cursor)

            now = datetime.now(timezone.utc)
            run_requests = []
            latest_time = last_processed_time
            new_seen_at_watermark = set(seen_at_watermark)
            skipped_too_new = 0

            try:
                file_attrs = sftp.listdir_attr(_self.remote_path)
                for attr in file_attrs:
                    # Skip directories -- listdir_attr returns them alongside files.
                    _mode = getattr(attr, "st_mode", None)
                    if _mode is not None and stat.S_ISDIR(_mode):
                        continue
                    name = attr.filename
                    if not fnmatch.fnmatch(name, _self.file_pattern):
                        continue
                    mtime = attr.st_mtime or 0
                    size = attr.st_size or 0
                    modified_dt = datetime.fromtimestamp(mtime, tz=timezone.utc)
                    identity = f"{name}-{mtime}"

                    # Skip only if strictly older than the watermark, or exactly at
                    # it but already seen -- never just because the mtime matches
                    # (see _parse_cursor's docstring).
                    if modified_dt < last_processed_time:
                        continue
                    if modified_dt == last_processed_time and identity in seen_at_watermark:
                        continue

                    # Settle check -- skip a file still being written/uploaded.
                    if min_file_age_seconds and (now - modified_dt).total_seconds() < min_file_age_seconds:
                        skipped_too_new += 1
                        continue

                    full_path = f"{_self.remote_path.rstrip('/')}/{name}"
                    run_requests.append(_for_any_job(RunRequest(
                        run_key=identity,
                        run_config={"ops": {op_name: {"config": {
                            "remote_path": full_path,
                            "filename": name,
                            "file_size": size,
                            "modified_time": int(mtime),
                        }}}},
                    )))
                    if modified_dt > latest_time:
                        latest_time = modified_dt
                        new_seen_at_watermark = {identity}
                    elif modified_dt == latest_time:
                        new_seen_at_watermark.add(identity)
            except Exception as e:
                return SensorResult(skip_reason=f"List dir failed: {e}")
            finally:
                # Only close a connection we opened ourselves -- a resource-owned
                # client manages its own lifecycle (and may be reused elsewhere).
                if not resource_key:
                    try:
                        sftp.close()
                        ssh.close()
                    except Exception:
                        pass

            if run_requests:
                return SensorResult(
                    run_requests=run_requests,
                    cursor=_serialize_cursor(latest_time, new_seen_at_watermark),
                )
            if skipped_too_new:
                return SensorResult(
                    skip_reason=(
                        f"{skipped_too_new} file(s) in {_self.remote_path} are newer than "
                        f"min_file_age_seconds={min_file_age_seconds}s -- waiting for them to settle"
                    ),
                )
            return SensorResult(skip_reason=f"No new files in {_self.remote_path}")

        return dg.Definitions(sensors=[sftp_sensor])

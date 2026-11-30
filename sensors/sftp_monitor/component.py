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
"""
import stat
from datetime import datetime, timezone
from typing import Optional

import dagster as dg
from dagster import RunRequest, SensorEvaluationContext, SensorResult, sensor
from dagster._core.definitions.sensor_definition import DefaultSensorStatus
from pydantic import Field, model_validator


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
    username_env_var: Optional[str] = Field(default=None, description="Env var with SFTP username. Required unless resource_key is set.")
    password_env_var: Optional[str] = Field(default=None, description="Env var with SFTP password. Ignored when resource_key is set.")
    private_key_env_var: Optional[str] = Field(default=None, description="Env var with path to SSH private key file. Ignored when resource_key is set.")
    remote_path: str = Field(description="Remote directory path to monitor")
    file_pattern: str = Field(default="*", description="Glob-style filename filter (e.g. '*.csv')")
    job_name: str = Field(description="Job to trigger when new files are detected")
    op_name: Optional[str] = Field(
        default="config",
        description=(
            "Op name to key the run_config under. Emitted as "
            "`{'ops': {op_name: {'config': {...}}}}`. Defaults to 'config' for "
            "backward compat, but if the target job's op is not named 'config' "
            "(e.g. an @asset or @multi_asset with a custom name -- almost always "
            "the case), set this to the actual op name — otherwise Dagster rejects "
            "the run config with 'Received unexpected config entry \"config\" at "
            "path root:ops'. Same field, same default, same fix as s3_monitor/gcs_monitor."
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

            # Real ISO-datetime watermark (not a string-ordering hack -- see
            # module docstring, bug 1a). Compared as actual datetimes, same
            # pattern s3_monitor/gcs_monitor already use correctly.
            cursor = context.cursor or "1970-01-01T00:00:00+00:00"
            last_processed_time = datetime.fromisoformat(cursor)
            if last_processed_time.tzinfo is None:
                last_processed_time = last_processed_time.replace(tzinfo=timezone.utc)

            now = datetime.now(timezone.utc)
            run_requests = []
            latest_time = last_processed_time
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

                    if modified_dt <= last_processed_time:
                        continue

                    # Settle check -- skip a file still being written/uploaded.
                    if min_file_age_seconds and (now - modified_dt).total_seconds() < min_file_age_seconds:
                        skipped_too_new += 1
                        continue

                    run_key = f"{name}-{mtime}"
                    full_path = f"{_self.remote_path.rstrip('/')}/{name}"
                    run_requests.append(RunRequest(
                        run_key=run_key,
                        run_config={"ops": {op_name: {"config": {
                            "remote_path": full_path,
                            "filename": name,
                            "file_size": size,
                            "modified_time": int(mtime),
                        }}}},
                    ))
                    if modified_dt > latest_time:
                        latest_time = modified_dt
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
                return SensorResult(run_requests=run_requests, cursor=latest_time.isoformat())
            if skipped_too_new:
                return SensorResult(
                    skip_reason=(
                        f"{skipped_too_new} file(s) in {_self.remote_path} are newer than "
                        f"min_file_age_seconds={min_file_age_seconds}s -- waiting for them to settle"
                    ),
                )
            return SensorResult(skip_reason=f"No new files in {_self.remote_path}")

        return dg.Definitions(sensors=[sftp_sensor])

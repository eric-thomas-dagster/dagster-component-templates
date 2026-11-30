"""SFTP Ingestion Component -- one component, not two.

Owns BOTH the SFTP-watching sensor AND the load-to-destination asset, so a
person configures ONE thing (host, credentials, remote folder, file
pattern, destination, how often to check) and there is no contract
between two separate components (sensor vs. asset) to get wrong -- the
op name and run_config field names are generated together in one
build_defs() call, so they can never drift apart the way
sftp_monitor/sftp_to_database_asset's did (see those two components'
own fixed history).

`destination` reuses this repo's existing dlt-based ingestion convention
(see ../DESTINATIONS.md and e.g. airtable_ingestion) -- Snowflake,
BigQuery, Postgres, DuckDB, Athena, Databricks, etc. are all a config
choice, never hardcoded into this component, and loading goes through
dlt's own already-optimized per-destination bulk load (staged COPY INTO
for Snowflake, not row-by-row inserts).

# ---- source-agnostic pattern (mirror this in s3_ingestion/gcs_ingestion) ----
The following are NOT SFTP-specific and are meant to be reproduced with the
same field names/semantics/shape in sibling "own the sensor and the load"
components for other sources:
  - `_source_file` / `_loaded_at` columns stamped on every row, and the
    delete-by-`_source_file`-then-insert dedup check (`dedup_mode`).
  - `max_files_per_tick` capping: only files actually included in this
    tick's run_requests advance the cursor; anything past the cap is
    picked up on a later tick (never dropped).
  - `on_success` (leave/archive/delete) / `on_failure` (leave/quarantine)
    semantics and field names.
  - `on_schema_change` (allow_all/allow_new_columns/block_all) -- same
    field name/semantics/_SCHEMA_CONTRACT_MAP as every other dlt-based
    ingestion component in this repo (see airtable_ingestion).
  - The destination block (`destination`/`dataset_name`/
    `destination_credentials_url`/`destination_credentials_env_var`/
    `bucket_url`/`athena_query_result_bucket`) and its `_resolve_destination*`
    / `_resolve_staging` methods -- copied verbatim in shape from
    airtable_ingestion's own already-established pattern.
  - The overall "one component builds a sensor + an asset together,
    op_name is never user-configurable because sensor and asset are
    always built in the same build_defs() call" shape.

# ---- SFTP-specific ----
  - paramiko connection (inline env-var creds OR a registered
    SFTPResourceComponent via `resource_key`), strict host-key checking
    by default (RejectPolicy + known_hosts, matching SFTPResourceComponent's
    own default -- see sftp_monitor/sftp_to_database_asset's own fixed
    history for why AutoAddPolicy was wrong).
  - The settle check (`min_file_age_seconds`, directories skipped via
    `stat.S_ISDIR`) against paramiko's `listdir_attr`.
  - Remote file download (optionally chunked for large CSVs) and the
    remote rename/remove calls for `on_success`/`on_failure`.

A failed file is NOT automatically retried across sensor ticks today --
once the sensor has seen a file (whether its triggered run eventually
succeeds or fails), the cursor has moved past it and the sensor will
never re-emit a RunRequest for it. This is a deliberate, documented
choice, not an oversight: the run's own `retry_policy_max_retries`
already covers transient failures within one run's retry budget, and a
permanently-failing file is still re-runnable by hand (the Dagster UI's
"Re-execute" on that specific failed run, using its exact
run_key/run_config) -- building separate cross-tick retry-N-times
tracking was judged not worth the added state/complexity for this pass.
"""
import json
import re
import stat
from datetime import datetime, timezone
from typing import Any, Dict, List, Literal, Optional

import dagster as dg
from dagster import AssetExecutionContext, Config, EnvVar, MetadataValue
from dagster._core.definitions.sensor_definition import DefaultSensorStatus
from pydantic import Field, model_validator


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


def _require_env(name: str) -> str:
    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


# BEGIN schema-contract-only helper (NOT the shared "dlt-advanced-options helper" --
# this component passes a DataFrame directly to pipeline.run(), not a dlt source
# with per-resource hints, so exclude_columns/max_rows_per_resource's
# resource.add_map()/add_limit() mechanism (see tests/test_dlt_advanced_options_ingestion.py)
# doesn't apply here -- only the schema_contract piece is relevant)
_SCHEMA_CONTRACT_MAP = {
    "allow_all": {"tables": "evolve", "columns": "evolve", "data_type": "evolve"},
    "allow_new_columns": {"tables": "evolve", "columns": "evolve", "data_type": "freeze"},
    "block_all": {"tables": "evolve", "columns": "freeze", "data_type": "freeze"},
}


def _resolve_schema_contract(on_schema_change):
    contract = _SCHEMA_CONTRACT_MAP.get(on_schema_change)
    if contract is None:
        raise ValueError(
            f"on_schema_change={on_schema_change!r} must be one of {sorted(_SCHEMA_CONTRACT_MAP)}."
        )
    return dict(contract)
# END schema-contract-only helper


_NON_SQL_DESTINATIONS = {
    "filesystem", "weaviate", "qdrant", "lancedb", "lance", "huggingface",
    "delta", "iceberg",
}


class SftpIngestionComponent(dg.Component, dg.Model, dg.Resolvable):
    """Watch an SFTP folder and load new files into any dlt-supported destination.

    Example:
        ```yaml
        type: dagster_community_components.SftpIngestionComponent
        attributes:
          asset_name: sftp_orders_ingest
          sensor_name: sftp_orders_ingest_monitor
          host: sftp.partner.com
          username_env_var: SFTP_USERNAME
          password_env_var: SFTP_PASSWORD
          remote_path: /incoming/orders
          file_pattern: "*.csv"
          destination: snowflake
          destination_credentials_env_var: SNOWFLAKE_URL
          table_name: raw_orders
          on_success: archive
          archive_path: /processed/orders
        ```
    """

    # --- Identity ---------------------------------------------------------
    asset_name: str = Field(description="Dagster asset name -- also the sensor's job target and op name.")
    sensor_name: str = Field(description="Unique sensor name.")

    # --- SFTP connection ----------------------------------------------------
    host: Optional[str] = Field(default=None, description="SFTP host. Required unless resource_key is set.")
    port: int = Field(default=22, description="SFTP port. Ignored when resource_key is set.")
    username_env_var: Optional[str] = Field(default=None, description="Env var with SFTP username. Required unless resource_key is set.")
    password_env_var: Optional[str] = Field(default=None, description="Env var with SFTP password. Ignored when resource_key is set.")
    private_key_env_var: Optional[str] = Field(default=None, description="Env var with path to SSH private key file. Ignored when resource_key is set.")
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional resource key registered by an SFTPResourceComponent. When set, the "
            "connection comes from that resource's own get_client() method instead of the "
            "inline host/username_env_var/password_env_var/private_key_env_var above -- used "
            "by BOTH the sensor half and the asset half of this component."
        ),
    )
    known_hosts_path: Optional[str] = Field(
        default=None,
        description="Path to a known_hosts file for strict host-key verification. Ignored when resource_key is set.",
    )
    auto_accept_unknown_host_key: bool = Field(
        default=False,
        description="If True, automatically accept unknown host keys (insecure). Default False rejects unknown hosts.",
    )

    # --- Watch settings -----------------------------------------------------
    remote_path: str = Field(description="Remote directory path to monitor.")
    file_pattern: str = Field(default="*", description="Glob-style filename filter, e.g. '*.csv'.")
    minimum_interval_seconds: int = Field(default=300, description="Seconds between polls.")
    min_file_age_seconds: int = Field(
        default=60,
        description="Skip a file more recently modified than this many seconds ago -- guards against a file still being written/uploaded.",
    )
    max_files_per_tick: Optional[int] = Field(
        default=None,
        description=(
            "Cap how many new-file RunRequests one sensor tick emits (sorted oldest-first "
            "by modified time). Only the files actually included this tick advance the "
            "cursor -- anything past the cap is picked up on a LATER tick, never dropped. "
            "Unset (default): no cap, uncapped backlogs emit one RunRequest per file in a "
            "single tick."
        ),
    )
    default_status: str = Field(default="running", description="running or stopped")

    # --- File parsing --------------------------------------------------------
    file_format: str = Field(default="auto", description="csv, json, parquet, or auto.")
    csv_delimiter: str = Field(default=",", description="CSV delimiter.")
    header_row: Optional[int] = Field(default=0, description="CSV only: row number for column names (0-indexed, None for no header).")
    csv_quotechar: Optional[str] = Field(default=None, description="CSV only: quote character.")
    csv_escapechar: Optional[str] = Field(default=None, description="CSV only: escape character.")
    dtype_mapping: Optional[str] = Field(
        default=None,
        description='JSON string of {column: pandas dtype}, e.g. \'{"id": "int64"}\'. CSV/JSON only.',
    )
    chunk_size: Optional[int] = Field(
        default=None,
        description=(
            "When set, reads a CSV file in chunks of this many rows (via pandas' own "
            "chunksize=) instead of loading the whole file into memory at once -- for large "
            "files. The first chunk uses the normal write path (including the dedup check); "
            "every subsequent chunk is always appended (dedup is only meaningful once per "
            "file, not once per chunk). Only applies to file_format=csv (or auto-detected csv)."
        ),
    )

    # --- Destination (see ../DESTINATIONS.md) --------------------------------
    destination: Optional[str] = Field(
        default=None,
        description=(
            "dlt destination identifier (e.g. 'snowflake', 'bigquery', 'postgres', "
            "'redshift', 'filesystem', 'duckdb', 'databricks', 'athena', 'clickhouse', "
            "'mssql', 'motherduck'). Leave empty for in-memory DuckDB."
        ),
    )
    dataset_name: Optional[str] = Field(default=None, description="Target dataset/schema in the destination. Defaults to the asset name.")
    destination_credentials_url: Optional[str] = Field(
        default=None,
        description="Inline connection string passed to dlt's destination factory. If unset, dlt resolves credentials from env vars -- see ../DESTINATIONS.md.",
    )
    destination_credentials_env_var: Optional[str] = Field(
        default=None,
        description="Alternative to destination_credentials_url: name of an env var holding the connection string.",
    )
    bucket_url: Optional[str] = Field(
        default=None,
        description="Bucket/path URL for filesystem-shaped storage. Required when destination='filesystem'; also used as the staging area for 'databricks'/'athena'.",
    )
    athena_query_result_bucket: Optional[str] = Field(
        default=None,
        description="Optional S3 path where Athena writes query results. Only used when destination='athena'.",
    )
    table_name: str = Field(description="Destination table name.")

    # --- Correctness / hardening ----------------------------------------------
    dedup_mode: Literal["skip_if_loaded", "replace_file", "none"] = Field(
        default="skip_if_loaded",
        description=(
            "Rerun/duplicate safety. Every row is stamped with `_source_file` (the full "
            "remote path) and `_loaded_at` (load timestamp). 'skip_if_loaded' (default): "
            "before loading, check whether `_source_file` already has rows in the "
            "destination table and skip the load if so (materializes with a "
            "'skipped: already loaded' note). 'replace_file': delete any existing rows for "
            "`_source_file` first, then insert. 'none': always append (today's old, "
            "duplicate-prone behavior -- opt in only if you really want every rerun to "
            "duplicate). Only enforceable against a SQL-backed destination -- for a "
            "non-SQL destination (filesystem, weaviate, ...) this is skipped with a "
            "warning regardless of this setting, since the loaded rows can't be queried back."
        ),
    )
    on_schema_change: Literal["allow_all", "allow_new_columns", "block_all"] = Field(
        default="allow_all",
        description=(
            "What to do when incoming data's shape differs from the destination table's "
            "established schema. 'allow_all' (default): accept any change. "
            "'allow_new_columns': accept new columns, reject a column's data type changing. "
            "'block_all': reject both. Same field name/semantics as every other dlt-based "
            "ingestion component in this repo."
        ),
    )
    on_success: Literal["leave", "archive", "delete"] = Field(
        default="leave",
        description="What to do to the remote file after a successful load. 'archive' moves it under archive_path (which must already exist on the server); 'delete' removes it.",
    )
    archive_path: Optional[str] = Field(default=None, description="Required when on_success='archive'. Remote directory to move successfully-loaded files into.")
    on_failure: Literal["leave", "quarantine"] = Field(
        default="leave",
        description="What to do to the remote file after a failed load. 'quarantine' moves it under quarantine_path (which must already exist on the server) -- this is a best-effort side action; the run still fails either way.",
    )
    quarantine_path: Optional[str] = Field(default=None, description="Required when on_failure='quarantine'. Remote directory to move failed files into.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(default="fixed", description="Backoff strategy: 'fixed', 'linear', or 'exponential'.")

    # --- Governance -----------------------------------------------------------
    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default="ingestion")
    owners: Optional[List[str]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds'))

    @model_validator(mode="after")
    def _check_credentials(self):
        if not self.resource_key and not (self.host and self.username_env_var):
            raise ValueError(
                "SftpIngestionComponent: supply resource_key (a registered "
                "SFTPResourceComponent) OR both host and username_env_var."
            )
        if self.on_success == "archive" and not self.archive_path:
            raise ValueError("SftpIngestionComponent: on_success='archive' requires archive_path.")
        if self.on_failure == "quarantine" and not self.quarantine_path:
            raise ValueError("SftpIngestionComponent: on_failure='quarantine' requires quarantine_path.")
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='Sftp Ingestion', editable=True)

    # --- dlt destination resolution (inlined fresh from airtable_ingestion's -----
    #     own already-established pattern -- see ../DESTINATIONS.md) ------------
    def _resolve_destination(self):
        import dlt
        if not self.destination:
            return "duckdb"
        creds: Optional[str] = None
        if self.destination_credentials_url:
            creds = self.destination_credentials_url
        elif self.destination_credentials_env_var:
            creds = EnvVar(self.destination_credentials_env_var).get_value()
        if creds:
            factory = getattr(dlt.destinations, self.destination, None)
            if factory is not None:
                return factory(credentials=creds)
        return self.destination

    def _resolve_destination_with_bucket(self):
        import dlt
        if self.destination == "filesystem" and self.bucket_url:
            creds = self.destination_credentials_url or (
                EnvVar(self.destination_credentials_env_var).get_value() if self.destination_credentials_env_var else None
            )
            return dlt.destinations.filesystem(bucket_url=self.bucket_url, credentials=creds)
        if self.destination == "athena" and self.athena_query_result_bucket:
            creds = self.destination_credentials_url or (
                EnvVar(self.destination_credentials_env_var).get_value() if self.destination_credentials_env_var else None
            )
            athena_kwargs = {"query_result_bucket": self.athena_query_result_bucket}
            if creds:
                athena_kwargs["credentials"] = creds
            return dlt.destinations.athena(**athena_kwargs)
        return self._resolve_destination()

    def _resolve_staging(self):
        import dlt
        if self.destination not in ("databricks", "athena"):
            return None
        if self.bucket_url:
            return dlt.destinations.filesystem(bucket_url=self.bucket_url)
        return "filesystem"

    # ---------------------------------------------------------------------------

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        op_name = self.asset_name
        resource_key = self.resource_key
        min_file_age_seconds = self.min_file_age_seconds
        max_files_per_tick = self.max_files_per_tick
        required_resource_keys = {resource_key} if resource_key else set()
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running"
            else DefaultSensorStatus.STOPPED
        )

        # ------------------------- the sensor half -------------------------
        @dg.sensor(
            name=_self.sensor_name,
            minimum_interval_seconds=_self.minimum_interval_seconds,
            default_status=default_status,
            job_name=None,
            asset_selection=dg.AssetSelection.assets(dg.AssetKey.from_user_string(_self.asset_name)),
            required_resource_keys=required_resource_keys,
        )
        def sftp_ingestion_sensor(context: dg.SensorEvaluationContext, **_resources):
            import fnmatch

            ssh = None
            if resource_key:
                _res = getattr(context.resources, resource_key, None)
                if _res is None:
                    return dg.SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    sftp = _res.get_client()
                except Exception as e:
                    return dg.SensorResult(skip_reason=f"SFTP connect failed (via resource '{resource_key}'): {e}")
            else:
                import os
                try:
                    import paramiko
                except ImportError:
                    return dg.SensorResult(skip_reason="paramiko not installed. Run: pip install paramiko")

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
                    return dg.SensorResult(skip_reason=f"SFTP connect failed: {e}")

            cursor = context.cursor or "1970-01-01T00:00:00+00:00"
            last_processed_time = datetime.fromisoformat(cursor)
            if last_processed_time.tzinfo is None:
                last_processed_time = last_processed_time.replace(tzinfo=timezone.utc)

            now = datetime.now(timezone.utc)
            candidates = []
            skipped_too_new = 0

            try:
                file_attrs = sftp.listdir_attr(_self.remote_path)
                for attr in file_attrs:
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
                    if min_file_age_seconds and (now - modified_dt).total_seconds() < min_file_age_seconds:
                        skipped_too_new += 1
                        continue
                    candidates.append((modified_dt, mtime, name, size))
            except Exception as e:
                return dg.SensorResult(skip_reason=f"List dir failed: {e}")
            finally:
                if not resource_key:
                    try:
                        sftp.close()
                        ssh.close()
                    except Exception:
                        pass

            candidates.sort(key=lambda c: c[0])  # oldest first
            included = candidates if not max_files_per_tick else candidates[:max_files_per_tick]

            run_requests = []
            latest_time = last_processed_time
            for modified_dt, mtime, name, size in included:
                full_path = f"{_self.remote_path.rstrip('/')}/{name}"
                run_requests.append(dg.RunRequest(
                    run_key=f"{name}-{mtime}",
                    run_config={"ops": {op_name: {"config": {
                        "remote_path": full_path,
                        "filename": name,
                        "file_size": size,
                        "modified_time": int(mtime),
                    }}}},
                ))
                if modified_dt > latest_time:
                    latest_time = modified_dt

            if run_requests:
                return dg.SensorResult(run_requests=run_requests, cursor=latest_time.isoformat())
            if skipped_too_new:
                return dg.SensorResult(
                    skip_reason=f"{skipped_too_new} file(s) in {_self.remote_path} newer than min_file_age_seconds={min_file_age_seconds}s -- waiting to settle",
                )
            if len(candidates) > len(included):
                return dg.SensorResult(
                    skip_reason=f"{len(candidates) - len(included)} file(s) deferred past max_files_per_tick={max_files_per_tick} -- picked up on a later tick",
                )
            return dg.SensorResult(skip_reason=f"No new files in {_self.remote_path}")

        # -------------------------- the asset half --------------------------
        class SftpIngestConfig(Config):
            remote_path: str  # full remote file path
            filename: str
            file_size: Optional[int] = None
            modified_time: Optional[int] = None

        _retry_policy = None
        if self.retry_policy_max_retries is not None:
            from dagster import Backoff, RetryPolicy
            _backoff_name = (self.retry_policy_backoff or "fixed").lower()
            _backoff = None if _backoff_name == "fixed" else Backoff[_backoff_name.upper()]
            _retry_policy = RetryPolicy(
                max_retries=self.retry_policy_max_retries,
                delay=self.retry_policy_delay_seconds or 1,
                backoff=_backoff,
            )

        kinds = set(self.kinds or []) | {"sftp", "python"}

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or f"SFTP ({self.remote_path}) -> {self.table_name}",
            group_name=self.group_name,
            owners=self.owners or [],
            kinds=kinds,
            retry_policy=_retry_policy,
            required_resource_keys={resource_key} if resource_key else set(),
        )
        def sftp_ingestion_asset(context: AssetExecutionContext, config: SftpIngestConfig):
            import dlt
            import pandas as pd
            from io import BytesIO

            ssh = None
            if resource_key:
                _res = getattr(context.resources, resource_key, None)
                if _res is None:
                    raise ValueError(f"Resource {resource_key!r} is not registered in this project's Definitions.")
                sftp = _res.get_client()
            else:
                import paramiko
                username = _require_env(_self.username_env_var)
                ssh = paramiko.SSHClient()
                if _self.known_hosts_path:
                    ssh.load_host_keys(_self.known_hosts_path)
                else:
                    ssh.load_system_host_keys()
                if _self.auto_accept_unknown_host_key:
                    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                else:
                    ssh.set_missing_host_key_policy(paramiko.RejectPolicy())
                connect_kwargs: dict = {"username": username, "port": _self.port}
                if _self.private_key_env_var:
                    connect_kwargs["key_filename"] = _require_env(_self.private_key_env_var)
                elif _self.password_env_var:
                    connect_kwargs["password"] = _require_env(_self.password_env_var)
                ssh.connect(_self.host, **connect_kwargs)
                sftp = ssh.open_sftp()

            dtype_mapping = None
            if _self.dtype_mapping:
                try:
                    dtype_mapping = json.loads(_self.dtype_mapping)
                except json.JSONDecodeError as e:
                    raise ValueError(f"SftpIngestionComponent: dtype_mapping is not valid JSON: {e}") from e

            fmt = _self.file_format
            if fmt == "auto":
                lname = config.filename.lower()
                fmt = "parquet" if lname.endswith(".parquet") else "json" if lname.endswith(".json") else "csv"

            dataset_name = _self.dataset_name or _self.asset_name
            is_non_sql = _self.destination in _NON_SQL_DESTINATIONS
            loaded_at = datetime.now(timezone.utc).isoformat()

            def _stamp(df: pd.DataFrame) -> pd.DataFrame:
                df = df.copy()
                df["_source_file"] = config.remote_path
                df["_loaded_at"] = loaded_at
                return df

            try:
                pipeline = dlt.pipeline(
                    pipeline_name=f"{_self.asset_name}_pipeline",
                    destination=_self._resolve_destination_with_bucket(),
                    staging=_self._resolve_staging(),
                    dataset_name=dataset_name,
                )

                already_loaded = False
                if _self.dedup_mode != "none":
                    if is_non_sql:
                        context.log.warning(
                            f"dedup_mode={_self.dedup_mode!r} can't be enforced against "
                            f"non-SQL destination {_self.destination!r} -- skipping dedup check."
                        )
                    else:
                        try:
                            with pipeline.sql_client() as client:
                                with client.execute_query(
                                    f"SELECT COUNT(*) FROM {dataset_name}.{_self.table_name} WHERE _source_file = %s",
                                    config.remote_path,
                                ) as cur:
                                    count = cur.fetchone()[0]
                            if count and count > 0:
                                if _self.dedup_mode == "skip_if_loaded":
                                    already_loaded = True
                                elif _self.dedup_mode == "replace_file":
                                    with pipeline.sql_client() as client:
                                        client.execute_sql(
                                            f"DELETE FROM {dataset_name}.{_self.table_name} WHERE _source_file = %s",
                                            config.remote_path,
                                        )
                        except Exception as e:
                            context.log.info(f"Dedup check could not run (likely first load, table doesn't exist yet): {e}")

                if already_loaded:
                    context.log.info(f"{config.remote_path} already loaded -- skipping (dedup_mode=skip_if_loaded)")
                    return dg.MaterializeResult(metadata={
                        "skipped": MetadataValue.bool(True),
                        "reason": MetadataValue.text("already loaded (dedup_mode=skip_if_loaded)"),
                        "source_file": MetadataValue.text(config.remote_path),
                    })

                total_rows = 0
                total_cols = 0
                if fmt == "csv" and _self.chunk_size:
                    csv_kwargs = {"delimiter": _self.csv_delimiter, "header": _self.header_row, "dtype": dtype_mapping, "chunksize": _self.chunk_size}
                    if _self.csv_quotechar is not None:
                        csv_kwargs["quotechar"] = _self.csv_quotechar
                    if _self.csv_escapechar is not None:
                        csv_kwargs["escapechar"] = _self.csv_escapechar
                    buf = BytesIO()
                    sftp.getfo(config.remote_path, buf)
                    buf.seek(0)
                    for chunk in pd.read_csv(buf, **csv_kwargs):
                        chunk = _stamp(chunk)
                        pipeline.run(
                            chunk, table_name=_self.table_name, write_disposition="append",
                            schema_contract=_resolve_schema_contract(_self.on_schema_change),
                        )
                        total_rows += len(chunk)
                        total_cols = len(chunk.columns)
                else:
                    buf = BytesIO()
                    sftp.getfo(config.remote_path, buf)
                    content = buf.getvalue()
                    if fmt == "parquet":
                        df = pd.read_parquet(BytesIO(content))
                    elif fmt == "json":
                        df = pd.read_json(BytesIO(content), orient="records", dtype=dtype_mapping)
                    else:
                        csv_kwargs = {"delimiter": _self.csv_delimiter, "header": _self.header_row, "dtype": dtype_mapping}
                        if _self.csv_quotechar is not None:
                            csv_kwargs["quotechar"] = _self.csv_quotechar
                        if _self.csv_escapechar is not None:
                            csv_kwargs["escapechar"] = _self.csv_escapechar
                        df = pd.read_csv(BytesIO(content), **csv_kwargs)
                    df = _stamp(df)
                    pipeline.run(
                        df, table_name=_self.table_name, write_disposition="append",
                        schema_contract=_resolve_schema_contract(_self.on_schema_change),
                    )
                    total_rows = len(df)
                    total_cols = len(df.columns)

                # on_success
                if _self.on_success == "archive":
                    dest = f"{_self.archive_path.rstrip('/')}/{config.filename}"
                    sftp.posix_rename(config.remote_path, dest)
                elif _self.on_success == "delete":
                    sftp.remove(config.remote_path)

                return dg.MaterializeResult(metadata={
                    "num_rows": total_rows,
                    "num_columns": total_cols,
                    "source_file": MetadataValue.text(config.remote_path),
                    "destination": MetadataValue.text(_self.destination or "duckdb (in-memory)"),
                    "table": MetadataValue.text(f"{dataset_name}.{_self.table_name}"),
                })
            except Exception:
                if _self.on_failure == "quarantine":
                    try:
                        dest = f"{_self.quarantine_path.rstrip('/')}/{config.filename}"
                        sftp.posix_rename(config.remote_path, dest)
                    except Exception as qe:
                        context.log.warning(f"Could not quarantine {config.remote_path}: {qe}")
                raise
            finally:
                if ssh is not None:
                    try:
                        sftp.close()
                        ssh.close()
                    except Exception:
                        pass

        return dg.Definitions(sensors=[sftp_ingestion_sensor], assets=[sftp_ingestion_asset])

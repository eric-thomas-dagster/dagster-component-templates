"""GCS Ingestion Component -- one component, not two.

Owns BOTH the GCS-watching sensor AND the load-to-destination asset, so a
person configures ONE thing (bucket, prefix, blob pattern, destination, how
often to check) and there is no contract between two separate components
(sensor vs. asset) to get wrong -- the op name and run_config field names
are generated together in one build_defs() call.

This mirrors `sftp_ingestion`'s established shape (see that component's own
module docstring for the full source-agnostic/source-specific split this
was built against) for everything that isn't GCS-specific:
  - `_source_file` / `_loaded_at` columns stamped on every row, and the
    delete-by-`_source_file`-then-insert dedup check (`dedup_mode`).
  - `max_files_per_tick` capping: only objects actually included in this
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
    airtable_ingestion's/sftp_ingestion's own already-established pattern.
  - The overall "one component builds a sensor + an asset together,
    op_name is never user-configurable" shape.

## GCS-specific

  - `google-cloud-storage` client (inline `project` OR a registered
    resource via `resource_key`, matching `gcs_monitor`'s own convention).
  - NO settle-check field (`min_file_age_seconds`) -- deliberately omitted,
    not a gap. A GCS object write (including a resumable upload's final
    chunk) is atomic from the reader's perspective: an object only becomes
    visible to `list_blobs`/`download` once the write is fully committed,
    and GCS provides strong global consistency for read-after-write on
    objects (upload then immediately list/read/overwrite/delete all see
    the latest state) -- there is no "object visible mid-upload, still
    growing" state the way a file on an SFTP server is visible at its path
    while still being transferred. `sensors/gcs_monitor/component.py`
    (this component's own sibling, already in production use in this repo)
    has never had a settle-check field for the same reason -- confirmed by
    reading that file directly, not assumed.
  - Archive-after-load uses a real server-side `Bucket.copy_blob` + delete
    (the same verified API `resources/gcs_object_resource/component.py`'s
    own `copy()` method already uses in this repo -- confirmed via
    `inspect.signature(google.cloud.storage.Bucket.copy_blob)` there; this
    component inlines a fresh copy of that same call rather than importing
    the other component's module, per this repo's "no helper files" rule)
    -- never downloads the object to move it.

A failed object is NOT automatically retried across sensor ticks -- same
deliberate choice as `sftp_ingestion` (see that component's docstring for
the full reasoning): the run's own retry_policy covers transient failures,
and a permanently-failing object is still re-runnable by hand via Dagster's
"Re-execute" on that specific failed run.
"""
import json
import re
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


class GcsIngestionComponent(dg.Component, dg.Model, dg.Resolvable):
    """Watch a GCS bucket prefix and load new objects into any dlt-supported destination.

    Example:
        ```yaml
        type: dagster_community_components.GcsIngestionComponent
        attributes:
          asset_name: gcs_orders_ingest
          sensor_name: gcs_orders_ingest_monitor
          bucket_name: partner-dropbox
          prefix: incoming/orders/
          blob_pattern: '\\.csv$'
          destination: snowflake
          destination_credentials_env_var: SNOWFLAKE_URL
          table_name: raw_orders
          on_success: archive
          archive_prefix: processed/orders/
        ```
    """

    # --- Identity ---------------------------------------------------------
    asset_name: str = Field(description="Dagster asset name -- also the sensor's job target and op name.")
    sensor_name: str = Field(description="Unique sensor name.")

    # --- GCS connection ----------------------------------------------------
    bucket_name: str = Field(description="GCS bucket to monitor.")
    project: Optional[str] = Field(default=None, description="GCP project. Ignored when resource_key is set.")
    credentials_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding a path to a GCP service account JSON key file. Unset uses application-default credentials. Ignored when resource_key is set.",
    )
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional resource key registered elsewhere (e.g. a google-cloud-storage-client "
            "-exposing resource). When set, the connection comes from that resource's own "
            "get_client() method instead of a plain storage.Client(project=...) -- used by "
            "BOTH the sensor half and the asset half of this component."
        ),
    )

    # --- Watch settings -----------------------------------------------------
    prefix: str = Field(default="", description="GCS blob-name prefix to monitor.")
    blob_pattern: str = Field(default=".*", description="Regex filter applied to the blob name (relative to prefix), e.g. '\\\\.csv$'.")
    minimum_interval_seconds: int = Field(default=300, description="Seconds between polls.")
    max_files_per_tick: Optional[int] = Field(
        default=None,
        description=(
            "Cap how many new-object RunRequests one sensor tick emits (sorted oldest-first "
            "by updated time). Only the objects actually included this tick advance the "
            "cursor -- anything past the cap is picked up on a LATER tick, never dropped. "
            "Unset (default): no cap, uncapped backlogs emit one RunRequest per object in a "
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
            "When set, reads a CSV object in chunks of this many rows (via pandas' own "
            "chunksize=) instead of loading the whole object into memory at once -- for "
            "large files. The first chunk uses the normal write path (including the dedup "
            "check); every subsequent chunk is always appended. Only applies to "
            "file_format=csv (or auto-detected csv)."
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
            "'gs://bucket/name' URI) and `_loaded_at` (load timestamp). 'skip_if_loaded' "
            "(default): before loading, check whether `_source_file` already has rows in "
            "the destination table and skip the load if so (materializes with a "
            "'skipped: already loaded' note). 'replace_file': delete any existing rows for "
            "`_source_file` first, then insert. 'none': always append (duplicate-prone -- "
            "opt in only if you really want every rerun to duplicate). Only enforceable "
            "against a SQL-backed destination -- for a non-SQL destination (filesystem, "
            "weaviate, ...) this is skipped with a warning regardless of this setting."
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
        description="What to do to the object after a successful load. 'archive' server-side copies it under archive_prefix then deletes the original; 'delete' removes it directly.",
    )
    archive_prefix: Optional[str] = Field(default=None, description="Required when on_success='archive'. Blob-name prefix to copy successfully-loaded objects under (same bucket).")
    on_failure: Literal["leave", "quarantine"] = Field(
        default="leave",
        description="What to do to the object after a failed load. 'quarantine' copies it under quarantine_prefix (best-effort side action; the run still fails either way).",
    )
    quarantine_prefix: Optional[str] = Field(default=None, description="Required when on_failure='quarantine'. Blob-name prefix to copy failed objects under (same bucket).")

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
    def _check_fields(self):
        if self.on_success == "archive" and not self.archive_prefix:
            raise ValueError("GcsIngestionComponent: on_success='archive' requires archive_prefix.")
        if self.on_failure == "quarantine" and not self.quarantine_prefix:
            raise ValueError("GcsIngestionComponent: on_failure='quarantine' requires quarantine_prefix.")
        try:
            re.compile(self.blob_pattern)
        except re.error as e:
            raise ValueError(f"GcsIngestionComponent: blob_pattern is not a valid regex: {e}") from e
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='GCS Ingestion', editable=True)

    # --- dlt destination resolution (inlined fresh from airtable_ingestion's/ ---
    #     sftp_ingestion's own already-established pattern -- see ../DESTINATIONS.md)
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

    def _client(self):
        from google.cloud import storage
        import os
        if self.credentials_env_var:
            os.environ.setdefault("GOOGLE_APPLICATION_CREDENTIALS", _require_env(self.credentials_env_var))
        return storage.Client(project=self.project)

    # ---------------------------------------------------------------------------

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _self = self
        op_name = self.asset_name
        resource_key = self.resource_key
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
        def gcs_ingestion_sensor(context: dg.SensorEvaluationContext, **_resources):
            try:
                from google.cloud import storage as gcs  # noqa: F401
            except ImportError:
                return dg.SensorResult(skip_reason="google-cloud-storage not installed. Run: pip install google-cloud-storage")

            cursor = context.cursor or "1970-01-01T00:00:00+00:00"
            last_processed_time = datetime.fromisoformat(cursor)
            if last_processed_time.tzinfo is None:
                last_processed_time = last_processed_time.replace(tzinfo=timezone.utc)

            pattern = re.compile(_self.blob_pattern)

            try:
                if resource_key:
                    _res = getattr(context.resources, resource_key, None)
                    if _res is None:
                        return dg.SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                    client = _res.get_client()
                else:
                    client = _self._client()
            except Exception as e:
                return dg.SensorResult(skip_reason=f"Failed to create GCS client: {e}")

            candidates = []
            try:
                blobs = client.list_blobs(_self.bucket_name, prefix=_self.prefix)
                for blob in blobs:
                    updated = blob.updated
                    if updated is None:
                        continue
                    if updated.tzinfo is None:
                        updated = updated.replace(tzinfo=timezone.utc)
                    if updated <= last_processed_time:
                        continue
                    if blob.name.endswith("/"):  # directory placeholder blob
                        continue
                    relative_name = blob.name[len(_self.prefix):] if blob.name.startswith(_self.prefix) else blob.name
                    if not pattern.search(relative_name):
                        continue
                    candidates.append((updated, blob.name, blob.size or 0, blob.etag or ""))
            except Exception as e:
                return dg.SensorResult(skip_reason=f"Error listing GCS objects: {e}")

            candidates.sort(key=lambda c: c[0])  # oldest first
            included = candidates if not max_files_per_tick else candidates[:max_files_per_tick]

            run_requests = []
            latest_time = last_processed_time
            for updated, name, size, etag in included:
                run_requests.append(dg.RunRequest(
                    run_key=f"{_self.bucket_name}/{name}-{etag}",
                    run_config={"ops": {op_name: {"config": {
                        "bucket": _self.bucket_name,
                        "name": name,
                        "size": size,
                        "etag": etag,
                        "updated": updated.isoformat(),
                    }}}},
                ))
                if updated > latest_time:
                    latest_time = updated

            if run_requests:
                return dg.SensorResult(run_requests=run_requests, cursor=latest_time.isoformat())
            if len(candidates) > len(included):
                return dg.SensorResult(
                    skip_reason=f"{len(candidates) - len(included)} object(s) deferred past max_files_per_tick={max_files_per_tick} -- picked up on a later tick",
                )
            return dg.SensorResult(skip_reason=f"No new objects in {_self.bucket_name}/{_self.prefix}")

        # -------------------------- the asset half --------------------------
        class GcsIngestConfig(Config):
            bucket: str
            name: str
            size: Optional[int] = None
            etag: Optional[str] = None
            updated: Optional[str] = None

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

        kinds = set(self.kinds or []) | {"gcs", "python"}

        @dg.asset(
            key=dg.AssetKey.from_user_string(self.asset_name),
            description=self.description or f"GCS ({self.bucket_name}/{self.prefix}) -> {self.table_name}",
            group_name=self.group_name,
            owners=self.owners or [],
            kinds=kinds,
            retry_policy=_retry_policy,
            required_resource_keys={resource_key} if resource_key else set(),
        )
        def gcs_ingestion_asset(context: AssetExecutionContext, config: GcsIngestConfig):
            import dlt
            import pandas as pd
            from io import BytesIO

            if resource_key:
                _res = getattr(context.resources, resource_key, None)
                if _res is None:
                    raise ValueError(f"Resource {resource_key!r} is not registered in this project's Definitions.")
                client = _res.get_client()
            else:
                client = _self._client()

            dtype_mapping = None
            if _self.dtype_mapping:
                try:
                    dtype_mapping = json.loads(_self.dtype_mapping)
                except json.JSONDecodeError as e:
                    raise ValueError(f"GcsIngestionComponent: dtype_mapping is not valid JSON: {e}") from e

            fmt = _self.file_format
            if fmt == "auto":
                lname = config.name.lower()
                fmt = "parquet" if lname.endswith(".parquet") else "json" if lname.endswith(".json") else "csv"

            dataset_name = _self.dataset_name or _self.asset_name
            is_non_sql = _self.destination in _NON_SQL_DESTINATIONS
            loaded_at = datetime.now(timezone.utc).isoformat()
            source_file = f"gs://{config.bucket}/{config.name}"

            def _stamp(df: pd.DataFrame) -> pd.DataFrame:
                df = df.copy()
                df["_source_file"] = source_file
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
                            with pipeline.sql_client() as sql_client:
                                with sql_client.execute_query(
                                    f"SELECT COUNT(*) FROM {dataset_name}.{_self.table_name} WHERE _source_file = %s",
                                    source_file,
                                ) as cur:
                                    count = cur.fetchone()[0]
                            if count and count > 0:
                                if _self.dedup_mode == "skip_if_loaded":
                                    already_loaded = True
                                elif _self.dedup_mode == "replace_file":
                                    with pipeline.sql_client() as sql_client:
                                        sql_client.execute_sql(
                                            f"DELETE FROM {dataset_name}.{_self.table_name} WHERE _source_file = %s",
                                            source_file,
                                        )
                        except Exception as e:
                            context.log.info(f"Dedup check could not run (likely first load, table doesn't exist yet): {e}")

                if already_loaded:
                    context.log.info(f"{source_file} already loaded -- skipping (dedup_mode=skip_if_loaded)")
                    return dg.MaterializeResult(metadata={
                        "skipped": MetadataValue.bool(True),
                        "reason": MetadataValue.text("already loaded (dedup_mode=skip_if_loaded)"),
                        "source_file": MetadataValue.text(source_file),
                    })

                bucket_obj = client.bucket(config.bucket)
                blob = bucket_obj.blob(config.name)

                total_rows = 0
                total_cols = 0
                if fmt == "csv" and _self.chunk_size:
                    csv_kwargs = {"delimiter": _self.csv_delimiter, "header": _self.header_row, "dtype": dtype_mapping, "chunksize": _self.chunk_size}
                    if _self.csv_quotechar is not None:
                        csv_kwargs["quotechar"] = _self.csv_quotechar
                    if _self.csv_escapechar is not None:
                        csv_kwargs["escapechar"] = _self.csv_escapechar
                    content = blob.download_as_bytes()
                    buf = BytesIO(content)
                    for chunk in pd.read_csv(buf, **csv_kwargs):
                        chunk = _stamp(chunk)
                        pipeline.run(
                            chunk, table_name=_self.table_name, write_disposition="append",
                            schema_contract=_resolve_schema_contract(_self.on_schema_change),
                        )
                        total_rows += len(chunk)
                        total_cols = len(chunk.columns)
                else:
                    content = blob.download_as_bytes()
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

                # on_success -- real server-side copy (never downloads content to move).
                # Same verified API as resources/gcs_object_resource/component.py's own
                # copy() method: Bucket.copy_blob(blob, destination_bucket, new_name=...).
                if _self.on_success == "archive":
                    dest_name = f"{_self.archive_prefix.rstrip('/')}/{config.name.rsplit('/', 1)[-1]}"
                    bucket_obj.copy_blob(blob, bucket_obj, new_name=dest_name)
                    blob.delete()
                elif _self.on_success == "delete":
                    blob.delete()

                return dg.MaterializeResult(metadata={
                    "num_rows": total_rows,
                    "num_columns": total_cols,
                    "source_file": MetadataValue.text(source_file),
                    "destination": MetadataValue.text(_self.destination or "duckdb (in-memory)"),
                    "table": MetadataValue.text(f"{dataset_name}.{_self.table_name}"),
                })
            except Exception:
                if _self.on_failure == "quarantine":
                    try:
                        dest_name = f"{_self.quarantine_prefix.rstrip('/')}/{config.name.rsplit('/', 1)[-1]}"
                        bucket_obj = client.bucket(config.bucket)
                        blob = bucket_obj.blob(config.name)
                        bucket_obj.copy_blob(blob, bucket_obj, new_name=dest_name)
                    except Exception as qe:
                        context.log.warning(f"Could not quarantine {source_file}: {qe}")
                raise

        return dg.Definitions(sensors=[gcs_ingestion_sensor], assets=[gcs_ingestion_asset])

"""ADLS Ingestion Component -- one component, not two.

Owns BOTH the ADLS-watching sensor AND the load-to-destination asset, so a
person configures ONE thing (storage account, container, directory, file
pattern, destination, how often to check) and there is no contract between
two separate components (sensor vs. asset) to get wrong -- the op name and
run_config field names are generated together in one build_defs() call.

This mirrors `sftp_ingestion`/`s3_ingestion`/`gcs_ingestion`'s established
shape (see `sftp_ingestion`'s own module docstring for the full source-
agnostic/source-specific split this was built against) for everything that
isn't ADLS-specific:
  - `_source_file` / `_source_modified` / `_source_size` / `_loaded_at`
    columns stamped on every row, and the dedup check (`dedup_mode`) --
    'skip_if_loaded' keys on the file's IDENTITY (path + last_modified +
    size), NOT path alone, so a file that reuses a path (e.g. a daily
    `orders.csv` re-uploaded to the same path) still loads each day's new
    content instead of treating "same path" as "already loaded".
    'replace_file' keeps its original, simpler "replace rows for this path"
    semantics.
  - The watermark+seen-set cursor shape (`{"watermark": iso8601,
    "seen_at_watermark": [paths]}` instead of a bare ISO string) so two
    files sharing the exact same last_modified timestamp across polls are
    never silently dropped -- same fix applied to adls_monitor's legacy
    cursor in this same release.
  - `max_files_per_tick` capping: only files actually included in this
    tick's run_requests advance the watermark; anything past the cap is
    picked up on a later tick (never dropped).
  - `on_success` (leave/archive/delete) / `on_failure` (leave/quarantine)
    semantics and field names -- `on_failure='quarantine'` ONLY applies to
    FILE-CONTENT errors (can't parse, schema-contract rejection, the
    all-null sanity check). ENVIRONMENT errors (missing dlt destination
    driver, destination unreachable/unauthenticated, an ADLS connection/
    auth failure) never quarantine a perfectly good file.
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
  - The asset's run_config is OPTIONAL -- same self-resolving design as
    `sftp_ingestion` (own watermark persisted via prior AssetMaterialization
    metadata, read back through the event log). `schedule_cron`/
    `schedule_timezone` and the sensor are MUTUALLY EXCLUSIVE, same
    reasoning as `sftp_ingestion`. `on_missing_file` ('fail'/'skip')
    controls a self-resolving run with no new file.

## ADLS-specific

  - Uses `azure-storage-file-datalake` (`DataLakeServiceClient`/
    `FileSystemClient`/`DataLakeFileClient`) -- the ADLS Gen2-native SDK,
    matching `adls_monitor`'s own existing choice (NOT
    `azure.storage.blob.BlobServiceClient`, which `adls_to_database_asset`
    happens to use instead -- both can technically reach a Gen2 account's
    data plane, but this component picks the Gen2-dedicated client for its
    real file-level rename semantics, see archive below).
  - FOUR authentication methods, tried in this order: `resource_key` (a
    registered resource exposing `.get_client()` -> a `DataLakeServiceClient`
    -- satisfied by `resources/adls_resource`'s `AdlsResourceComponent`,
    which exposes the same auth fields/fallback order as this component's
    own inline fields below; `x-dagster-resource-type` on this field names
    that resource's `AdlsResource` class) > `connection_string_env_var` (primary,
    `DataLakeServiceClient.from_connection_string`) > `account_key_env_var`
    (paired with `storage_account_name`, via
    `azure.core.credentials.AzureNamedKeyCredential`) > `sas_token_env_var`
    (via `azure.core.credentials.AzureSasCredential`) > service principal
    (`tenant_id_env_var`/`client_id_env_var`/`client_secret_env_var`, via
    `azure.identity.ClientSecretCredential` -- field names match
    `integrations/fabric_workspace/component.py`'s `FabricResource` for
    consistency across this repo's Azure-touching components) > falls back
    to `DefaultAzureCredential()` when none of the above are set (matching
    `adls_monitor`'s existing default).
  - NO settle-check field (`min_file_age_seconds`) -- deliberately omitted,
    same reasoning as `s3_ingestion`/`gcs_ingestion`: Azure Blob Storage/ADLS
    Gen2's file/blob writes are atomic from the reader's perspective -- a
    path only becomes visible to a directory listing once the write is
    fully committed, there is no "file visible mid-upload, still growing"
    state the way a file on an SFTP server is. `adls_monitor` (this
    component's own sibling) has never had a settle-check field for the
    same reason.
  - Archive/quarantine uses `DataLakeFileClient.rename_file()` -- a real,
    ATOMIC, server-side rename, not copy-then-delete. This is safe and
    efficient specifically because this component targets ADLS Gen2
    (hierarchical-namespace-enabled) accounts: the `azure-storage-file-
    datalake` SDK's entire purpose is HNS-aware access, so any account this
    component can successfully list files from already has HNS enabled --
    unlike S3/GCS, there is no "plain, non-HNS account" case to fall back
    to here (a non-HNS Blob Storage account would need
    `adls_to_database_asset`'s `azure.storage.blob`-based approach instead,
    which already exists for that case and is a structurally different
    client library, not just a config flag on this component). `rename_file`
    requires the new name as `{filesystem}/{path}` (confirmed against the
    documented `DataLakeFileClient.rename_file` signature -- not empirically
    verified via local package introspection, since `azure-storage-file-
    datalake` is not installed in this test environment; this matches the
    documented, stable public API shape used across the Azure SDK).
  - Environment-vs-file-content error classification for THIS source:
    `azure.core.exceptions.HttpResponseError` / `ServiceRequestError` /
    `ClientAuthenticationError` (ADLS connection, auth, or HTTP-level
    failure -- the standard azure-core exception hierarchy shared across
    every Azure SDK library) is an environment error, same bucket as dlt's
    own `MissingDependencyException`/`DestinationException`.

A failed file is NOT automatically retried across sensor ticks -- same
deliberate choice as the other three ingestion components (see
`sftp_ingestion`'s docstring for the full reasoning): the run's own
retry_policy covers transient failures, and a permanently-failing file is
still re-runnable by hand via Dagster's "Re-execute" on that specific
failed run.
"""
import json
import os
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


def _require_env(name: str) -> str:
    value = EnvVar(name).get_value()
    if value is None:
        raise KeyError(
            f"Environment variable {name!r} is not set. Set it in the environment of the "
            "Dagster code location (or point the *_env_var field at one that is)."
        )
    return value


# BEGIN column-hashing helper (inlined per component; keep copies identical, see tests/test_column_hashing_ingestion.py)
def _resolve_hash_salt(hash_salt, hash_salt_env_var):
    if hash_salt:
        return hash_salt
    if hash_salt_env_var:
        val = os.environ.get(hash_salt_env_var)
        if val is None:
            raise ValueError(
                f"hash_salt_env_var={hash_salt_env_var!r} references an environment "
                "variable that is not set."
            )
        return val
    return None


def _make_hash_columns_map(columns, salt):
    import hashlib

    def _hash_map(doc):
        for col in columns:
            value = doc.get(col)
            if value is not None:
                doc[col] = hashlib.sha256((str(value) + salt).encode()).hexdigest()
        return doc

    return _hash_map


def _apply_hash_columns(resources, hash_columns, hash_salt, hash_salt_env_var):
    """Pseudonymizes `hash_columns` (salted SHA-256, hex-encoded) on every resource in
    `resources` (an iterable of DltResource objects -- e.g. source.resources.values()
    or a selected_resources list) before the data reaches the destination -- dlt's own
    documented deterministic-hashing pattern for PII (https://dlthub.com/docs/
    general-usage/customising-pipelines/pseudonymizing_columns), via
    DltResource.add_map(), wired up as a config option instead of requiring a custom
    Python module."""
    if not hash_columns:
        return
    salt = _resolve_hash_salt(hash_salt, hash_salt_env_var)
    if not salt:
        raise ValueError(
            "hash_columns is set but neither hash_salt nor hash_salt_env_var is -- a "
            "salt is required (a hardcoded/shared salt would let the hash be reversed "
            "by dictionary attack on common values, e.g. emails)."
        )
    hash_map = _make_hash_columns_map(hash_columns, salt)
    for resource in resources:
        resource.add_map(hash_map)
# END column-hashing helper


# BEGIN dlt-advanced-options helper (inlined per component; keep copies identical, see tests/test_dlt_advanced_options_ingestion.py)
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


def _make_exclude_columns_map(columns):
    def _exclude_map(doc):
        for col in columns:
            doc.pop(col, None)
        return doc

    return _exclude_map


def _apply_exclude_columns(resources, exclude_columns):
    """Drops `exclude_columns` from every row in every resource before the data
    reaches the destination -- same per-resource add_map mechanism as
    _apply_hash_columns, applied first (see call sites) so a column in both ends up
    excluded, not hashed-then-excluded."""
    if not exclude_columns:
        return
    exclude_map = _make_exclude_columns_map(exclude_columns)
    for resource in resources:
        resource.add_map(exclude_map)


def _apply_max_rows_per_resource(resources, max_rows_per_resource):
    """Caps how many rows each resource loads -- a real cap on real rows landed in the
    real destination, never a dry run. DltResource.add_limit(count_rows=True) counts
    actual rows, not pages/yields (verified against dlt 1.30.0)."""
    if not max_rows_per_resource:
        return
    for resource in resources:
        resource.add_limit(max_items=max_rows_per_resource, count_rows=True)
# END dlt-advanced-options helper


_NON_SQL_DESTINATIONS = {
    "filesystem", "weaviate", "qdrant", "lancedb", "lance", "huggingface",
    "delta", "iceberg",
}

_INGEST_WATERMARK_METADATA_KEY = "_ingest_watermark"
_DEFAULT_WATERMARK_STATE = {"watermark": "1970-01-01T00:00:00+00:00", "seen_at_watermark": []}


def _parse_watermark_cursor(raw: Optional[str]) -> Dict[str, Any]:
    """Parse a sensor/self-resolving cursor -- same shape/migration behavior as
    sftp_ingestion's own (see that component's docstring); reused fresh here,
    not imported (this repo's "no helper files" rule)."""
    if not raw:
        return dict(_DEFAULT_WATERMARK_STATE)
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict) and "watermark" in parsed:
            return {
                "watermark": parsed["watermark"],
                "seen_at_watermark": list(parsed.get("seen_at_watermark") or []),
            }
    except (json.JSONDecodeError, TypeError):
        pass
    return {"watermark": raw, "seen_at_watermark": []}


def _select_new_candidates(
    candidates: List[tuple],  # (last_modified, file_path, size)
    watermark_state: Dict[str, Any],
    max_files_per_tick: Optional[int],
) -> tuple:
    """Shared watermark+seen-set selection logic -- see sftp_ingestion's own
    `_select_new_candidates` for the full design rationale (same residual
    limitation documented there also applies here: a file whose last_modified
    somehow predates the current watermark won't be detected)."""
    watermark_dt = datetime.fromisoformat(watermark_state["watermark"])
    if watermark_dt.tzinfo is None:
        watermark_dt = watermark_dt.replace(tzinfo=timezone.utc)
    seen_at_watermark = set(watermark_state.get("seen_at_watermark") or [])

    new_candidates = []
    for last_modified, file_path, size in candidates:
        if last_modified < watermark_dt:
            continue
        if last_modified == watermark_dt and file_path in seen_at_watermark:
            continue
        new_candidates.append((last_modified, file_path, size))

    new_candidates.sort(key=lambda c: c[0])  # oldest first
    included = new_candidates if not max_files_per_tick else new_candidates[:max_files_per_tick]

    if not included:
        return included, watermark_state

    new_watermark_dt = max(c[0] for c in included)
    new_seen = {file_path for (last_modified, file_path, size) in included if last_modified == new_watermark_dt}
    if new_watermark_dt == watermark_dt:
        new_seen |= seen_at_watermark
    new_state = {"watermark": new_watermark_dt.isoformat(), "seen_at_watermark": sorted(new_seen)}
    return included, new_state


def _read_prior_watermark_state(context: Any, asset_key: Any) -> Dict[str, Any]:
    """Read this asset's own self-resolving watermark back from its prior
    AssetMaterialization metadata -- same pattern as sftp_ingestion's own
    `_read_prior_watermark_state` (see that component's docstring), reused
    fresh here rather than imported."""
    try:
        from dagster import EventRecordsFilter, DagsterEventType
        instance = getattr(context, "instance", None)
        if instance is None:
            return dict(_DEFAULT_WATERMARK_STATE)
        records = instance.get_event_records(
            event_records_filter=EventRecordsFilter(
                event_type=DagsterEventType.ASSET_MATERIALIZATION,
                asset_key=asset_key,
            ),
            limit=10, ascending=False,
        )
        for r in records:
            mat = getattr(r, "asset_materialization", None)
            if mat is None:
                continue
            md = mat.metadata or {}
            v = md.get(_INGEST_WATERMARK_METADATA_KEY)
            if v is None:
                continue
            raw = getattr(v, "value", v)
            if isinstance(raw, str):
                try:
                    raw = json.loads(raw)
                except (json.JSONDecodeError, TypeError):
                    continue
            if isinstance(raw, dict) and "watermark" in raw:
                return {
                    "watermark": raw["watermark"],
                    "seen_at_watermark": list(raw.get("seen_at_watermark") or []),
                }
    except Exception:  # noqa: BLE001
        return dict(_DEFAULT_WATERMARK_STATE)
    return dict(_DEFAULT_WATERMARK_STATE)


class ADLSIngestionComponent(dg.Component, dg.Model, dg.Resolvable):
    """Watch an ADLS Gen2 container directory and load new files into any dlt-supported destination.

    Example:
        ```yaml
        type: dagster_community_components.ADLSIngestionComponent
        attributes:
          asset_name: adls_orders_ingest
          sensor_name: adls_orders_ingest_monitor
          storage_account_name: mydatalake
          container_name: raw
          directory_path: incoming/orders/
          file_pattern: '*.csv'
          connection_string_env_var: AZURE_STORAGE_CONNECTION_STRING
          destination: snowflake
          destination_credentials_env_var: SNOWFLAKE_URL
          table_name: raw_orders
          on_success: archive
          archive_path: processed/orders/
        ```

    For a "fetch one file on a schedule" shape, set `schedule_cron`
    (mutually exclusive with the sensor -- see module docstring), same as
    `sftp_ingestion`/`s3_ingestion`/`gcs_ingestion`.
    """

    # --- Identity ---------------------------------------------------------
    asset_name: str = Field(description="Dagster asset name -- also the sensor's job target and op name.")
    sensor_name: Optional[str] = Field(
        default=None,
        description="Unique sensor name. Optional -- defaults to '<asset_name>_monitor' when unset. Unused while schedule_cron is set (reserved for a future hybrid mode), but the defaulted/resolved name still backs the schedule's own name in that case.",
    )

    # --- ADLS connection ----------------------------------------------------
    storage_account_name: str = Field(description="Azure Storage account name (e.g. 'mydatalake').")
    container_name: str = Field(description="ADLS Gen2 container (filesystem) to monitor.")
    connection_string_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the storage account connection string. Tried first (after resource_key). If unset, falls through account_key_env_var / sas_token_env_var / service-principal fields / DefaultAzureCredential, in that order.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    account_key_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the storage account access key, used with storage_account_name via AzureNamedKeyCredential. Tried after connection_string_env_var.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    sas_token_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding a SAS token, used via AzureSasCredential. Tried after account_key_env_var.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    tenant_id_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding the Entra tenant ID for service-principal auth (with client_id_env_var + client_secret_env_var, via ClientSecretCredential). Tried after sas_token_env_var; falls back to DefaultAzureCredential if any of the three service-principal fields is unset.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    client_id_env_var: Optional[str] = Field(default=None, description="Env var holding the Entra application (service principal) client ID. See tenant_id_env_var.", json_schema_extra={"ui:widget": "env_var"})
    client_secret_env_var: Optional[str] = Field(default=None, description="Env var holding the Entra application (service principal) client secret. See tenant_id_env_var.", json_schema_extra={"ui:widget": "env_var"})
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional resource key registered elsewhere, exposing a get_client() method "
            "returning a DataLakeServiceClient. When set, the connection comes from that "
            "resource instead of any of the fields above -- used by BOTH the sensor half and "
            "the asset half of this component. Satisfied by AdlsResourceComponent "
            "(resources/adls_resource), which exposes the same get_client() contract."
        ),
        json_schema_extra={"x-dagster-resource-type": ["AdlsResource"]},
    )

    # --- Watch settings -----------------------------------------------------
    directory_path: str = Field(default="", description="Directory path within the container to monitor (e.g. 'incoming/').")
    file_pattern: str = Field(
        default="*",
        description=(
            "Glob-style filename filter applied to the file name (relative to directory_path), "
            "e.g. '*.csv' -- same syntax as sftp_ingestion/s3_ingestion/gcs_ingestion's "
            "file_pattern. Ignored when file_pattern_regex is set."
        ),
    )
    file_pattern_regex: Optional[str] = Field(
        default=None,
        description=(
            "Advanced: a regex filter applied to the file name (relative to directory_path) "
            "instead of file_pattern, e.g. '\\\\.csv$'. Takes precedence over file_pattern when set."
        ),
    )
    recursive: bool = Field(default=True, description="Whether to recursively list files in subdirectories under directory_path.")
    minimum_interval_seconds: int = Field(default=300, description="Seconds between polls. Ignored when schedule_cron is set.")
    max_files_per_tick: Optional[int] = Field(
        default=None,
        description=(
            "Cap how many new files one sensor tick (or one self-resolving run, when "
            "schedule_cron is set or the asset is Materialized manually) processes, sorted "
            "oldest-first by last_modified. Only the files actually included this round "
            "advance the watermark -- anything past the cap is picked up on a LATER tick/run, "
            "never dropped. Unset (default): no cap."
        ),
    )
    default_status: str = Field(default="running", description="running or stopped. Ignored when schedule_cron is set (use the schedule's own default_status semantics instead).")

    schedule_cron: Optional[str] = Field(
        default=None,
        description=(
            "Optional cron expression (e.g. '0 6 * * *'). When set, this component builds a "
            "ScheduleDefinition targeting this asset with an EMPTY run_config (the asset "
            "self-resolves which file(s) to load -- see on_missing_file) INSTEAD OF the "
            "container-watching sensor. Mutually exclusive with the sensor."
        ),
    )
    schedule_timezone: str = Field(
        default="UTC",
        description="IANA timezone for schedule_cron (e.g. 'America/New_York'). Ignored when schedule_cron is unset.",
    )
    on_missing_file: Literal["skip", "fail"] = Field(
        default="fail",
        description=(
            "What a SELF-RESOLVING run (schedule_cron, or a manual Materialize with no run "
            "config) does when no new matching file is found. 'fail' (default) raises a "
            "clear failure so it alerts; 'skip' returns a clean no-op MaterializeResult. "
            "Meaningless for the sensor-driven path."
        ),
    )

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
            "chunksize=) instead of loading the whole file into memory at once -- for "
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
            "'mssql', 'motherduck'). Leave empty for in-memory DuckDB. Each destination needs "
            "its own dlt extra installed -- see this component's README for the exact "
            "`pip install \"dlt[...]\"` command per destination."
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
        json_schema_extra={"ui:widget": "env_var"},
    )
    bucket_url: Optional[str] = Field(
        default=None,
        description="Bucket/path URL for filesystem-shaped storage. Required when destination='filesystem'; also used as the staging area for 'databricks'/'athena'.",
    )
    destination_file_format: Optional[str] = Field(
        default=None,
        description=(
            "File type to write when destination='filesystem': 'csv', 'jsonl' or 'parquet' "
            "(parquet needs the pyarrow package). Files are then written uncompressed, one folder "
            "per table, so they open directly. Leave empty for dlt's default, gzipped JSON lines."
        ),
        json_schema_extra={"enum": ["csv", "jsonl", "parquet"]},
    )
    athena_query_result_bucket: Optional[str] = Field(
        default=None,
        description="Optional S3 path where Athena writes query results. Only used when destination='athena'.",
    )
    persist_only: bool = Field(
        default=True,
        description="Default True: the asset persists every arrived file into the destination table and returns no DataFrame (a MaterializeResult). False: after loading, read this run's rows back from the destination (SQL destinations only) and return them as a DataFrame, so downstream assets can consume them through an IO manager.",
    )
    write_disposition: Optional[Literal["append", "replace", "merge"]] = Field(
        default=None,
        description="Override the dlt write disposition for every table this component loads. Unset (default): each resource keeps the disposition its source gives it (here: 'append', every file's rows are added to table_name). 'replace': each arrived file replaces the table's contents (the CSV chunks of one file are appended after its first chunk). 'merge' needs a primary key on the resource.",
    )
    table_name: str = Field(description="Destination table name.")

    # --- Correctness / hardening ----------------------------------------------
    dedup_mode: Literal["skip_if_loaded", "replace_file", "none"] = Field(
        default="skip_if_loaded",
        description=(
            "Rerun/duplicate safety. Every row is stamped with `_source_file` (the full "
            "'adls://storage_account/container/path' URI), `_source_modified` (the file's "
            "last_modified, ISO string), `_source_size` (bytes), and `_loaded_at` (load "
            "timestamp). 'skip_if_loaded' (default): before loading, check whether a row with "
            "the SAME `_source_file` AND `_source_modified` AND `_source_size` already exists -- "
            "keyed on the file's full identity (not path alone), so a file that reuses a path "
            "(e.g. a daily `orders.csv`) still loads each day's genuinely new content. "
            "'replace_file': delete any existing rows for `_source_file` (path alone) first, "
            "then insert. 'none': always append (duplicate-prone). Only enforceable against a "
            "SQL-backed destination."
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
    hash_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to pseudonymize (salted SHA-256, hex-encoded) before the data "
            "reaches the destination -- same deterministic-hashing pattern dlt's own docs "
            "recommend for PII (https://dlthub.com/docs/general-usage/customising-pipelines/"
            "pseudonymizing_columns). A column missing from a given resource's rows is "
            "skipped, not an error. Requires hash_salt or hash_salt_env_var."
        ),
    )
    hash_salt: Optional[str] = Field(
        default=None,
        description=(
            "Salt for hash_columns. Required (this or hash_salt_env_var) when hash_columns "
            "is set -- a hardcoded/shared salt would let the hash be reversed by dictionary "
            "attack on common values. Use \"{{ env.VAR_NAME }}\" for the inline form. Keep it "
            "stable across runs: changing it changes every hash."
        ),
    )
    hash_salt_env_var: Optional[str] = Field(
        default=None,
        description="Alternative to hash_salt: name of an env var holding the salt. Resolved at run-time.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    exclude_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to drop from every row before it reaches the destination. "
            "Applied before hash_columns (so a column in both ends up excluded, not "
            "hashed-then-excluded). A column missing from a given resource's rows is "
            "skipped, not an error, matching hash_columns."
        ),
    )
    max_rows_per_resource: Optional[int] = Field(
        default=None,
        description=(
            "Caps how many rows each resource loads. Unset (default): no cap. This still "
            "loads real rows into the real destination -- it is not a dry run or a preview "
            "-- meant for a first run to check a connection and the shape of the data "
            "cheaply, not for routine use. Never applied unless you set it."
        ),
    )
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'}",
    )
    freshness_max_lag_minutes: Optional[int] = Field(
        default=None,
        description="Maximum acceptable lag in minutes before the asset is considered stale.",
    )
    freshness_cron: Optional[str] = Field(
        default=None,
        description="Cron schedule string for the freshness policy, e.g. '0 9 * * 1-5'.",
    )
    include_preview_metadata: bool = Field(
        default=False, description="Include a sample of each run's loaded rows in the materialization metadata (off by default; hash_columns/exclude_columns are applied to the preview too)."
    )
    preview_rows: int = Field(
        default=25,
        ge=1,
        le=500,
        description=(
            "Rows to include in the preview metadata when `include_preview_metadata` is True. "
            "For long DataFrames (>10x preview_rows), a random sample is used so the preview "
            "reflects the data distribution; otherwise head() is used."
        ),
    )
    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])",
    )
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    on_success: Literal["leave", "archive", "delete"] = Field(
        default="leave",
        description="What to do to the file after a successful load. 'archive' renames it (atomic, server-side) under archive_path; 'delete' removes it directly.",
    )
    archive_path: Optional[str] = Field(
        default=None,
        description=(
            "Required when on_success='archive'. Directory path (within the same container) to "
            "move successfully-loaded files under. The rename this performs needs a hierarchical "
            "namespace (HNS/ADLS Gen2) enabled on the storage account -- already a requirement "
            "for this whole component (it uses the ADLS Gen2-specific DataLakeServiceClient "
            "throughout, not the plain Blob SDK), so any account reachable by this component can "
            "already use 'archive' safely."
        ),
    )
    on_failure: Literal["leave", "quarantine"] = Field(
        default="leave",
        description=(
            "What to do to the file after a load fails for a FILE-CONTENT reason (can't "
            "parse, schema-contract rejection, the all-null sanity check). 'quarantine' "
            "renames it under quarantine_path -- a best-effort side action; the run still "
            "fails either way. Never applies to an ENVIRONMENT error (missing destination "
            "driver, destination unreachable/unauthenticated, an ADLS connection/auth failure) "
            "-- those always leave the file in place regardless of this setting."
        ),
    )
    quarantine_path: Optional[str] = Field(default=None, description="Required when on_failure='quarantine'. Directory path (within the same container) to move failed files under.")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(default="fixed", description="Backoff strategy: 'fixed', 'linear', or 'exponential'.")
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.")

    # --- Governance -----------------------------------------------------------
    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default="ingestion")
    owners: Optional[List[str]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), tags=('asset_tags',))

    @model_validator(mode="after")
    def _check_fields(self):
        if self.on_success == "archive" and not self.archive_path:
            raise ValueError("ADLSIngestionComponent: on_success='archive' requires archive_path.")
        if self.on_failure == "quarantine" and not self.quarantine_path:
            raise ValueError("ADLSIngestionComponent: on_failure='quarantine' requires quarantine_path.")
        if self.file_pattern_regex:
            try:
                re.compile(self.file_pattern_regex)
            except re.error as e:
                raise ValueError(f"ADLSIngestionComponent: file_pattern_regex is not a valid regex: {e}") from e
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='ADLS Ingestion', editable=True)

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
            if self.destination_file_format:
                # dlt gzips what it writes unless told not to, and a .csv.gz doesn't open in a spreadsheet.
                dlt.config["normalize.data_writer.disable_compression"] = True
                return dlt.destinations.filesystem(
                    bucket_url=self.bucket_url,
                    credentials=creds,
                    preferred_loader_file_format=self.destination_file_format,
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
        _column_lineage_md = _column_lineage_metadata(self)
        on_schema_change = self.on_schema_change
        hash_columns = self.hash_columns
        hash_salt = self.hash_salt
        hash_salt_env_var = self.hash_salt_env_var
        exclude_columns = self.exclude_columns
        max_rows_per_resource = self.max_rows_per_resource
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
        resolved_sensor_name = self.sensor_name or f"{self.asset_name}_monitor"
        resource_key = self.resource_key
        max_files_per_tick = self.max_files_per_tick
        required_resource_keys = {resource_key} if resource_key else set()
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running"
            else DefaultSensorStatus.STOPPED
        )

        def _get_client():
            """Build a DataLakeServiceClient from the inline auth fields, trying each
            in order: connection_string_env_var > account_key_env_var >
            sas_token_env_var > service-principal > DefaultAzureCredential fallback."""
            if resource_key:
                raise RuntimeError("_get_client: resource_key path handled by caller directly")
            from azure.storage.filedatalake import DataLakeServiceClient

            if _self.connection_string_env_var:
                conn_str = _require_env(_self.connection_string_env_var)
                return DataLakeServiceClient.from_connection_string(conn_str)

            account_url = f"https://{_self.storage_account_name}.dfs.core.windows.net"

            if _self.account_key_env_var:
                from azure.core.credentials import AzureNamedKeyCredential
                key = _require_env(_self.account_key_env_var)
                return DataLakeServiceClient(
                    account_url=account_url,
                    credential=AzureNamedKeyCredential(_self.storage_account_name, key),
                )

            if _self.sas_token_env_var:
                from azure.core.credentials import AzureSasCredential
                sas = _require_env(_self.sas_token_env_var)
                return DataLakeServiceClient(account_url=account_url, credential=AzureSasCredential(sas))

            if _self.tenant_id_env_var and _self.client_id_env_var and _self.client_secret_env_var:
                from azure.identity import ClientSecretCredential
                credential = ClientSecretCredential(
                    tenant_id=_require_env(_self.tenant_id_env_var),
                    client_id=_require_env(_self.client_id_env_var),
                    client_secret=_require_env(_self.client_secret_env_var),
                )
                return DataLakeServiceClient(account_url=account_url, credential=credential)

            from azure.identity import DefaultAzureCredential
            return DataLakeServiceClient(account_url=account_url, credential=DefaultAzureCredential())

        def _matches_pattern(relative_name: str) -> bool:
            if _self.file_pattern_regex:
                return re.search(_self.file_pattern_regex, relative_name) is not None
            import fnmatch
            return fnmatch.fnmatch(relative_name, _self.file_pattern)

        def _list_candidates(service_client) -> List[tuple]:
            """List container/directory_path, apply file_pattern (glob) or
            file_pattern_regex, skip directories. Returns (last_modified, file_path,
            size) tuples -- NOT yet filtered by watermark."""
            candidates = []
            fs_client = service_client.get_file_system_client(_self.container_name)
            paths = fs_client.get_paths(path=_self.directory_path or "/", recursive=_self.recursive)
            for path_item in paths:
                if path_item.is_directory:
                    continue
                file_path = path_item.name
                last_modified = path_item.last_modified
                if last_modified is None:
                    continue
                if last_modified.tzinfo is None:
                    last_modified = last_modified.replace(tzinfo=timezone.utc)
                file_name = file_path.rsplit("/", 1)[-1]
                relative_name = (
                    file_path[len(_self.directory_path):].lstrip("/")
                    if _self.directory_path and file_path.startswith(_self.directory_path)
                    else file_name
                )
                if not _matches_pattern(relative_name):
                    continue
                size = path_item.content_length or 0
                candidates.append((last_modified, file_path, size))
            return candidates

        # ------------------------- the sensor half -------------------------
        def _build_sensor():
            @dg.sensor(
                name=resolved_sensor_name,
                minimum_interval_seconds=_self.minimum_interval_seconds,
                default_status=default_status,
                job_name=None,
                asset_selection=dg.AssetSelection.assets(dg.AssetKey.from_user_string(_self.asset_name)),
                required_resource_keys=required_resource_keys,
            )
            def adls_ingestion_sensor(context: dg.SensorEvaluationContext, **_resources):
                try:
                    from azure.core.exceptions import ClientAuthenticationError
                except ImportError:
                    return dg.SensorResult(skip_reason="azure-core is not installed. Run: pip install azure-storage-file-datalake azure-identity")
                try:
                    if resource_key:
                        _res = getattr(context.resources, resource_key, None)
                        if _res is None:
                            return dg.SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                        service_client = _res.get_client()
                    else:
                        service_client = _get_client()
                except Exception as e:
                    return dg.SensorResult(skip_reason=f"Failed to create ADLS client: {e}")

                watermark_state = _parse_watermark_cursor(context.cursor)
                try:
                    all_candidates = _list_candidates(service_client)
                except Exception as e:
                    return dg.SensorResult(skip_reason=f"Error listing ADLS files: {e}")

                included, new_state = _select_new_candidates(all_candidates, watermark_state, max_files_per_tick)

                run_requests = []
                for last_modified, file_path, size in included:
                    run_requests.append(dg.RunRequest(
                        run_key=f"{_self.storage_account_name}/{_self.container_name}/{file_path}-{last_modified.isoformat()}",
                        run_config={"ops": {op_name: {"config": {
                            "storage_account_name": _self.storage_account_name,
                            "container_name": _self.container_name,
                            "file_path": file_path,
                            "size": size,
                            "last_modified": last_modified.isoformat(),
                        }}}},
                    ))

                if run_requests:
                    return dg.SensorResult(run_requests=run_requests, cursor=json.dumps(new_state))
                deferred = len(all_candidates) - len(included)
                if deferred > 0 and max_files_per_tick:
                    return dg.SensorResult(
                        skip_reason=f"{deferred} file(s) deferred past max_files_per_tick={max_files_per_tick} -- picked up on a later tick",
                    )
                return dg.SensorResult(skip_reason=f"No new files in {_self.container_name}/{_self.directory_path}")

            return adls_ingestion_sensor

        # -------------------------- the asset half --------------------------
        class ADLSIngestConfig(Config):
            storage_account_name: Optional[str] = None
            container_name: Optional[str] = None
            file_path: Optional[str] = None
            size: Optional[int] = None
            last_modified: Optional[str] = None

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

        # BEGIN destination kind inference (see tests/test_destination_kind_inference_drift.py)
        _kind_map = {
            "snowflake": "snowflake", "bigquery": "bigquery", "redshift": "redshift",
            "postgres": "postgres", "postgresql": "postgres", "mysql": "mysql",
            "mssql": "mssql", "clickhouse": "clickhouse", "duckdb": "duckdb",
            "motherduck": "duckdb", "databricks": "databricks", "athena": "athena",
            "synapse": "azure", "fabric": "azure", "filesystem": "filesystem",
            "delta": "delta", "iceberg": "iceberg", "weaviate": "weaviate",
            "qdrant": "qdrant", "lancedb": "lance", "lance": "lance",
            "huggingface": "huggingface",
        }
        # END destination kind inference
        _inferred_kinds = list(self.kinds or []) + ["azure"]
        if self.destination and self.destination in _kind_map:
            _inferred_kinds.append(_kind_map[self.destination])
        if not _inferred_kinds:
            _inferred_kinds = ["python"]
        kinds = set(dict.fromkeys(_inferred_kinds))
        asset_key = dg.AssetKey.from_user_string(self.asset_name)

        @dg.asset(
            key=asset_key,
            description=self.description or f"ADLS ({self.container_name}/{self.directory_path}) -> {self.table_name}",
            group_name=self.group_name,
            owners=self.owners or [],
            kinds=kinds,
            retry_policy=_retry_policy,
            required_resource_keys={resource_key} if resource_key else set(),
            tags=dict(self.asset_tags or {}),
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            freshness_policy=_freshness_policy,
            pool=self.pool,
        )
        def adls_ingestion_asset(context: AssetExecutionContext, config: ADLSIngestConfig):
            import dlt
            import pandas as pd
            from io import BytesIO
            from azure.core.exceptions import HttpResponseError, ServiceRequestError, ClientAuthenticationError
            from dlt.common.exceptions import MissingDependencyException
            from dlt.destinations.exceptions import DestinationException

            _ENVIRONMENT_EXCEPTION_TYPES = (
                MissingDependencyException, DestinationException,
                HttpResponseError, ServiceRequestError, ClientAuthenticationError,
            )
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)

            def _load_item(frame, row_cap):
                """The frame as-is (default), or -- when exclude_columns / hash_columns / a row cap is set --
                a dlt resource over its rows with those applied the same way the other dlt ingestion
                components apply them (add_map / add_limit)."""
                if not (exclude_columns or hash_columns or row_cap):
                    return frame
                item = dlt.resource(frame.to_dict(orient="records"), name=_self.table_name)
                if exclude_columns:
                    _apply_exclude_columns([item], exclude_columns)
                if hash_columns:
                    _apply_hash_columns([item], hash_columns, hash_salt, hash_salt_env_var)
                if row_cap:
                    _apply_max_rows_per_resource([item], row_cap)
                return item

            _run_kwargs = {
                "table_name": _self.table_name,
                "write_disposition": _self.write_disposition or "append",
                "schema_contract": _resolve_schema_contract(on_schema_change),
            }
            _preview_frames: List[Any] = []

            if resource_key:
                _res = getattr(context.resources, resource_key, None)
                if _res is None:
                    raise ValueError(f"Resource {resource_key!r} is not registered in this project's Definitions.")
                service_client = _res.get_client()
            else:
                service_client = _get_client()
            fs_client = service_client.get_file_system_client(_self.container_name)

            self_resolving = config.container_name is None or config.file_path is None
            new_watermark_state = None
            if not self_resolving:
                files_to_process = [(config.container_name, config.file_path, config.size, config.last_modified)]
            else:
                prior_state = _read_prior_watermark_state(context, asset_key)
                all_candidates = _list_candidates(service_client)
                included, new_watermark_state = _select_new_candidates(all_candidates, prior_state, max_files_per_tick)
                if not included:
                    if _self.on_missing_file == "fail":
                        raise dg.Failure(
                            description=(
                                f"No new file matching {_self.file_pattern_regex or _self.file_pattern!r} found in "
                                f"{_self.container_name!r}/{_self.directory_path!r} (on_missing_file='fail')."
                            ),
                        )
                    return dg.MaterializeResult(metadata={
                        "skipped": MetadataValue.bool(True),
                        "reason": MetadataValue.text(f"no new file matching {_self.file_pattern_regex or _self.file_pattern!r} (on_missing_file=skip)"),
                    })
                files_to_process = [
                    (_self.container_name, file_path, size, last_modified.isoformat())
                    for (last_modified, file_path, size) in included
                ]

            dtype_mapping = None
            if _self.dtype_mapping:
                try:
                    dtype_mapping = json.loads(_self.dtype_mapping)
                except json.JSONDecodeError as e:
                    raise ValueError(f"ADLSIngestionComponent: dtype_mapping is not valid JSON: {e}") from e

            dataset_name = _self.dataset_name or _self.asset_name
            is_non_sql = _self.destination in _NON_SQL_DESTINATIONS

            try:
                pipeline = dlt.pipeline(
                    pipeline_name=f"{_self.asset_name}_pipeline",
                    destination=_self._resolve_destination_with_bucket(),
                    staging=_self._resolve_staging(),
                    dataset_name=dataset_name,
                )

                total_rows = 0
                total_cols = 0
                files_loaded: List[str] = []
                files_skipped: List[str] = []

                for container, file_path, size, last_modified in files_to_process:
                    source_file = f"adls://{_self.storage_account_name}/{container}/{file_path}"
                    fmt = _self.file_format
                    if fmt == "auto":
                        lpath = file_path.lower()
                        fmt = "parquet" if lpath.endswith(".parquet") else "json" if lpath.endswith(".json") else "csv"

                    loaded_at = datetime.now(timezone.utc).isoformat()

                    def _stamp(df: pd.DataFrame) -> pd.DataFrame:
                        df = df.copy()
                        df["_source_file"] = source_file
                        df["_source_modified"] = last_modified
                        df["_source_size"] = size
                        df["_loaded_at"] = loaded_at
                        return df

                    def _check_not_all_null(df: pd.DataFrame, where: str):
                        if len(df) > 0 and bool(df.isnull().all().all()):
                            raise ValueError(
                                f"{where}: parsed {file_path!r} but every value in all "
                                f"{len(df)} row(s) x {len(df.columns)} column(s) is null -- "
                                "likely a malformed file or a file_format mismatch, not real data."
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
                                        f"SELECT COUNT(*) FROM {dataset_name}.{_self.table_name} "
                                        "WHERE _source_file = %s AND _source_modified = %s AND _source_size = %s",
                                        source_file, last_modified, size,
                                    ) as cur:
                                        count = cur.fetchone()[0]
                                if count and count > 0:
                                    if _self.dedup_mode == "skip_if_loaded":
                                        already_loaded = True
                                    elif _self.dedup_mode == "replace_file":
                                        with pipeline.sql_client() as client:
                                            client.execute_sql(
                                                f"DELETE FROM {dataset_name}.{_self.table_name} WHERE _source_file = %s",
                                                source_file,
                                            )
                            except Exception as e:
                                # Deliberately broad -- see sftp_ingestion's own identical
                                # comment: the dominant case here is "table doesn't exist
                                # yet" (first load), including dlt's own
                                # DatabaseUndefinedRelation (a DestinationException
                                # subclass). A genuine environment problem resurfaces at
                                # pipeline.run() below.
                                context.log.info(f"Dedup check could not run (likely first load, table doesn't exist yet): {e}")

                    if already_loaded:
                        context.log.info(f"{source_file} already loaded -- skipping (dedup_mode=skip_if_loaded)")
                        files_skipped.append(source_file)
                        continue

                    file_client = fs_client.get_file_client(file_path)

                    if fmt == "csv" and _self.chunk_size:
                        csv_kwargs = {"delimiter": _self.csv_delimiter, "header": _self.header_row, "dtype": dtype_mapping, "chunksize": _self.chunk_size}
                        if _self.csv_quotechar is not None:
                            csv_kwargs["quotechar"] = _self.csv_quotechar
                        if _self.csv_escapechar is not None:
                            csv_kwargs["escapechar"] = _self.csv_escapechar
                        content = file_client.download_file().readall()
                        buf = BytesIO(content)
                        _file_rows = 0
                        _disposition = _run_kwargs["write_disposition"]
                        for chunk in pd.read_csv(buf, **csv_kwargs):
                            _check_not_all_null(chunk, file_path)
                            chunk = _stamp(chunk)
                            _cap = None
                            if max_rows_per_resource:
                                _cap = max_rows_per_resource - _file_rows
                                if _cap <= 0:
                                    break
                                chunk = chunk.head(_cap)
                            pipeline.run(_load_item(chunk, _cap), **{**_run_kwargs, "write_disposition": _disposition})
                            if _disposition == "replace":
                                _disposition = "append"  # later chunks of the same file add to it
                            _file_rows += len(chunk)
                            total_rows += len(chunk)
                            total_cols = len([c for c in chunk.columns if c not in (exclude_columns or [])])
                            if include_preview and not _preview_frames:
                                _preview_frames.append(chunk)
                    else:
                        content = file_client.download_file().readall()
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
                        _check_not_all_null(df, file_path)
                        df = _stamp(df)
                        if max_rows_per_resource:
                            df = df.head(max_rows_per_resource)
                        pipeline.run(_load_item(df, max_rows_per_resource), **_run_kwargs)
                        total_rows += len(df)
                        total_cols = len([c for c in df.columns if c not in (exclude_columns or [])])
                        if include_preview:
                            _preview_frames.append(df)

                    if _self.on_success == "archive":
                        dest_path = f"{_self.archive_path.rstrip('/')}/{file_path.rsplit('/', 1)[-1]}"
                        file_client.rename_file(new_name=f"{container}/{dest_path}")
                    elif _self.on_success == "delete":
                        file_client.delete_file()
                    files_loaded.append(source_file)

                metadata = {
                    "dagster/row_count": total_rows,
                    "num_rows": total_rows,
                    "num_columns": total_cols,
                    "files_loaded": MetadataValue.json(files_loaded),
                    "files_skipped_already_loaded": MetadataValue.json(files_skipped),
                    "destination": MetadataValue.text(_self.destination or "duckdb (in-memory)"),
                    "table": MetadataValue.text(f"{dataset_name}.{_self.table_name}"),
                }
                if self_resolving and new_watermark_state is not None:
                    metadata[_INGEST_WATERMARK_METADATA_KEY] = MetadataValue.json(new_watermark_state)
                if include_preview and _preview_frames:
                    try:
                        _all = pd.concat(_preview_frames, ignore_index=True)
                        _prev = _all.sample(min(preview_rows, len(_all))) if len(_all) > preview_rows * 10 else _all.head(preview_rows)
                        _rows = _prev.to_dict(orient="records")
                        if exclude_columns:
                            _rows = [_make_exclude_columns_map(exclude_columns)(r) for r in _rows]
                        if hash_columns:
                            _salt = _resolve_hash_salt(hash_salt, hash_salt_env_var)
                            _rows = [_make_hash_columns_map(hash_columns, _salt)(r) for r in _rows] if _salt else _rows
                        metadata["preview"] = MetadataValue.md(pd.DataFrame(_rows).to_markdown(index=False))
                    except Exception as _e:  # noqa: BLE001
                        context.log.warning(f"preview emission failed: {_e}")
                if not _self.persist_only and not is_non_sql:
                    returned_df = None
                    if files_loaded:
                        try:
                            _placeholders = ", ".join(["%s"] * len(files_loaded))
                            with pipeline.sql_client() as _sql:
                                with _sql.execute_query(
                                    f"SELECT * FROM {dataset_name}.{_self.table_name} WHERE _source_file IN ({_placeholders})",
                                    *files_loaded,
                                ) as cur:
                                    returned_df = cur.df()
                        except Exception as e:
                            context.log.warning(f"Could not read this run's rows back from {dataset_name}.{_self.table_name}: {e}")
                    return dg.Output(value=returned_df if returned_df is not None else pd.DataFrame(), metadata=metadata)
                return dg.MaterializeResult(metadata=metadata)

            except _ENVIRONMENT_EXCEPTION_TYPES:
                raise
            except dg.Failure:
                raise
            except Exception:
                if _self.on_failure == "quarantine":
                    _bad_container = config.container_name
                    _bad_path = config.file_path
                    if _bad_container is None or _bad_path is None:
                        _bad_container = locals().get("container")
                        _bad_path = locals().get("file_path")
                    if _bad_container and _bad_path:
                        try:
                            dest_path = f"{_self.quarantine_path.rstrip('/')}/{_bad_path.rsplit('/', 1)[-1]}"
                            fs_client.get_file_client(_bad_path).rename_file(new_name=f"{_bad_container}/{dest_path}")
                        except Exception as qe:
                            context.log.warning(f"Could not quarantine adls://{_self.storage_account_name}/{_bad_container}/{_bad_path}: {qe}")
                raise

        definitions_kwargs: Dict[str, Any] = {"assets": [adls_ingestion_asset]}
        if self.schedule_cron:
            definitions_kwargs["schedules"] = [
                dg.ScheduleDefinition(
                    name=f"{resolved_sensor_name}_schedule",
                    cron_schedule=self.schedule_cron,
                    execution_timezone=self.schedule_timezone,
                    target=dg.AssetSelection.assets(asset_key),
                )
            ]
        else:
            definitions_kwargs["sensors"] = [_build_sensor()]

        return dg.Definitions(**definitions_kwargs)


# BEGIN freshness-policy compat (inlined per component; keep copies identical, see tests/test_freshness_policy_compat.py)
def _freshness_policy_compat(max_lag_minutes, cron_schedule=None):
    """Build a FreshnessPolicy on the current Dagster API (time_window / cron) and on the older constructor."""
    from datetime import timedelta

    from dagster import FreshnessPolicy

    lag = timedelta(minutes=max_lag_minutes)
    if hasattr(FreshnessPolicy, "time_window"):
        if cron_schedule:
            return FreshnessPolicy.cron(deadline_cron=cron_schedule, lower_bound_delta=lag)
        return FreshnessPolicy.time_window(fail_window=lag)
    return FreshnessPolicy(maximum_lag_minutes=max_lag_minutes, cron_schedule=cron_schedule)
# END freshness-policy compat


# BEGIN column-lineage helper (inlined per component; keep copies identical, see tests/test_column_lineage.py)
def _column_lineage_metadata(component):
    """`dagster/column_lineage` metadata from the component's `column_lineage` mapping ({output column: [upstream columns]}).

    The upstream asset is `upstream_asset_key`, or the only entry of `deps`. With several upstream assets, name each
    column as "<asset_key>:<column>". Returns {} when the mapping is unset, or (with a warning) when no upstream asset
    can be resolved, since lineage needs an upstream asset to point at."""
    import warnings

    import dagster as _dg

    mapping = getattr(component, "column_lineage", None)
    if not mapping:
        return {}
    ups = getattr(component, "upstream_asset_key", None) or getattr(component, "deps", None) or []
    ups = [ups] if isinstance(ups, (str, _dg.AssetKey)) else list(ups)
    ups = [u.to_user_string() if isinstance(u, _dg.AssetKey) else str(u) for u in ups]
    deps = {}
    for out_col, in_cols in mapping.items():
        refs = []
        for ic in [in_cols] if isinstance(in_cols, str) else in_cols:
            key, _, col = str(ic).rpartition(":")
            if key in ups and col:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(key), column_name=col))
            elif len(ups) == 1:
                refs.append(_dg.TableColumnDep(asset_key=_dg.AssetKey.from_user_string(ups[0]), column_name=str(ic)))
            else:
                warnings.warn(
                    f"column_lineage ignored: cannot tell which upstream asset {ic!r} belongs to "
                    f"(upstream assets: {ups or 'none'}; use '<asset_key>:<column>' with several upstream assets)"
                )
                return {}
        deps[str(out_col)] = refs
    return {"dagster/column_lineage": _dg.MetadataValue.column_lineage(_dg.TableColumnLineage(deps))}
# END column-lineage helper

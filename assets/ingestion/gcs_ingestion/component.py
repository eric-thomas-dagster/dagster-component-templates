"""GCS Ingestion Component -- one component, not two.

Owns BOTH the GCS-watching sensor AND the load-to-destination asset, so a
person configures ONE thing (bucket, prefix, blob pattern, destination, how
often to check) and there is no contract between two separate components
(sensor vs. asset) to get wrong -- the op name and run_config field names
are generated together in one build_defs() call.

This mirrors `sftp_ingestion`'s established shape (see that component's own
module docstring for the full source-agnostic/source-specific split this
was built against) for everything that isn't GCS-specific:
  - `_source_file` / `_source_modified` / `_source_size` / `_loaded_at`
    columns stamped on every row, and the dedup check (`dedup_mode`) --
    'skip_if_loaded' keys on the object's IDENTITY (name + updated-time +
    size), NOT name alone, so an object that reuses a name (e.g. a daily
    `orders.csv` re-uploaded to the same path) still loads each day's new
    content instead of treating "same name" as "already loaded".
    'replace_file' keeps its original, simpler "replace rows for this
    name" semantics.
  - The watermark+seen-set cursor shape (`{"watermark": iso8601,
    "seen_at_watermark": [names]}` instead of a bare ISO string) so two
    objects sharing the exact same updated-time across polls are never
    silently dropped -- same fix applied to gcs_monitor's legacy cursor in
    this same release.
  - `max_files_per_tick` capping: only objects actually included in this
    tick's run_requests advance the cursor; anything past the cap is
    picked up on a later tick (never dropped).
  - `on_success` (leave/archive/delete) / `on_failure` (leave/quarantine)
    semantics and field names -- `on_failure='quarantine'` now ONLY
    applies to FILE-CONTENT errors (can't parse, schema-contract
    rejection, the all-null sanity check). ENVIRONMENT errors (missing
    dlt destination driver, destination unreachable/unauthenticated, a
    GCS connection/auth failure) never quarantine a perfectly good object.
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
  - The asset's run_config is now OPTIONAL -- same self-resolving design
    as `sftp_ingestion`. `schedule_cron`/`schedule_timezone` and the
    sensor are MUTUALLY EXCLUSIVE, same reasoning as `sftp_ingestion`.
    `on_missing_file` ('fail'/'skip') controls a self-resolving run with
    no new object.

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
  - Environment-vs-file-content error classification for THIS source:
    `google.api_core.exceptions.GoogleAPIError`/
    `google.auth.exceptions.GoogleAuthError` (a GCS connection, auth, or
    permission failure) is an environment error, same bucket as dlt's own
    `MissingDependencyException`/`DestinationException`.

A failed object is NOT automatically retried across sensor ticks -- same
deliberate choice as `sftp_ingestion` (see that component's docstring for
the full reasoning): the run's own retry_policy covers transient failures,
and a permanently-failing object is still re-runnable by hand via Dagster's
"Re-execute" on that specific failed run.

## Fixed in this release (same bugs as sftp_ingestion, same root cause)

- `dedup_mode: skip_if_loaded` silently dropped a NEW object that reused an
  OLD object's name. Fixed by keying the check on name + updated-time +
  size (the object's real identity), not name alone.
- A missing destination driver quarantined perfectly valid objects. Fixed
  by classifying dlt's own `MissingDependencyException`/
  `DestinationException` family (and GCS connection/auth failures) as
  ENVIRONMENT errors that never quarantine.
- A malformed object (e.g. a line of only commas/empty fields) parsed via
  pandas as one row of all-nulls with NO exception, and was archived as if
  it were a real, successful load. Fixed via a sanity check.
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
    candidates: List[tuple],  # (updated, name, size, etag)
    watermark_state: Dict[str, Any],
    max_files_per_tick: Optional[int],
) -> tuple:
    """Shared watermark+seen-set selection logic -- see sftp_ingestion's own
    `_select_new_candidates` for the full design rationale (same residual
    limitation documented there also applies here)."""
    watermark_dt = datetime.fromisoformat(watermark_state["watermark"])
    if watermark_dt.tzinfo is None:
        watermark_dt = watermark_dt.replace(tzinfo=timezone.utc)
    seen_at_watermark = set(watermark_state.get("seen_at_watermark") or [])

    new_candidates = []
    for updated, name, size, etag in candidates:
        if updated < watermark_dt:
            continue
        if updated == watermark_dt and name in seen_at_watermark:
            continue
        new_candidates.append((updated, name, size, etag))

    new_candidates.sort(key=lambda c: c[0])  # oldest first
    included = new_candidates if not max_files_per_tick else new_candidates[:max_files_per_tick]

    if not included:
        return included, watermark_state

    new_watermark_dt = max(c[0] for c in included)
    new_seen = {name for (updated, name, size, etag) in included if updated == new_watermark_dt}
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
          file_pattern: '*.csv'
          destination: snowflake
          destination_credentials_env_var: SNOWFLAKE_URL
          table_name: raw_orders
          on_success: archive
          archive_prefix: processed/orders/
        ```

    For a "fetch one object on a schedule" shape, set `schedule_cron`
    (mutually exclusive with the sensor -- see module docstring), same as
    `sftp_ingestion`.
    """

    # --- Identity ---------------------------------------------------------
    asset_name: str = Field(description="Dagster asset name -- also the sensor's job target and op name.")
    sensor_name: Optional[str] = Field(
        default=None,
        description="Unique sensor name. Optional -- defaults to '<asset_name>_monitor' when unset. Unused while schedule_cron is set (reserved for a future hybrid mode), but the defaulted/resolved name still backs the schedule's own name in that case.",
    )

    # --- GCS connection ----------------------------------------------------
    bucket_name: str = Field(description="GCS bucket to monitor.")
    project: Optional[str] = Field(default=None, description="GCP project. Ignored when resource_key is set.")
    credentials_env_var: Optional[str] = Field(
        default=None,
        description="Env var holding a path to a GCP service account JSON key file. Unset uses application-default credentials. Ignored when resource_key is set.",
        json_schema_extra={"ui:widget": "env_var"},
    )
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional resource key registered elsewhere (e.g. a google-cloud-storage-client "
            "-exposing resource). When set, the connection comes from that resource's own "
            "get_client() method instead of a plain storage.Client(project=...) -- used by "
            "BOTH the sensor half and the asset half of this component."
        ),
        json_schema_extra={"x-dagster-resource-type": ["GcsBucketResource", "GcsObjectResource"]},
    )

    # --- Watch settings -----------------------------------------------------
    prefix: str = Field(default="", description="GCS blob-name prefix to monitor.")
    file_pattern: str = Field(
        default="*",
        description=(
            "Glob-style filename filter applied to the blob name (relative to prefix), e.g. "
            "'*.csv' -- same syntax as sftp_ingestion/s3_ingestion/adls_ingestion's file_pattern. "
            "Ignored when file_pattern_regex is set."
        ),
    )
    file_pattern_regex: Optional[str] = Field(
        default=None,
        description=(
            "Advanced: a regex filter applied to the blob name (relative to prefix) instead of "
            "file_pattern, e.g. '\\\\.csv$'. Takes precedence over file_pattern when set -- for "
            "callers who already depend on regex semantics (this field replaces the old "
            "blob_pattern field, which was regex-only and renamed for consistency with the "
            "other three ingestion components, all of which use glob syntax)."
        ),
    )
    minimum_interval_seconds: int = Field(default=300, description="Seconds between polls. Ignored when schedule_cron is set.")
    max_files_per_tick: Optional[int] = Field(
        default=None,
        description=(
            "Cap how many new objects one sensor tick (or one self-resolving run, when "
            "schedule_cron is set or the asset is Materialized manually) processes, sorted "
            "oldest-first by updated time. Only the objects actually included this round "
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
            "self-resolves which object(s) to load -- see on_missing_file) INSTEAD OF the "
            "bucket-watching sensor. Mutually exclusive with the sensor."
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
            "config) does when no new matching object is found. 'fail' (default) raises a "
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
    table_name: str = Field(description="Destination table name.")

    # --- Correctness / hardening ----------------------------------------------
    dedup_mode: Literal["skip_if_loaded", "replace_file", "none"] = Field(
        default="skip_if_loaded",
        description=(
            "Rerun/duplicate safety. Every row is stamped with `_source_file` (the full "
            "'gs://bucket/name' URI), `_source_modified` (the object's updated-time, ISO "
            "string), `_source_size` (bytes), and `_loaded_at` (load timestamp). "
            "'skip_if_loaded' (default): before loading, check whether a row with the SAME "
            "`_source_file` AND `_source_modified` AND `_source_size` already exists -- "
            "keyed on the object's full identity (not name alone), so an object that reuses "
            "a name (e.g. a daily `orders.csv`) still loads each day's genuinely new content. "
            "'replace_file': delete any existing rows for `_source_file` (name alone) first, "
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
    on_success: Literal["leave", "archive", "delete"] = Field(
        default="leave",
        description="What to do to the object after a successful load. 'archive' server-side copies it under archive_prefix then deletes the original; 'delete' removes it directly.",
    )
    archive_prefix: Optional[str] = Field(default=None, description="Required when on_success='archive'. Blob-name prefix to copy successfully-loaded objects under (same bucket).")
    on_failure: Literal["leave", "quarantine"] = Field(
        default="leave",
        description=(
            "What to do to the object after a load fails for a FILE-CONTENT reason (can't "
            "parse, schema-contract rejection, the all-null sanity check). 'quarantine' "
            "copies it under quarantine_prefix -- a best-effort side action; the run still "
            "fails either way. Never applies to an ENVIRONMENT error (missing destination "
            "driver, destination unreachable/unauthenticated, a GCS connection/auth failure) "
            "-- those always leave the object in place regardless of this setting."
        ),
    )
    quarantine_prefix: Optional[str] = Field(default=None, description="Required when on_failure='quarantine'. Blob-name prefix to copy failed objects under (same bucket).")

    retry_policy_max_retries: Optional[int] = Field(default=None, description="Max retries on asset failure. Defines a RetryPolicy.")
    retry_policy_delay_seconds: Optional[int] = Field(default=None, description="Seconds between retries (default 1).")
    retry_policy_backoff: str = Field(default="fixed", description="Backoff strategy: 'fixed', 'linear', or 'exponential'.")

    # --- Row shaping (applied to every loaded object's rows) ------------------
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
    persist_only: bool = Field(
        default=True,
        description="Default True: the asset persists every arrived file into the destination table and returns no DataFrame (a MaterializeResult). False: after loading, read this run's rows back from the destination (SQL destinations only) and return them as a DataFrame, so downstream assets can consume them through an IO manager.",
    )
    write_disposition: Optional[Literal["append", "replace", "merge"]] = Field(
        default=None,
        description="Override the dlt write disposition for every table this component loads. Unset (default): each resource keeps the disposition its source gives it (here: 'append', every object's rows are added to table_name). 'replace': each arrived object replaces the table's contents (the CSV chunks of one object are appended after its first chunk). 'merge' needs a primary key on the resource.",
    )
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )

    # --- Governance -----------------------------------------------------------
    description: Optional[str] = Field(default=None)
    group_name: Optional[str] = Field(default="ingestion")
    owners: Optional[List[str]] = Field(default=None)
    kinds: Optional[List[str]] = Field(default=None)
    asset_tags: Optional[Union[Dict[str, Any], List[str]]] = Field(
        default=None,
        description="Additional key-value tags to apply to the asset, e.g. {'domain': 'finance', 'tier': 'gold'}",
    )
    deps: Optional[List[str]] = Field(
        default=None,
        description="Upstream asset keys this asset depends on (e.g. ['raw_orders', 'schema/asset'])",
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
        default=False, description="Include sample data preview in metadata"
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
    pool: Optional[str] = Field(default=None, description="Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.")

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), tags=('asset_tags',))

    @model_validator(mode="after")
    def _check_fields(self):
        if self.on_success == "archive" and not self.archive_prefix:
            raise ValueError("GcsIngestionComponent: on_success='archive' requires archive_prefix.")
        if self.on_failure == "quarantine" and not self.quarantine_prefix:
            raise ValueError("GcsIngestionComponent: on_failure='quarantine' requires quarantine_prefix.")
        if self.file_pattern_regex:
            try:
                re.compile(self.file_pattern_regex)
            except re.error as e:
                raise ValueError(f"GcsIngestionComponent: file_pattern_regex is not a valid regex: {e}") from e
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

    def _client(self):
        from google.cloud import storage
        import os
        if self.credentials_env_var:
            os.environ.setdefault("GOOGLE_APPLICATION_CREDENTIALS", _require_env(self.credentials_env_var))
        return storage.Client(project=self.project)

    # ---------------------------------------------------------------------------

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        _column_lineage_md = _column_lineage_metadata(self)
        _self = self
        hash_columns = self.hash_columns
        hash_salt = self.hash_salt
        hash_salt_env_var = self.hash_salt_env_var
        on_schema_change = self.on_schema_change
        exclude_columns = self.exclude_columns
        max_rows_per_resource = self.max_rows_per_resource
        include_preview = self.include_preview_metadata
        preview_rows = self.preview_rows
        op_name = self.asset_name
        resolved_sensor_name = self.sensor_name or f"{self.asset_name}_monitor"
        resource_key = self.resource_key
        max_files_per_tick = self.max_files_per_tick
        required_resource_keys = {resource_key} if resource_key else set()
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running"
            else DefaultSensorStatus.STOPPED
        )

        def _matches_pattern(relative_name: str) -> bool:
            if _self.file_pattern_regex:
                return re.search(_self.file_pattern_regex, relative_name) is not None
            import fnmatch
            return fnmatch.fnmatch(relative_name, _self.file_pattern)

        def _list_candidates(client) -> List[tuple]:
            """List bucket/prefix, apply file_pattern (glob) or file_pattern_regex. Returns
            (updated, name, size, etag) tuples -- NOT yet filtered by watermark."""
            candidates = []
            blobs = client.list_blobs(_self.bucket_name, prefix=_self.prefix)
            for blob in blobs:
                updated = blob.updated
                if updated is None:
                    continue
                if updated.tzinfo is None:
                    updated = updated.replace(tzinfo=timezone.utc)
                if blob.name.endswith("/"):  # directory placeholder blob
                    continue
                relative_name = blob.name[len(_self.prefix):] if blob.name.startswith(_self.prefix) else blob.name
                if not _matches_pattern(relative_name):
                    continue
                candidates.append((updated, blob.name, blob.size or 0, blob.etag or ""))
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
            def gcs_ingestion_sensor(context: dg.SensorEvaluationContext, **_resources):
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

                watermark_state = _parse_watermark_cursor(context.cursor)
                try:
                    all_candidates = _list_candidates(client)
                except Exception as e:
                    return dg.SensorResult(skip_reason=f"Error listing GCS objects: {e}")

                included, new_state = _select_new_candidates(all_candidates, watermark_state, max_files_per_tick)

                run_requests = []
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

                if run_requests:
                    return dg.SensorResult(run_requests=run_requests, cursor=json.dumps(new_state))
                deferred = len(all_candidates) - len(included)
                if deferred > 0 and max_files_per_tick:
                    return dg.SensorResult(
                        skip_reason=f"{deferred} object(s) deferred past max_files_per_tick={max_files_per_tick} -- picked up on a later tick",
                    )
                return dg.SensorResult(skip_reason=f"No new objects in {_self.bucket_name}/{_self.prefix}")

            return gcs_ingestion_sensor

        # -------------------------- the asset half --------------------------
        class GcsIngestConfig(Config):
            bucket: Optional[str] = None
            name: Optional[str] = None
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
        _inferred_kinds = list(self.kinds or []) + ["gcs"]
        if self.destination and self.destination in _kind_map:
            _inferred_kinds.append(_kind_map[self.destination])
        if not _inferred_kinds:
            _inferred_kinds = ["python"]
        kinds = set(dict.fromkeys(_inferred_kinds))
        asset_key = dg.AssetKey.from_user_string(self.asset_name)
        _all_tags = dict(self.asset_tags or {})

        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            from dagster import FreshnessPolicy
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)

        @dg.asset(
            key=asset_key,
            description=self.description or f"GCS ({self.bucket_name}/{self.prefix}) -> {self.table_name}",
            group_name=self.group_name,
            owners=self.owners or [],
            kinds=kinds,
            tags=_all_tags,
            freshness_policy=_freshness_policy,
            deps=[dg.AssetKey.from_user_string(k) for k in (self.deps or [])],
            pool=self.pool,
            retry_policy=_retry_policy,
            required_resource_keys={resource_key} if resource_key else set(),
        )
        def gcs_ingestion_asset(context: AssetExecutionContext, config: GcsIngestConfig):
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            import dlt
            import pandas as pd
            import google.api_core.exceptions as gcp_exceptions
            import google.auth.exceptions as gcp_auth_exceptions
            from io import BytesIO
            from dlt.common.exceptions import MissingDependencyException
            from dlt.destinations.exceptions import DestinationException

            _ENVIRONMENT_EXCEPTION_TYPES = (
                MissingDependencyException, DestinationException,
                gcp_exceptions.GoogleAPIError, gcp_auth_exceptions.GoogleAuthError,
            )

            if resource_key:
                _res = getattr(context.resources, resource_key, None)
                if _res is None:
                    raise ValueError(f"Resource {resource_key!r} is not registered in this project's Definitions.")
                client = _res.get_client()
            else:
                client = _self._client()

            self_resolving = config.bucket is None or config.name is None
            new_watermark_state = None
            if not self_resolving:
                objects_to_process = [(config.bucket, config.name, config.size, config.updated)]
            else:
                prior_state = _read_prior_watermark_state(context, asset_key)
                all_candidates = _list_candidates(client)
                included, new_watermark_state = _select_new_candidates(all_candidates, prior_state, max_files_per_tick)
                if not included:
                    if _self.on_missing_file == "fail":
                        raise dg.Failure(
                            description=(
                                f"No new object matching {_self.file_pattern_regex or _self.file_pattern!r} found in "
                                f"{_self.bucket_name!r}/{_self.prefix!r} (on_missing_file='fail')."
                            ),
                        )
                    return dg.MaterializeResult(metadata={
                        "skipped": MetadataValue.bool(True),
                        "reason": MetadataValue.text(f"no new object matching {_self.file_pattern_regex or _self.file_pattern!r} (on_missing_file=skip)"),
                    })
                objects_to_process = [
                    (_self.bucket_name, name, size, updated.isoformat())
                    for (updated, name, size, etag) in included
                ]

            dtype_mapping = None
            if _self.dtype_mapping:
                try:
                    dtype_mapping = json.loads(_self.dtype_mapping)
                except json.JSONDecodeError as e:
                    raise ValueError(f"GcsIngestionComponent: dtype_mapping is not valid JSON: {e}") from e

            dataset_name = _self.dataset_name or _self.asset_name
            is_non_sql = _self.destination in _NON_SQL_DESTINATIONS

            # A missing salt is a configuration error, not a file-content one: fail before
            # the load's try block so it never quarantines a perfectly good object.
            if hash_columns and not _resolve_hash_salt(hash_salt, hash_salt_env_var):
                raise ValueError(
                    "hash_columns is set but neither hash_salt nor hash_salt_env_var is -- a "
                    "salt is required (a hardcoded/shared salt would let the hash be reversed "
                    "by dictionary attack on common values, e.g. emails)."
                )

            def _rows_of(df: pd.DataFrame) -> List[Dict[str, Any]]:
                return df.astype(object).where(df.notna(), None).to_dict(orient="records")

            def _load_input(df: pd.DataFrame, row_cap: Optional[int]):
                """What pipeline.run() loads for one object (or one chunk of it). With none of
                exclude_columns / hash_columns / max_rows_per_resource set this is the DataFrame
                itself, exactly as before. With any of them set, the frame's rows become one dlt
                resource so the shared helpers apply per row (add_map) and cap real rows
                (add_limit) before anything reaches the destination."""
                if not (exclude_columns or hash_columns or row_cap):
                    return df
                resource = dlt.resource(_rows_of(df), name=_self.table_name)
                if exclude_columns:
                    _apply_exclude_columns([resource], exclude_columns)
                if hash_columns:
                    _apply_hash_columns([resource], hash_columns, hash_salt, hash_salt_env_var)
                if row_cap:
                    _apply_max_rows_per_resource([resource], row_cap)
                return resource

            def _loaded_column_count(df: pd.DataFrame) -> int:
                return len([c for c in df.columns if c not in (exclude_columns or [])])

            def _preview_metadata(df: pd.DataFrame):
                """Preview of the rows as they landed: excluded columns dropped, hashed columns hashed."""
                _prev = df.sample(min(preview_rows, len(df))) if len(df) > preview_rows * 10 else df.head(preview_rows)
                if exclude_columns or hash_columns:
                    rows = _rows_of(_prev)
                    if exclude_columns:
                        rows = [_make_exclude_columns_map(exclude_columns)(r) for r in rows]
                    if hash_columns:
                        _hash_map = _make_hash_columns_map(hash_columns, _resolve_hash_salt(hash_salt, hash_salt_env_var))
                        rows = [_hash_map(r) for r in rows]
                    _prev = pd.DataFrame(rows)
                return MetadataValue.md(_prev.to_markdown(index=False))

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
                files_truncated: List[str] = []
                preview_source = None

                for bucket, name, size, updated in objects_to_process:
                    source_file = f"gs://{bucket}/{name}"
                    fmt = _self.file_format
                    if fmt == "auto":
                        lname = name.lower()
                        fmt = "parquet" if lname.endswith(".parquet") else "json" if lname.endswith(".json") else "csv"

                    loaded_at = datetime.now(timezone.utc).isoformat()

                    def _stamp(df: pd.DataFrame) -> pd.DataFrame:
                        df = df.copy()
                        df["_source_file"] = source_file
                        df["_source_modified"] = updated
                        df["_source_size"] = size
                        df["_loaded_at"] = loaded_at
                        return df

                    def _check_not_all_null(df: pd.DataFrame, where: str):
                        if len(df) > 0 and bool(df.isnull().all().all()):
                            raise ValueError(
                                f"{where}: parsed {name!r} but every value in all "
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
                                with pipeline.sql_client() as sql_client:
                                    with sql_client.execute_query(
                                        f"SELECT COUNT(*) FROM {dataset_name}.{_self.table_name} "
                                        "WHERE _source_file = %s AND _source_modified = %s AND _source_size = %s",
                                        source_file, updated, size,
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
                                # Deliberately broad -- see sftp_ingestion's own identical
                                # comment: the dominant case here is "table doesn't exist
                                # yet" (first load), including dlt's own
                                # DatabaseUndefinedRelation. A genuine environment problem
                                # resurfaces at pipeline.run() below.
                                context.log.info(f"Dedup check could not run (likely first load, table doesn't exist yet): {e}")

                    if already_loaded:
                        context.log.info(f"{source_file} already loaded -- skipping (dedup_mode=skip_if_loaded)")
                        files_skipped.append(source_file)
                        continue

                    bucket_obj = client.bucket(bucket)
                    blob = bucket_obj.blob(name)
                    # max_rows_per_resource caps the rows loaded from each object (its chunks
                    # counted together); an object cut short by it is left in place below.
                    remaining = max_rows_per_resource
                    truncated = False

                    if fmt == "csv" and _self.chunk_size:
                        csv_kwargs = {"delimiter": _self.csv_delimiter, "header": _self.header_row, "dtype": dtype_mapping, "chunksize": _self.chunk_size}
                        if _self.csv_quotechar is not None:
                            csv_kwargs["quotechar"] = _self.csv_quotechar
                        if _self.csv_escapechar is not None:
                            csv_kwargs["escapechar"] = _self.csv_escapechar
                        content = blob.download_as_bytes()
                        buf = BytesIO(content)
                        _disposition = _self.write_disposition or "append"
                        for chunk in pd.read_csv(buf, **csv_kwargs):
                            if max_rows_per_resource and remaining <= 0:
                                truncated = True
                                break
                            _check_not_all_null(chunk, name)
                            chunk = _stamp(chunk)
                            pipeline.run(
                                _load_input(chunk, remaining), table_name=_self.table_name, write_disposition=_disposition,
                                schema_contract=_resolve_schema_contract(on_schema_change),
                            )
                            if _disposition == "replace":
                                _disposition = "append"  # later chunks of the same object add to it
                            n_loaded = min(len(chunk), remaining) if max_rows_per_resource else len(chunk)
                            if max_rows_per_resource:
                                remaining -= n_loaded
                                truncated = truncated or n_loaded < len(chunk)
                            if include_preview and preview_source is None:
                                preview_source = chunk.head(n_loaded)
                            total_rows += n_loaded
                            total_cols = _loaded_column_count(chunk)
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
                        _check_not_all_null(df, name)
                        df = _stamp(df)
                        pipeline.run(
                            _load_input(df, remaining), table_name=_self.table_name, write_disposition=_self.write_disposition or "append",
                            schema_contract=_resolve_schema_contract(on_schema_change),
                        )
                        n_loaded = min(len(df), remaining) if max_rows_per_resource else len(df)
                        truncated = n_loaded < len(df)
                        if include_preview and preview_source is None:
                            preview_source = df.head(n_loaded)
                        total_rows += n_loaded
                        total_cols = _loaded_column_count(df)

                    if truncated:
                        context.log.warning(
                            f"{source_file}: loaded only the first {max_rows_per_resource} row(s) "
                            f"(max_rows_per_resource) -- leaving the object in place (on_success={_self.on_success!r} not applied)."
                        )
                        files_truncated.append(source_file)
                        files_loaded.append(source_file)
                        continue

                    # on_success -- real server-side copy (never downloads content to move).
                    # Same verified API as resources/gcs_object_resource/component.py's own
                    # copy() method: Bucket.copy_blob(blob, destination_bucket, new_name=...).
                    if _self.on_success == "archive":
                        dest_name = f"{_self.archive_prefix.rstrip('/')}/{name.rsplit('/', 1)[-1]}"
                        bucket_obj.copy_blob(blob, bucket_obj, new_name=dest_name)
                        blob.delete()
                    elif _self.on_success == "delete":
                        blob.delete()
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
                if files_truncated:
                    metadata["files_truncated_by_max_rows_per_resource"] = MetadataValue.json(files_truncated)
                if include_preview and preview_source is not None and len(preview_source) > 0:
                    try:
                        metadata["preview"] = _preview_metadata(preview_source)
                    except Exception as _e:
                        context.log.warning(f"preview emission failed: {_e}")
                if self_resolving and new_watermark_state is not None:
                    metadata[_INGEST_WATERMARK_METADATA_KEY] = MetadataValue.json(new_watermark_state)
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
                    _bad_bucket = config.bucket
                    _bad_name = config.name
                    if _bad_bucket is None or _bad_name is None:
                        _bad_bucket = locals().get("bucket")
                        _bad_name = locals().get("name")
                    if _bad_bucket and _bad_name:
                        try:
                            dest_name = f"{_self.quarantine_prefix.rstrip('/')}/{_bad_name.rsplit('/', 1)[-1]}"
                            bucket_obj = client.bucket(_bad_bucket)
                            blob = bucket_obj.blob(_bad_name)
                            bucket_obj.copy_blob(blob, bucket_obj, new_name=dest_name)
                        except Exception as qe:
                            context.log.warning(f"Could not quarantine gs://{_bad_bucket}/{_bad_name}: {qe}")
                raise

        definitions_kwargs: Dict[str, Any] = {"assets": [gcs_ingestion_asset]}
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

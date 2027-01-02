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
  - `_source_file` / `_source_modified` / `_source_size` / `_loaded_at`
    columns stamped on every row, and the dedup check (`dedup_mode`) --
    'skip_if_loaded' keys on the file's IDENTITY (path + modified time +
    size), NOT path alone, so a feed that drops a same-named file daily
    (`orders.csv`) still loads each day's new content instead of silently
    treating "same path" as "same file" (a real, reproduced data-loss bug
    in an earlier version of this component -- see the fixed-bug note
    below). 'replace_file' keeps its original, simpler "replace rows for
    this PATH" semantics (explicit full-path replace, unaffected by the
    identity fix).
  - The watermark+seen-set cursor shape (`{"watermark": iso8601,
    "seen_at_watermark": [names]}` instead of a bare ISO string) so two
    files sharing the exact same modified-time across polls are never
    silently dropped -- same fix applied to sftp_monitor/s3_monitor/
    gcs_monitor's legacy cursors in this same release.
  - `max_files_per_tick` capping: only files actually included in this
    tick's run_requests advance the cursor; anything past the cap is
    picked up on a later tick (never dropped).
  - `on_success` (leave/archive/delete) / `on_failure` (leave/quarantine)
    semantics and field names -- `on_failure='quarantine'` now ONLY
    applies to FILE-CONTENT errors (can't parse, schema-contract
    rejection, the new all-null sanity check). ENVIRONMENT errors
    (missing dlt destination driver, destination unreachable/
    unauthenticated, a dropped source connection) never quarantine a
    perfectly good file -- they just fail the run so it's retried once
    the environment is fixed (see the fixed-bug note below).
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
  - The asset's run_config is now OPTIONAL. When supplied (the sensor's
    own path), it names one exact file. When absent (a manual
    Materialize, or this component's own `schedule_cron`), the asset
    resolves file(s) itself from `remote_path`/`file_pattern`, using a
    SEPARATE watermark it persists via its own prior AssetMaterialization
    metadata (read back through the event log -- the same established
    pattern `assets/infrastructure/data_contract/component.py`'s
    `_prior_row_count`/`_last_materialization_timestamp` already use for
    cross-run history, reused fresh here, not imported). `schedule_cron`
    and the sensor are MUTUALLY EXCLUSIVE -- setting `schedule_cron`
    builds a `ScheduleDefinition` targeting this asset INSTEAD OF the
    folder-watching sensor (two independent watermarks tracking the same
    folder would risk double-processing or confusing gaps; a customer
    picks one trigger model per component instance). `on_missing_file`
    ('fail' default, or 'skip') controls what a self-resolving run with no
    new file does -- meaningless for the sensor-driven path, since the
    sensor simply never fires a run_request when nothing is new.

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
  - Environment-vs-file-content error classification for THIS source:
    `paramiko.SSHException`/`OSError` (dropped/failed SFTP connection) is
    an environment error, same bucket as dlt's own
    `MissingDependencyException`/`DestinationException`.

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

## Fixed in this release (customer-reported, each reproduced before fixing)

- `dedup_mode: skip_if_loaded` silently dropped a NEW file that reused an
  OLD file's name (e.g. a daily `orders.csv`) -- it checked `_source_file`
  (path) alone, so a same-named re-upload with different rows matched an
  existing "already loaded" row and the new data never arrived, with no
  error anywhere. Fixed by keying the check on path + modified time + size
  (the file's real identity), not path alone.
- A missing destination driver (e.g. `dlt[duckdb]`/`dlt[snowflake]` not
  installed) quarantined perfectly valid files, since a single broad
  `except Exception:` treated ANY error as a file-content problem. Fixed
  by classifying `dlt`'s own `MissingDependencyException`/
  `DestinationException` family (and SFTP connection failures) as
  ENVIRONMENT errors that never quarantine.
- A malformed file (e.g. a line of only commas/empty fields) parsed via
  pandas as one row of all-nulls with NO exception, and was archived as if
  it were a real, successful load. Fixed via a sanity check: a
  successfully-parsed-but-entirely-null DataFrame now raises (a
  file-content error, quarantined under the new error-class split) instead
  of silently loading as real data.
"""
import json
import os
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
    """Parse a sensor/self-resolving cursor. Accepts the new JSON shape
    (`{"watermark": iso8601, "seen_at_watermark": [names]}`) and falls back
    to treating a bare ISO string (this component's OLD cursor shape, and
    sftp_monitor's legacy shape before its own same-release fix) as a
    watermark with an empty seen-set, for a smooth migration -- never
    raises on an old or malformed cursor, just starts fresh from it.
    """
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
    # Legacy bare-ISO-string cursor (or anything unparseable) -> empty seen-set.
    return {"watermark": raw, "seen_at_watermark": []}


def _select_new_candidates(
    candidates: List[tuple],  # (modified_dt, mtime, name, size)
    watermark_state: Dict[str, Any],
    max_files_per_tick: Optional[int],
) -> tuple:
    """Shared watermark+seen-set selection logic (see module docstring's
    "source-agnostic pattern" section). Returns (included, new_watermark_state).

    A candidate is "new" if its modified time is strictly after the
    watermark, OR exactly AT the watermark but its name isn't already in
    `seen_at_watermark` (handles two files sharing the exact same
    modified-time landing across different ticks). `max_files_per_tick`
    caps how many of the (oldest-first) new candidates are included this
    round -- only included files advance the watermark/seen-set; anything
    past the cap is naturally reconsidered on a later call, never dropped.

    Known, documented residual limitation: a forward-only time watermark
    cannot detect a file moved/renamed into the folder with an OLDER
    modified-time than the current watermark (e.g. an atomic rename from a
    staging area that preserves the original mtime, performed AFTER a
    newer file was already processed) -- this is not solved by the
    seen-set fix, which only handles same-timestamp collisions, not
    out-of-order arrival with an older timestamp than already-advanced
    state.
    """
    watermark_dt = datetime.fromisoformat(watermark_state["watermark"])
    if watermark_dt.tzinfo is None:
        watermark_dt = watermark_dt.replace(tzinfo=timezone.utc)
    seen_at_watermark = set(watermark_state.get("seen_at_watermark") or [])

    new_candidates = []
    for modified_dt, mtime, name, size in candidates:
        if modified_dt < watermark_dt:
            continue
        if modified_dt == watermark_dt and name in seen_at_watermark:
            continue
        new_candidates.append((modified_dt, mtime, name, size))

    new_candidates.sort(key=lambda c: c[0])  # oldest first
    included = new_candidates if not max_files_per_tick else new_candidates[:max_files_per_tick]

    if not included:
        return included, watermark_state

    new_watermark_dt = max(c[0] for c in included)
    new_seen = {name for (modified_dt, mtime, name, size) in included if modified_dt == new_watermark_dt}
    # Carry forward prior seen-at-watermark names if the watermark DIDN'T advance
    # this round (every included file shares the old watermark's exact timestamp).
    if new_watermark_dt == watermark_dt:
        new_seen |= seen_at_watermark
    new_state = {"watermark": new_watermark_dt.isoformat(), "seen_at_watermark": sorted(new_seen)}
    return included, new_state


def _read_prior_watermark_state(context: Any, asset_key: Any) -> Dict[str, Any]:
    """Read this asset's own self-resolving watermark back from its prior
    AssetMaterialization metadata via the event log -- the same established
    pattern `assets/infrastructure/data_contract/component.py`'s
    `_prior_row_count`/`_last_materialization_timestamp` already use for
    cross-run history (reused fresh here per this repo's "no helper files"
    rule, not imported). Independent of the sensor's own cursor -- see the
    module docstring for why these two trigger mechanisms are mutually
    exclusive rather than sharing state.
    """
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

    For a "fetch one file on a schedule" shape instead of folder-watching,
    set `schedule_cron` (mutually exclusive with the sensor -- see module
    docstring):
        ```yaml
        type: dagster_community_components.SftpIngestionComponent
        attributes:
          asset_name: sftp_daily_orders
          sensor_name: sftp_daily_orders_monitor  # unused when schedule_cron is set, still required
          host: sftp.partner.com
          username_env_var: SFTP_USERNAME
          password_env_var: SFTP_PASSWORD
          remote_path: /incoming/daily
          file_pattern: "daily_orders.csv"
          schedule_cron: "0 6 * * *"
          schedule_timezone: "America/New_York"
          on_missing_file: fail
          destination: snowflake
          table_name: raw_orders
        ```
    """

    # --- Identity ---------------------------------------------------------
    asset_name: str = Field(description="Dagster asset name -- also the sensor's job target and op name.")
    sensor_name: Optional[str] = Field(
        default=None,
        description="Unique sensor name. Optional -- defaults to '<asset_name>_monitor' when unset. Unused while schedule_cron is set (reserved for a future hybrid mode), but the defaulted/resolved name still backs the schedule's own name in that case.",
    )

    # --- SFTP connection ----------------------------------------------------
    host: Optional[str] = Field(default=None, description="SFTP host. Required unless resource_key is set.")
    port: int = Field(default=22, description="SFTP port. Ignored when resource_key is set.")
    username_env_var: Optional[str] = Field(default=None, description="Env var with SFTP username. Required unless resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    password_env_var: Optional[str] = Field(default=None, description="Env var with SFTP password. Ignored when resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    private_key_env_var: Optional[str] = Field(default=None, description="Env var with path to SSH private key file. Ignored when resource_key is set.", json_schema_extra={"ui:widget": "env_var"})
    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Optional resource key registered by an SFTPResourceComponent. When set, the "
            "connection comes from that resource's own get_client() method instead of the "
            "inline host/username_env_var/password_env_var/private_key_env_var above -- used "
            "by BOTH the sensor half and the asset half of this component."
        ),
        json_schema_extra={"x-dagster-resource-type": ["SFTPResource"]},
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
    minimum_interval_seconds: int = Field(default=300, description="Seconds between polls. Ignored when schedule_cron is set.")
    min_file_age_seconds: int = Field(
        default=60,
        description="Skip a file more recently modified than this many seconds ago -- guards against a file still being written/uploaded.",
    )
    max_files_per_tick: Optional[int] = Field(
        default=None,
        description=(
            "Cap how many new files one sensor tick (or one self-resolving run, when "
            "schedule_cron is set or the asset is Materialized manually) processes, sorted "
            "oldest-first by modified time. Only the files actually included this round "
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
            "folder-watching sensor. Mutually exclusive with the sensor: two independent "
            "watermarks tracking the same folder would risk double-processing or confusing "
            "gaps, so only one trigger mechanism is built per component instance."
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
            "config) does when no new matching file is found. 'fail' (default) raises a clear "
            "failure so it alerts; 'skip' returns a clean no-op MaterializeResult. Meaningless "
            "for the sensor-driven path -- the sensor simply doesn't fire a run when nothing "
            "is new, so this field has no effect there."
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
            "remote path), `_source_modified` (the file's modified-time, epoch seconds), "
            "`_source_size` (bytes), and `_loaded_at` (load timestamp). 'skip_if_loaded' "
            "(default): before loading, check whether a row with the SAME `_source_file` AND "
            "`_source_modified` AND `_source_size` already exists in the destination table --  "
            "keyed on the file's full identity (not path alone), so a feed that re-uses a "
            "filename (e.g. a daily `orders.csv`) still loads each day's genuinely new content "
            "instead of treating 'same path' as 'already loaded'. 'replace_file': delete any "
            "existing rows for `_source_file` (path alone -- an explicit 'replace this path's "
            "data' action) first, then insert. 'none': always append (today's old, "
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
        description=(
            "What to do to the remote file after a load fails for a FILE-CONTENT reason "
            "(can't parse, schema-contract rejection, the all-null sanity check). 'quarantine' "
            "moves it under quarantine_path (which must already exist on the server) -- this "
            "is a best-effort side action; the run still fails either way. Never applies to an "
            "ENVIRONMENT error (missing destination driver, destination unreachable/"
            "unauthenticated, a dropped SFTP connection) -- those always leave the file in "
            "place regardless of this setting, since quarantining a perfectly good file "
            "because the environment is broken was a real, reported bug."
        ),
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

    # --- Row shaping (shared contract with the dlt API ingestion components) ---
    hash_columns: Optional[List[str]] = Field(
        default=None,
        description=(
            "Column names to pseudonymize (salted SHA-256, hex-encoded) before the data "
            "reaches the destination -- same deterministic-hashing pattern dlt's own docs "
            "recommend for PII (https://dlthub.com/docs/general-usage/customising-pipelines/"
            "pseudonymizing_columns). A column missing from a given file is "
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
        description="Column names to drop from every row before it reaches the destination. Applied before hash_columns (so a column in both ends up excluded, not hashed-then-excluded). A column missing from a given file is skipped, not an error, matching hash_columns.",
    )
    max_rows_per_resource: Optional[int] = Field(
        default=None,
        description="Caps how many rows each arrived file loads (CSV chunks of one file count together). Unset (default): no cap. This still loads real rows into the real destination -- it is not a dry run or a preview -- meant for a first run to check a connection and the shape of the data cheaply, not for routine use. Never applied unless you set it.",
    )
    persist_only: bool = Field(
        default=True,
        description="Default True: the asset persists every arrived file into the destination table and returns no DataFrame (a MaterializeResult). False: after loading, read this run's rows back from the destination (SQL destinations only) and return them as a DataFrame, so downstream assets can consume them through an IO manager.",
    )
    write_disposition: Optional[Literal["append", "replace", "merge"]] = Field(
        default=None,
        description="Override the dlt write disposition for every table this component loads. Unset (default): each resource keeps the disposition its source gives it (here: 'append', every file's rows are added to table_name). 'replace': each arrived file replaces the table's contents (the CSV chunks of one file are appended after its first chunk). 'merge' needs a primary key on the resource.",
    )
    include_preview_metadata: bool = Field(
        default=False,
        description="Include a preview of the rows this run loaded in the materialization metadata, read back from the destination table (SQL destinations only). Default False, since the component loads files without returning them.",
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
    column_lineage: Optional[Dict[str, List[str]]] = Field(
        default=None,
        description="Column-level lineage, emitted as `dagster/column_lineage` metadata on every materialization: {output column: [upstream columns]}, e.g. {'revenue': ['price', 'quantity']}. The upstream asset is `upstream_asset_key`, or the only entry of `deps`; with several upstream assets, name each column '<asset_key>:<column>'. Ignored with a warning when no upstream asset can be resolved.",
    )
    pool: Optional[str] = Field(
        default=None,
        description="Dagster's native named concurrency pool -- a cap on concurrent runs of every asset sharing the same pool name. The pool's slot count is configured at the deployment level (dagster.yaml's concurrency: pools:, or the Dagster+ UI), not here.",
    )

    @model_validator(mode="before")
    @classmethod
    def _coerce_field_shapes(cls, data):
        return coerce_field_shapes(data, lists=('owners', 'kinds', 'deps'), tags=('asset_tags',))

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
        hash_columns = self.hash_columns
        hash_salt = self.hash_salt
        hash_salt_env_var = self.hash_salt_env_var
        on_schema_change = self.on_schema_change
        exclude_columns = self.exclude_columns
        max_rows_per_resource = self.max_rows_per_resource
        preview_rows = self.preview_rows
        _column_lineage_md = _column_lineage_metadata(self)
        _freshness_policy = None
        if self.freshness_max_lag_minutes is not None:
            _freshness_policy = _freshness_policy_compat(self.freshness_max_lag_minutes, self.freshness_cron)
        op_name = self.asset_name
        resolved_sensor_name = self.sensor_name or f"{self.asset_name}_monitor"
        resource_key = self.resource_key
        min_file_age_seconds = self.min_file_age_seconds
        max_files_per_tick = self.max_files_per_tick
        required_resource_keys = {resource_key} if resource_key else set()
        default_status = (
            DefaultSensorStatus.RUNNING if self.default_status == "running"
            else DefaultSensorStatus.STOPPED
        )

        def _connect_sftp():
            """Shared connect helper -- returns (sftp, ssh_or_None). Raises on failure
            (caller decides skip vs. raise based on context -- sensor skips, asset raises)."""
            import paramiko
            if resource_key:
                raise RuntimeError("_connect_sftp: resource_key path handled by caller directly")
            import os
            username = os.environ.get(_self.username_env_var, "")
            password = os.environ.get(_self.password_env_var) if _self.password_env_var else None
            key_path = os.environ.get(_self.private_key_env_var) if _self.private_key_env_var else None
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
            return ssh.open_sftp(), ssh

        def _list_candidates(sftp, now: datetime) -> List[tuple]:
            """List remote_path, apply file_pattern + settle check. Returns
            (modified_dt, mtime, name, size) tuples -- NOT yet filtered by watermark."""
            import fnmatch
            candidates = []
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
                if min_file_age_seconds and (now - modified_dt).total_seconds() < min_file_age_seconds:
                    continue
                candidates.append((modified_dt, mtime, name, size))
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
            def sftp_ingestion_sensor(context: dg.SensorEvaluationContext, **_resources):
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
                    try:
                        sftp, ssh = _connect_sftp()
                    except Exception as e:
                        return dg.SensorResult(skip_reason=f"SFTP connect failed: {e}")

                now = datetime.now(timezone.utc)
                watermark_state = _parse_watermark_cursor(context.cursor)

                try:
                    all_candidates = _list_candidates(sftp, now)
                except Exception as e:
                    return dg.SensorResult(skip_reason=f"List dir failed: {e}")
                finally:
                    if not resource_key:
                        try:
                            sftp.close()
                            ssh.close()
                        except Exception:
                            pass

                included, new_state = _select_new_candidates(all_candidates, watermark_state, max_files_per_tick)

                run_requests = []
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

                if run_requests:
                    return dg.SensorResult(run_requests=run_requests, cursor=json.dumps(new_state))
                deferred = len(all_candidates) - len(included)
                if deferred > 0 and max_files_per_tick:
                    return dg.SensorResult(
                        skip_reason=f"{deferred} file(s) deferred past max_files_per_tick={max_files_per_tick} -- picked up on a later tick",
                    )
                return dg.SensorResult(skip_reason=f"No new files in {_self.remote_path}")

            return sftp_ingestion_sensor

        # -------------------------- the asset half --------------------------
        class SftpIngestConfig(Config):
            # Optional: when every field is left unset (no run_config block at all),
            # the asset self-resolves which file(s) to load -- see on_missing_file.
            remote_path: Optional[str] = None  # full remote file path
            filename: Optional[str] = None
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
        _inferred_kinds = list(self.kinds or []) + ["sftp"]
        if self.destination and self.destination in _kind_map:
            _inferred_kinds.append(_kind_map[self.destination])
        if not _inferred_kinds:
            _inferred_kinds = ["python"]
        kinds = set(dict.fromkeys(_inferred_kinds))
        asset_key = dg.AssetKey.from_user_string(self.asset_name)

        @dg.asset(
            key=asset_key,
            description=self.description or f"SFTP ({self.remote_path}) -> {self.table_name}",
            group_name=self.group_name,
            owners=self.owners or [],
            kinds=kinds,
            retry_policy=_retry_policy,
            required_resource_keys={resource_key} if resource_key else set(),
            pool=_self.pool,
            tags=dict(_self.asset_tags or {}),
            deps=[dg.AssetKey.from_user_string(k) for k in (_self.deps or [])],
            freshness_policy=_freshness_policy,
        )
        def sftp_ingestion_asset(context: AssetExecutionContext, config: SftpIngestConfig):
            if _column_lineage_md:
                context.add_output_metadata(_column_lineage_md)
            import dlt
            import pandas as pd
            import paramiko
            from io import BytesIO
            from dlt.common.exceptions import MissingDependencyException
            from dlt.destinations.exceptions import DestinationException

            # Environment errors: never quarantine, always just fail (retryable once
            # the environment is fixed). File-content errors (anything else) DO
            # quarantine under on_failure='quarantine'. See module docstring.
            _ENVIRONMENT_EXCEPTION_TYPES = (
                MissingDependencyException, DestinationException,
                paramiko.SSHException, OSError,
            )

            ssh = None
            if resource_key:
                _res = getattr(context.resources, resource_key, None)
                if _res is None:
                    raise ValueError(f"Resource {resource_key!r} is not registered in this project's Definitions.")
                sftp = _res.get_client()
            else:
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

            try:
                # ---- resolve which file(s) to process ----
                self_resolving = config.remote_path is None
                new_watermark_state = None
                if not self_resolving:
                    files_to_process = [(config.remote_path, config.filename, config.file_size, config.modified_time)]
                else:
                    prior_state = _read_prior_watermark_state(context, asset_key)
                    now = datetime.now(timezone.utc)
                    all_candidates = _list_candidates(sftp, now)
                    included, new_watermark_state = _select_new_candidates(all_candidates, prior_state, max_files_per_tick)
                    if not included:
                        if _self.on_missing_file == "fail":
                            raise dg.Failure(
                                description=(
                                    f"No new file matching {_self.file_pattern!r} found in "
                                    f"{_self.remote_path!r} (on_missing_file='fail')."
                                ),
                            )
                        return dg.MaterializeResult(metadata={
                            "skipped": MetadataValue.bool(True),
                            "reason": MetadataValue.text(f"no new file matching {_self.file_pattern!r} (on_missing_file=skip)"),
                        })
                    files_to_process = [
                        (f"{_self.remote_path.rstrip('/')}/{name}", name, size, int(mtime))
                        for (modified_dt, mtime, name, size) in included
                    ]

                dtype_mapping = None
                if _self.dtype_mapping:
                    try:
                        dtype_mapping = json.loads(_self.dtype_mapping)
                    except json.JSONDecodeError as e:
                        raise ValueError(f"SftpIngestionComponent: dtype_mapping is not valid JSON: {e}") from e

                dataset_name = _self.dataset_name or _self.asset_name
                is_non_sql = _self.destination in _NON_SQL_DESTINATIONS

                pipeline = dlt.pipeline(
                    pipeline_name=f"{_self.asset_name}_pipeline",
                    destination=_self._resolve_destination_with_bucket(),
                    staging=_self._resolve_staging(),
                    dataset_name=dataset_name,
                )


                def _load(frame, disposition, limit):

                    """Load one parsed DataFrame (a whole file, or one CSV chunk) into table_name.


                    Unless exclude_columns / hash_columns / max_rows_per_resource is set, the DataFrame goes to dlt as-is

                    (unchanged default). With any of them set, it becomes a dlt resource of row dicts so the shared

                    add_map / add_limit helpers apply exactly as they do in every other dlt ingestion component."""

                    data = frame

                    if exclude_columns or hash_columns or limit:

                        data = dlt.resource(

                            frame.astype(object).where(frame.notna(), None).to_dict("records"),

                            name=_self.table_name,

                        )

                        if exclude_columns:

                            _apply_exclude_columns([data], exclude_columns)

                        if hash_columns:

                            _apply_hash_columns([data], hash_columns, hash_salt, hash_salt_env_var)

                        if limit:

                            _apply_max_rows_per_resource([data], limit)

                    pipeline.run(

                        data, table_name=_self.table_name, write_disposition=disposition,

                        schema_contract=_resolve_schema_contract(on_schema_change),

                    )

                    return min(len(frame), limit) if limit else len(frame)

                total_rows = 0
                total_cols = 0
                files_loaded: List[str] = []
                files_skipped: List[str] = []

                for remote_path, filename, file_size, modified_time in files_to_process:
                    fmt = _self.file_format
                    if fmt == "auto":
                        lname = filename.lower()
                        fmt = "parquet" if lname.endswith(".parquet") else "json" if lname.endswith(".json") else "csv"

                    loaded_at = datetime.now(timezone.utc).isoformat()

                    def _stamp(df: pd.DataFrame) -> pd.DataFrame:
                        df = df.copy()
                        df["_source_file"] = remote_path
                        df["_source_modified"] = modified_time
                        df["_source_size"] = file_size
                        df["_loaded_at"] = loaded_at
                        return df

                    def _check_not_all_null(df: pd.DataFrame, where: str):
                        if len(df) > 0 and bool(df.isnull().all().all()):
                            raise ValueError(
                                f"{where}: parsed {filename!r} but every value in all "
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
                                        remote_path, modified_time, file_size,
                                    ) as cur:
                                        count = cur.fetchone()[0]
                                if count and count > 0:
                                    if _self.dedup_mode == "skip_if_loaded":
                                        already_loaded = True
                                    elif _self.dedup_mode == "replace_file":
                                        with pipeline.sql_client() as client:
                                            client.execute_sql(
                                                f"DELETE FROM {dataset_name}.{_self.table_name} WHERE _source_file = %s",
                                                remote_path,
                                            )
                            except Exception as e:
                                # Deliberately broad: this is a best-effort pre-check, and the
                                # overwhelmingly common failure here is simply "table doesn't
                                # exist yet" (first load) -- including dlt's own
                                # DatabaseUndefinedRelation (a DestinationException subclass,
                                # which would otherwise be misclassified as a hard environment
                                # failure here). A GENUINE environment problem (destination
                                # truly unreachable, missing driver) surfaces again moments
                                # later at pipeline.run() below, where the outer handler
                                # correctly classifies it as an environment error.
                                context.log.info(f"Dedup check could not run (likely first load, table doesn't exist yet): {e}")

                    if already_loaded:
                        context.log.info(f"{remote_path} already loaded -- skipping (dedup_mode=skip_if_loaded)")
                        files_skipped.append(remote_path)
                        continue

                    if fmt == "csv" and _self.chunk_size:
                        csv_kwargs = {"delimiter": _self.csv_delimiter, "header": _self.header_row, "dtype": dtype_mapping, "chunksize": _self.chunk_size}
                        if _self.csv_quotechar is not None:
                            csv_kwargs["quotechar"] = _self.csv_quotechar
                        if _self.csv_escapechar is not None:
                            csv_kwargs["escapechar"] = _self.csv_escapechar
                        buf = BytesIO()
                        sftp.getfo(remote_path, buf)
                        buf.seek(0)
                        _file_rows = 0
                        _disposition = _self.write_disposition or "append"
                        for chunk in pd.read_csv(buf, **csv_kwargs):
                            if max_rows_per_resource and _file_rows >= max_rows_per_resource:
                                break
                            _check_not_all_null(chunk, filename)
                            chunk = _stamp(chunk)
                            _loaded = _load(chunk, _disposition, (max_rows_per_resource - _file_rows) if max_rows_per_resource else None)
                            _file_rows += _loaded
                            if _disposition == "replace":
                                _disposition = "append"  # later chunks of the same file add to it
                            total_rows += _loaded
                            total_cols = len(chunk.columns)
                    else:
                        buf = BytesIO()
                        sftp.getfo(remote_path, buf)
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
                        _check_not_all_null(df, filename)
                        df = _stamp(df)
                        total_rows += _load(df, _self.write_disposition or "append", max_rows_per_resource)
                        total_cols = len(df.columns)

                    if _self.on_success == "archive":
                        dest = f"{_self.archive_path.rstrip('/')}/{filename}"
                        sftp.posix_rename(remote_path, dest)
                    elif _self.on_success == "delete":
                        sftp.remove(remote_path)
                    files_loaded.append(remote_path)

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
                returned_df = None
                if files_loaded and not is_non_sql and (not _self.persist_only or _self.include_preview_metadata):
                    try:
                        _placeholders = ", ".join(["%s"] * len(files_loaded))
                        with pipeline.sql_client() as client:
                            with client.execute_query(
                                f"SELECT * FROM {dataset_name}.{_self.table_name} WHERE _source_file IN ({_placeholders})",
                                *files_loaded,
                            ) as cur:
                                returned_df = cur.df()
                    except Exception as e:
                        context.log.warning(f"Could not read this run's rows back from {dataset_name}.{_self.table_name}: {e}")
                if _self.include_preview_metadata and returned_df is not None and len(returned_df) > 0:
                    try:
                        _prev = returned_df.sample(min(preview_rows, len(returned_df))) if len(returned_df) > preview_rows * 10 else returned_df.head(preview_rows)
                        metadata["preview"] = MetadataValue.md(_prev.to_markdown(index=False))
                    except Exception as _e:
                        context.log.warning(f"preview emission failed: {_e}")
                if not _self.persist_only and not is_non_sql:
                    return dg.Output(value=returned_df if returned_df is not None else pd.DataFrame(), metadata=metadata)
                return dg.MaterializeResult(metadata=metadata)

            except _ENVIRONMENT_EXCEPTION_TYPES:
                # Environment/infrastructure error -- never quarantine a good file for this.
                raise
            except dg.Failure:
                raise
            except Exception:
                # File-content error -- quarantine applies (only meaningful for the
                # single-file, sensor-driven path; self-resolving runs may have loaded
                # several files before this one failed, those are left as-is).
                if _self.on_failure == "quarantine":
                    _bad_path = config.remote_path
                    _bad_name = config.filename
                    if _bad_path is None:
                        # Self-resolving path failed mid-loop -- quarantine the file that
                        # was being processed when the exception was raised, if we can
                        # still identify it (best-effort; the loop variable may not be
                        # in scope if the failure happened before the loop started).
                        _bad_path = locals().get("remote_path")
                        _bad_name = locals().get("filename")
                    if _bad_path and _bad_name:
                        try:
                            dest = f"{_self.quarantine_path.rstrip('/')}/{_bad_name}"
                            sftp.posix_rename(_bad_path, dest)
                        except Exception as qe:
                            context.log.warning(f"Could not quarantine {_bad_path}: {qe}")
                raise
            finally:
                if ssh is not None:
                    try:
                        sftp.close()
                        ssh.close()
                    except Exception:
                        pass

        definitions_kwargs: Dict[str, Any] = {"assets": [sftp_ingestion_asset]}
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

"""SQL Monitor Sensor Component.

Monitors a SQL database table for new or updated rows and triggers jobs when
changes are detected. Tracks state via a watermark column (e.g., updated_at,
created_at, or an auto-increment ID). Passes row information via run_config
to downstream assets.
"""

import re
import contextlib
import json
import os
from datetime import datetime, timedelta, timezone
from typing import Optional, Union

from dagster import (
    AssetKey,
    AssetMaterialization,
    AssetObservation,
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


# Cursor meaning "no watermark yet; process every row from the oldest".
_START_CURSOR = "__sql_monitor_start__"


# BEGIN sql connection helper (inlined per component; keep copies identical, see tests/test_sensor_connections.py)
class _PlainSqlEngine:
    """The part of a SQLAlchemy engine this component uses (connect / execute / dispose), over a connection that only has
    get_connection(): Snowflake, DuckDB, MySQL, Redshift, Databricks, Trino and so on."""

    def __init__(self, resource):
        self._resource = resource

    @contextlib.contextmanager
    def connect(self):
        with contextlib.ExitStack() as stack:
            opened = self._resource.get_connection()
            if hasattr(opened, "cursor"):
                stack.callback(opened.close)
            else:  # get_connection() is a context manager
                opened = stack.enter_context(opened)
            yield _PlainSqlConnection(opened)

    def dispose(self):
        pass


class _PlainSqlConnection:
    def __init__(self, connection):
        self._connection = connection

    def execute(self, statement, params=None):
        def literal(match):
            value = (params or {}).get(match.group(1))
            if match.group(1) not in (params or {}):
                return match.group(0)
            if isinstance(value, (int, float)):
                return str(value)
            value = str(value)
            if "\\" in value:  # some databases read a backslash as an escape
                raise ValueError(f"Can't use {value!r} in a query: it contains a backslash.")
            return "'" + value.replace("'", "''") + "'"

        cursor = self._connection.cursor()
        cursor.execute(re.sub(r"(?<!:):([A-Za-z_]\w*)", literal, getattr(statement, "text", statement)))
        return _PlainSqlResult([c[0] for c in cursor.description or []], cursor.fetchall() if cursor.description else [])


class _PlainSqlResult:
    def __init__(self, columns, rows):
        self._columns, self._rows = columns, [tuple(row) for row in rows]

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def scalar(self):
        return self._rows[0][0] if self._rows else None

    def mappings(self):
        return _PlainSqlResult(self._columns, [])._with(dict(zip(self._columns, row)) for row in self._rows)

    def _with(self, rows):
        self._rows = list(rows)
        return self

    def all(self):
        return self._rows


def _sql_engine(resource):
    """Something to run SQL with, from a connection set up in this project (or a SQLAlchemy engine)."""
    if hasattr(resource, "connect"):
        return resource
    if hasattr(resource, "get_engine"):
        return resource.get_engine()
    if isinstance(getattr(resource, "connection_string", None), str):
        from sqlalchemy import create_engine

        return create_engine(resource.connection_string)
    if hasattr(resource, "get_connection"):
        return _PlainSqlEngine(resource)
    raise TypeError(f"{type(resource).__name__} isn't a database connection.")
# END sql connection helper


class SQLMonitorSensorComponent(Component, Model, Resolvable):
    """Component for monitoring a SQL database table for new or updated rows.

    This sensor queries a database table for rows where a watermark column
    (e.g., updated_at, created_at, or an integer ID) is greater than the last
    seen value. The watermark is stored in the sensor cursor.

    Supports any database with a SQLAlchemy-compatible driver:
    PostgreSQL, MySQL, SQL Server, SQLite, Snowflake, BigQuery, Redshift, etc.

    Example:
        ```yaml
        type: dagster_community_components.SQLMonitorSensorComponent
        attributes:
          sensor_name: orders_table_sensor
          connection_string_env_var: DATABASE_URL
          table_name: orders
          watermark_column: updated_at
          job_name: process_new_orders_job
          minimum_interval_seconds: 60
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    connection_string_env_var: Optional[str] = Field(
        default=None,
        description="Name of the environment variable containing the SQLAlchemy connection string "
                    "(e.g., 'postgresql://user:pass@host:5432/db'). Set this OR resource_key, not both.",
        json_schema_extra={"ui:widget": "env_var"},
    )

    table_name: str = Field(
        description="Name of the table to monitor. Use 'schema.table' for non-default schemas."
    )

    watermark_column: Union[str, int] = Field(
        description="Column used to detect new/updated rows (e.g., 'updated_at', 'created_at', 'id').",
    )

    where_clause: Optional[str] = Field(
        default=None,
        description=(
            "Optional static SQL condition appended to the sensor's own watermark filter "
            "(e.g. \"status != 'cancelled'\" or \"region = 'us-east'\"). Spliced in as "
            "`WHERE {watermark_column} > :watermark AND ({where_clause})`. This must be a "
            "config-time string the operator writes, never built from row/user input -- it is "
            "concatenated directly into the query (matching how table_name/watermark_column are "
            "already interpolated here), not parameterized. Only applies to the native "
            "SQLAlchemy path; ignored when resource_key is a Python resource with its own "
            ".poll(), which decides what rows it returns."
        ),
    )

    job_name: str = Field(description="Name of the job to trigger when new rows are detected")

    id_column: Optional[Union[str, int]] = Field(
        default=None,
        description="Primary key column used as the run_key for deduplication. "
                    "Defaults to the watermark_column if not set."
    )

    batch_size: int = Field(
        default=100,
        description="Maximum number of rows to return per sensor evaluation"
    )

    process_existing_on_start: bool = Field(
        default=False,
        description=(
            "SQLAlchemy path. False (default): the first tick records the table's current "
            "MAX(watermark_column) and processes nothing (only rows added later trigger runs). "
            "True: the first tick processes the rows already in the table, oldest first, "
            "batch_size per tick. Either way, a first tick on an empty table records a "
            "'start from the beginning' cursor, so the first rows that arrive are processed."
        ),
    )

    minimum_interval_seconds: int = Field(
        default=60,
        description="Minimum time (in seconds) between sensor evaluations"
    )

    resource_key: Optional[str] = Field(
        default=None,
        description=(
            "Name (resource_key) of a database connection in this project. Its login is used instead of the "
            "connection settings here. Set this or connection_string_env_var, not both. A resource written "
            "in Python with .poll(source, cursor) -> [{id, ts, source, payload}] also works, and is asked "
            "instead."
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
            "Optional asset key (e.g. 'orders_source') to receive an "
            "AssetObservation on every tick that yields new rows. Metadata "
            "includes table, new_rows, last_event_id, last_watermark — lets an "
            "observable-source asset in the graph show a live timeline of row "
            "arrivals in the Dagster UI."
        ),
    )

    default_status: str = Field(
        default="running",
        description="Default status of the sensor (running or stopped)"
    )

    partition_mode: str = Field(
        default="run_config",
        description=(
            "How the sensor surfaces detected rows to downstream assets:\n"
            "  'run_config' (default) — yields RunRequest with the row's "
            "data in run_config, same as today.\n"
            "  'dynamic_partition' — registers each new row as a dynamic "
            "partition via context.instance.add_dynamic_partitions(), "
            "then yields RunRequest(partition_key=...). Lets you track "
            "every processed row and re-run any specific one on demand "
            "from the UI -- one partition per processed row.\n"
            "  'both' — does both: registers a dynamic partition AND "
            "embeds the row's data in run_config."
        ),
    )
    dynamic_partitions_name: Optional[str] = Field(
        default=None,
        description=(
            "Required when partition_mode is 'dynamic_partition' or 'both'. "
            "Must match the downstream asset's `dynamic_partition_name:` field."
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
        default="{row_id}",
        description=(
            "Template for the partition key registered per detected row. "
            "Available fields: `{table_name}`, `{row_id}`, `{watermark}`. "
            "Default `{row_id}` matches the id_column value used as the "
            "run_key today."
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

    @model_validator(mode="after")
    def _check_connection_source(self):
        if bool(self.connection_string_env_var) == bool(self.resource_key):
            raise ValueError(
                "SQLMonitorSensorComponent: set exactly one of connection_string_env_var "
                "or resource_key, not both and not neither."
            )
        return self

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='SQL Monitor Sensor', editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        sensor_name = self.sensor_name
        connection_string_env_var = self.connection_string_env_var
        table_name = self.table_name
        watermark_column = self.watermark_column
        where_clause = self.where_clause
        job_name = self.job_name
        id_column = self.id_column or watermark_column
        batch_size = self.batch_size
        process_existing_on_start = self.process_existing_on_start
        minimum_interval_seconds = self.minimum_interval_seconds
        default_status_str = self.default_status
        resource_key = self.resource_key
        op_name = self.op_name or "config"
        source_asset_key = self.source_asset_key
        partition_mode = (self.partition_mode or "run_config").lower()
        dynamic_partitions_name = self.dynamic_partitions_name
        dynamic_partition_keep_days = self.dynamic_partition_keep_days
        dynamic_partition_state_path = self.dynamic_partition_state_path or f"./{sensor_name}_dynamic_partition_state.json"
        partition_key_template = self.partition_key_template or "{row_id}"

        if partition_mode not in ("run_config", "dynamic_partition", "both"):
            raise ValueError(
                f"partition_mode must be 'run_config' | 'dynamic_partition' | "
                f"'both', got {partition_mode!r}"
            )
        if partition_mode in ("dynamic_partition", "both") and not dynamic_partitions_name:
            raise ValueError(
                f"partition_mode={partition_mode!r} requires dynamic_partitions_name "
                "to match the downstream asset's dynamic_partition_name field."
            )

        default_status = (
            DefaultSensorStatus.RUNNING
            if default_status_str == "running"
            else DefaultSensorStatus.STOPPED
        )

        required_resource_keys = {resource_key} if resource_key else set()

        def _build_run_request(run_key: str, row_id: str, watermark_str: str, config_block: dict):
            """Shared across both execution paths: either embeds config_block in
            run_config (default), registers a dynamic partition, or both."""
            if partition_mode in ("dynamic_partition", "both"):
                partition_key = partition_key_template.format(
                    table_name=table_name, row_id=row_id, watermark=watermark_str,
                )
                return partition_key, RunRequest(
                    run_key=run_key,
                    partition_key=partition_key,
                    run_config={"ops": {op_name: {"config": config_block}}} if partition_mode == "both" else None,
                )
            return None, RunRequest(run_key=run_key, run_config={"ops": {op_name: {"config": config_block}}})

        def _dynamic_partitions_requests(new_partition_keys: list) -> list:
            """Builds the Add/Delete dynamic-partition requests for this tick: an Add for
            every newly-seen key, plus a Delete for anything pruning found stale. Pruning
            runs every tick (not just when new rows are found) -- stale partitions must
            age out even on a quiet tick."""
            requests = []
            if new_partition_keys and dynamic_partitions_name:
                from dagster import AddDynamicPartitionsRequest
                requests.append(AddDynamicPartitionsRequest(
                    partitions_def_name=dynamic_partitions_name, partition_keys=new_partition_keys,
                ))
            if dynamic_partition_keep_days and dynamic_partitions_name:
                stale_keys, pruned_state = _prune_stale_dynamic_partitions(
                    dynamic_partition_state_path, dynamic_partition_keep_days,
                    datetime.now(timezone.utc), new_partition_keys,
                )
                if stale_keys:
                    from dagster import DeleteDynamicPartitionsRequest
                    requests.append(DeleteDynamicPartitionsRequest(
                        partitions_def_name=dynamic_partitions_name, partition_keys=stale_keys,
                    ))
                _write_prune_state(dynamic_partition_state_path, pruned_state)
            return requests

        _event_cls = AssetMaterialization if self.emit_materialization else AssetObservation

        def _observation(new_rows: int, last_id: Optional[str], last_watermark) -> list:
            if not source_asset_key or new_rows == 0:
                return []
            return [
                _event_cls(
                    asset_key=AssetKey.from_user_string(source_asset_key),
                    metadata={
                        "table": table_name,
                        "new_rows": new_rows,
                        "last_event_id": last_id or "",
                        "last_watermark": str(last_watermark) if last_watermark is not None else "",
                    },
                )
            ]

        @sensor(
            name=sensor_name,
            minimum_interval_seconds=minimum_interval_seconds,
            default_status=default_status,
            job_name=job_name,
            required_resource_keys=required_resource_keys,
        )
        def sql_sensor(context: SensorEvaluationContext, **_resources):
            """Sensor that monitors a SQL table for new or updated rows."""
            # ── Resource-backed path (demo-mode seam or shared client) ──────
            connection = getattr(context.resources, resource_key, None) if resource_key else None
            if resource_key and (connection is None or hasattr(connection, "poll")):
                client = getattr(context.resources, resource_key, None)
                if client is None:
                    return SensorResult(skip_reason=f"resource '{resource_key}' not found on context")
                try:
                    events = client.poll(table_name, context.cursor)
                except Exception as e:
                    context.log.error(f"resource '{resource_key}'.poll failed: {e}")
                    return SensorResult(skip_reason=f"resource poll failed: {e}")

                run_requests = []
                new_partition_keys = []
                last_id = context.cursor
                last_ts = None
                for event in events or []:
                    eid = str(event.get("id"))
                    ets = event.get("ts")
                    src = event.get("source", table_name)
                    payload = event.get("payload") or {}
                    payload_dict = dict(payload) if not isinstance(payload, str) else {}
                    serialized = payload if isinstance(payload, str) else json.dumps(
                        {k: str(v) for k, v in payload_dict.items()}
                    )
                    columns_json = json.dumps(list(payload_dict.keys()))
                    watermark_str = str(ets) if ets is not None else ""
                    config_block = {
                        # Native SQL shape (backward compat)
                        "table_name": table_name,
                        "watermark_column": str(watermark_column),
                        "watermark_value": watermark_str,
                        "row_id_column": str(id_column),
                        "row_id": eid,
                        "row": serialized,
                        "columns": columns_json,
                        # Resource-contract shape
                        "source": src,
                    }
                    partition_key, run_request = _build_run_request(
                        f"{table_name}-{eid}", eid, watermark_str, config_block,
                    )
                    if partition_key:
                        new_partition_keys.append(partition_key)
                    run_requests.append(_for_any_job(run_request))
                    last_id = eid
                    last_ts = ets

                dynamic_partitions_requests = _dynamic_partitions_requests(new_partition_keys)

                if run_requests:
                    context.log.info(
                        f"Found {len(run_requests)} new row(s) in '{table_name}' (via resource '{resource_key}')"
                    )
                    return SensorResult(
                        run_requests=run_requests,
                        dynamic_partitions_requests=dynamic_partitions_requests,
                        cursor=last_id,
                        asset_events=_observation(len(run_requests), last_id, last_ts),
                    )
                if dynamic_partitions_requests:
                    return SensorResult(dynamic_partitions_requests=dynamic_partitions_requests)
                return SensorResult(skip_reason=f"No new rows in '{table_name}' (via resource '{resource_key}')")

            # ── SQLAlchemy native path ──────────────────────────────────────
            try:
                from sqlalchemy import create_engine, text
            except ImportError:
                return SensorResult(
                    skip_reason="sqlalchemy is not installed. Run: pip install sqlalchemy"
                )

            conn_str = os.environ.get(connection_string_env_var) if connection is None else None
            if connection is None and not conn_str:
                return SensorResult(
                    skip_reason=f"Environment variable '{connection_string_env_var}' is not set"
                )

            # cursor stores the last-seen watermark value as a JSON string
            last_watermark = context.cursor  # None on first run

            try:
                engine = create_engine(conn_str) if connection is None else _sql_engine(connection)
            except Exception as e:
                context.log.error(f"Failed to create database engine: {e}")
                return SensorResult(skip_reason=f"Failed to create database engine: {e}")

            # _START_CURSOR: no watermark yet, process from the oldest row. Set when the first
            # tick finds an empty table (so the first rows to arrive aren't skipped) or when
            # process_existing_on_start is on.
            from_start = last_watermark == _START_CURSOR or (last_watermark is None and process_existing_on_start)

            run_requests = []
            new_partition_keys = []
            new_watermark = None if from_start else last_watermark
            last_row_id: Optional[str] = None

            try:
                with engine.connect() as conn:
                    if last_watermark is None and not from_start:
                        # First run — get current max watermark and stop (don't process historical data)
                        max_query = f"SELECT MAX({watermark_column}) FROM {table_name}"
                        if where_clause:
                            max_query += f" WHERE ({where_clause})"
                        result = conn.execute(text(max_query))
                        max_val = result.scalar()
                        if max_val is None:
                            # Empty table: remember that we started, so the first rows that
                            # arrive are processed instead of re-initializing every tick.
                            context.log.info(
                                f"First run: '{table_name}' has no rows yet. The first rows that "
                                "arrive will be processed."
                            )
                            return SensorResult(
                                skip_reason="Table empty on first run — its first rows will be processed",
                                cursor=_START_CURSOR,
                            )
                        new_watermark = str(max_val)
                        context.log.info(
                            f"First run: watermark initialized to {new_watermark}. "
                            "New rows after this point will be processed."
                        )
                        return SensorResult(
                            skip_reason="Watermark initialized — will process new rows on next evaluation",
                            cursor=new_watermark,
                        )

                    # Query for rows newer than the last watermark (or every row, from the start)
                    conditions = [] if from_start else [f"{watermark_column} > :watermark"]
                    if where_clause:
                        conditions.append(f"({where_clause})")
                    where_sql = f"WHERE {' AND '.join(conditions)} " if conditions else ""
                    query = text(
                        f"SELECT * FROM {table_name} "
                        f"{where_sql}"
                        f"ORDER BY {watermark_column} ASC "
                        f"LIMIT :batch_size"
                    )
                    params = {"batch_size": batch_size}
                    if not from_start:
                        params["watermark"] = last_watermark
                    result = conn.execute(query, params)
                    rows = result.mappings().all()

                    for row in rows:
                        row_dict = dict(row)
                        row_id = str(row_dict.get(id_column, ""))
                        watermark_val = row_dict.get(watermark_column)

                        # Serialize all values to strings for run_config transport
                        serializable_row = {k: str(v) for k, v in row_dict.items()}
                        watermark_str = str(watermark_val)

                        config_block = {
                            # Native SQL shape (backward compat)
                            "table_name": table_name,
                            "watermark_column": str(watermark_column),
                            "watermark_value": watermark_str,
                            "row_id_column": str(id_column),
                            "row_id": row_id,
                            "row": json.dumps(serializable_row),
                            "columns": json.dumps(list(row_dict.keys())),
                            # Resource-contract shape (parity w/ demo-mode)
                            "source": table_name,
                        }
                        partition_key, run_request = _build_run_request(
                            f"{table_name}-{id_column}-{row_id}", row_id, watermark_str, config_block,
                        )
                        if partition_key:
                            new_partition_keys.append(partition_key)
                        run_requests.append(_for_any_job(run_request))

                        if new_watermark is None or watermark_str > new_watermark:
                            new_watermark = watermark_str
                        last_row_id = row_id

            except Exception as e:
                context.log.error(f"Error querying table '{table_name}': {e}")
                return SensorResult(skip_reason=f"Error querying database: {e}")

            dynamic_partitions_requests = _dynamic_partitions_requests(new_partition_keys)

            if run_requests:
                context.log.info(
                    f"Found {len(run_requests)} new/updated row(s) in '{table_name}' "
                    f"(watermark: {last_watermark} → {new_watermark})"
                )
                return SensorResult(
                    run_requests=run_requests,
                    dynamic_partitions_requests=dynamic_partitions_requests,
                    cursor=new_watermark,
                    asset_events=_observation(len(run_requests), last_row_id, new_watermark),
                )

            if new_watermark is None and from_start:
                new_watermark = _START_CURSOR  # still nothing: keep starting from the beginning

            if dynamic_partitions_requests:
                return SensorResult(dynamic_partitions_requests=dynamic_partitions_requests, cursor=new_watermark)

            return SensorResult(
                skip_reason=f"No new rows in '{table_name}' since watermark {last_watermark}",
                cursor=new_watermark,
            )

        return Definitions(sensors=[sql_sensor])

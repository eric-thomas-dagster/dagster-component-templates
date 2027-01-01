"""SQL Server CDC Monitor Sensor Component.

Micro-batch change-data-capture source using SQL Server's full **Change Data
Capture** feature (`cdc.<capture_instance>_CT` system tables + the
`cdc.fn_cdc_get_all_changes_<capture_instance>` table function) -- NOT the
lighter-weight **Change Tracking** feature this registry's existing
`sql_server_change_tracking_asset` already covers. Change Tracking only
exposes an I/U/D flag plus each row's CURRENT values (joined back from the
base table); it cannot give you an update's BEFORE values at all. Full CDC
reads the transaction log itself, so both before- and after- row images are
available for updates -- the same `_cdc_op`/`before`/`after` contract this
registry's `mysql_cdc_monitor` already established, so the same downstream
CDC-apply sinks (the `delete_column`-based modes on `dataframe_to_delta_table`
/ `sql_to_database_asset` / `dataframe_to_databricks`) can consume either
source's output identically.

Requires CDC already enabled server-side -- this component only reads:
    ALTER DATABASE <db> SET ... (enable_broker not required)
    EXEC sys.sp_cdc_enable_db;
    EXEC sys.sp_cdc_enable_table @source_schema = N'<schema>', @source_name = N'<table>',
         @role_name = NULL, @supports_net_changes = 0;

Real, verified T-SQL (Microsoft Learn, `cdc.fn_cdc_get_all_changes_<capture_
instance>`, checked 2026-11-25):
  - `cdc.fn_cdc_get_all_changes_<capture_instance>(from_lsn, to_lsn, 'all update old')`
    returns one row per change; with the `'all update old'` row-filter option,
    an UPDATE is represented as TWO rows (before + after) rather than one.
  - `__$operation`: 1 = delete, 2 = insert, 3 = update (before-image, only
    with 'all update old'), 4 = update (after-image).
  - `sys.fn_cdc_get_min_lsn('<capture_instance>')` -- the oldest LSN this
    capture instance's cleanup job still retains. If the stored cursor is
    older than this, history needed to resume cleanly has already been
    purged -- this fails the tick loudly (same as MySQL's binlog-purged
    error 1236 handling) rather than silently skipping the gap.
  - `sys.fn_cdc_get_max_lsn()` -- the server's current max LSN (database-
    wide, not per-table) -- the "catch up to" boundary each tick.
  - `sys.fn_cdc_increment_lsn(lsn)` -- the next LSN strictly after a given
    one; used to build the next tick's `from_lsn` from the previous tick's
    `to_lsn` so the boundary row is never reprocessed.

Capture instances are discovered (not declared) each tick by querying
`cdc.change_tables` joined to `sys.schemas`/`sys.tables` -- a table can have
more than one capture instance (e.g. during a column-list migration), so a
pattern can resolve to more than one instance for the same table; all
matching instances are queried.
"""

import fnmatch
import json
from datetime import date, datetime
from decimal import Decimal
from typing import List, Optional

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


def _jsonable(value):
    """SQL Server column values can be datetime/date/Decimal/bytes/memoryview
    -- none of those round-trip through Dagster's run_config JSON
    serialization, so coerce them to plain str/hex, matching
    mysql_cdc_monitor's own `_jsonable` convention exactly so a downstream
    consumer handles both sources' events identically."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        b = bytes(value)
        try:
            return b.decode("utf-8")
        except UnicodeDecodeError:
            return b.hex()
    return str(value)


def _jsonable_row(row: Optional[dict]) -> Optional[dict]:
    if row is None:
        return None
    return {k: _jsonable(v) for k, v in row.items()}


def _lsn_to_hex(lsn) -> Optional[str]:
    if lsn is None:
        return None
    return bytes(lsn).hex()


def _lsn_from_hex(hex_str: Optional[str]):
    if hex_str is None:
        return None
    return bytes.fromhex(hex_str)


class SQLServerCDCMonitorSensorComponent(Component, Model, Resolvable):
    """Component for micro-batch SQL Server CDC via `cdc.fn_cdc_get_all_changes_*`.

    Reads SQL Server's Change Data Capture change tables from a stored LSN
    position, classifies each row change as insert/update/delete (with real
    before/after values for updates), batches everything from one tick into
    a single RunRequest, and stops once it has caught up to
    `sys.fn_cdc_get_max_lsn()` -- it never blocks waiting for new events.

    One sensor can track a single database (`database`) or several at once
    (`databases`). Unlike mysql_cdc_monitor/postgres_cdc_monitor (one global
    binlog/slot position covers the whole server regardless of schema
    count), SQL Server's LSNs are database-wide but NOT comparable across
    databases -- a position from one database means nothing in another.
    Multi-database mode therefore opens one connection and keeps one
    independent LSN cursor PER tracked database (the same way
    slack_agent_request_sensor keeps one cursor per channel): one
    database's purged-history failure never blocks or resets another
    database's position.

    Example:
        ```yaml
        type: dagster_community_components.SQLServerCDCMonitorSensorComponent
        attributes:
          sensor_name: orders_cdc_sensor
          host: db.internal
          username: cdc_reader
          password_env_var: MSSQL_CDC_PASSWORD
          database: sales
          table_patterns:
            - dbo.orders
            - dbo.order_items_*
          job_name: apply_sales_cdc_job
        ```
    """

    sensor_name: str = Field(description="Unique name for this sensor")

    host: str = Field(description="SQL Server host")
    port: int = Field(default=1433, description="SQL Server port")
    username: str = Field(description="SQL Server login with db_owner (or equivalent SELECT + cdc-role) on `database`")
    password_env_var: Optional[str] = Field(
        default=None,
        description="Environment variable holding the SQL Server password",
        json_schema_extra={"ui:widget": "env_var"},
    )
    driver: str = Field(
        default="pymssql",
        description="'pymssql' (pure Python, default) or 'pyodbc' (requires ODBC Driver 18 installed) -- matches mssql_resource's convention.",
    )
    encrypt: bool = Field(default=True, description="Enable connection encryption. Required for Azure SQL.")
    trust_server_certificate: bool = Field(
        default=False,
        description="When True, skip server-cert verification. Use only for self-signed local SQL Server.",
    )

    database: Optional[str] = Field(
        default=None,
        description=(
            "Which SQL Server database to track. CDC must already be "
            "enabled on it (sys.sp_cdc_enable_db). Deprecated in favor of "
            "`databases` (which accepts a list) -- exactly one of the two "
            "must be set. Kept for back-compat: an existing single-"
            "database YAML config and its persisted LSN cursor both keep "
            "working unchanged, with the exact same event/run_config shape "
            "as before."
        ),
    )
    databases: Optional[List[str]] = Field(
        default=None,
        description=(
            "SQL Server databases to track from one sensor instance (e.g. "
            "['sales', 'marketing']), instead of one sensor per database. "
            "Unlike mysql_cdc_monitor/postgres_cdc_monitor (one global "
            "position for the whole server), SQL Server's LSNs are "
            "database-wide but NOT comparable across databases -- a "
            "position from 'sales' means nothing in 'marketing'. This "
            "sensor therefore opens one connection PER tracked database "
            "and keeps one independent LSN cursor per database, the same "
            "way slack_agent_request_sensor keeps one cursor per channel: "
            "one database's purged-history failure never blocks or resets "
            "another database's position, and each is checked against its "
            "own retention floor. Exactly one of database/databases must "
            "be set. When this is set, run_config/asset-metadata carries "
            "`databases` (the sorted list) instead of a single `database` "
            "string, and each event gains a `database` key."
        ),
    )

    @model_validator(mode="after")
    def _check_exactly_one_database_field(self):
        if bool(self.database) == bool(self.databases):
            raise ValueError(
                f"SQLServerCDCMonitorSensorComponent {self.sensor_name!r}: exactly one of "
                f"database (single, deprecated) or databases (list) must be set; "
                f"got database={self.database!r}, databases={self.databases!r}."
            )
        return self

    table_patterns: List[str] = Field(
        description=(
            "fnmatch-style glob patterns matched against 'schema.table' "
            "(e.g. 'dbo.orders', 'dbo.order_items_*'). Resolved against "
            "cdc.change_tables + sys.schemas/sys.tables at the start of "
            "every tick (not cached) -- a newly CDC-enabled table matching "
            "a wildcard is picked up automatically on its next tick, no "
            "restart required. A table can resolve to more than one "
            "capture instance (e.g. mid-migration); all matching instances "
            "for a matched table are queried."
        ),
    )

    job_name: str = Field(description="Name of the job to trigger when changes are detected")

    minimum_interval_seconds: int = Field(default=30, description="Minimum time (in seconds) between sensor evaluations")

    max_events_per_tick: Optional[int] = Field(
        default=None,
        description=(
            "Caps how many row-change events this sensor processes in one "
            "tick, even if more remain before it would otherwise report "
            "'caught up'. Unset (default): no cap. When the cap is hit, "
            "position is persisted only through the last event actually "
            "processed -- the remainder is picked up on the next tick."
        ),
    )

    on_first_run: str = Field(
        default="start_now",
        description=(
            "'start_now' (default) -- skip all historical CDC data and start "
            "capturing changes from the server's CURRENT max LSN on the "
            "very first tick. Pair with a separate one-time snapshot/full-"
            "load of existing rows -- this sensor is the ongoing-changes "
            "half of a CDC pipeline, not an initial-load mechanism. "
            "'from_beginning' -- start from the OLDEST LSN any tracked "
            "capture instance still retains (the minimum of each matched "
            "instance's own sys.fn_cdc_get_min_lsn). Rarely useful outside "
            "small/test databases with long CDC retention."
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
            "Optional asset key to receive an AssetObservation on every "
            "tick that yields changes. Metadata includes database, "
            "tables, event_count, inserts, updates, deletes, from_lsn, to_lsn."
        ),
    )

    default_status: str = Field(default="running", description="Default status of the sensor (running or stopped)")

    emit_materialization: bool = Field(
        default=True,
        description=(
            "When True (default), emit AssetMaterialization on the target "
            "asset key. External assets show healthy/green in the Dagster "
            "UI and downstream AutomationCondition.eager() fires naturally "
            "on parent updates. When False, emit AssetObservation -- free "
            "of Dagster+ credit charges, but downstream conditions that "
            "gate on ~any_deps_missing() (including eager()) will not fire."
        ),
    )

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label="SQL Server CDC Monitor Sensor", editable=True)

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        sensor_name = self.sensor_name
        host = self.host
        port = self.port
        username = self.username
        password_env_var = self.password_env_var
        driver = (self.driver or "pymssql").lower()
        encrypt = self.encrypt
        trust_server_certificate = self.trust_server_certificate
        databases_list: List[str] = list(self.databases) if self.databases else [self.database]
        multi_db_mode = bool(self.databases)
        table_patterns = list(self.table_patterns or [])
        job_name = self.job_name
        minimum_interval_seconds = self.minimum_interval_seconds
        max_events_per_tick = self.max_events_per_tick
        on_first_run = (self.on_first_run or "start_now").lower()
        op_name = self.op_name or "config"
        source_asset_key = self.source_asset_key
        default_status_str = self.default_status

        if driver not in ("pymssql", "pyodbc"):
            raise ValueError(f"driver must be 'pymssql' | 'pyodbc', got {driver!r}")
        if on_first_run not in ("start_now", "from_beginning"):
            raise ValueError(f"on_first_run must be 'start_now' | 'from_beginning', got {on_first_run!r}")
        if not table_patterns:
            raise ValueError("table_patterns must list at least one pattern")

        default_status = (
            DefaultSensorStatus.RUNNING if default_status_str == "running" else DefaultSensorStatus.STOPPED
        )

        _event_cls = AssetMaterialization if self.emit_materialization else AssetObservation
        placeholder = "%s" if driver == "pymssql" else "?"

        def _connect(password: str, database: str):
            if driver == "pyodbc":
                import pyodbc
                return pyodbc.connect(
                    f"DRIVER={{ODBC Driver 18 for SQL Server}};"
                    f"SERVER={host},{port};DATABASE={database};"
                    f"UID={username};PWD={password};"
                    f"Encrypt={'yes' if encrypt else 'no'};"
                    f"TrustServerCertificate={'yes' if trust_server_certificate else 'no'}"
                )
            import pymssql
            return pymssql.connect(
                server=host, port=port, database=database, user=username, password=password,
            )

        def _process_one_database(db_name: str, password: str, stored_from_lsn_hex, log) -> dict:
            """Everything scoped to ONE database -- its own connection, its own LSN
            position (SQL Server LSNs are database-wide but NOT comparable across
            databases, unlike MySQL's binlog/Postgres's slot position, which are one
            global stream regardless of schema count). Returns a result dict; never
            raises -- a connection/query/purge failure for this one database must not
            block processing the OTHERS in multi_db_mode."""
            try:
                conn = _connect(password, db_name)
            except Exception as e:
                return {"error": f"Failed to connect to SQL Server database '{db_name}': {e}"}

            try:
                cur = conn.cursor()
                try:
                    # Resolve table_patterns -> (schema, table, capture_instance) every tick
                    # (not cached) -- a capture instance can be re-created with a new name
                    # mid-migration, and cdc.change_tables is the authoritative source for
                    # which instances currently exist.
                    cur.execute(
                        "SELECT s.name AS schema_name, t.name AS table_name, ct.capture_instance "
                        "FROM cdc.change_tables ct "
                        "JOIN sys.tables t ON ct.source_object_id = t.object_id "
                        "JOIN sys.schemas s ON t.schema_id = s.schema_id"
                    )
                    all_instances = [
                        {"schema": row[0], "table": row[1], "capture_instance": row[2]}
                        for row in cur.fetchall()
                    ]
                    resolved = [
                        inst for inst in all_instances
                        if any(fnmatch.fnmatch(f"{inst['schema']}.{inst['table']}", p) for p in table_patterns)
                    ]
                    if not resolved:
                        return {"error": f"No CDC capture instances in database '{db_name}' matched table_patterns {table_patterns}"}

                    cur.execute("SELECT sys.fn_cdc_get_max_lsn()")
                    to_lsn = cur.fetchone()[0]
                    if to_lsn is None:
                        return {"error": f"sys.fn_cdc_get_max_lsn() returned NULL for database '{db_name}' -- is CDC enabled on it?"}

                    if stored_from_lsn_hex:
                        from_lsn = _lsn_from_hex(stored_from_lsn_hex)
                        # Check every resolved instance's own retention floor against the
                        # stored position -- one instance's history can be cleaned up
                        # while another's isn't, so this is checked per-instance, not once.
                        purged = []
                        for inst in resolved:
                            cur.execute(f"SELECT sys.fn_cdc_get_min_lsn({placeholder})", (inst["capture_instance"],))
                            min_lsn = cur.fetchone()[0]
                            if min_lsn is not None and from_lsn < bytes(min_lsn):
                                purged.append(f"{inst['schema']}.{inst['table']} (capture_instance={inst['capture_instance']})")
                        if purged:
                            return {"error": (
                                f"Stored CDC position for database '{db_name}' has aged out of retention for: "
                                f"{', '.join(purged)}. This sensor's stored position is too old -- re-snapshot the "
                                f"tracked tables and reset this database's cursor to resume cleanly; it will NOT "
                                f"silently skip the gap."
                            )}
                    elif on_first_run == "from_beginning":
                        min_lsns = []
                        for inst in resolved:
                            cur.execute(f"SELECT sys.fn_cdc_get_min_lsn({placeholder})", (inst["capture_instance"],))
                            row = cur.fetchone()
                            if row and row[0] is not None:
                                min_lsns.append(bytes(row[0]))
                        if not min_lsns:
                            return {"error": f"No minimum LSN available for any matched capture instance in database '{db_name}'"}
                        from_lsn = min(min_lsns)
                    else:  # start_now (default)
                        from_lsn = to_lsn

                    events = []
                    inserts = updates = deletes = 0
                    tables_seen = set()
                    new_from_lsn = from_lsn
                    last_processed_lsn = None
                    cap_hit = False

                    for inst in resolved:
                        # The server refuses a range that starts after it ends (nothing new since the last look)
                        # or before this table's own first position (tables can start being tracked at different times).
                        cur.execute(f"SELECT sys.fn_cdc_get_min_lsn({placeholder})", (inst["capture_instance"],))
                        first = cur.fetchone()
                        first = first[0] if first else None
                        table_from = max(bytes(from_lsn), bytes(first)) if first is not None else bytes(from_lsn)
                        if table_from > bytes(to_lsn):
                            continue
                        fn_name = f"cdc.fn_cdc_get_all_changes_{inst['capture_instance']}"
                        cur.execute(
                            f"SELECT * FROM {fn_name}({placeholder}, {placeholder}, N'all update old') ORDER BY __$start_lsn, __$seqval, __$operation",
                            (table_from, to_lsn),
                        )
                        col_names = [d[0] for d in cur.description]
                        rows = cur.fetchall()
                        table_label = f"{inst['schema']}.{inst['table']}"

                        pending_before = None
                        for raw_row in rows:
                            row = dict(zip(col_names, raw_row))
                            op_code = row["__$operation"]
                            meta_keys = {"__$start_lsn", "__$seqval", "__$operation", "__$update_mask"}
                            values = {k: v for k, v in row.items() if k not in meta_keys}

                            if op_code == 1:  # delete
                                events.append({
                                    "table": table_label, "_cdc_op": "delete",
                                    "before": _jsonable_row(values), "after": None,
                                })
                                deletes += 1
                                last_processed_lsn = row["__$start_lsn"]
                            elif op_code == 2:  # insert
                                events.append({
                                    "table": table_label, "_cdc_op": "insert",
                                    "before": None, "after": _jsonable_row(values),
                                })
                                inserts += 1
                                last_processed_lsn = row["__$start_lsn"]
                            elif op_code == 3:  # update, before-image -- pair with the next row (op 4)
                                pending_before = values
                                continue
                            elif op_code == 4:  # update, after-image
                                events.append({
                                    "table": table_label, "_cdc_op": "update",
                                    "before": _jsonable_row(pending_before), "after": _jsonable_row(values),
                                })
                                pending_before = None
                                updates += 1
                                last_processed_lsn = row["__$start_lsn"]
                            tables_seen.add(table_label)

                            # The cap is only ever checked here -- after a COMPLETE event
                            # (insert/delete immediately, or an update only once its
                            # op_code==4 pairs with the stored pending_before via `continue`
                            # above) -- so an update's before/after pair is never split
                            # across a cap boundary.
                            if max_events_per_tick and len(events) >= max_events_per_tick:
                                cap_hit = True
                                break
                        if cap_hit:
                            break
                    # The next tick must start strictly AFTER the last position actually
                    # consumed, or that row would be reprocessed (the range query above is
                    # inclusive on both ends) -- sys.fn_cdc_increment_lsn is the server's
                    # own LSN-arithmetic function for this, not hand-rolled byte math.
                    # When max_events_per_tick capped this tick early, that boundary is
                    # last_processed_lsn, NOT the originally-fetched to_lsn -- advancing to
                    # the full to_lsn regardless of the cap would silently skip every event
                    # between the cap and to_lsn that this tick never actually processed.
                    advance_from = last_processed_lsn if (cap_hit and last_processed_lsn is not None) else to_lsn
                    if bytes(from_lsn) <= bytes(to_lsn):  # otherwise nothing was read, and the position stays
                        cur.execute(f"SELECT sys.fn_cdc_increment_lsn({placeholder})", (advance_from,))
                        new_from_lsn = cur.fetchone()[0]
                except Exception as e:
                    return {"error": f"Error reading SQL Server CDC changes for database '{db_name}': {e}"}
                finally:
                    cur.close()
            finally:
                conn.close()

            return {
                "error": None, "events": events, "inserts": inserts, "updates": updates,
                "deletes": deletes, "tables_seen": tables_seen,
                "from_lsn_hex": _lsn_to_hex(from_lsn), "to_lsn_hex": _lsn_to_hex(to_lsn),
                "new_from_lsn_hex": _lsn_to_hex(new_from_lsn),
            }

        @sensor(
            name=sensor_name,
            minimum_interval_seconds=minimum_interval_seconds,
            default_status=default_status,
            job_name=job_name,
        )
        def sqlserver_cdc_sensor(context: SensorEvaluationContext):
            import os

            try:
                if driver == "pyodbc":
                    import pyodbc  # noqa: F401
                else:
                    import pymssql  # noqa: F401
            except ImportError:
                pkg = "pyodbc" if driver == "pyodbc" else "pymssql"
                return SensorResult(skip_reason=f"{pkg} is not installed. Run: pip install {pkg}")

            password = os.environ.get(password_env_var, "") if password_env_var else ""

            cursor_data = {}
            if context.cursor:
                try:
                    cursor_data = json.loads(context.cursor)
                except json.JSONDecodeError:
                    context.log.warning("Could not parse cursor, treating as first run")

            if multi_db_mode:
                if "databases" in cursor_data:
                    per_db_cursor = dict(cursor_data["databases"])
                else:
                    # Pre-multi-database cursor shape ({"from_lsn": ...} at the top level) --
                    # migrate it to the first configured database (the one it was actually
                    # polling) so upgrading an existing single-database sensor to `databases`
                    # never replays that database's history. Any OTHER database newly added
                    # at the same time starts clean (from_lsn unset -> on_first_run applies),
                    # same as a brand new sensor would.
                    legacy_from_lsn = cursor_data.get("from_lsn")
                    per_db_cursor = {databases_list[0]: {"from_lsn": legacy_from_lsn}} if legacy_from_lsn else {}
            else:
                # Single-database mode: the exact flat {"from_lsn": ...} cursor shape this
                # sensor has always persisted -- unchanged, so an in-flight sensor's cursor
                # keeps working across an upgrade that never touches `databases` at all.
                per_db_cursor = {databases_list[0]: {"from_lsn": cursor_data.get("from_lsn")}}

            all_events, errors = [], []
            total_inserts = total_updates = total_deletes = 0
            tables_seen_all = set()
            new_per_db_cursor = dict(per_db_cursor)
            from_lsn_by_db, to_lsn_by_db = {}, {}

            for db_name in databases_list:
                stored = (per_db_cursor.get(db_name) or {}).get("from_lsn")
                result = _process_one_database(db_name, password, stored, context.log)
                if result.get("error"):
                    errors.append(result["error"])
                    context.log.warning(result["error"])
                    continue
                new_per_db_cursor[db_name] = {"from_lsn": result["new_from_lsn_hex"]}
                if result["events"]:
                    events = result["events"]
                    if multi_db_mode:
                        for e in events:
                            e["database"] = db_name
                    all_events.extend(events)
                    total_inserts += result["inserts"]
                    total_updates += result["updates"]
                    total_deletes += result["deletes"]
                    tables_seen_all |= result["tables_seen"]
                    from_lsn_by_db[db_name] = result["from_lsn_hex"]
                    to_lsn_by_db[db_name] = result["to_lsn_hex"]

            if multi_db_mode:
                new_cursor_data = {"databases": new_per_db_cursor}
            else:
                new_cursor_data = {"from_lsn": (new_per_db_cursor.get(databases_list[0]) or {}).get("from_lsn")}

            if not all_events:
                if errors and len(errors) == len(databases_list):
                    # Every configured database failed this tick -- nothing advanced,
                    # surface the combined reason (matches the original single-database
                    # behavior exactly when there's only one database configured).
                    return SensorResult(skip_reason="; ".join(errors))
                return SensorResult(cursor=json.dumps(new_cursor_data), skip_reason="No new SQL Server CDC events found")

            context.log.info(
                f"SQL Server CDC: {len(all_events)} change(s) across {len(tables_seen_all)} table(s) "
                f"in {databases_list!r} (insert={total_inserts} update={total_updates} delete={total_deletes})"
            )

            # Back-compat: single-database mode (the default) keeps emitting the exact
            # "database": <str> shape this sensor has always produced. Multi-database
            # mode emits "databases": <sorted list> instead, so an existing downstream
            # consumer's schema never silently changes type under it.
            database_field = {"databases": sorted(databases_list)} if multi_db_mode else {"database": databases_list[0]}

            run_config = {
                "ops": {
                    op_name: {
                        "config": {
                            **database_field,
                            "tables": sorted(tables_seen_all),
                            "events": all_events,
                            "event_count": len(all_events),
                        }
                    }
                }
            }

            asset_events = []
            if source_asset_key:
                asset_events = [
                    _event_cls(
                        asset_key=AssetKey.from_user_string(source_asset_key),
                        metadata={
                            **database_field,
                            "tables": sorted(tables_seen_all),
                            "event_count": len(all_events),
                            "inserts": total_inserts,
                            "updates": total_updates,
                            "deletes": total_deletes,
                            "from_lsn": ",".join(f"{db}:{lsn}" for db, lsn in sorted(from_lsn_by_db.items())),
                            "to_lsn": ",".join(f"{db}:{lsn}" for db, lsn in sorted(to_lsn_by_db.items())),
                        },
                    )
                ]

            # Deterministic on every contributing database's own LSN range so a
            # sensor-evaluation retry of the same tick dedupes against the original
            # instead of double-launching -- single-database mode produces the exact
            # same "sensor-from->to" shape as before.
            run_key = f"{sensor_name}-" + ",".join(
                f"{db}:{from_lsn_by_db[db]}->{to_lsn_by_db[db]}" for db in sorted(from_lsn_by_db)
            )

            return SensorResult(
                run_requests=[
                    _for_any_job(RunRequest(
                        run_key=run_key,
                        run_config=run_config,
                    ))
                ],
                cursor=json.dumps(new_cursor_data),
                asset_events=asset_events,
            )

        return Definitions(sensors=[sqlserver_cdc_sensor])
